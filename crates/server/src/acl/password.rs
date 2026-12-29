//! Password work with a fixed cost. Slow checks run away from the client and the locks of its command.
use super::{All, User, Wrong, sha};
use crate::client::{Client, state};
use crate::exec::{Ctx, Nil, Res, Why};
use crate::net::Mail;
use crate::server::srv;
use crate::{config, memory};
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::{Algorithm, Argon2, Params, Version};
use aws_lc_rs::{constant_time::verify_slices_are_equal, hmac, rand};
use std::sync::atomic::{AtomicUsize, Ordering::*};
use std::sync::{Arc, LazyLock, Mutex, mpsc};

const MIB: usize = 19;
const ATTEMPTS: u8 = 3;
const PREFIX: &str = "$argon2id$v=19$m=19456,t=2,p=1$";
const CHANGED: &str = "TRYAGAIN Password rules changed. Retry the command.";
const BUSY: &str = "TRYAGAIN The password queue is full. Try again later.";
pub(super) const OUTSIDE: &str = "Run this password operation outside a transaction";
static PENDING: AtomicUsize = AtomicUsize::new(0);
const MAX_PENDING: usize = 32 << 20;
static ACTIVE: AtomicUsize = AtomicUsize::new(0);
static KEY: LazyLock<Option<hmac::Key>> =
    LazyLock::new(|| hmac::Key::generate(hmac::HMAC_SHA256, &rand::SystemRandom::new()).ok());

pub fn overhead() -> u64 {
    (ACTIVE.load(Relaxed) * (MIB << 20) + PENDING.load(Relaxed)) as u64
}

fn engine() -> Argon2<'static> {
    Argon2::new(Algorithm::Argon2id, Version::V0x13, Params::new((MIB * 1024) as u32, 2, 1, Some(32)).unwrap())
}

fn compute<T>(f: impl FnOnce() -> T) -> T {
    ACTIVE.fetch_add(1, Relaxed);
    let result = f();
    ACTIVE.fetch_sub(1, Relaxed);
    result
}

// The verifier takes its parameters from the supplied record. Accept only our fixed profile.
fn parse(s: &str) -> Option<PasswordHash<'_>> {
    if !s.starts_with(PREFIX) || s.len() != PREFIX.len() + 22 + 1 + 43 {
        return None;
    }
    let h = PasswordHash::new(s).ok()?;
    let n = h.salt?.decode_b64(&mut [0; 16]).ok()?.len();
    (n == 16 && h.hash.as_ref()?.len() == 32).then_some(h)
}

pub(super) fn valid(s: &[u8]) -> bool {
    std::str::from_utf8(s).ok().and_then(parse).is_some()
}

pub(super) fn encode(p: &[u8]) -> Result<String, Wrong> {
    if !config::PASSWORD_HASH.on() {
        return Ok(sha(p));
    }
    let mut bytes = [0; 16];
    rand::fill(&mut bytes).map_err(|_| Wrong::Random)?;
    let salt = SaltString::encode_b64(&bytes).map_err(|_| Wrong::Random)?;
    compute(|| engine().hash_password(p, &salt).map(|h| h.to_string()).map_err(|_| Wrong::Random))
}

pub(super) fn matches(stored: &str, p: &[u8], legacy: &str) -> bool {
    if stored.starts_with('$') {
        return parse(stored).is_some_and(|h| compute(|| engine().verify_password(p, &h).is_ok()));
    }
    verify_slices_are_equal(stored.as_bytes(), legacy.as_bytes()).is_ok()
}

/// A keyed tag stays only with this immutable version of the user. Never retain the password.
#[derive(Clone, Default)]
pub(super) struct Cache(Option<Arc<Mutex<Vec<hmac::Tag>>>>);
impl Cache {
    pub fn reset(&mut self, records: &[String]) {
        self.0 = records.iter().any(|s| s.starts_with('$')).then(|| Arc::new(Mutex::default()));
    }

    pub(super) fn strong(&self) -> bool {
        self.0.is_some()
    }

    fn hit(&self, p: &[u8]) -> bool {
        self.find(p, 0)
    }

    fn find(&self, p: &[u8], remember_up_to: usize) -> bool {
        let Some(tags) = &self.0 else { return false };
        let Some(key) = KEY.as_ref() else { return false };
        let tag = hmac::sign(key, p);
        let mut tags = tags.lock().unwrap();
        if tags.iter().any(|t| verify_slices_are_equal(tag.as_ref(), t.as_ref()).is_ok()) {
            return true;
        }
        if tags.len() < remember_up_to {
            tags.push(tag);
        }
        false
    }
}

enum Login {
    Ready(Option<Arc<User>>),
    Check(Option<Arc<User>>),
}

fn lookup(name: &[u8], p: &[u8]) -> Login {
    let all = srv().acl.all();
    let user = all.users.get(name).filter(|u| u.on).cloned();
    let strong = all.with_argon > 0 || config::PASSWORD_HASH.on();
    drop(all);
    let legacy = sha(p);
    if let Some(u) = &user {
        if u.no_pass || u.cache.hit(p) {
            return Login::Ready(user);
        }
        let mut found = false;
        for h in &u.passwords {
            if !h.starts_with('$') {
                found |= matches(h, p, &legacy);
            }
        }
        if found {
            return Login::Ready(user);
        }
    }
    if strong { Login::Check(user) } else { Login::Ready(None) }
}

fn check(user: Option<Arc<User>>, p: &[u8]) -> Option<Arc<User>> {
    if let Some(u) = &user
        && u.cache.strong()
    {
        // Many connections can arrive together. The first one may have finished in the meantime.
        if u.cache.hit(p) {
            return user;
        }
        let mut found = false;
        for h in u.passwords.iter().filter(|s| s.starts_with('$')) {
            found |= matches(h, p, "");
        }
        if found {
            u.cache.find(p, u.passwords.len());
            return user;
        }
    } else {
        // An unknown or disabled user also costs one check.
        let _ = compute(|| engine().hash_password_into(p, &[0; 16], &mut [0; 32]));
    }
    None
}

// Reserve space before making a copy. A failed submission also drops the reservation.
struct Pending(usize);

impl Pending {
    fn new(bytes: usize) -> Result<Self, &'static str> {
        PENDING
            .fetch_update(Relaxed, Relaxed, |n| n.checked_add(bytes).filter(|m| *m <= MAX_PENDING))
            .map(|_| Self(bytes))
            .map_err(|_| BUSY)
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        PENDING.fetch_sub(self.0, Relaxed);
    }
}

type Job = Box<dyn FnOnce() + Send>;
static QUEUE: LazyLock<mpsc::SyncSender<Job>> = LazyLock::new(|| {
    let (tx, rx) = mpsc::sync_channel::<Job>(2048);
    let rx = Arc::new(Mutex::new(rx));
    for _ in 0..2 {
        let rx = rx.clone();
        let _ = memory::try_thread("password", move || {
            loop {
                let job = rx.lock().unwrap().recv();
                let Ok(job) = job else { return };
                job();
            }
        });
    }
    tx
});

enum Done {
    Login(Option<Arc<User>>, u8),
    Retry(u8),
    Edit(Result<Arc<User>, String>),
    Load(Result<All, String>),
}
pub struct Answer {
    client: u64,
    request: u64,
    audited: bool,
    strict: bool,
    version: u64,
    argon: bool,
    done: Done,
}

impl Answer {
    fn belongs_to(&self, c: &Client) -> bool {
        self.client == c.id && self.request == c.info.commands.get()
    }
    pub fn recorded(&self, c: &Client) -> bool {
        self.belongs_to(c) && self.audited && (self.strict || !config::AUDIT_STRICT.on())
    }
}

fn answer(c: &mut Ctx) -> Res<Option<Done>> {
    // A command refused at the gate can be followed by another login in the same pipeline.
    let Some(a) = c.t.password.take_if(|a| a.belongs_to(c.me)) else { return Ok(None) };
    if a.version != c.sv.acl.version.load(SeqCst) || a.argon != config::PASSWORD_HASH.on() {
        // An unrelated edit must not break a login. Recheck the current user, never replay an edit.
        if let Done::Login(_, tries) = a.done {
            return Ok(Some(Done::Retry(tries)));
        }
        return Err(CHANGED.into());
    }
    Ok(Some(a.done))
}

/// Keep the request in its original protocol until the worker can run it with current permissions.
fn later(c: &mut Ctx, work: impl FnOnce() -> Done + Send + 'static) -> Res {
    if !c.may_block() {
        return Err(format!("ERR {OUTSIDE}").into());
    }
    let (id, worker) = (c.me.id, c.me.info.thread());
    let info = c.me.info.clone();
    let request = info.commands.get();
    let (audited, strict) = (crate::audit::commands(), config::AUDIT_STRICT.on());
    let (version, argon) = (c.sv.acl.version.load(SeqCst), config::PASSWORD_HASH.on());
    QUEUE
        .try_send(Box::new(move || {
            if info.dead.load(SeqCst) {
                return;
            }
            let a = Box::new(Answer { client: id, request, audited, strict, version, argon, done: work() });
            srv().mail[worker].put(Mail::Run(Box::new(move |w| w.password_ready(id, a))));
        }))
        .map_err(|_| BUSY)?;
    c.wait_for(&[], 0, Nil::Bulk, Why::Password);
    c.block.as_mut().unwrap().args = Some(vec![]);
    c.me.flags |= state::PAUSED;
    Ok(())
}

pub fn login(c: &mut Ctx, name: &[u8], p: &[u8]) -> Res<Option<Arc<User>>> {
    let tries = match answer(c)? {
        Some(Done::Login(user, _)) => return Ok(user),
        Some(Done::Retry(tries)) => tries,
        _ => 0,
    };
    match lookup(name, p) {
        Login::Ready(u) => Ok(u),
        Login::Check(_) if tries >= ATTEMPTS => Err(CHANGED.into()),
        Login::Check(u) => {
            let pending = Pending::new(p.len())?;
            let p = p.to_vec();
            later(c, move || {
                let _pending = pending;
                Done::Login(check(u, &p), tries + 1)
            })?;
            Ok(None)
        }
    }
}

pub fn http(name: &[u8], mut p: Vec<u8>) -> Result<Option<Arc<User>>, ()> {
    let sv = srv();
    for tries in 0..=ATTEMPTS {
        let version = sv.acl.version.load(SeqCst);
        let user = match lookup(name, &p) {
            Login::Ready(u) => u,
            Login::Check(_) if tries == ATTEMPTS => break,
            Login::Check(u) => {
                let pending = Pending::new(p.len()).map_err(|_| ())?;
                let (tx, rx) = mpsc::sync_channel(1);
                QUEUE
                    .try_send(Box::new(move || {
                        let _pending = pending;
                        let _ = tx.send((check(u, &p), p));
                    }))
                    .map_err(|_| ())?;
                let (user, password) = rx.recv().map_err(|_| ())?;
                p = password;
                user
            }
        };
        if version == sv.acl.version.load(SeqCst) {
            return Ok(user);
        }
    }
    Err(())
}

pub(super) fn slow_edit<'a>(old: Option<&User>, ops: impl Iterator<Item = &'a [u8]> + Clone) -> bool {
    let strong = config::PASSWORD_HASH.on()
        || old.is_some_and(|u| u.cache.strong())
        || ops.clone().any(|op| op.starts_with(b"#$"));
    strong && ops.into_iter().any(|op| matches!(op.first(), Some(b'>' | b'<')))
}

/// Apply a slow edit to a private user first. Publish it only if all ACLs are still current.
pub fn set_user(c: &mut Ctx, name: &[u8], ops: &[&[u8]], old: Option<Arc<User>>) -> Res<bool> {
    let acl = &c.sv.acl;
    if let Some(Done::Edit(result)) = answer(c)? {
        let u = result?;
        acl.all().put(u);
        acl.changed();
        return Ok(true);
    }
    if !slow_edit(old.as_deref(), ops.iter().copied()) {
        acl.set_user(name, ops, &c.sv.table).map_err(|e| format!("ERR {e}"))?;
        return Ok(true);
    }
    let bytes = name.len() + ops.iter().map(|op| op.len() + size_of::<Vec<u8>>()).sum::<usize>();
    let pending = Pending::new(bytes)?;
    let name = name.to_vec();
    let ops: Vec<_> = ops.iter().map(|op| op.to_vec()).collect();
    later(c, move || {
        let sv = srv();
        let _pending = pending;
        let mut all = All { roles: sv.acl.all().roles.clone(), ..All::default() };
        if let Some(u) = old {
            all.put(u);
        }
        let ops: Vec<_> = ops.iter().map(Vec::as_slice).collect();
        let result = sv.acl.edit(&mut all, &name, &ops, &sv.table).map_err(|e| format!("ERR {e}"));
        Done::Edit(result.map(|_| all.remove(&name).unwrap()))
    })?;
    Ok(false)
}

pub fn load(c: &mut Ctx, file: String) -> Res<bool> {
    if let Some(Done::Load(result)) = answer(c)? {
        c.sv.acl.install(result?);
        return Ok(true);
    }
    if !c.may_block() {
        let users = c.sv.acl.read(&file, &c.sv.table, false).map_err(|e| format!("ERR {e}"))?;
        c.sv.acl.install(users);
        return Ok(true);
    }
    later(c, move || {
        let sv = srv();
        Done::Load(sv.acl.read(&file, &sv.table, true).map_err(|e| format!("ERR {e}")))
    })?;
    Ok(false)
}

#[test]
fn failed_submissions_return_their_queue_space() {
    let full = Pending::new(MAX_PENDING).unwrap();
    assert!(Pending::new(1).is_err());
    drop(full);
    assert!(Pending::new(MAX_PENDING).is_ok());
    assert!(Pending::new(usize::MAX).is_err());
}

#[test]
fn argon2id_rfc_9106_section_5_3() {
    use argon2::{AssociatedData, ParamsBuilder};
    let params = ParamsBuilder::new()
        .m_cost(32)
        .t_cost(3)
        .p_cost(4)
        .data(AssociatedData::new(&[4; 12]).unwrap())
        .build()
        .unwrap();
    let engine = Argon2::new_with_secret(&[3; 8], Algorithm::Argon2id, Version::V0x13, params).unwrap();
    let mut output = [0; 32];
    engine.hash_password_into(&[1; 32], &[2; 16], &mut output).unwrap();
    assert_eq!(crate::text::hex(&output), "0d640df58d78766c08c037a34a8b53c9d01ef0452d75b65eb52520e96b01e659");
}

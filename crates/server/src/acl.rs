//! Users, roles, and what they may do.
//!
//! A user never changes: new rules make a new one, and the version goes up. A client looks at the version when a batch
//! of its requests starts. The commands that change rules run while all other threads stand still, so nobody works with
//! the old rights after their reply.
pub mod password;

use crate::client::{Client, state};
use crate::command::{Command, Place, Table, category, flag};
use crate::config;
use crate::exec::Args;
use crate::resp::Out;
use crate::server::srv;
use crate::text;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex, MutexGuard};

const READS: u8 = 1;
const WRITES: u8 = 2;
/// Room for the numbers of commands in a set of them.
const WORDS: usize = 16;

/// Why a request is refused, with the place of the argument. A user with several sets of rules hears the last kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Denied {
    Db(usize),
    Command,
    Key(usize),
    Channel(usize),
}
/// What is wrong with a rule.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Wrong {
    Unknown,
    Syntax,
    AfterAllKeys,
    AfterAllChannels,
    NoSuchPassword,
    BadHash,
    BadArgon,
    Random,
    FirstOfSub,
    BadDb,
    NoRole,
}
impl Wrong {
    fn text(self) -> &'static str {
        match self {
            Wrong::Unknown => "Unknown command or category name in ACL",
            Wrong::Syntax => "Syntax error",
            Wrong::AfterAllKeys => {
                "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any \
                 effect. Try 'resetkeys' to start with an empty list of patterns"
            }
            Wrong::AfterAllChannels => {
                "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and does not have any \
                 effect. Try 'resetchannels' to start with an empty list of channels"
            }
            Wrong::NoSuchPassword => "The password you are trying to remove from the user does not exist",
            Wrong::Random => "The system could not prepare a password",
            Wrong::BadArgon => {
                "Expected an Argon2id v19 record with m=19456,t=2,p=1, a 16-byte salt and a 32-byte hash"
            }
            Wrong::BadHash => {
                "The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters"
            }
            Wrong::FirstOfSub => "Allowing first-arg of a subcommand is not supported",
            Wrong::BadDb => "The provided database ID is out of range",
            Wrong::NoRole => "The specified ACL role does not exist",
        }
    }
}

/// A pattern for keys or channels.
#[derive(Clone)]
struct Pattern {
    rights: u8,
    text: Vec<u8>,
    shape: Shape,
}
#[derive(Clone, Copy)]
enum Shape {
    /// No sign with a meaning.
    Word,
    /// One star, at the end.
    Start,
    Any,
}
impl Pattern {
    fn new(text: &[u8], rights: u8) -> Pattern {
        let shape = match text.iter().position(|c| b"*?[\\".contains(c)) {
            None => Shape::Word,
            Some(i) if text[i] == b'*' && i + 1 == text.len() => Shape::Start,
            _ => Shape::Any,
        };
        Pattern { rights, text: text.to_vec(), shape }
    }
    #[inline(always)]
    fn fits(&self, name: &[u8]) -> bool {
        match self.shape {
            Shape::Word => self.text == name,
            Shape::Start => name.starts_with(&self.text[..self.text.len() - 1]),
            Shape::Any => text::glob(&self.text, name, false),
        }
    }
    /// Whether it fits every name that another pattern fits. It may say no when that is hard to tell.
    fn covers(&self, other: &[u8]) -> bool {
        let word = other.iter().position(|c| b"*?[\\".contains(c)).unwrap_or(other.len());
        match self.shape {
            Shape::Start => other[..word].starts_with(&self.text[..self.text.len() - 1]),
            _ => self.text == other || word == other.len() && self.fits(other),
        }
    }
    fn show(&self, o: &mut Vec<u8>) {
        o.extend_from_slice(match self.rights {
            READS => b"%R~",
            WRITES => b"%W~",
            _ => b"~",
        });
        o.extend_from_slice(&self.text);
    }
}

/// One set of rules. A user may do what any of its sets allows.
#[derive(Clone)]
struct Rules {
    all_keys: bool,
    all_channels: bool,
    all_commands: bool,
    all_dbs: bool,
    /// Commands of later versions are allowed as well.
    future: bool,
    commands: [u64; WORDS],
    /// Commands that are allowed with this first argument only.
    first: Vec<(usize, Vec<u8>)>,
    keys: Vec<Pattern>,
    channels: Vec<Pattern>,
    dbs: BTreeSet<usize>,
    /// What was said about commands, such as `+get` or `-@admin`, without what later words took back.
    said: Vec<String>,
}
impl Rules {
    fn new() -> Rules {
        Rules {
            all_keys: false,
            all_channels: config::PUBSUB_DEFAULT.get() == 0,
            all_commands: false,
            all_dbs: true,
            future: false,
            commands: [0; WORDS],
            first: vec![],
            keys: vec![],
            channels: vec![],
            dbs: BTreeSet::new(),
            said: vec![],
        }
    }
    fn every_command(&mut self, yes: bool) {
        (self.all_commands, self.future) = (yes, yes);
        self.commands = [if yes { u64::MAX } else { 0 }; WORDS];
        self.first.clear();
        self.said.clear();
    }
    /// A command with all its subcommands.
    fn allow(&mut self, cmd: &Command, yes: bool) {
        for id in cmd.subs.iter().chain([&cmd.id]) {
            let bit = 1 << (id % 64);
            if yes {
                self.commands[id / 64] |= bit;
            } else {
                self.commands[id / 64] &= !bit;
                self.all_commands = false;
            }
        }
        self.first.retain(|f| f.0 != cmd.id);
    }
    fn say(&mut self, what: &str, yes: bool) {
        let what = what.to_ascii_lowercase();
        // What was said before about the same command or its subcommands does not count any more.
        self.said
            .retain(|s| s[1..].strip_prefix(&what[..]).is_none_or(|rest| !rest.is_empty() && !rest.starts_with('|')));
        self.said.push(format!("{}{what}", if yes { '+' } else { '-' }));
    }
    fn set(&mut self, op: &[u8], t: &Table) -> Result<(), Wrong> {
        let word = |w: &str| op.eq_ignore_ascii_case(w.as_bytes());
        match op {
            _ if word("allkeys") || word("~*") => {
                self.all_keys = true;
                self.keys.clear();
            }
            _ if word("resetkeys") => {
                self.all_keys = false;
                self.keys.clear();
            }
            _ if word("allchannels") || word("&*") => {
                self.all_channels = true;
                self.channels.clear();
            }
            _ if word("resetchannels") => {
                self.all_channels = false;
                self.channels.clear();
            }
            _ if word("alldbs") || word("resetdbs") => {
                self.all_dbs = word("alldbs");
                self.dbs.clear();
            }
            _ if op.len() >= 3 && op[..3].eq_ignore_ascii_case(b"db=") => {
                let mut new = BTreeSet::new();
                for n in op[3..].split(|c| *c == b',') {
                    let n = std::str::from_utf8(n).ok().filter(|n| !n.is_empty()).ok_or(Wrong::Syntax)?;
                    if !n.trim_start_matches(['-', '+']).bytes().all(|c| c.is_ascii_digit()) {
                        return Err(Wrong::Syntax);
                    }
                    let n = n.parse::<i64>().ok().filter(|n| (0..=i32::MAX as i64).contains(n)).ok_or(Wrong::BadDb)?;
                    new.insert(n as usize);
                }
                self.all_dbs = false;
                self.dbs = new;
            }
            _ if word("allcommands") || word("+@all") => self.every_command(true),
            _ if word("nocommands") || word("-@all") => self.every_command(false),
            [b'~' | b'%', ..] => {
                if self.all_keys {
                    return Err(Wrong::AfterAllKeys);
                }
                let (rights, p) = key_rights(op)?;
                spaces(p)?;
                match self.keys.iter_mut().find(|k| k.text == p) {
                    Some(k) => k.rights |= rights,
                    None => self.keys.push(Pattern::new(p, rights)),
                }
            }
            [b'&', p @ ..] => {
                if self.all_channels {
                    return Err(Wrong::AfterAllChannels);
                }
                spaces(p)?;
                if !self.channels.iter().any(|k| k.text == p) {
                    self.channels.push(Pattern::new(p, 0));
                }
            }
            [sign @ (b'+' | b'-'), b'@', name @ ..] => {
                let same = |c: &&(u64, &str)| c.1.as_bytes().eq_ignore_ascii_case(name);
                let c = category::NAMES.iter().find(same).ok_or(Wrong::Unknown)?;
                let yes = *sign == b'+';
                self.say(&format!("@{}", c.1), yes);
                for cmd in t.all.iter().filter(|x| x.acl & c.0 != 0) {
                    self.allow(cmd, yes);
                }
            }
            [b'-', name @ ..] => {
                let cmd = t.original(name).ok_or(Wrong::Unknown)?;
                self.allow(cmd, false);
                self.say(cmd.real(), false);
            }
            [b'+', name @ ..] => match name.iter().rposition(|c| *c == b'|') {
                None => {
                    let cmd = t.original(name).ok_or(Wrong::Unknown)?;
                    self.allow(cmd, true);
                    self.say(cmd.real(), true);
                }
                Some(i) => {
                    let cmd = t.original(&name[..i]).ok_or(Wrong::Unknown)?;
                    let arg = &name[i + 1..];
                    if cmd.parent.is_some() {
                        return Err(Wrong::FirstOfSub);
                    }
                    if arg.is_empty() {
                        return Err(Wrong::Syntax);
                    }
                    if cmd.subs.is_empty() {
                        if !self.first.iter().any(|f| f.0 == cmd.id && f.1.eq_ignore_ascii_case(arg)) {
                            self.first.push((cmd.id, arg.to_vec()));
                        }
                    } else {
                        self.allow(t.original(name).ok_or(Wrong::Unknown)?, true);
                    }
                    self.say(&text::lossy(name), true);
                }
            },
            _ => return Err(Wrong::Syntax),
        }
        Ok(())
    }
    #[inline(always)]
    fn key(&self, key: &[u8], p: &Place) -> bool {
        let want = if p.read { READS } else { 0 } | if p.write { WRITES } else { 0 };
        self.keys.iter().any(|k| k.rights & want == want && k.fits(key))
    }
    fn db(&self, n: usize) -> bool {
        self.all_dbs || self.dbs.contains(&n)
    }
    fn check(&self, cmd: &Command, a: Args, db: usize, places: &mut Option<Vec<Place>>) -> Result<(), Denied> {
        if !self.all_dbs {
            self.check_db(cmd, a, db)?;
        }
        if !self.all_commands && self.commands[cmd.id / 64] >> (cmd.id % 64) & 1 == 0 && !cmd.has(flag::NO_AUTH) {
            let arg = a.get(if cmd.parent.is_some() { 2 } else { 1 });
            if !arg.is_some_and(|x| self.first.iter().any(|f| f.0 == cmd.id && f.1.eq_ignore_ascii_case(x))) {
                return Err(Denied::Command);
            }
        }
        if !self.all_keys && cmd.span == (1, 1, 1) {
            // Nearly all commands: one key, the first argument.
            let s = &cmd.specs[0];
            let fits = |read, write| self.key(a[1], &Place { at: 1, read, write, spec: 0 });
            let less = |f: &[&str]| fits(f.contains(&"access"), f.contains(&"update"));
            if !fits(s.read, s.write)
                && !cmd.exact_flags(a).is_some_and(less)
                && !s.flags.iter().any(|f| f == "NOT_KEY")
            {
                return Err(Denied::Key(1));
            }
        } else if !self.all_keys && !cmd.specs.is_empty() {
            let l = places.get_or_insert_with(|| {
                let mut l = vec![];
                // Arguments that make no sense are an error of the command itself.
                if cmd.keys(a, &mut l).is_err() {
                    l.clear();
                }
                l.retain(|p| !cmd.specs[p.spec].flags.iter().any(|f| f == "NOT_KEY"));
                l
            });
            if let Some(p) = l.iter().find(|p| !self.key(a[p.at], p)) {
                return Err(Denied::Key(p.at));
            }
        }
        if !self.all_channels && cmd.has(flag::PUBSUB) {
            let (to, pattern) = match cmd.real() {
                "subscribe" | "ssubscribe" => (a.len(), false),
                "psubscribe" => (a.len(), true),
                "publish" | "spublish" => (a.len().min(2), false),
                _ => return Ok(()),
            };
            if let Some(i) = (1..to).find(|i| !self.channel(a[*i], pattern)) {
                return Err(Denied::Channel(i));
            }
        }
        Ok(())
    }
    fn channel(&self, name: &[u8], pattern: bool) -> bool {
        self.all_channels || self.channels.iter().any(|c| if pattern { c.text == name } else { c.fits(name) })
    }
    /// Databases a command names, and the one it works in.
    fn check_db(&self, cmd: &Command, a: Args, db: usize) -> Result<(), Denied> {
        let number = |i: usize| {
            let n = a.get(i).and_then(|b| text::int(b))?;
            (0..srv().store.dbs() as i64).contains(&n).then_some((i, n as usize))
        };
        let named: Vec<(usize, usize)> = match cmd.real() {
            "select" if crate::config::SINGLE_DB.on() => vec![Some((1, 0))],
            "select" => vec![number(1)],
            "swapdb" => vec![number(1), number(2)],
            "move" => vec![number(2)],
            "copy" => crate::cmd::keys::copy_dbs(a).map(number).collect(),
            _ => vec![],
        }
        .into_iter()
        .flatten()
        .collect();
        if let Some(n) = named.iter().find(|n| !self.db(n.1)) {
            return Err(Denied::Db(n.0));
        }
        let works_here = match cmd.real() {
            "select" | "swapdb" => false,
            _ if cmd.has(flag::ALL_DBS) => {
                return if (0..srv().store.dbs()).all(|n| self.db(n)) { Ok(()) } else { Err(Denied::Db(0)) };
            }
            // The commands of a transaction are looked at one by one, each in its own database.
            _ if cmd.has(flag::EXEC) && a.len() == 1 => false,
            _ => cmd.acl & (category::KEYSPACE | category::READ | category::WRITE) != 0 || !cmd.specs.is_empty(),
        };
        if works_here && !self.db(db) { Err(Denied::Db(0)) } else { Ok(()) }
    }
    fn show_keys(&self, o: &mut Vec<u8>) {
        if self.all_keys {
            return o.extend_from_slice(b"~*");
        }
        for (i, k) in self.keys.iter().enumerate() {
            if i > 0 {
                o.push(b' ');
            }
            k.show(o);
        }
    }
    fn show_channels(&self, o: &mut Vec<u8>) {
        if self.all_channels {
            return o.extend_from_slice(b"&*");
        }
        for (i, c) in self.channels.iter().enumerate() {
            o.extend_from_slice(if i > 0 { b" &" } else { b"&" });
            o.extend_from_slice(&c.text);
        }
    }
    fn show_dbs(&self) -> String {
        match () {
            _ if self.all_dbs => "alldbs".into(),
            _ if self.dbs.is_empty() => String::new(),
            _ => format!("db={}", self.dbs.iter().map(|n| n.to_string()).collect::<Vec<_>>().join(",")),
        }
    }
    fn show_commands(&self) -> String {
        let mut s = String::from(if self.future { "+@all" } else { "-@all" });
        for w in &self.said {
            s.push(' ');
            s.push_str(w);
        }
        s
    }
    /// As a line of rules.
    fn show(&self, o: &mut Vec<u8>) {
        self.show_keys(o);
        if self.all_keys || !self.keys.is_empty() {
            o.push(b' ');
        }
        if !self.all_channels {
            o.extend_from_slice(b"resetchannels ");
        }
        self.show_channels(o);
        if self.all_channels || !self.channels.is_empty() {
            o.push(b' ');
        }
        if !self.all_dbs {
            o.extend_from_slice(if self.dbs.is_empty() { "resetdbs".into() } else { self.show_dbs() }.as_bytes());
            o.push(b' ');
        }
        o.extend_from_slice(self.show_commands().as_bytes());
    }
    /// The fields of ACL GETUSER.
    fn fields(&self, o: &mut Out) {
        o.text("commands");
        o.text(&self.show_commands());
        o.text("keys");
        let mut b = vec![];
        self.show_keys(&mut b);
        o.bulk(&b);
        o.text("channels");
        b.clear();
        self.show_channels(&mut b);
        o.bulk(&b);
        o.text("databases");
        o.text(&self.show_dbs());
    }
}
/// The part in front of a pattern for keys: `~`, or `%` with R, W or both.
fn key_rights(op: &[u8]) -> Result<(u8, &[u8]), Wrong> {
    if op[0] == b'~' {
        return Ok((READS | WRITES, &op[1..]));
    }
    let (mut rights, mut i) = (0, 1);
    while i < op.len() {
        let r = match op[i].to_ascii_uppercase() {
            b'R' => READS,
            b'W' => WRITES,
            b'~' => {
                i += 1;
                break;
            }
            _ => return Err(Wrong::Syntax),
        };
        if rights & r != 0 {
            return Err(Wrong::Syntax);
        }
        rights |= r;
        i += 1;
    }
    if rights == 0 { Err(Wrong::Syntax) } else { Ok((rights, &op[i..])) }
}
fn has_spaces(b: &[u8]) -> bool {
    b.iter().any(|c| matches!(c, 0 | b' ' | 9..=13))
}
fn spaces(b: &[u8]) -> Result<(), Wrong> {
    if has_spaces(b) { Err(Wrong::Syntax) } else { Ok(()) }
}
/// A rule that users and roles share.
fn shared_rule(l: &mut Vec<Rules>, op: &[u8], t: &Table) -> Result<(), Wrong> {
    if op.len() > 1 && op[0] == b'(' && op[op.len() - 1] == b')' {
        let mut r = Rules::new();
        for w in text::words(&op[1..op.len() - 1]).ok_or(Wrong::Syntax)? {
            r.set(&w, t)?;
        }
        l.push(r);
        return Ok(());
    }
    if op.eq_ignore_ascii_case(b"clearselectors") {
        l.truncate(1);
        return Ok(());
    }
    l[0].set(op, t)
}
/// Rules in parentheses may be spread over several arguments. Err: the place of one that never ends.
fn joined(a: &[&[u8]]) -> Result<Vec<Vec<u8>>, usize> {
    let mut out: Vec<Vec<u8>> = vec![];
    let mut open = None;
    for (i, w) in a.iter().enumerate() {
        match open {
            None => {
                out.push(w.to_vec());
                if w.first() == Some(&b'(') && w.last() != Some(&b')') {
                    open = Some(i);
                }
            }
            Some(_) => {
                let l = out.last_mut().unwrap();
                l.push(b' ');
                l.extend_from_slice(w);
                if w.last() == Some(&b')') {
                    open = None;
                }
            }
        }
    }
    open.map_or(Ok(out), Err)
}

pub struct Role {
    name: Vec<u8>,
    rules: Vec<Rules>,
}
#[derive(Clone)]
pub struct User {
    pub name: Vec<u8>,
    /// Another number for every user that is made, so that a new one with an old name is not taken for the old one.
    born: u64,
    on: bool,
    no_pass: bool,
    /// SHA-256 in hex, or a complete Argon2id record.
    passwords: Vec<String>,
    cache: password::Cache,
    /// The first set is what rules without parentheses change.
    own: Vec<Rules>,
    roles: Vec<Arc<Role>>,
    may_all: bool,
}
impl User {
    fn new(name: &[u8], born: u64) -> User {
        User {
            name: name.to_vec(),
            born,
            on: false,
            no_pass: false,
            passwords: vec![],
            cache: password::Cache::default(),
            own: vec![Rules::new()],
            roles: vec![],
            may_all: false,
        }
    }
    /// The user every server starts with: may do everything, without a password.
    fn default(born: u64) -> User {
        let mut u = User { on: true, no_pass: true, may_all: true, ..User::new(b"default", born) };
        (u.own[0].all_keys, u.own[0].all_channels) = (true, true);
        u.own[0].every_command(true);
        u
    }
    /// For work of the server itself, which no rule limits.
    pub fn server() -> Arc<User> {
        static ONE: std::sync::OnceLock<Arc<User>> = std::sync::OnceLock::new();
        ONE.get_or_init(|| Arc::new(User::default(0))).clone()
    }
    fn with_password(mut self, p: &str) -> User {
        (self.no_pass, self.passwords) = if p.is_empty() { (true, vec![]) } else { (false, vec![sha(p.as_bytes())]) };
        self.cache.reset(&self.passwords);
        self
    }
    fn rules(&self) -> impl Iterator<Item = &Rules> {
        self.own.iter().chain(self.roles.iter().flat_map(|r| &r.rules))
    }
    fn settle(mut self) -> Arc<User> {
        let all = self.rules().any(|r| r.all_keys && r.all_channels && r.all_commands && r.all_dbs);
        self.may_all = all;
        Arc::new(self)
    }
    fn set(&mut self, op: &[u8], all: &All, t: &Table) -> Result<(), Wrong> {
        let word = |w: &str| op.eq_ignore_ascii_case(w.as_bytes());
        let hash = |p: &[u8]| match op[0] {
            b'>' => {
                let legacy = sha(p);
                match self.passwords.iter().find(|h| password::matches(h, p, &legacy)) {
                    Some(h) => Ok(h.clone()),
                    None => password::encode(p),
                }
            }
            _ if p.starts_with(b"$") => password::valid(p).then(|| text::lossy(p)).ok_or(Wrong::BadArgon),
            _ if p.len() == 64 && p.iter().all(|c| matches!(c, b'a'..=b'f' | b'0'..=b'9')) => Ok(text::lossy(p)),
            _ => Err(Wrong::BadHash),
        };
        match op {
            [] => {}
            _ if word("on") || word("off") => self.on = word("on"),
            // Payloads are always checked.
            _ if word("skip-sanitize-payload") || word("sanitize-payload") => {}
            _ if word("nopass") || word("resetpass") => {
                self.no_pass = word("nopass");
                self.passwords.clear();
                self.cache.reset(&self.passwords);
            }
            [b'>' | b'#', p @ ..] => {
                let h = hash(p)?;
                if !self.passwords.contains(&h) {
                    self.passwords.push(h);
                    self.cache.reset(&self.passwords);
                }
                self.no_pass = false;
            }
            [b'<', p @ ..] => {
                // Imported records with different salts or encodings can share the same password.
                let (legacy, before) = (sha(p), self.passwords.len());
                self.passwords.retain(|h| !password::matches(h, p, &legacy));
                if before == self.passwords.len() {
                    return Err(Wrong::NoSuchPassword);
                }
                self.cache.reset(&self.passwords);
            }
            [b'!', p @ ..] => {
                let h = hash(p)?;
                let i = self.passwords.iter().position(|x| *x == h).ok_or(Wrong::NoSuchPassword)?;
                self.passwords.remove(i);
                self.cache.reset(&self.passwords);
            }
            _ if word("reset") => *self = User::new(&self.name, self.born),
            _ if word("resetroles") => self.roles.clear(),
            _ if op.len() >= 5 && op[..5].eq_ignore_ascii_case(b"role=") => {
                let mut l: Vec<Arc<Role>> = vec![];
                for n in op[5..].split(|c| *c == b',') {
                    if n.is_empty() {
                        return Err(Wrong::Syntax);
                    }
                    let r = all.roles.get(n).ok_or(Wrong::NoRole)?;
                    if !l.iter().any(|x| x.name == n) {
                        l.push(r.clone());
                    }
                }
                self.roles = l;
            }
            _ => return shared_rule(&mut self.own, op, t),
        }
        Ok(())
    }
    pub fn may_all(&self) -> bool {
        self.may_all
    }
    pub fn is_on(&self) -> bool {
        self.on
    }
    /// New connections belong to this user without a login.
    pub fn logs_in_alone(&self) -> bool {
        self.on && self.no_pass
    }
    pub fn no_pass(&self) -> bool {
        self.no_pass
    }
    /// Its own number. No other user ever gets the same one, not even with the same name.
    pub fn number(&self) -> u64 {
        self.born
    }
    pub fn check(&self, cmd: &Command, a: Args, db: usize) -> Result<(), Denied> {
        if self.may_all {
            return Ok(());
        }
        let (mut places, mut worst) = (None, Denied::Db(0));
        for r in self.rules() {
            match r.check(cmd, a, db, &mut places) {
                Ok(()) => return Ok(()),
                Err(e) => worst = worst.max(e),
            }
        }
        Err(worst)
    }
    /// Whether a set of rules that allows this request may read every key as well.
    pub fn reads_all_keys(&self, cmd: &Command, a: Args, db: usize) -> bool {
        self.reads_all_like(cmd, a, db, b"*")
    }
    /// The same for every key that fits a pattern.
    pub fn reads_all_like(&self, cmd: &Command, a: Args, db: usize, pattern: &[u8]) -> bool {
        let every = |r: &Rules| r.all_keys || r.keys.iter().any(|k| k.rights & READS != 0 && k.covers(pattern));
        self.may_all || self.rules().any(|r| every(r) && r.check(cmd, a, db, &mut None).is_ok())
    }
    /// The rules, in the words that make them.
    fn show(&self) -> Vec<u8> {
        let mut o: Vec<u8> = if self.on { "on " } else { "off " }.into();
        if self.no_pass {
            o.extend_from_slice(b"nopass ");
        }
        for p in &self.passwords {
            o.push(b'#');
            o.extend_from_slice(p.as_bytes());
            o.push(b' ');
        }
        show_all(&self.own, &mut o);
        for (i, r) in self.roles.iter().enumerate() {
            o.extend_from_slice(if i == 0 { b" role=" } else { b"," });
            o.extend_from_slice(&r.name);
        }
        o
    }
    /// Whether some set of rules lets it read this key.
    pub fn may_read(&self, key: &[u8]) -> bool {
        self.rules().any(|r| r.all_keys || r.keys.iter().any(|k| k.rights & READS != 0 && k.fits(key)))
    }
    pub fn may_hear(&self, name: &[u8], pattern: bool) -> bool {
        self.rules().any(|r| r.channel(name, pattern))
    }
    /// Whether `new` may have less channels than this one.
    pub fn loses_channels(&self, new: &User) -> bool {
        let every = |u: &User| u.rules().any(|r| r.all_channels);
        if every(new) {
            return false;
        }
        every(self) || self.rules().flat_map(|r| &r.channels).any(|c| !new.may_hear(&c.text, true))
    }
}
fn show_all(l: &[Rules], o: &mut Vec<u8>) {
    l[0].show(o);
    for r in &l[1..] {
        o.extend_from_slice(b" (");
        r.show(o);
        o.push(b')');
    }
}
fn sha(p: &[u8]) -> String {
    text::hex(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, p).as_ref())
}

/// All users and roles.
#[derive(Clone, Default)]
struct All {
    users: BTreeMap<Vec<u8>, Arc<User>>,
    with_argon: usize,
    roles: BTreeMap<Vec<u8>, Arc<Role>>,
}
type Mistake = (Vec<u8>, Wrong);
impl All {
    fn put(&mut self, user: Arc<User>) {
        self.with_argon += usize::from(user.cache.strong());
        if let Some(old) = self.users.insert(user.name.clone(), user) {
            self.with_argon -= usize::from(old.cache.strong());
        }
    }
    fn remove(&mut self, name: &[u8]) -> Option<Arc<User>> {
        let old = self.users.remove(name)?;
        self.with_argon -= usize::from(old.cache.strong());
        Some(old)
    }
    fn set_user(&mut self, name: &[u8], born: u64, ops: &[Vec<u8>], t: &Table) -> Result<(), Mistake> {
        let mut u = self.users.get(name).map_or_else(|| User::new(name, born), |u| (**u).clone());
        for op in ops {
            u.set(op, self, t).map_err(|e| (op.clone(), e))?;
        }
        self.put(u.settle());
        Ok(())
    }
    fn set_role(&mut self, name: &[u8], ops: &[Vec<u8>], t: &Table) -> Result<(), Mistake> {
        let mut rules = self.roles.get(name).map_or_else(|| vec![Rules::new()], |r| r.rules.clone());
        for op in ops {
            let user_only = ["on", "off", "nopass", "resetpass", "reset", "resetroles"];
            let user_only = user_only.iter().any(|w| op.eq_ignore_ascii_case(w.as_bytes()))
                || op.to_ascii_lowercase().ends_with(b"sanitize-payload")
                || matches!(op.first(), Some(b'>' | b'#' | b'<' | b'!'))
                || op.len() >= 5 && op[..5].eq_ignore_ascii_case(b"role=");
            let done = match op.is_empty() {
                true => Ok(()),
                _ if user_only => Err(Wrong::Syntax),
                _ => shared_rule(&mut rules, op, t),
            };
            done.map_err(|e| (op.clone(), e))?;
        }
        let new = Arc::new(Role { name: name.to_vec(), rules });
        self.roles.insert(name.to_vec(), new.clone());
        for u in self.users.values_mut() {
            if u.roles.iter().any(|r| r.name == name) {
                let mut x = (**u).clone();
                x.roles.iter_mut().filter(|r| r.name == name).for_each(|r| *r = new.clone());
                *u = x.settle();
            }
        }
        Ok(())
    }
    /// Each role and user as a line.
    fn lines(&self) -> Vec<Vec<u8>> {
        let line = |kind: &[u8], name: &[u8], rules: &[u8]| [kind, name, b" ", rules].concat();
        let role = |r: &Arc<Role>| {
            let mut o = vec![];
            show_all(&r.rules, &mut o);
            line(b"role ", &r.name, &o)
        };
        self.roles.values().map(role).chain(self.users.values().map(|u| line(b"user ", &u.name, &u.show()))).collect()
    }
    /// Reads a file of users. Err: everything that is wrong with it.
    fn read(b: &[u8], file: &str, t: &Table, born: &AtomicU64, may_hash: bool) -> Result<All, String> {
        let (mut all, mut e) = (All::default(), String::new());
        let trim = |l: &[u8]| -> Vec<u8> {
            let end = |c: &u8| !b" \t\r\n".contains(c);
            let (Some(i), Some(j)) = (l.iter().position(end), l.iter().rposition(end)) else { return vec![] };
            l[i..=j].to_vec()
        };
        let lines: Vec<Vec<u8>> = b.split(|c| *c == b'\n').map(trim).collect();
        for users in [false, true] {
            for (i, l) in lines.iter().enumerate().filter(|l| !l.1.is_empty()) {
                let n = i + 1;
                // Old versions did not know quotes in this file.
                let w = text::words(l).unwrap_or_else(|| l.split(|c| *c == b' ').map(|w| w.to_vec()).collect());
                let w: Vec<&[u8]> = w.iter().map(|w| &w[..]).collect();
                let role = w[0] == b"role";
                if users && !role && w[0] != b"user" {
                    e += &format!("{file}:{n} should start with user or role keyword. ");
                }
                if role == users || !role && w[0] != b"user" {
                    continue;
                }
                let Some(name) = w.get(1) else {
                    e += &if role {
                        format!("{file}:{n}: role line requires a role name. ")
                    } else {
                        format!("{file}:{n} should start with user keyword followed by the username. ")
                    };
                    continue;
                };
                let shown = text::lossy(name);
                if role && let Err(x) = role_name(name) {
                    e += &format!("{file}:{n}: invalid role name '{shown}': {x}. ");
                    continue;
                }
                if !role && has_spaces(name) {
                    e += &format!("'{file}:{n}: username '{shown}' contains invalid characters. ");
                    continue;
                }
                if if role { all.roles.contains_key(*name) } else { all.users.contains_key(*name) } {
                    let kind = if role { "role" } else { "user" };
                    e += &format!("WARNING: Duplicate {kind} '{shown}' found on line {n}. ");
                    continue;
                }
                let Ok(ops) = joined(&w[2..]) else {
                    e += &format!("{file}:{n}: Unmatched parenthesis in selector definition.");
                    continue;
                };
                let ops: Vec<Vec<u8>> = ops.iter().map(|o| trim(o)).collect();
                let done = if role {
                    all.set_role(name, &ops, t)
                } else {
                    if !may_hash && password::slow_edit(None, ops.iter().map(Vec::as_slice)) {
                        return Err(password::OUTSIDE.into());
                    }
                    all.set_user(name, born.fetch_add(1, Relaxed), &ops, t)
                };
                if let Err((op, x)) = done {
                    e += &match x {
                        _ if role => {
                            let op = text::lossy(&op);
                            format!("{file}:{n}: Error in ACL SETROLE modifier '{op}': {}. ", x.text())
                        }
                        Wrong::Unknown | Wrong::NoRole => {
                            format!("{file}:{n}: Error in applying operation '{}': {}. ", text::lossy(&op), x.text())
                        }
                        _ => format!("{file}:{n}: {}. ", x.text()),
                    };
                }
            }
        }
        if !e.is_empty() {
            return Err(e + "WARNING: ACL errors detected, no change to the previously active ACL rules was performed");
        }
        Ok(all)
    }
}
/// Names of roles have to survive in a file, and in a list with commas.
fn role_name(b: &[u8]) -> Result<(), &'static str> {
    match () {
        _ if b.is_empty() => Err("Role names can't be empty"),
        _ if b.iter().any(|c| !(b'!'..=b'~').contains(c)) => {
            Err("Role names can only contain printable ASCII characters")
        }
        _ if b.contains(&b',') => Err("Role names can't contain commas"),
        _ if b.iter().any(|c| b"\"'\\".contains(c)) => Err("Role names can't contain quotes or backslashes"),
        _ => Ok(()),
    }
}

/// A refused request in ACL LOG. The same one again within a minute only counts up.
struct Entry {
    count: u64,
    reason: &'static str,
    context: &'static str,
    object: Vec<u8>,
    user: Vec<u8>,
    first: u64,
    last: u64,
    id: u64,
    client: String,
}
#[derive(Default)]
struct Log {
    list: VecDeque<Entry>,
    next: u64,
}

pub struct Acl {
    all: Mutex<All>,
    /// Goes up with every change.
    pub version: AtomicU64,
    born: AtomicU64,
    /// The setting `requirepass`.
    password: Mutex<String>,
    log: Mutex<Log>,
}
impl Default for Acl {
    fn default() -> Self {
        let mut all = All::default();
        all.put(Arc::new(User::default(1)));
        let (version, born) = (AtomicU64::new(1), AtomicU64::new(2));
        Acl { all: Mutex::new(all), version, born, password: Mutex::default(), log: Mutex::default() }
    }
}
impl Acl {
    fn all(&self) -> MutexGuard<'_, All> {
        self.all.lock().unwrap()
    }
    pub fn changed(&self) {
        self.version.fetch_add(1, SeqCst);
    }
    pub fn user(&self, name: &[u8]) -> Option<Arc<User>> {
        self.all().users.get(name).cloned()
    }
    pub fn default_user(&self) -> Arc<User> {
        self.user(b"default").expect("the default user is always there")
    }
    pub fn knows(&self, name: &[u8]) -> bool {
        self.all().users.contains_key(name)
    }
    pub fn everyone(&self) -> HashMap<u64, Arc<User>> {
        self.all().users.values().map(|u| (u.born, u.clone())).collect()
    }
    pub fn numbers(&self) -> Vec<u64> {
        self.all().users.values().map(|u| u.born).collect()
    }
    /// The setting `requirepass` is the password of the default user.
    pub fn set_password(&self, p: &str) {
        *self.password.lock().unwrap() = p.into();
        let u = (*self.default_user()).clone().with_password(p);
        self.all().put(u.settle());
        self.changed();
    }
    pub fn set_user(&self, name: &[u8], ops: &[&[u8]], t: &Table) -> Result<(), String> {
        self.edit(&mut self.all(), name, ops, t)?;
        self.changed();
        Ok(())
    }
    fn edit(&self, all: &mut All, name: &[u8], ops: &[&[u8]], t: &Table) -> Result<(), String> {
        if has_spaces(name) {
            return Err("Usernames can't contain spaces or null characters".into());
        }
        let ops = joined(ops)
            .map_err(|i| format!("Unmatched parenthesis in acl selector starting at '{}'.", text::lossy(ops[i])))?;
        let born = self.born.fetch_add(1, Relaxed);
        all.set_user(name, born, &ops, t).map_err(|(op, e)| {
            let shown = if matches!(op.first(), Some(b'>' | b'<')) { "<password>".into() } else { text::lossy(&op) };
            format!("Error in ACL SETUSER modifier '{shown}': {}", e.text())
        })
    }
    pub fn set_role(&self, name: &[u8], ops: &[&[u8]], t: &Table) -> Result<(), String> {
        role_name(name)?;
        let ops = joined(ops).map_err(|i| {
            format!("Unmatched parenthesis in selector definition starting at '{}'.", text::lossy(ops[i]))
        })?;
        self.all()
            .set_role(name, &ops, t)
            .map_err(|(op, e)| format!("Error in ACL SETROLE modifier '{}': {}", text::lossy(&op), e.text()))?;
        self.changed();
        Ok(())
    }
    pub fn delete_users(&self, names: &[&[u8]]) -> usize {
        let mut all = self.all();
        let n = names.iter().filter(|n| all.remove(n).is_some()).count();
        self.changed();
        n
    }
    /// Err: a user has this role.
    pub fn delete_roles(&self, names: &[&[u8]]) -> Result<usize, String> {
        let mut all = self.all();
        for n in names {
            if all.users.values().any(|u| u.roles.iter().any(|r| r.name == *n)) {
                let n = text::lossy(n);
                return Err(format!("Role '{n}' is assigned to one or more users. Remove it from them first."));
            }
        }
        Ok(names.iter().filter(|n| all.roles.remove(**n).is_some()).count())
    }
    pub fn names(&self, roles: bool) -> Vec<Vec<u8>> {
        let all = self.all();
        if roles { all.roles.keys().cloned().collect() } else { all.users.keys().cloned().collect() }
    }
    /// The roles and users as lines of a file.
    pub fn lines(&self) -> Vec<Vec<u8>> {
        self.all().lines()
    }
    /// Nobody changed a user or a role, apart from the password of the setting `requirepass`.
    pub fn untouched(&self, password: &str) -> bool {
        let all = self.all();
        let fresh = User::default(1).with_password(password);
        all.roles.is_empty() && all.users.len() == 1 && all.users.values().all(|u| u.show() == fresh.show())
    }
    /// One number for all rules, to compare servers with.
    pub fn digest(&self) -> String {
        let mut d = [0u8; 32];
        for l in self.lines() {
            let x = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &l);
            d.iter_mut().zip(x.as_ref()).for_each(|(a, b)| *a ^= b);
        }
        text::hex(&d)
    }
    /// ACL GETUSER. False: there is no such user.
    pub fn show_user(&self, name: &[u8], o: &mut Out) -> bool {
        let Some(u) = self.user(name) else { return false };
        o.map(8);
        o.text("flags");
        o.set(1 + u.no_pass as usize);
        o.text(if u.on { "on" } else { "off" });
        if u.no_pass {
            o.text("nopass");
        }
        o.text("passwords");
        o.texts(&u.passwords);
        u.own[0].fields(o);
        o.text("selectors");
        show_more(&u.own, o);
        o.text("roles");
        o.texts(&u.roles.iter().map(|r| &r.name[..]).collect::<Vec<_>>());
        true
    }
    pub fn show_role(&self, name: &[u8], o: &mut Out) -> bool {
        let all = self.all();
        let Some(r) = all.roles.get(name) else { return false };
        o.map(6);
        r.rules[0].fields(o);
        o.text("selectors");
        show_more(&r.rules, o);
        o.text("users");
        let has = |u: &&Arc<User>| u.roles.iter().any(|r| r.name == name);
        o.texts(&all.users.values().filter(has).map(|u| &u.name[..]).collect::<Vec<_>>());
        true
    }
    /// Reads the file of the setting `aclfile` and takes its users in place of all others. A default user that it
    /// does not name keeps the password of the setting `requirepass`.
    fn read(&self, file: &str, t: &Table, may_hash: bool) -> Result<All, String> {
        let b =
            std::fs::read(file).map_err(|e| format!("Error loading ACLs, opening file '{file}': {}", text::os(&e)))?;
        All::read(&b, file, t, &self.born, may_hash)
    }
    fn install(&self, mut new: All) {
        let password = self.password.lock().unwrap().clone();
        let mut all = self.all();
        if !new.users.contains_key(&b"default"[..]) {
            new.put(User::default(1).with_password(&password).settle());
        }
        // Clients of a user that is still there stay.
        for (n, u) in &mut new.users {
            if let Some(old) = all.users.get(n) {
                *u = Arc::new(User { born: old.born, ..(**u).clone() });
            }
        }
        *all = new;
        drop(all);
        self.changed();
    }
    pub fn save(&self, file: &str) -> Result<(), String> {
        let b = self.lines().iter().map(|l| for_file(l) + "\n").collect::<String>().into_bytes();
        let tmp = format!("{file}.tmp-{}-{}", std::process::id(), crate::clock::now_ms());
        crate::save::replace(&file.into(), &tmp.into(), |f| f.add(&b).map_err(|e| text::os(&e)))
    }
    /// Takes the users and roles from the settings. Before the first client connects.
    pub fn start(&self, lines: &[Vec<String>], file: &str, t: &Table) -> Result<(), String> {
        let mut seen = BTreeSet::new();
        for kind in ["role", "user"] {
            for l in lines.iter().filter(|l| l[0].eq_ignore_ascii_case(kind)) {
                let bad = |what: &str, e: &str| Err(format!("Error in {kind} declaration '{what}': {e}"));
                let Some(name) = l.get(1) else { return bad(&l[0], Wrong::Syntax.text()) };
                if !seen.insert((kind, name)) {
                    let e = format!("Duplicate {kind} found. A {kind} can only be defined once in config files");
                    return bad(name, &e);
                }
                let user = kind == "user";
                if user && has_spaces(name.as_bytes()) {
                    // All rules within one pair of quotes, for example.
                    return bad(name, "Usernames can't contain spaces or null characters");
                }
                let mut ops: Vec<&[u8]> = l[2..].iter().map(|w| w.as_bytes()).collect();
                if user && name == "default" {
                    ops.insert(0, b"reset");
                }
                let ops = match joined(&ops) {
                    Ok(o) => o,
                    Err(i) => return bad(&text::lossy(ops[i]), "Unmatched parenthesis in selector definition"),
                };
                let name = name.as_bytes();
                let done = if user {
                    self.all().set_user(name, self.born.fetch_add(1, Relaxed), &ops, t)
                } else {
                    role_name(name).or_else(|e| bad(&l[1], e))?;
                    self.all().set_role(name, &ops, t)
                };
                done.or_else(|(op, e)| bad(&text::lossy(&op), e.text()))?;
                if user && !self.user(name).is_some_and(|u| u.on) {
                    let name = &l[1];
                    crate::log::note(&format!(
                        "The user '{name}' is disabled (there is no 'on' modifier in the user description). Make sure \
                         this is not a configuration error."
                    ));
                }
            }
        }
        if file.is_empty() {
            return Ok(());
        }
        if !seen.is_empty() {
            return Err("Users are defined in the settings and in an ACL file at the same time, which leads to \
                        mistakes and holes in security. Use the ACL file or the user lines, not both."
                .into());
        }
        self.read(file, t, true)
            .map(|all| self.install(all))
            .map_err(|e| format!("Aborting startup because of ACL errors: {e}"))
    }

    // ---- the log of refused requests

    fn note(&self, now: u64, me: &Client, reason: usize, context: &'static str, object: &[u8], user: &[u8]) {
        let sv = srv();
        sv.denied[reason].fetch_add(1, Relaxed);
        let real = if me.flags & state::SCRIPT != 0 { sv.client(me.id) } else { None };
        if real.is_none() {
            me.show();
        }
        let who = real.as_ref().unwrap_or(&me.info);
        let client = crate::cmd::client::line(who, now);
        let reason = REASONS[reason];
        crate::audit::denied((user, &who.addr[..], who.id), reason, object);
        let mut log = self.log.lock().unwrap();
        let same = |e: &Entry| {
            e.reason == reason
                && e.context == context
                && now.abs_diff(e.last) <= 60_000
                && e.object == object
                && e.user == user
        };
        if let Some(i) = log.list.iter().take(10).position(same) {
            let mut e = log.list.remove(i).unwrap();
            (e.client, e.last) = (client, now);
            e.count += 1;
            log.list.push_front(e);
            return;
        }
        let id = log.next;
        log.next += 1;
        let (object, user) = (object.to_vec(), user.to_vec());
        log.list.push_front(Entry { count: 1, reason, context, object, user, first: now, last: now, id, client });
        log.list.truncate(config::ACL_LOG_LEN.size());
    }
    pub fn clear_log(&self) {
        self.log.lock().unwrap().list.clear();
    }
    pub fn show_log(&self, count: usize, now: u64, o: &mut Out) {
        let log = self.log.lock().unwrap();
        o.array(count.min(log.list.len()));
        for e in log.list.iter().take(count) {
            o.map(10);
            o.text("count");
            o.int(e.count as i64);
            o.text("reason");
            o.text(e.reason);
            o.text("context");
            o.text(e.context);
            o.text("object");
            o.bulk(&e.object);
            o.text("username");
            o.bulk(&e.user);
            o.text("age-seconds");
            o.double(now.saturating_sub(e.last) as f64 / 1000.0);
            o.text("client-info");
            o.text(&e.client);
            for (k, n) in [("entry-id", e.id), ("timestamp-created", e.first), ("timestamp-last-updated", e.last)] {
                o.text(k);
                o.int(n as i64);
            }
        }
    }
}
/// A line of rules as a file can hold it: words with quotes or unusual bytes stand in quotes.
pub fn for_file(l: &[u8]) -> String {
    let word = |w: &[u8]| match w.iter().any(|c| !(b'!'..=b'~').contains(c) || b"\"'\\".contains(c)) {
        true => text::quoted(w),
        false => text::lossy(w),
    };
    l.split(|c| *c == b' ').map(word).collect::<Vec<_>>().join(" ")
}
fn show_more(l: &[Rules], o: &mut Out) {
    o.array(l.len() - 1);
    for r in &l[1..] {
        o.map(4);
        r.fields(o);
    }
}
/// In the order of the counters in INFO.
const REASONS: [&str; 6] = ["auth", "command", "key", "channel", "database", "tls-cert"];

pub fn check(me: &Client, cmd: &Command, a: Args) -> Result<(), Denied> {
    // In a transaction an earlier SELECT may have changed the database. The conditions of EXEC come before that.
    let db = me.multi.as_ref().filter(|_| !cmd.has(flag::EXEC)).and_then(|m| m.db).unwrap_or(me.db);
    me.user.check(cmd, a, db)
}
/// The reason in words. `full`: with the name of the key or channel.
pub fn why(u: &User, cmd: &Command, a: Args, e: Denied, full: bool) -> String {
    let user = text::lossy(&u.name);
    let what = |i: usize| text::lossy(a[i]);
    match e {
        Denied::Command => format!("User {user} has no permissions to run the '{}' command", cmd.real()),
        Denied::Key(i) if full => format!("User {user} has no permissions to access the '{}' key", what(i)),
        Denied::Channel(i) if full => format!("User {user} has no permissions to access the '{}' channel", what(i)),
        Denied::Db(i) if full => format!("User {user} has no permissions to access database {}", what(i)),
        Denied::Key(_) => "No permissions to access a key".into(),
        Denied::Channel(_) => "No permissions to access a channel".into(),
        Denied::Db(_) => "No permissions to access database".into(),
    }
}
/// Writes a refused request down and gives the error for the client.
pub fn denied(now: u64, me: &Client, cmd: &Command, a: Args, e: Denied, context: &'static str) -> String {
    let name = cmd.real().as_bytes();
    let (reason, object) = match e {
        Denied::Command => (1, name),
        Denied::Key(i) => (2, a[i]),
        Denied::Channel(i) => (3, a[i]),
        Denied::Db(i) => (4, if i > 0 { a[i] } else { name }),
    };
    srv().acl.note(now, me, reason, context, object, &me.user.name);
    format!("NOPERM {}", why(&me.user, cmd, a, e, false))
}
/// A login failed. `word`: the command that asked for it.
pub fn refused(now: u64, me: &Client, word: &[u8], user: &[u8]) {
    let context = if me.multi.is_some() { "multi" } else { "toplevel" };
    srv().acl.note(now, me, 0, context, word, user);
}
/// A client showed a certificate, and there is no user of that name who may log in.
pub fn no_user(now: u64, me: &Client, name: &[u8]) {
    srv().acl.note(now, me, 5, "toplevel", b"", name);
}
#[inline(always)]
pub fn outdated(me: &Client) -> bool {
    me.rules != srv().acl.version.load(Relaxed)
}
/// Takes over rules that changed. False: the user is gone, and its clients have to go too.
#[cold]
pub fn renew(me: &mut Client) -> bool {
    let acl = &srv().acl;
    me.rules = acl.version.load(SeqCst);
    if me.user.born == 0 {
        return true;
    }
    let Some(u) = acl.user(&me.user.name).filter(|u| u.born == me.user.born) else { return false };
    me.user = u;
    if !me.authed {
        me.authed = acl.default_user().logs_in_alone();
        me.known |= me.authed;
    }
    me.regate();
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> Table {
        // As in the table of settings: a new user has no channels.
        config::PUBSUB_DEFAULT.put(1);
        Table::new(&crate::cmd::handlers(), &[]).unwrap()
    }
    fn user(t: &Table, rules: &str) -> Arc<User> {
        let mut all = All::default();
        let ops: Vec<Vec<u8>> = joined(&rules.split(' ').map(|w| w.as_bytes()).collect::<Vec<_>>()).unwrap();
        all.set_user(b"u", 1, &ops, t).unwrap();
        all.users[&b"u"[..]].clone()
    }
    fn may(t: &Table, u: &User, line: &str) -> Result<(), Denied> {
        let a: Vec<&[u8]> = line.split(' ').map(|w| w.as_bytes()).collect();
        let cmd = t.find(a[0]).unwrap();
        let cmd = if cmd.subs.is_empty() { cmd } else { t.sub(cmd, a[1]).unwrap() };
        u.check(cmd, &a, 0)
    }
    #[test]
    fn rules_decide_what_a_user_may_do() {
        let t = &table();
        let u = user(t, "on nopass +@read +set -mget ~app:* %R~shared &news:*");
        assert_eq!(may(t, &u, "get app:1"), Ok(()));
        assert_eq!(may(t, &u, "get other"), Err(Denied::Key(1)));
        assert_eq!(may(t, &u, "get shared"), Ok(()));
        assert_eq!(may(t, &u, "set shared 1"), Err(Denied::Key(1)));
        assert_eq!(may(t, &u, "mget app:1"), Err(Denied::Command));
        assert_eq!(may(t, &u, "del app:1"), Err(Denied::Command));
        // A set in parentheses stands for itself.
        let u = user(t, "on +get ~a (+set ~b)");
        assert_eq!(may(t, &u, "get a"), Ok(()));
        assert_eq!(may(t, &u, "set b 1"), Ok(()));
        assert_eq!(may(t, &u, "get b"), Err(Denied::Key(1)));
        assert_eq!(may(t, &u, "set a 1"), Err(Denied::Key(1)));
        let u = user(t, "on allkeys +select|0 -config +config|get");
        assert_eq!(may(t, &u, "select 0"), Ok(()));
        assert_eq!(may(t, &u, "select 1"), Err(Denied::Command));
        assert_eq!(may(t, &u, "config get x"), Ok(()));
        assert_eq!(may(t, &u, "config set x y"), Err(Denied::Command));
        let u = user(t, "on +@all allkeys resetchannels &news:* &a");
        assert_eq!(may(t, &u, "publish news:1 x"), Ok(()));
        assert_eq!(may(t, &u, "publish b x"), Err(Denied::Channel(1)));
        assert_eq!(may(t, &u, "psubscribe news:*"), Ok(()));
        assert_eq!(may(t, &u, "psubscribe news:1"), Err(Denied::Channel(1)));
    }
    #[test]
    fn rules_are_shown_in_short_form() {
        let t = &table();
        let show = |r: &str| text::lossy(&user(t, r).show());
        assert_eq!(show("on +get +set -get"), "on resetchannels -@all +set -get");
        assert_eq!(show("+@all -config|get -config"), "off resetchannels +@all -config");
        assert_eq!(show("nopass ~a %R~b %W~b &c +@read"), "off nopass ~a ~b resetchannels &c -@all +@read");
        assert_eq!(
            show("(+get ~a) (%R~c)"),
            "off resetchannels -@all (~a resetchannels -@all +get) (%R~c resetchannels -@all)"
        );
        assert_eq!(show(">x reset"), "off resetchannels -@all");
    }
}

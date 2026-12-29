//! io_uring: one call into the system hands over all replies that are ready, and brings back what arrived meanwhile,
//! with the bytes already in buffers of ours. A worker uses epoll where the system has no io_uring or forbids it.
use crate::{log, server::srv, text};
use io_uring::types::{BufRingEntry, Fd, SubmitArgs, Timespec};
use io_uring::{IoUring, cqueue, opcode, squeue};
use std::collections::VecDeque;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicUsize, Ordering::*};

/// So many requests are kept for one call at most.
const QUEUE: u32 = 128;
/// Room for what the system reports back.
const REPORTS: u32 = 1024;
/// Room for buffers that wait for bytes of clients.
const PLACES: usize = 256;
const GROUP: u16 = 1;
/// Size and number of these buffers after a quiet time, the largest size, and the bytes of all of them: for one thread,
/// and for all threads together.
const SMALL: usize = 4 << 10;
const FEW: usize = 4;
const LARGE: usize = 128 << 10;
const OWN: usize = 1 << 20;
const ALL: usize = 16 << 20;
/// Bytes that one request sends.
const PIECE: usize = 1 << 20;

/// Workers that use it.
pub static WORKERS: AtomicUsize = AtomicUsize::new(0);

const BELL: u64 = 0;
const HEARD: u64 = 1;
const SENT: u64 = 2;
const LATE: u64 = 3;
const NOTHING: u64 = 4;
const LOOK: u64 = 5;
/// Ages of clients have so many bits.
pub const AGES: u32 = (1 << 28) - 1;
/// Notes of the worker for itself. They are always in front.
fn ours(kind: u64) -> bool {
    kind == LATE || kind == LOOK
}
fn tag(kind: u64, age: u32, n: u32) -> u64 {
    kind << 60 | (age as u64) << 32 | n as u64
}

pub enum Event {
    /// Somebody called, or nothing that matters.
    Bell,
    /// Bytes from a client, or `n` tells why there are none. `more`: its next bytes come without being asked for.
    Heard { slot: u32, age: u32, n: i32, b: Vec<u8>, more: bool },
    /// The system took `n` bytes of a flight, or says what went wrong.
    Sent { flight: u32, n: i32 },
    /// Something came for this client while it was not in its place.
    Late { slot: u32, age: u32 },
    /// This client goes on, or ends.
    Look { slot: u32, age: u32, writes: bool },
}
pub enum Wait {
    /// Only hands over what is queued.
    No,
    /// Also takes what is there.
    Look,
    /// Waits for something, at most so many microseconds.
    For(u64),
}
/// Output on its way to a client. The system reads the bytes at any time until it reports them as sent.
pub struct Flight {
    pub b: Vec<u8>,
    pub at: usize,
    pub slot: u32,
    pub age: u32,
    fd: i32,
}
pub struct Ring {
    // Goes first when the ring ends, so that nothing reads or writes the memory below any more.
    io: IoUring,
    bell: i32,
    /// Reported and not looked at yet: tag, result, flags. And how many reports of the system there were, and how many of
    /// them were looked at.
    todo: VecDeque<(u64, i32, u32)>,
    pub came: u64,
    gone: u64,
    flights: Vec<Flight>,
    free: Vec<u32>,
    /// Who got bytes until no buffer was left. Others are served first.
    greedy: Vec<(i32, u32, u32)>,
    /// Requests that no call has handed over yet, and since when the first reply is among them (0: none).
    pub queued: usize,
    pub since: u64,
    /// The number of the last call, and of the last one whose reports were all looked at.
    pub calls: u64,
    pub seen: u64,
    pool: Pool,
}
/// Buffers for bytes of clients. The system takes one when something arrives.
struct Pool {
    places: *mut BufRingEntry,
    tail: u16,
    /// By number. Empty when the system does not have it.
    all: Vec<Vec<u8>>,
    free: Vec<u16>,
    size: usize,
    count: usize,
    /// Bytes for all of them.
    most: usize,
    /// The round in which their number went up last, and when they last were too few or too small.
    grown: u64,
    tight: u64,
}

/// A ring for this thread, if the settings and the system allow one.
pub fn open(bell: i32) -> Option<Ring> {
    let want = srv().config.text("event-loop");
    if want == "epoll" {
        return None;
    }
    static ONE: std::sync::Once = std::sync::Once::new();
    match Ring::new(bell) {
        Ok(r) => {
            WORKERS.fetch_add(1, Relaxed);
            ONE.call_once(|| log::note("Connections are served with io_uring."));
            Some(r)
        }
        Err(e) => {
            let s = format!("io_uring is not available here ({}). Connections are served with epoll.", text::os(&e));
            ONE.call_once(|| if want == "io_uring" { log::warn(&s) } else { log::note(&s) });
            None
        }
    }
}

impl Ring {
    fn new(bell: i32) -> std::io::Result<Ring> {
        let io = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            .setup_taskrun_flag()
            .setup_submit_all()
            .setup_cqsize(REPORTS)
            .build(QUEUE)?;
        // SAFETY: new memory that nobody else knows.
        let places = unsafe {
            let (rw, own) = (libc::PROT_READ | libc::PROT_WRITE, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS);
            libc::mmap(std::ptr::null_mut(), PLACES * size_of::<BufRingEntry>(), rw, own, -1, 0)
        };
        if places == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        let mut r = Ring {
            io,
            bell,
            todo: VecDeque::new(),
            came: 0,
            gone: 0,
            flights: vec![],
            free: vec![],
            greedy: vec![],
            queued: 0,
            since: 0,
            calls: 0,
            seen: 0,
            pool: Pool {
                places: places as *mut BufRingEntry,
                tail: 0,
                all: vec![],
                free: vec![],
                size: SMALL,
                count: 0,
                most: SMALL * FEW,
                grown: 0,
                tight: 0,
            },
        };
        r.register()?;
        r.pool.most = most();
        r.ask_bell();
        Ok(r)
    }
    fn register(&mut self) -> std::io::Result<()> {
        // SAFETY: the memory stays for as long as the ring. The system has none of the buffers now.
        unsafe { BufRingEntry::publish_tail(self.pool.places, 0) };
        // The fields for later versions have to be empty. Ubuntu's 6.8.0-139 has this test the wrong way round: it
        // refuses empty ones, and takes the others. A system without that fault says no to both.
        self.show_places(0).or_else(|e| match e.raw_os_error() {
            Some(libc::EINVAL) => self.show_places(1),
            _ => Err(e),
        })?;
        self.pool.tail = 0;
        self.pool.free = (0..PLACES as u16).rev().collect();
        self.pool.all = Vec::new();
        self.pool.all.resize_with(PLACES, Vec::new);
        Ok(())
    }
    /// Tells the system where the places for buffers are.
    fn show_places(&self, later: u64) -> std::io::Result<()> {
        #[repr(C)]
        struct Places {
            at: u64,
            count: u32,
            group: u16,
            flags: u16,
            later: [u64; 3],
        }
        const REGISTER_PLACES: libc::c_uint = 22;
        let p =
            Places { at: self.pool.places as u64, count: PLACES as u32, group: GROUP, flags: 0, later: [0, 0, later] };
        let fd = self.io.as_raw_fd();
        // SAFETY: the system only reads `p`, and the places stay for as long as the ring.
        match unsafe { libc::syscall(libc::SYS_io_uring_register, fd, REGISTER_PLACES, &p, 1) } {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        }
    }

    // ---- calls

    fn push(&mut self, e: squeue::Entry) {
        // SAFETY: what the request reads or writes stays in place until it is reported.
        while unsafe { self.io.submission().push(&e) }.is_err() {
            self.enter(Wait::No);
        }
        self.queued += 1;
    }
    /// Calls the system. What it reports waits in `next`.
    pub fn enter(&mut self, wait: Wait) {
        const GETEVENTS: u32 = 1;
        if !matches!(wait, Wait::No) {
            for (fd, slot, age) in std::mem::take(&mut self.greedy) {
                self.listen(fd, slot, age);
            }
        }
        // SAFETY: the places up to the tail are filled.
        unsafe { BufRingEntry::publish_tail(self.pool.places, self.pool.tail) };
        let n = self.io.submission().len();
        let s = self.io.submitter();
        let r = match wait {
            Wait::No => s.submit(),
            // SAFETY: a plain call without an argument.
            Wait::Look => unsafe { s.enter::<libc::sigset_t>(n as u32, 0, GETEVENTS, None) },
            Wait::For(us) => {
                let t = Timespec::new().sec(us / 1_000_000).nsec((us % 1_000_000) as u32 * 1000);
                s.submit_with_args(1, &SubmitArgs::new().timespec(&t))
            }
        };
        if let Err(e) = r {
            let fine = [libc::ETIME, libc::EINTR, libc::EBUSY, libc::EAGAIN];
            assert!(e.raw_os_error().is_some_and(|n| fine.contains(&n)), "io_uring: {e}");
        }
        (self.calls, self.since) = (self.calls + 1, 0);
        let before = self.todo.len();
        self.todo.extend(self.io.completion().map(|c| (c.user_data(), c.result(), c.flags())));
        self.came += (self.todo.len() - before) as u64;
        self.queued = self.io.submission().len();
    }
    /// Whether the system waits for a call: some client may not be listened to before that, or its reply waits here.
    pub fn owes(&self) -> bool {
        self.queued > 0 || !self.greedy.is_empty()
    }
    /// Whether something happened since the last call, without a call.
    pub fn news(&mut self) -> bool {
        !self.todo.is_empty() || self.io.submission().taskrun() || !self.io.completion().is_empty()
    }
    /// Reports that wait.
    pub fn len(&self) -> usize {
        self.todo.len()
    }
    pub fn next(&mut self) -> Option<Event> {
        let (tag, n, flags) = self.todo.pop_front()?;
        let (kind, age, slot) = (tag >> 60, (tag >> 32) as u32 & AGES, tag as u32);
        self.gone += !ours(kind) as u64;
        let more = cqueue::more(flags);
        Some(match kind {
            HEARD => {
                let b = cqueue::buffer_select(flags).map_or(vec![], |i| self.pool.take(i, n));
                Event::Heard { slot, age, n, b, more }
            }
            SENT => Event::Sent { flight: slot, n },
            LATE => Event::Late { slot, age },
            LOOK => Event::Look { slot, age, writes: n != 0 },
            BELL => {
                if !more {
                    self.ask_bell();
                }
                Event::Bell
            }
            _ => Event::Bell,
        })
    }
    /// Bytes of clients in the next reports, and their places.
    pub fn coming(&self) -> impl Iterator<Item = (u32, &[u8])> {
        self.todo.iter().filter(|(tag, n, _)| tag >> 60 == HEARD && *n > 0).filter_map(|(tag, n, flags)| {
            let b = &self.pool.all[cqueue::buffer_select(*flags)? as usize];
            // SAFETY: the system filled this many bytes, and nobody took the buffer yet.
            Some((*tag as u32, unsafe { std::slice::from_raw_parts(b.as_ptr(), (*n as usize).min(b.capacity())) }))
        })
    }
    /// Whether the next report leads to work that needs a turn. It stays here until the turn has begun: when that takes
    /// long, the second worker of the thread deals with it. None when all of the first `came` were looked at.
    pub fn works(&self, came: u64) -> Option<bool> {
        let kind = self.todo.front()?.0 >> 60;
        (ours(kind) || self.gone < came).then_some(ours(kind) || kind == HEARD)
    }
    /// Has a client looked at once more, before anything else.
    pub fn again(&mut self, slot: u32, age: u32) {
        self.todo.push_front((tag(LATE, age, slot), 0, 0));
    }
    pub fn look(&mut self, slot: u32, age: u32, writes: bool) {
        self.todo.push_front((tag(LOOK, age, slot), writes as i32, 0));
    }

    // ---- requests

    fn ask_bell(&mut self) {
        let e = opcode::PollAdd::new(Fd(self.bell), libc::POLLIN as u32).multi(true).build();
        self.push(e.user_data(tag(BELL, 0, 0)));
    }
    /// From now on what this client sends is reported.
    pub fn listen(&mut self, fd: i32, slot: u32, age: u32) {
        if self.pool.count == 0 {
            self.pool.set(SMALL, FEW);
            self.pool.fill();
        }
        self.push(opcode::RecvMulti::new(Fd(fd), GROUP).build().user_data(tag(HEARD, age, slot)));
    }
    /// The same, when there was no buffer left for it. `fed`: it had some before.
    pub fn listen_again(&mut self, fd: i32, slot: u32, age: u32, fed: bool) {
        let p = &mut self.pool;
        if p.grown != self.seen + 1 {
            // Once in a round.
            (p.grown, p.tight) = (self.seen + 1, 0);
            p.set(p.size, p.count * 2);
            p.fill();
        }
        if fed { self.greedy.push((fd, slot, age)) } else { self.listen(fd, slot, age) }
    }
    /// Ends that. The last report about it follows.
    pub fn deaf(&mut self, slot: u32, age: u32) {
        if let Some(i) = self.greedy.iter().position(|g| (g.1, g.2) == (slot, age)) {
            // There is no last report without a first one.
            let (fd, ..) = self.greedy.swap_remove(i);
            self.listen(fd, slot, age);
        }
        self.push(opcode::AsyncCancel::new(tag(HEARD, age, slot)).build().user_data(tag(NOTHING, 0, 0)));
    }
    /// Hands over the bytes of `b` from `at` on. Their client may be gone when they are reported.
    pub fn send(&mut self, fd: i32, slot: u32, age: u32, b: Vec<u8>, at: usize) {
        let f = Flight { b, at, slot, age, fd };
        let i = match self.free.pop() {
            Some(i) => {
                self.flights[i as usize] = f;
                i
            }
            None => {
                self.flights.push(f);
                self.flights.len() as u32 - 1
            }
        };
        self.go_on(i);
    }
    /// The next bytes of a flight.
    pub fn go_on(&mut self, i: u32) {
        let f = &self.flights[i as usize];
        let b = &f.b[f.at..];
        let e = opcode::Send::new(Fd(f.fd), b.as_ptr(), b.len().min(PIECE) as u32);
        self.push(e.flags(libc::MSG_NOSIGNAL | libc::MSG_WAITALL).build().user_data(tag(SENT, 0, i)));
    }
    pub fn flight(&mut self, i: u32) -> &mut Flight {
        &mut self.flights[i as usize]
    }
    /// A flight is over. Returns its memory.
    pub fn land(&mut self, i: u32) -> Vec<u8> {
        self.free.push(i);
        std::mem::take(&mut self.flights[i as usize].b)
    }

    // ---- buffers

    /// The bytes of a client were looked at.
    pub fn give(&mut self, b: Vec<u8>) {
        if b.capacity() == 0 {
            return;
        }
        let p = &mut self.pool;
        if b.len() == b.capacity() && b.len() >= p.size && p.size < LARGE {
            // It could have been more.
            p.set(p.size * 4, p.count);
            p.tight = 0;
        }
        if p.out() < p.count {
            p.put(if b.capacity() == p.size { b } else { Vec::with_capacity(p.size) });
        }
    }
    /// Once a second. After a quiet time there are few and small ones again, and none without clients.
    pub fn adjust(&mut self, now: u64, clients: usize) {
        let p = &mut self.pool;
        p.most = most();
        if (p.size, p.count) == (SMALL, FEW) && clients > 0 || p.count == 0 {
            p.tight = 0;
            return;
        }
        if p.tight == 0 {
            p.tight = now;
        }
        if now < p.tight + 10_000 && clients > 0 && p.size * p.count <= p.most || !self.todo.is_empty() {
            return;
        }
        // The system gives none back while it has them, so all of them are replaced.
        if self.io.submitter().unregister_buf_ring(GROUP).is_ok() {
            self.register().expect("no buffers for clients");
            self.pool.set(SMALL, if clients == 0 { 0 } else { FEW });
            self.pool.fill();
        }
    }
}
/// Bytes for the buffers of one thread. All threads together take a 64th of the memory at most.
fn most() -> usize {
    (ALL.min(crate::evict::reach() / 64) / srv().workers).clamp(FEW * SMALL, OWN)
}
impl Pool {
    /// How many the system has.
    fn out(&self) -> usize {
        PLACES - self.free.len()
    }
    fn set(&mut self, size: usize, count: usize) {
        self.size = size.min(LARGE).min((self.most / FEW).max(SMALL));
        self.count = count.min(PLACES).min((self.most / self.size).max(FEW));
    }
    fn fill(&mut self) {
        while self.out() < self.count {
            self.put(Vec::with_capacity(self.size));
        }
    }
    fn put(&mut self, mut b: Vec<u8>) {
        let i = self.free.pop().unwrap();
        b.clear();
        // SAFETY: the place is behind the tail, so the system does not look at it yet.
        unsafe {
            let e = &mut *self.places.add(self.tail as usize % PLACES);
            e.set_addr(b.as_mut_ptr() as u64);
            e.set_len(b.capacity() as u32);
            e.set_bid(i);
        }
        self.tail = self.tail.wrapping_add(1);
        self.all[i as usize] = b;
    }
    /// The system is done with a buffer and put `n` bytes there.
    fn take(&mut self, i: u16, n: i32) -> Vec<u8> {
        self.free.push(i);
        let mut b = std::mem::take(&mut self.all[i as usize]);
        // SAFETY: the system filled this many bytes.
        unsafe { b.set_len((n.max(0) as usize).min(b.capacity())) };
        b
    }
}

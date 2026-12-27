//! Which server of a group leads, and which changes are safe with the group.
//!
//! This is the agreement of Raft: terms, one vote for each term, and only a server whose log is as long as that of its
//! voters may lead. Three things are different. The log is the one stream of changes that replication sends anyway, so a
//! place in it is a number of bytes. A server that lost its memory does not count until it has everything again, so not
//! every change has to reach a disk before it is confirmed. And a leader answers questions alone, because the others
//! promise for a while to choose nobody else.
//!
//! There is no clock, no network, no disk and no thread in here. Who calls says what happened and when, and then does
//! what comes back, in this order. The test `simulation` plays bad days with it.
#![forbid(unsafe_code)]
use std::cmp::Reverse;
mod past;
pub use past::{Past, Repair};

/// A place in the stream, and the term of the leader that wrote what is before it. The later one has everything that the
/// earlier one has, if both are in the logs of servers that keep these rules.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    pub term: u64,
    pub at: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Say {
    /// Shall I lead? `trial`: would you say yes, if I asked? `order`: the leader wants it and has stopped already.
    Ask { trial: bool, order: bool, last: Place },
    /// `whole`: this vote comes from a server that has everything it ever confirmed.
    Vote { trial: bool, yes: bool, whole: bool },
    /// I lead. `stamp`: my clock. `at`: the end of my stream. `safe`: up to where it is safe.
    Beat { stamp: u64, at: u64, safe: u64 },
    /// The stamp of a beat comes back. Until the patience is over, counted from the beat, this server chooses nobody else.
    Heard { stamp: u64 },
    /// You have everything. Lead!
    Yield,
    /// Only the term counts. `again`: who gets this shall say the same.
    Hello { again: bool },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub term: u64,
    /// The run of the sender, and the one of the receiver, as far as the sender knows it. A server recognizes by it what
    /// was meant for its run before the last start.
    pub from_run: u64,
    pub to_run: u64,
    pub say: Say,
}
/// What the caller has to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Do {
    /// Put the term and the vote on the disk. What follows must not happen before they are there.
    Save,
    Send(usize, Message),
    /// This server leads. It ends the link to the old leader, adds the term to its stream and tells the end of that with
    /// `begun`.
    Lead,
    /// Copy from this one. What arrives from another one does not count any more.
    Follow(usize),
    /// Nobody leads as far as this server knows. It answers nothing, and forgets the answers that wait.
    Wait,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Role {
    Follows,
    /// Asks who would say yes.
    Tries,
    Asks,
    Leads,
}
#[derive(Clone, Copy, Debug)]
pub struct Times {
    /// So long nobody chooses another leader after a sign of life. All times have the unit of the caller's clock.
    pub patience: u64,
    /// Between two signs of life.
    pub beat: u64,
}
#[derive(Clone, Copy, Default, Debug)]
struct Other {
    run: u64,
    /// It answered this run of ours, so we know a term that is not older than what it had then.
    told: bool,
    /// So far it has our stream.
    held: u64,
    /// The last stamp of ours that came back.
    stamp: u64,
    /// Its vote, and whether that comes from a whole server.
    vote: Option<bool>,
}
#[derive(Clone, Debug)]
pub struct Group {
    me: usize,
    run: u64,
    times: Times,
    term: u64,
    vote: Option<usize>,
    role: Role,
    leader: Option<usize>,
    others: Vec<Other>,
    /// This server has every change that it ever confirmed.
    whole: bool,
    /// It knows its last term. Without its file it has to ask all others.
    sure: bool,
    /// Its data can be read, so it may lead.
    fit: bool,
    /// Where it is whole again.
    goal: Option<u64>,
    /// Before this moment it votes for nobody.
    quiet: u64,
    /// When it tries to lead if it hears nothing.
    wake: u64,
    /// The next sign of life.
    next: u64,
    /// The end of the first entry of its own term, once it is written.
    first: Option<u64>,
    safe: u64,
    /// When this server began to lead.
    since: u64,
    random: u64,
}

impl Group {
    /// `me`: the number of this server among the `count` members. `run`: a new random number for each start. `saved`: term
    /// and vote from the disk. `whole`: everything that this server ever confirmed is here.
    pub fn new(
        me: usize,
        count: usize,
        run: u64,
        times: Times,
        saved: Option<(u64, Option<usize>)>,
        whole: bool,
        now: u64,
    ) -> Group {
        let (term, vote) = saved.unwrap_or_default();
        let mut g = Group {
            me,
            run,
            times,
            term,
            vote,
            role: Role::Follows,
            leader: None,
            others: vec![Other::default(); count],
            whole: whole && saved.is_some(),
            sure: saved.is_some() || count == 1,
            fit: true,
            goal: None,
            // The run before this one may have promised it.
            quiet: now + times.patience,
            wake: 0,
            next: now,
            first: None,
            safe: 0,
            since: 0,
            random: run | 1,
        };
        g.wake = g.later(now);
        g
    }

    // ---- what others want to know

    pub fn term(&self) -> u64 {
        self.term
    }
    pub fn vote(&self) -> Option<usize> {
        self.vote
    }
    pub fn run(&self) -> u64 {
        self.run
    }
    pub fn leader(&self) -> Option<usize> {
        self.leader
    }
    pub fn leads(&self) -> bool {
        self.role == Role::Leads
    }
    pub fn whole(&self) -> bool {
        self.whole
    }
    /// All changes before this place survive the loss of any server. Only the leader knows it exactly.
    pub fn safe(&self) -> u64 {
        self.safe
    }
    /// Until when this leader may answer without asking the others. The answer has to be ready before that, not sent.
    pub fn lease(&self) -> u64 {
        if !self.leads() {
            return 0;
        }
        let mut l: Vec<u64> = self.each().map(|i| self.others[i].stamp).collect();
        l.sort_unstable_by_key(|x| Reverse(*x));
        match self.most() - 1 {
            0 => u64::MAX,
            // Clocks do not run equally fast. An eighth is more than any of them is wrong.
            n if l[n - 1] > 0 => l[n - 1] + self.times.patience - self.times.patience / 8,
            _ => 0,
        }
    }
    /// When `tick` has to come again.
    pub fn next(&self) -> u64 {
        match self.role {
            Role::Leads => self.next,
            _ if self.sure => self.wake,
            _ => self.next.min(self.wake),
        }
    }
    /// The last stamp that came back from another server, and the place it confirmed.
    pub fn contact(&self, i: usize) -> (u64, u64) {
        (self.others[i].stamp, self.others[i].held)
    }

    // ---- what happens

    /// Time has passed. `log`: the end of the stream of this server.
    pub fn tick(&mut self, now: u64, log: Place, out: &mut Vec<Do>) {
        self.look(log);
        if self.leads() {
            // Nobody hears this server any more. Others may have a new leader by now.
            let last = self.lease().max(self.since + self.times.patience);
            if now >= last.saturating_add(self.times.patience / 2) {
                self.fall(now, out);
            } else if now >= self.next {
                self.beat(now, log, out);
            }
            return;
        }
        if !self.sure && now >= self.next {
            self.next = now + self.times.beat;
            self.all(Say::Hello { again: true }, out);
        }
        if now >= self.wake {
            self.wake = self.later(now);
            if self.sure && self.fit {
                self.begin(Role::Tries, log, false, out);
            }
        }
    }
    pub fn hear(&mut self, from: usize, m: &Message, now: u64, log: Place, out: &mut Vec<Do>) {
        if from == self.me || from >= self.others.len() {
            return;
        }
        self.look(log);
        if self.others[from].run != m.from_run {
            self.others[from] = Other { run: m.from_run, ..Default::default() };
        }
        let mine = m.to_run == self.run;
        self.others[from].told |= mine;
        if m.term > self.term {
            (self.term, self.vote) = (m.term, None);
            out.push(Do::Save);
            self.leave(now, out);
        }
        self.sure = self.sure || self.each().all(|i| self.others[i].told);
        let old = m.term < self.term;
        match m.say {
            Say::Ask { trial, order, last } => self.asked(from, (trial, order, last, old), now, log, out),
            Say::Vote { trial, yes, whole } => {
                let role = if trial { Role::Tries } else { Role::Asks };
                if yes && !old && self.role == role {
                    self.others[from].vote = Some(whole);
                    self.count(now, log, out);
                }
            }
            Say::Beat { stamp, at, safe } => {
                if old {
                    // It learns that its time is over.
                    return self.send(from, Say::Hello { again: false }, out);
                }
                if !self.sure || self.leads() {
                    return;
                }
                if self.leader != Some(from) {
                    (self.leader, self.role, self.goal) = (Some(from), Role::Follows, None);
                    out.push(Do::Follow(from));
                }
                self.quiet = now + self.times.patience;
                self.wake = self.later(now);
                if log.term == self.term {
                    // Before that this server may have changes at these places that nobody else has.
                    self.safe = self.safe.max(safe);
                }

                if !self.whole && mine && self.goal.is_none() {
                    // It has everything that this server can have confirmed in an earlier run.
                    self.goal = Some(at);
                    self.look(log);
                }
                self.send(from, Say::Heard { stamp }, out);
            }
            Say::Heard { stamp } => {
                if self.leads() && !old {
                    self.others[from].stamp = self.others[from].stamp.max(stamp);
                }
            }
            Say::Yield => {
                if !old && self.leader == Some(from) && self.whole && self.fit {
                    self.wake = self.later(now);
                    self.begin(Role::Asks, log, true, out);
                }
            }
            Say::Hello { again } => {
                if again {
                    self.send(from, Say::Hello { again: false }, out);
                }
            }
        }
    }
    /// The entry with the term of this leader ends here.
    pub fn begun(&mut self, at: u64) {
        self.first = Some(at);
    }
    /// The run `run` of a member has the stream of this leader up to `at`. It said so while it followed in `term`. `own`:
    /// up to where this server can confirm itself. True when more is safe now.
    pub fn held(&mut self, from: usize, run: u64, term: u64, at: u64, own: u64) -> bool {
        if !self.leads() || term != self.term {
            return false;
        }
        if from != self.me && self.others[from].run == run {
            self.others[from].held = self.others[from].held.max(at);
        }
        let Some(first) = self.first else { return false };
        // A server that lost its memory counts as well: what it says to have, it has.
        let mut l: Vec<u64> = self.each().map(|i| self.others[i].held).collect();
        l.push(own);
        l.sort_unstable_by_key(|x| Reverse(*x));
        // What an earlier leader wrote is safe once something of this one is behind it.
        let at = l.get(self.most() - 1).copied().unwrap_or(0);
        let more = at >= first && at > self.safe;
        if more {
            self.safe = at;
        }
        more
    }
    /// Something that this server had confirmed is gone, for example because a whole copy begins. That is like a new
    /// start: with another number nobody counts what it said before.
    pub fn lost(&mut self, run: u64) {
        (self.run, self.whole, self.goal) = (run, false, None);
    }
    /// Whether the data here can be read. A server that puts a copy or single keys in order must not lead.
    pub fn set_fit(&mut self, fit: bool) {
        self.fit = fit;
    }
    /// The leader gives its role to a member that has everything. It must not have changed anything since then.
    pub fn give(&mut self, to: usize, now: u64, out: &mut Vec<Do>) {
        if self.leads() {
            self.fall(now, out);
            self.send(to, Say::Yield, out);
        }
    }

    // ---- inside

    /// The numbers of the others.
    fn each(&self) -> impl Iterator<Item = usize> + use<> {
        let me = self.me;
        (0..self.others.len()).filter(move |i| *i != me)
    }
    /// So many are more than half.
    fn most(&self) -> usize {
        self.others.len() / 2 + 1
    }
    fn later(&mut self, now: u64) -> u64 {
        // xorshift. It only has to differ between the servers.
        let mut x = self.random;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.random = x;
        now + self.times.patience + x % (self.times.patience / 2).max(1)
    }
    fn send(&self, to: usize, say: Say, out: &mut Vec<Do>) {
        let m = Message { term: self.term, from_run: self.run, to_run: self.others[to].run, say };
        out.push(Do::Send(to, m));
    }
    fn all(&self, say: Say, out: &mut Vec<Do>) {
        self.each().for_each(|i| self.send(i, say.clone(), out));
    }
    /// Is it whole again? It is once it has the stream of today's leader up to where that was after our start.
    fn look(&mut self, log: Place) {
        let there = |goal: u64| log.at >= goal && log.term == self.term && self.leader.is_some();
        if !self.whole && self.goal.is_some_and(there) {
            self.whole = true;
        }
    }
    /// It neither leads nor follows.
    fn leave(&mut self, now: u64, out: &mut Vec<Do>) {
        if self.leader.take().is_some() {
            out.push(Do::Wait);
        }
        (self.role, self.first, self.goal) = (Role::Follows, None, None);
        self.wake = self.wake.max(now);
    }
    fn fall(&mut self, now: u64, out: &mut Vec<Do>) {
        self.leave(now, out);
        self.wake = self.later(now);
    }
    fn begin(&mut self, role: Role, log: Place, order: bool, out: &mut Vec<Do>) {
        if role == Role::Asks {
            (self.term, self.vote) = (self.term + 1, Some(self.me));
            out.push(Do::Save);
        }
        if self.leader.take().is_some() {
            out.push(Do::Wait);
        }
        (self.role, self.goal) = (role, None);
        self.others.iter_mut().for_each(|o| o.vote = None);
        self.all(Say::Ask { trial: role == Role::Tries, order, last: log }, out);
        if self.others.len() == 1 {
            self.won(0, log, out);
        }
    }
    /// Are the votes enough? Those of whole servers have to be more than half. Without so many of them all servers have to
    /// agree: together they know everything that is left.
    fn count(&mut self, now: u64, log: Place, out: &mut Vec<Do>) {
        let votes = || self.each().filter_map(|i| self.others[i].vote).chain([self.whole]);
        if votes().filter(|whole| *whole).count() >= self.most() || votes().count() == self.others.len() {
            self.won(now, log, out);
        }
    }
    fn won(&mut self, now: u64, log: Place, out: &mut Vec<Do>) {
        if self.role == Role::Tries {
            self.begin(Role::Asks, log, false, out);
            return;
        }
        for o in &mut self.others {
            (o.held, o.stamp) = (0, 0);
        }
        // It leads with what it has. That is all there is.
        (self.role, self.leader, self.whole, self.first, self.since) = (Role::Leads, Some(self.me), true, None, now);
        out.push(Do::Lead);
        self.beat(now, log, out);
    }
    fn beat(&mut self, now: u64, log: Place, out: &mut Vec<Do>) {
        self.next = now + self.times.beat;
        self.all(Say::Beat { stamp: now, at: log.at, safe: self.safe }, out);
    }
    fn asked(
        &mut self,
        from: usize,
        (trial, order, last, old): (bool, bool, Place, bool),
        now: u64,
        log: Place,
        out: &mut Vec<Do>,
    ) {
        let free = self.sure && !self.leads() && (order || now >= self.quiet);
        let yes = free && !old && last >= log && (trial || self.vote.is_none_or(|v| v == from));
        if yes && !trial {
            self.vote = Some(from);
            out.push(Do::Save);
            self.wake = self.later(now);
        }
        if free && last < log && self.role == Role::Follows {
            // This server knows more than the one that wants to lead, so it had better ask itself.
            self.wake = self.wake.min(now);
        }
        self.send(from, Say::Vote { trial, yes, whole: self.whole }, out);
    }
}

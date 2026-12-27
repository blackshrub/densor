//! Where two streams part, and how a server that went on alone comes back without a whole copy.
use std::collections::HashSet;
use std::hash::Hash;

/// The leaders that wrote a stream: each term with the place where it began, in this order. Two servers that both have
/// something of a term have the same up to the end of the shorter one, because one leader wrote it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Past(Vec<(u64, u64)>);

impl Past {
    /// So many terms are kept. Who is further behind needs a whole copy.
    const MOST: usize = 64;
    pub fn add(&mut self, term: u64, at: u64) {
        self.0.push((term, at));
        if self.0.len() > Past::MOST {
            self.0.remove(0);
        }
    }
    /// The last term, 0 without any.
    pub fn term(&self) -> u64 {
        self.0.last().map_or(0, |t| t.0)
    }
    /// Forgets what comes after `at`.
    pub fn cut(&mut self, at: u64) {
        self.0.retain(|t| t.1 < at);
    }
    /// Up to where the streams with these pasts are the same. They end at `end` and at `other_end`.
    pub fn common(&self, end: u64, other: &Past, other_end: u64) -> Option<u64> {
        let until = |l: &[(u64, u64)], i: usize, end| l.get(i + 1).map_or(end, |t| t.1);
        let (i, j) = (0..self.0.len()).rev().find_map(|i| Some((i, other.0.iter().position(|t| *t == self.0[i])?)))?;
        Some(until(&self.0, i, end).min(until(&other.0, j, other_end)))
    }
    pub fn text(&self) -> String {
        self.0.iter().map(|(term, at)| format!("{term}:{at}")).collect::<Vec<_>>().join(",")
    }
    pub fn from_text(s: &str) -> Option<Past> {
        let one = |t: &str| t.split_once(':').and_then(|(a, b)| Some((a.parse().ok()?, b.parse().ok()?)));
        let l: Vec<(u64, u64)> = s.split(',').filter(|t| !t.is_empty()).map(one).collect::<Option<_>>()?;
        let rises = l.is_sorted_by(|a, b| a.0 < b.0 && a.1 < b.1);
        (rises && l.len() <= Past::MOST).then_some(Past(l))
    }
}

/// A server made changes that the group does not have, and follows the leader from the place before them. The keys that it
/// changed are wrong here until the stream sets them anew: the leader puts the whole value of each into it.
#[derive(Clone, Debug)]
pub struct Repair<K> {
    wrong: HashSet<K>,
}
impl<K: Eq + Hash + Clone> Repair<K> {
    pub fn new(wrong: HashSet<K>) -> Repair<K> {
        Repair { wrong }
    }
    pub fn wrong(&self) -> &HashSet<K> {
        &self.wrong
    }
    pub fn done(&self) -> bool {
        self.wrong.is_empty()
    }
    /// The next command of the stream has these keys, and changes those in `writes`. `sets`: it gives them values that do not
    /// depend on what was here. Tells which keys became wrong because it used a wrong one: the leader has to send them too.
    pub fn passes(&mut self, keys: &[K], writes: &[K], sets: bool) -> Vec<K> {
        if sets {
            writes.iter().for_each(|k| _ = self.wrong.remove(k));
        } else if keys.iter().any(|k| self.wrong.contains(k)) {
            return writes.iter().filter(|k| self.wrong.insert((*k).clone())).cloned().collect();
        }
        vec![]
    }
    /// A command for a whole database. Keeps the keys for which `f` tells a new name.
    pub fn map(&mut self, f: impl Fn(&K) -> Option<K>) {
        self.wrong = self.wrong.iter().filter_map(f).collect();
    }
}

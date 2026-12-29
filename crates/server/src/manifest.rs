//! The list of the files that together are the log: a base with all data of one moment, and the changes after it.
//! The form is the one of Redis 7 and Valkey.
use crate::{log, text};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq)]
pub struct Part {
    pub name: String,
    pub seq: u64,
}
#[derive(Clone, Default, Debug, PartialEq)]
pub struct Manifest {
    pub base: Option<Part>,
    /// Files that a newer base replaced, newest first.
    pub history: Vec<Part>,
    pub incr: Vec<Part>,
    base_seq: u64,
    incr_seq: u64,
}
/// Where the files are, and how their names start.
#[derive(Clone, Default, Debug)]
pub struct Place {
    pub dir: PathBuf,
    pub name: String,
}
impl Place {
    pub fn file(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
    pub fn list(&self) -> PathBuf {
        self.file(&format!("{}.manifest", self.name))
    }
    /// Gets the changes until the first base is there, when the log was switched on while the server ran.
    pub fn temp_incr(&self) -> String {
        format!("temp-{}.incr", self.name)
    }
    /// Makes sure that names in the folder survive a power loss.
    pub fn sync(&self) -> std::io::Result<()> {
        File::open(&self.dir)?.sync_all()
    }
    pub fn make(&self) -> Result<(), String> {
        let e = match fs::create_dir(&self.dir) {
            Ok(()) => return Ok(()),
            Err(_) if self.dir.is_dir() => return Ok(()),
            Err(e) => e,
        };
        Err(format!("Can't open or create append-only dir {}: {}", self.dir.display(), text::os(&e)))
    }
}
/// The longest line, as other servers read it.
const LINE: usize = 1024;

impl Manifest {
    pub fn is_empty(&self) -> bool {
        self.base.is_none() && self.incr.is_empty()
    }
    /// The files that hold the data, in their order.
    pub fn parts(&self) -> impl Iterator<Item = &Part> {
        self.base.iter().chain(&self.incr)
    }
    /// An absent manifest, or one cut between lines, can look like a new log. Do not replace its files.
    pub fn check_files(&self, p: &Place) -> Result<(), String> {
        let read = |e: std::io::Error| format!("Can't inspect the AOF directory {}: {}", p.dir.display(), text::os(&e));
        let names: HashSet<_> = self.parts().chain(&self.history).map(|x| x.name.as_str()).collect();
        for entry in fs::read_dir(&p.dir).map_err(read)? {
            let entry = entry.map_err(read)?;
            let name = entry.file_name();
            let Some(name) = name.to_str().filter(|n| !names.contains(n)) else { continue };
            let missing = if name == p.name {
                // A single-file log that was moved into the directory on an earlier start.
                self.base.is_none()
            } else {
                let Some(rest) = name.strip_prefix(&p.name).and_then(|s| s.strip_prefix('.')) else { continue };
                let Some((seq, kind)) = rest.split_once('.') else { continue };
                let Ok(seq) = seq.parse::<u64>() else { continue };
                // A rewrite may leave an unpublished base or an empty increment. The previous list still works.
                match kind {
                    "incr.aof" => seq > self.incr_seq,
                    "base.rdb" | "base.aof" => self.base.is_none(),
                    _ => false,
                }
            };
            if missing && entry.metadata().map_err(read)?.len() != 0 {
                return Err(format!(
                    "The AOF manifest {} does not account for {name}. Restore the manifest from backup, or move {name} \
                     out of the directory only if you have verified it holds no changes you need.",
                    p.list().display()
                ));
            }
        }
        Ok(())
    }
    /// The name for the next base. The one before becomes history.
    pub fn new_base(&mut self, p: &Place, rdb: bool) -> String {
        self.history.splice(0..0, self.base.take());
        self.base_seq += 1;
        let name = format!("{}.{}.base.{}", p.name, self.base_seq, if rdb { "rdb" } else { "aof" });
        self.base = Some(Part { name: name.clone(), seq: self.base_seq });
        name
    }
    pub fn new_incr(&mut self, p: &Place) -> String {
        self.incr_seq += 1;
        let name = format!("{}.{}.incr.aof", p.name, self.incr_seq);
        self.incr.push(Part { name: name.clone(), seq: self.incr_seq });
        name
    }
    /// A new base holds what these files say. The last one goes on when `open`.
    pub fn retire(&mut self, open: bool) {
        let n = self.incr.len() - (open && !self.incr.is_empty()) as usize;
        self.history.splice(0..0, self.incr.drain(..n));
    }
    pub fn text(&self) -> String {
        let line = |p: &Part, kind: char| {
            let plain = p.name.bytes().all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\'' | b'\\'));
            let name = if plain { p.name.clone() } else { text::quoted(p.name.as_bytes()) };
            format!("file {name} seq {} type {kind}\n", p.seq)
        };
        let base = self.base.iter().map(|p| line(p, 'b'));
        base.chain(self.history.iter().map(|p| line(p, 'h'))).chain(self.incr.iter().map(|p| line(p, 'i'))).collect()
    }
    /// Puts the list in place. A crash leaves the old one or the new one.
    pub fn save(&self, p: &Place) -> Result<(), String> {
        let (to, tmp) = (p.list(), p.file(&format!("temp-{}.manifest", p.name)));
        let write = || {
            let mut f = File::create(&tmp)?;
            f.write_all(self.text().as_bytes())?;
            f.sync_all()?;
            fs::rename(&tmp, &to)
        };
        write().map_err(|e: std::io::Error| {
            let e = format!("Fail to write the AOF manifest file {}: {}", to.display(), text::os(&e));
            log::warn(&e);
            e
        })?;
        // The new list is visible. Returning an error would let the caller delete the files it names.
        if let Err(e) = p.sync() {
            log::warn(&format!(
                "Can't sync the directory after replacing the AOF manifest {}: {}. Stopping with both sets of files intact.",
                to.display(),
                text::os(&e)
            ));
            std::process::exit(1);
        }
        Ok(())
    }
    /// Reads the list. Without a file it is empty.
    pub fn load(p: &Place) -> Result<Manifest, String> {
        let path = p.list();
        let t = match fs::read(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if p.dir.is_dir() {
                    log::note(&format!("The AOF manifest file {} doesn't exist", path.file_name().unwrap().display()));
                } else {
                    log::note(&format!("The AOF directory {} doesn't exist", p.dir.display()));
                }
                return Ok(Manifest::default());
            }
            Err(e) => {
                let e = text::os(&e);
                return Err(format!(
                    "Fatal error: can't open the AOF manifest file {} for reading: {e}",
                    path.display()
                ));
            }
        };
        Manifest::parse(&t).map_err(|(n, line, e)| {
            let line = if n == 0 { String::new() } else { format!(">>> '{}'\n", text::lossy(&line)) };
            format!("\n*** FATAL AOF MANIFEST FILE ERROR ***\nReading the manifest file, at line {n}\n{line}{e}")
        })
    }
    fn parse(t: &[u8]) -> Result<Manifest, (usize, Vec<u8>, &'static str)> {
        let mut m = Manifest::default();
        let mut names = HashSet::new();
        let mut n = 0;
        for line in t.split_inclusive(|b| *b == b'\n') {
            n += 1;
            let bad = |e| (n, line.trim_ascii().to_vec(), e);
            if line[0] == b'#' {
                continue;
            }
            if line.len() > LINE || !line.ends_with(b"\n") {
                return Err(bad("The AOF manifest file contains too long line"));
            }
            const FORM: &str = "Invalid AOF manifest file format";
            let w = text::words(line.trim_ascii()).filter(|w| w.len() >= 6 && w.len() % 2 == 0).ok_or(bad(FORM))?;
            let (mut name, mut seq, mut kind) = (vec![], 0, None);
            for p in w.chunks(2) {
                match &p[0].to_ascii_lowercase()[..] {
                    b"file" => {
                        name = p[1].clone();
                        if name.contains(&b'/') {
                            return Err(bad("File can't be a path, just a filename"));
                        }
                    }
                    b"seq" => seq = text::int(&p[1]).unwrap_or(0).max(0) as u64,
                    b"type" => kind = p[1].first().copied(),
                    _ => {}
                }
            }
            let Some(kind) = kind.filter(|_| !name.is_empty() && seq != 0) else { return Err(bad(FORM)) };
            let part = Part { name: text::lossy(&name), seq };
            if !names.insert(part.name.clone()) {
                return Err(bad("Found duplicate AOF filename"));
            }
            match kind {
                b'b' if m.base.is_some() => return Err(bad("Found duplicate base file information")),
                b'b' => (m.base, m.base_seq) = (Some(part), seq),
                b'h' => m.history.push(part),
                b'i' if seq <= m.incr_seq => return Err(bad("Found a non-monotonic sequence number")),
                b'i' => {
                    m.incr.push(part);
                    m.incr_seq = seq;
                }
                _ => return Err(bad("Unknown AOF file type")),
            }
        }
        if m.is_empty() {
            return Err((0, vec![], "Found an empty AOF manifest"));
        }
        // One bit changes an active 'i' into a retired 'h'. Never reuse a name still in the history.
        let incr = |p: &Part| p.name.ends_with(".incr.aof");
        if let Some(last) = m.history.iter().filter(|p| incr(p)).map(|p| p.seq).max() {
            if m.incr.is_empty() {
                // A rewrite with logging off retires both the old base and its increments.
                if m.history.iter().all(incr) {
                    return Err((0, vec![], "Found an AOF history without its base or an active increment"));
                }
                m.incr_seq = last;
            } else if last >= m.incr_seq {
                return Err((0, vec![], "Found an AOF history as new as the active log"));
            }
        }
        Ok(m)
    }
    /// The log of servers before version 7 is one file outside of the folder. It becomes the base.
    pub fn take_old(&mut self, p: &Place) -> Result<(), String> {
        let old = Path::new(&p.name);
        let named = self.incr.is_empty() && self.base.as_ref().is_some_and(|b| b.name == p.name);
        if !old.is_file() || !(!p.dir.is_dir() || self.is_empty() || (named && !p.file(&p.name).exists())) {
            return Ok(());
        }
        p.make()?;
        if self.is_empty() {
            self.base = Some(Part { name: p.name.clone(), seq: 1 });
            self.base_seq = 1;
            self.save(p)?;
        }
        fs::rename(old, p.file(&p.name)).and_then(|()| p.sync()).map_err(|e| {
            let to = p.dir.display();
            format!("Error trying to move the old AOF file {} into dir {to}: {}", p.name, text::os(&e))
        })?;
        let to = p.dir.display();
        log::note(&format!("Successfully migrated an old-style AOF file ({}) into the AOF directory ({to}).", p.name));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn place() -> Place {
        Place { dir: "d".into(), name: "a b.aof".into() }
    }
    #[test]
    fn a_life_of_files() {
        // The order of history lines is the one other servers write.
        let (p, mut m) = (Place { dir: "d".into(), name: "x".into() }, Manifest::default());
        m.new_base(&p, true);
        m.new_incr(&p);
        for _ in 0..2 {
            m.new_incr(&p);
            m.new_base(&p, true);
            m.retire(true);
        }
        let want = "file x.3.base.rdb seq 3 type b\nfile x.2.incr.aof seq 2 type h\nfile x.2.base.rdb seq 2 type h\n\
                    file x.1.incr.aof seq 1 type h\nfile x.1.base.rdb seq 1 type h\nfile x.3.incr.aof seq 3 type i\n";
        assert_eq!(m.text(), want);
        let r = Manifest::parse(want.as_bytes()).unwrap();
        assert_eq!((r.text(), r.base_seq, r.incr_seq), (want.to_string(), 3, 3));
        m.retire(false);
        assert_eq!(m.parts().count(), 1);
        let mut r = Manifest::parse(m.text().as_bytes()).unwrap();
        assert_eq!(r.new_incr(&p), "x.4.incr.aof");
    }
    #[test]
    fn names_and_errors() {
        let mut m = Manifest::default();
        m.new_incr(&place());
        assert_eq!(m.text(), "file \"a b.aof.1.incr.aof\" seq 1 type i\n");
        assert_eq!(Manifest::parse(m.text().as_bytes()).unwrap().incr, m.incr);
        let e = |t: &str| Manifest::parse(t.as_bytes()).unwrap_err().2;
        assert!(e("").contains("empty"));
        assert!(e("# note\n").contains("empty"));
        assert!(e("file a seq 1 type b\nfile x.1.incr.aof seq 1 type h\n").contains("history"));
        assert!(e("file a seq 1 type i\nfile x.2.incr.aof seq 2 type h\n").contains("history"));
        assert!(e("file a seq 1 type i\nfile a seq 2 type h\n").contains("duplicate"));
        assert!(e("file a seq 1 type b\n\n").contains("format"));
        assert!(e("file a seq 1 type b x\n").contains("format"));
        assert!(e("file a seq 1\n").contains("format"));
        assert!(e("file a/b seq 1 type b\n").contains("path"));
        assert!(e("file a seq 1 type b\nfile b seq 2 type b\n").contains("duplicate"));
        assert!(e("file a seq 2 type i\nfile b seq 2 type i\n").contains("monotonic"));
        assert!(e("file a seq 2 type x\n").contains("Unknown"));
        assert!(e(&format!("file {} seq 2 type i\n", "a".repeat(LINE))).contains("too long"));
        let more = Manifest::parse(b"# note\nfile a seq 7 type i startoffset 12\n").unwrap();
        assert_eq!((more.incr.len(), more.incr_seq), (1, 7));
    }
}

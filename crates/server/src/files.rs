//! Large files that are written or go. The system keeps their pages in memory, and works on them inside of a call. Nobody
//! else gets the processor meanwhile, not even a worker that should wake up on it: to put 600 MB away takes 200 ms, and
//! the worker waits until the share of the other thread is used up, which are 2 to 3 ms. So all of this goes in small
//! steps, and in between whoever waits comes first.
use crate::memory;
use std::fs::{self, File};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::thread::yield_now;

/// So many bytes at once when a file goes, or when it is written.
const GOES: u64 = 1 << 20;
const COMES: usize = 128 << 10;

/// Writes bytes at a place, and has the system bring them to the disk, or the end takes long.
pub fn write(f: &File, b: &[u8], at: u64) -> io::Result<()> {
    let mut to = at;
    for b in b.chunks(COMES) {
        f.write_all_at(b, to)?;
        to += b.len() as u64;
        yield_now();
    }
    // SAFETY: a plain call for a part of an open file.
    unsafe { libc::sync_file_range(f.as_raw_fd(), at as i64, b.len() as i64, libc::SYNC_FILE_RANGE_WRITE) };
    yield_now();
    Ok(())
}
/// Removes a file.
pub fn remove(name: impl AsRef<Path>) -> io::Result<()> {
    let old = hold(name.as_ref());
    fs::remove_file(name)?;
    old.into_iter().for_each(clear);
    Ok(())
}
/// Gives a file another name, and removes the one that had it.
pub fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let old = hold(to.as_ref());
    fs::rename(from, to)?;
    old.into_iter().for_each(clear);
    Ok(())
}
/// Opens a large file that is about to lose its name.
fn hold(name: &Path) -> Option<File> {
    // Neither through a link nor with a wait for somebody else.
    let f = File::options().write(true).custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(name).ok()?;
    f.metadata().is_ok_and(|m| m.is_file() && m.len() > GOES).then_some(f)
}
/// Whether nobody else can read this file: it has no name, and it is open only here.
fn is_ours(f: &File) -> bool {
    const F_SETSIG: i32 = 10;
    let set = |what, to: i32| {
        // SAFETY: plain calls with an open file.
        unsafe { libc::fcntl(f.as_raw_fd(), what, to) == 0 }
    };
    // The system gives the right to hear of others only to the one who is alone. The signal that would tell is one that
    // nobody listens to.
    let alone = || set(F_SETSIG, libc::SIGURG) && set(libc::F_SETLEASE, libc::F_WRLCK as i32);
    f.metadata().is_ok_and(|m| m.nlink() == 0) && alone() && set(libc::F_SETLEASE, libc::F_UNLCK as i32)
}
/// Lets go of a file that is open for writing and has lost its name. Somebody who still reads it keeps it as it is.
pub fn clear(f: File) {
    let work = move || {
        let mut size = f.metadata().map_or(0, |m| m.len());
        while size > GOES && is_ours(&f) {
            size -= GOES;
            if f.set_len(size).is_err() {
                break;
            }
            yield_now();
        }
    };
    // Without a thread it goes at once.
    let _ = memory::try_thread("clear", work);
}

/// A file without a name.
pub struct Nameless(Option<File>);
impl Nameless {
    pub fn new(f: File) -> Nameless {
        Nameless(Some(f))
    }
}
impl std::ops::Deref for Nameless {
    type Target = File;
    fn deref(&self) -> &File {
        self.0.as_ref().unwrap()
    }
}
impl Drop for Nameless {
    fn drop(&mut self) {
        self.0.take().into_iter().for_each(clear);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::time::{Duration, Instant};

    /// How large the file with this number is now, wherever it is still open.
    fn size(f: &File) -> u64 {
        f.metadata().unwrap().len()
    }
    #[test]
    fn a_file_goes_in_steps_unless_somebody_needs_it() {
        let dir = std::env::temp_dir().join(format!("densor-files-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (a, b, c) = (dir.join("a"), dir.join("b"), dir.join("c"));
        let data: Vec<u8> = (0..5 << 20).map(|i| (i / 4096) as u8).collect();
        let new = |name: &Path| {
            let f = File::create(name).unwrap();
            write(&f, &data, 0).unwrap();
            f.sync_all().unwrap();
        };
        let whole = |mut f: &File| {
            let mut got = vec![];
            f.read_to_end(&mut got).unwrap();
            assert!(got == data, "{} bytes are left", got.len());
        };
        // Somebody reads it, another one has a second name for it.
        new(&a);
        new(&b);
        fs::hard_link(&b, &c).unwrap();
        let reads = File::open(&a).unwrap();
        remove(&a).unwrap();
        remove(&b).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        whole(&reads);
        whole(&File::open(&c).unwrap());
        // One that replaces another, which nobody needs any more.
        new(&a);
        let old = File::options().read(true).write(true).open(&c).unwrap();
        assert!(!is_ours(&old), "it has a name");
        rename(&a, &c).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(size(&old), 5 << 20, "it was open twice");
        assert!(is_ours(&old), "nobody has it but us");
        whole(&File::open(&c).unwrap());
        // It looks at the file through a link of the system, which does not open it.
        use std::os::fd::IntoRawFd;
        let n = old.into_raw_fd();
        // SAFETY: the number is that of an open file, and nobody else closes it.
        clear(unsafe { std::os::fd::FromRawFd::from_raw_fd(n) });
        let (left, end) = (|| fs::metadata(format!("/proc/self/fd/{n}")).map_or(0, |m| m.len()), Instant::now());
        while left() == 5 << 20 {
            assert!(end.elapsed() < Duration::from_secs(20), "it does not go");
        }
        assert!(!a.exists() && !b.exists());
        fs::remove_dir_all(&dir).unwrap();
    }
}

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
/// Lets go of a file that has lost its name. Its pages leave the memory in steps, and what is left goes with the end of
/// the last one who has it open. It never gets shorter: what `sendfile` handed to a connection are the pages themselves,
/// ours or those of another program, and they would lose their bytes on the way.
pub fn clear(f: File) {
    let work = move || {
        let fd = f.as_raw_fd();
        let all = libc::SYNC_FILE_RANGE_WAIT_BEFORE | libc::SYNC_FILE_RANGE_WRITE | libc::SYNC_FILE_RANGE_WAIT_AFTER;
        let (size, mut at) = (f.metadata().map_or(0, |m| m.len()), 0);
        // Only what is on the disk can go.
        // SAFETY: a plain call for an open file.
        unsafe { libc::sync_file_range(fd, 0, 0, all) };
        while at < size && f.metadata().is_ok_and(|m| m.nlink() == 0) {
            // SAFETY: as above.
            unsafe { libc::posix_fadvise(fd, at as i64, GOES as i64, libc::POSIX_FADV_DONTNEED) };
            at += GOES;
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
    use std::os::unix::net::UnixStream;
    use std::time::{Duration, Instant};

    /// How many bytes of the file are in memory.
    fn cached(f: &File) -> usize {
        let n = f.metadata().unwrap().len() as usize;
        let mut pages = vec![0u8; n.div_ceil(4096)];
        // SAFETY: the file is mapped for reading, as long as its pages are looked at, and nothing touches them.
        unsafe {
            let at = libc::mmap(std::ptr::null_mut(), n, libc::PROT_READ, libc::MAP_SHARED, f.as_raw_fd(), 0);
            assert!(at != libc::MAP_FAILED);
            assert_eq!(libc::mincore(at, n, pages.as_mut_ptr()), 0);
            libc::munmap(at, n);
        }
        pages.iter().filter(|p| **p & 1 != 0).count() * 4096
    }
    #[test]
    fn a_file_goes_in_steps_and_stays_whole() {
        let dir = std::env::temp_dir().join(format!("densor-files-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (a, b, c) = (dir.join("a"), dir.join("b"), dir.join("c"));
        let data: Vec<u8> = (0..(5 << 20) + 1234).map(|i| (i / 4096) as u8 | 1).collect();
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
        // It is on its way through a connection, the last part of it as pages. Whoever sent it has closed it already.
        new(&a);
        let (to, mut from) = UnixStream::pair().unwrap();
        let (f, size) = (File::open(&a).unwrap(), data.len() as i64);
        let reads = std::thread::spawn(move || {
            let mut got = vec![0; 1 << 20];
            from.read_exact(&mut got).unwrap();
            std::thread::sleep(Duration::from_millis(300));
            from.read_to_end(&mut got).unwrap();
            got
        });
        let mut at = 0;
        while at < size {
            // SAFETY: a plain call with open descriptors.
            let n = unsafe { libc::sendfile(to.as_raw_fd(), f.as_raw_fd(), &mut at, (size - at) as usize) };
            assert!(n > 0, "{}", io::Error::last_os_error());
        }
        drop((f, to));
        remove(&a).unwrap();
        assert!(reads.join().unwrap() == data, "bytes changed on their way");
        // Somebody reads it, another one has a second name for it.
        new(&a);
        new(&b);
        fs::hard_link(&b, &c).unwrap();
        let reads = File::open(&a).unwrap();
        remove(&a).unwrap();
        remove(&b).unwrap();
        let end = Instant::now();
        while cached(&reads) > 64 << 10 {
            assert!(end.elapsed() < Duration::from_secs(20), "it stays in memory");
        }
        whole(&reads);
        whole(&File::open(&c).unwrap());
        // One replaces another.
        new(&a);
        let old = File::open(&c).unwrap();
        rename(&a, &c).unwrap();
        whole(&old);
        whole(&File::open(&c).unwrap());
        assert!(!a.exists() && !b.exists());
        fs::remove_dir_all(&dir).unwrap();
    }
}

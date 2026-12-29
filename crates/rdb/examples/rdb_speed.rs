//! Run `cargo run --release --example rdb_speed` to time files with small strings.
use densor_rdb::*;
use std::io::{BufReader, Write};
use std::time::Instant;

struct Count(u64);
impl Sink for Count {
    fn key(&mut self, k: Vec<u8>, _: Value, _: Option<u64>, _: Access) -> Result<(), Error> {
        self.0 += k.len() as u64;
        Ok(())
    }
    fn select(&mut self, _: u32) -> Result<(), Error> {
        Ok(())
    }
    fn function(&mut self, _: &[u8]) -> Result<(), Error> {
        Ok(())
    }
}

fn main() {
    // Rows lie next to each other, as in the packed memory of the server.
    let mut packed = vec![];
    for i in 0..2_000_000 {
        write!(packed, "key:{i:010}value-{i:034}").unwrap();
    }
    for compress in [false, true] {
        let write = |file: &mut Vec<u8>, keep: bool| {
            let mut w = Writer::new(Options { compress, ..Options::default() });
            for row in packed.chunks_exact(54) {
                w.key(&row[..14], ValueRef::Str(&row[14..]), None, Access::Unknown).unwrap();
                if w.bytes().len() > 1 << 18 {
                    if keep {
                        file.extend_from_slice(w.bytes());
                    }
                    w.clear();
                }
            }
            w.end();
            file.extend_from_slice(w.bytes());
        };
        let mut file = vec![];
        let t = Instant::now();
        write(&mut file, false);
        let wt = t.elapsed();
        file.clear();
        write(&mut file, true);
        let mb = file.len() as f64 / 1e6;
        for crc in [true, false] {
            let t = Instant::now();
            let mut n = Count(0);
            read(&mut BufReader::with_capacity(1 << 18, &file[..]), &mut n, crc).unwrap();
            let r = t.elapsed();
            println!(
                "LZF {compress}, {mb:.0} MB: write {:.0} MB/s, read {:.0} MB/s (checksum {crc})",
                mb / wt.as_secs_f64(),
                mb / r.as_secs_f64()
            );
        }
    }
    let (data, t) = (vec![7u8; 64 << 20], Instant::now());
    let sum = crc64(0, &data);
    println!("crc64 {:.0} MB/s ({sum:x})", 64.0 * 1.048_576 / t.elapsed().as_secs_f64());
}

//! What the server has to know of certificates and keys itself: how the files are built, who a certificate is for, and
//! until when it holds. Whether a certificate can be trusted is decided elsewhere, before anything here is asked.
use aws_lc_rs::cipher::{
    self, AES_128, AES_192, AES_256, DecryptionContext, PaddedBlockDecryptingKey, UnboundCipherKey,
};
use aws_lc_rs::iv::FixedLength;
use aws_lc_rs::pbkdf2;
use std::num::NonZeroU32;

/// A part of a PEM file: what it says that it is, its bytes, and how these are closed with a password in the old way.
#[derive(Debug, Default, PartialEq)]
pub struct Part {
    pub name: String,
    pub b: Vec<u8>,
    pub closed: Option<String>,
}
pub fn parts(text: &[u8]) -> Vec<Part> {
    let (mut all, mut open) = (vec![], None::<Part>);
    for l in text.split(|c| *c == b'\n') {
        let l = l.trim_ascii();
        let mark = |s: &[u8]| {
            let l = l.strip_prefix(s)?.strip_suffix(b"-----")?;
            Some(String::from_utf8_lossy(l).into_owned())
        };
        if let Some(name) = mark(b"-----BEGIN ") {
            open = Some(Part { name, ..Part::default() });
        } else if let Some(end) = mark(b"-----END ") {
            if let Some(p) = open.take().filter(|x| x.name == end) {
                all.extend(base64(&p.b).map(|b| Part { b, ..p }));
            }
        } else if let Some(p) = &mut open {
            match l.strip_prefix(b"DEK-Info:") {
                Some(how) => p.closed = Some(String::from_utf8_lossy(how.trim_ascii()).into_owned()),
                None if l.contains(&b':') => {}
                None => p.b.extend_from_slice(l),
            }
        }
    }
    all
}
pub fn to_base64(b: &[u8]) -> String {
    const LETTERS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = (0..3).fold(0u32, |n, i| n << 8 | c.get(i).copied().unwrap_or(0) as u32);
        for i in 0..4 {
            out.push(if i <= c.len() { LETTERS[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    out
}
pub fn base64(text: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let (mut bits, mut n) = (0u32, 0);
    for c in text.iter().filter(|c| **c != b'=') {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        (bits, n) = (bits << 6 | v as u32, n + 6);
        if n >= 8 {
            n -= 8;
            out.push((bits >> n) as u8);
        }
    }
    Some(out)
}

/// Values one after the other in the form DER.
struct Der<'a>(&'a [u8]);
impl<'a> Der<'a> {
    /// The next value: its tag and what is in it.
    fn next(&mut self) -> Option<(u8, &'a [u8])> {
        let (tag, first) = (*self.0.first()?, *self.0.get(1)? as usize);
        let (head, len) = match first {
            0..=0x7f => (2, first),
            0x81..=0x84 => {
                let n = first - 0x80;
                (2 + n, self.0.get(2..2 + n)?.iter().fold(0, |a, b| a << 8 | *b as usize))
            }
            _ => return None,
        };
        let b = self.0.get(head..head.checked_add(len)?)?;
        self.0 = &self.0[head + len..];
        Some((tag, b))
    }
    /// The next value, which must have this tag.
    fn get(&mut self, tag: u8) -> Option<&'a [u8]> {
        self.next().filter(|x| x.0 == tag).map(|x| x.1)
    }
    fn list(&mut self) -> Option<Der<'a>> {
        self.get(LIST).map(Der)
    }
    fn number(&mut self) -> Option<u64> {
        let b = self.get(NUMBER)?;
        (b.len() <= 9).then(|| b.iter().fold(0, |a, b| a << 8 | *b as u64))
    }
}
const NUMBER: u8 = 0x02;
const BYTES: u8 = 0x04;
const NAME: u8 = 0x06;
const LIST: u8 = 0x30;
const SET: u8 = 0x31;

/// A certificate, as far as the server looks into it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct About {
    pub serial: String,
    /// Seconds since 1970.
    pub until: i64,
    /// The name of its owner, byte for byte: it may hold a zero that others would stop at.
    pub name: Option<Vec<u8>>,
    /// The addresses its owner has besides.
    pub uris: Vec<Vec<u8>>,
}
pub fn about(cert: &[u8]) -> Option<About> {
    let mut all = Der(cert).list()?.list()?;
    if all.0.first() == Some(&0xa0) {
        // The version.
        all.next()?;
    }
    let serial = all.get(NUMBER)?;
    let zeros = serial.iter().take_while(|b| **b == 0).count().min(serial.len().saturating_sub(1));
    let serial = serial[zeros..].iter().map(|b| format!("{b:02X}")).collect();
    // The form of the signature, and who signed.
    all.list()?;
    all.list()?;
    let mut times = all.list()?;
    times.next()?;
    let (tag, end) = times.next()?;
    let mut a = About { serial, until: seconds(tag, end)?, ..About::default() };
    let mut owner = all.list()?;
    while let Some(set) = owner.get(SET) {
        let mut x = Der(set).list()?;
        if x.get(NAME)? == [0x55, 4, 3] && a.name.is_none() {
            a.name = x.next().map(|v| v.1.to_vec()).filter(|v| !v.is_empty());
        }
    }
    // The key, then what was added in the third version.
    all.list()?;
    while let Some((tag, b)) = all.next() {
        if tag != 0xa3 {
            continue;
        }
        let mut more = Der(b).list()?;
        while let Some(mut x) = more.list() {
            if x.get(NAME)? != [0x55, 0x1d, 17] {
                continue;
            }
            let b = match x.next()? {
                (BYTES, b) => b,
                // It says first whether it is critical.
                _ => x.get(BYTES)?,
            };
            let mut names = Der(b).list()?;
            while let Some((tag, b)) = names.next() {
                if tag == 0x86 && !b.is_empty() && !b.contains(&0) {
                    a.uris.push(b.to_vec());
                }
            }
        }
    }
    Some(a)
}
/// A moment as a certificate has it, YYMMDDhhmmssZ or with four digits for the year.
fn seconds(tag: u8, b: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(b).ok()?.strip_suffix('Z')?;
    if !s.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let (year, s) = match tag {
        0x17 if s.len() == 12 => {
            let y: i64 = s[..2].parse().ok()?;
            (if y < 50 { 2000 + y } else { 1900 + y }, &s[2..])
        }
        0x18 if s.len() == 14 => (s[..4].parse().ok()?, &s[4..]),
        _ => return None,
    };
    let n = |i: usize| s[2 * i..2 * i + 2].parse::<i64>().unwrap_or(0);
    let (month, day) = (n(0), n(1));
    if !(1..=12).contains(&month) {
        return None;
    }
    // Days since 1970: years begin with March here, so that a leap day is the last one.
    let y = if month <= 2 { year - 1 } else { year };
    let (era, m) = (y.div_euclid(400), (month + 9) % 12);
    let of_era = y.rem_euclid(400);
    let days = era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + (153 * m + 2) / 5 + day - 1 - 719_468;
    Some(days * 86_400 + n(2) * 3600 + n(3) * 60 + n(4))
}

fn decrypt(aes: &'static cipher::Algorithm, key: &[u8], iv: [u8; 16], b: &[u8]) -> Option<Vec<u8>> {
    let k = PaddedBlockDecryptingKey::cbc_pkcs7(UnboundCipherKey::new(aes, key).ok()?).ok()?;
    let mut b = b.to_vec();
    let n = k.decrypt(&mut b, DecryptionContext::Iv128(FixedLength::from(iv))).ok()?.len();
    b.truncate(n);
    Some(b)
}
/// Opens a private key that was closed with a password in the old way, which `openssl ec` still writes. `how` names the
/// cipher and its start value.
pub fn open_old_key(b: &[u8], how: &str, password: &str) -> Option<Vec<u8>> {
    let (name, iv) = how.split_once(',')?;
    let (aes, len) = match name.trim() {
        "AES-128-CBC" => (&AES_128, 16),
        "AES-192-CBC" => (&AES_192, 24),
        "AES-256-CBC" => (&AES_256, 32),
        _ => return None,
    };
    let iv = u128::from_str_radix(iv.trim(), 16).ok()?.to_be_bytes();
    let (mut key, mut last) = (vec![], vec![]);
    while key.len() < len {
        last.extend_from_slice(password.as_bytes());
        last.extend_from_slice(&iv[..8]);
        last = md5(&last).to_vec();
        key.extend_from_slice(&last);
    }
    decrypt(aes, &key[..len], iv, b)
}
/// Only for these old keys. Nothing else trusts it.
fn md5(b: &[u8]) -> [u8; 16] {
    const TURNS: [[u32; 4]; 4] = [[7, 12, 17, 22], [5, 9, 14, 20], [4, 11, 16, 23], [6, 10, 15, 21]];
    let mut all = b.to_vec();
    all.push(0x80);
    all.resize(all.len().next_multiple_of(64) + if all.len() % 64 > 56 { 64 } else { 0 }, 0);
    let end = all.len() - 8;
    all[end..].copy_from_slice(&(8 * b.len() as u64).to_le_bytes());
    let mut s = [0x67452301u32, 0xefcdab89, 0x98badcfe, 0x10325476];
    for block in all.chunks(64) {
        let word = |i: usize| u32::from_le_bytes(block[4 * i..4 * i + 4].try_into().unwrap());
        let [mut a, mut b, mut c, mut d] = s;
        for i in 0..64 {
            let (f, w) = match i / 16 {
                0 => (b & c | !b & d, i),
                1 => (d & b | !d & c, 5 * i + 1),
                2 => (b ^ c ^ d, 3 * i + 5),
                _ => (c ^ (b | !d), 7 * i),
            };
            let k = (((i + 1) as f64).sin().abs() * 4_294_967_296.0) as u32;
            let f = f.wrapping_add(a).wrapping_add(k).wrapping_add(word(w % 16));
            (a, d, c, b) = (d, c, b, b.wrapping_add(f.rotate_left(TURNS[i / 16][i % 4])));
        }
        for (s, x) in s.iter_mut().zip([a, b, c, d]) {
            *s = s.wrapping_add(x);
        }
    }
    let mut out = [0; 16];
    out.chunks_mut(4).zip(s).for_each(|(o, s)| o.copy_from_slice(&s.to_le_bytes()));
    out
}
/// Opens a private key that was closed with a password, the way `openssl` does it since version 3 (PBES2).
pub fn open_key(b: &[u8], password: &str) -> Option<Vec<u8>> {
    let mut all = Der(b).list()?;
    let (mut how, data) = (all.list()?, all.get(BYTES)?);
    if how.get(NAME)? != [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 5, 13] {
        return None;
    }
    let mut how = how.list()?;
    let (mut key, mut cipher) = (how.list()?, how.list()?);
    if key.get(NAME)? != [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 5, 12] {
        return None;
    }
    let mut key = key.list()?;
    let (salt, rounds) = (key.get(BYTES)?, key.number().filter(|n| *n <= 100_000_000)?);
    let mut by = pbkdf2::PBKDF2_HMAC_SHA1;
    while let Some((tag, b)) = key.next() {
        // How long the key is comes first, if at all, and is known from the cipher.
        if tag == LIST {
            by = match Der(b).get(NAME)? {
                [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 2, 7] => pbkdf2::PBKDF2_HMAC_SHA1,
                [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 2, 9] => pbkdf2::PBKDF2_HMAC_SHA256,
                [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 2, 10] => pbkdf2::PBKDF2_HMAC_SHA384,
                [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 2, 11] => pbkdf2::PBKDF2_HMAC_SHA512,
                _ => return None,
            };
        }
    }
    let (aes, len) = match cipher.get(NAME)? {
        [0x60, 0x86, 0x48, 1, 0x65, 3, 4, 1, 2] => (&AES_128, 16),
        [0x60, 0x86, 0x48, 1, 0x65, 3, 4, 1, 22] => (&AES_192, 24),
        [0x60, 0x86, 0x48, 1, 0x65, 3, 4, 1, 42] => (&AES_256, 32),
        _ => return None,
    };
    let iv: [u8; 16] = cipher.get(BYTES)?.try_into().ok()?;
    let mut k = vec![0; len];
    pbkdf2::derive(by, NonZeroU32::new(rounds as u32)?, salt, password.as_bytes(), &mut k);
    decrypt(aes, &k, iv, data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moments() {
        assert_eq!(seconds(0x17, b"700101000000Z"), Some(0));
        assert_eq!(seconds(0x17, b"261227123456Z"), Some(1_798_374_896));
        assert_eq!(seconds(0x17, b"000229000000Z"), Some(951_782_400));
        assert_eq!(seconds(0x17, b"000301000000Z"), Some(951_868_800));
        assert_eq!(seconds(0x18, b"21000301000000Z"), Some(4_107_542_400));
        assert_eq!(seconds(0x18, b"21001301000000Z"), None);
        assert_eq!(seconds(0x17, b"2612271234Z"), None);
    }
    #[test]
    fn parts_of_a_file() {
        let t = b"words before\n-----BEGIN A B-----\nAAEC\nAw==\n-----END A B-----\n-----BEGIN C-----\n!\n-----END C-----\n";
        assert_eq!(parts(t), [Part { name: "A B".into(), b: vec![0, 1, 2, 3], closed: None }]);
        assert_eq!(parts(b"-----BEGIN A-----\nAAEC\n-----END B-----\n"), []);
        let t =
            b"-----BEGIN K-----\r\nProc-Type: 4,ENCRYPTED\r\nDEK-Info: AES-256-CBC,00FF\r\n\r\nAAEC\r\n-----END K-----";
        assert_eq!(parts(t), [Part { name: "K".into(), b: vec![0, 1, 2], closed: Some("AES-256-CBC,00FF".into()) }]);
    }
    #[test]
    fn old_digest() {
        let hex = |b: &[u8]| md5(b).iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(hex(b"message digest"), "f96b697d7cb7938d525a2f31aaf161d0");
        assert_eq!(hex(&[b'a'; 55]), "ef1772b6dff9a122358552954ad0df65");
        assert_eq!(hex(&[b'a'; 56]), "3b0c8ac703f828b04c6c197006d17218");
        assert_eq!(hex(&[b'a'; 64]), "014842d480b571495a4a0363793f7367");
    }
    #[test]
    fn broken_values_are_no_harm() {
        for b in [&[][..], &[0x30], &[0x30, 0x84, 0xff, 0xff, 0xff, 0xff], &[0x30, 0x80], &[0x30, 0x03, 0x30, 0x05, 0]]
        {
            assert_eq!(about(b), None);
            assert_eq!(open_key(b, "x"), None);
        }
    }
}

//! CRC-64/Jones as Redis uses it (reflected, start 0), sixteen bytes per step.
const POLY: u64 = 0x95ac_9329_ac4b_c9b5;

static T: [[u64; 256]; 16] = {
    let mut t = [[0u64; 256]; 16];
    let mut i = 0;
    while i < 256 {
        let (mut c, mut b) = (i as u64, 0);
        while b < 8 {
            c = if c & 1 == 1 { (c >> 1) ^ POLY } else { c >> 1 };
            b += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut k = 1;
    while k < 16 {
        let mut i = 0;
        while i < 256 {
            t[k][i] = (t[k - 1][i] >> 8) ^ t[0][(t[k - 1][i] & 255) as usize];
            i += 1;
        }
        k += 1;
    }
    t
};

/// Continues `crc` over `data`; start with 0.
pub fn crc64(mut crc: u64, data: &[u8]) -> u64 {
    let (blocks, rest) = data.as_chunks::<16>();
    for b in blocks {
        let v = u128::from_le_bytes(*b) ^ u128::from(crc);
        let (a, z) = (v as u64, (v >> 64) as u64);
        let at = |t: usize, w: u64, s: u32| T[t][(w >> s & 255) as usize];
        crc = at(15, a, 0)
            ^ at(14, a, 8)
            ^ at(13, a, 16)
            ^ at(12, a, 24)
            ^ at(11, a, 32)
            ^ at(10, a, 40)
            ^ at(9, a, 48)
            ^ at(8, a, 56)
            ^ at(7, z, 0)
            ^ at(6, z, 8)
            ^ at(5, z, 16)
            ^ at(4, z, 24)
            ^ at(3, z, 32)
            ^ at(2, z, 40)
            ^ at(1, z, 48)
            ^ at(0, z, 56);
    }
    for &b in rest {
        crc = (crc >> 8) ^ T[0][((crc ^ u64::from(b)) & 255) as usize];
    }
    crc
}

#[test]
fn known_values() {
    assert_eq!(crc64(0, b"123456789"), 0xe9c6_d914_c4b8_d9ca);
    let data: Vec<u8> = (0..1000u32).map(|i| (i * 7 % 251) as u8).collect();
    let slow = data.iter().fold(0, |c, b| crc64(c, &[*b]));
    assert_eq!(crc64(crc64(0, &data[..333]), &data[333..]), slow);
}

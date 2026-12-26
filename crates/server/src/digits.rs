//! The digits of a floating point number, as Redis and Valkey write it: the Grisu2 algorithm of Florian Loitsch, in the
//! form of fpconv (see NOTICE). In one of about a thousand numbers it gives a digit more than needed. With the same
//! text on both sides, digests and answers can be compared.

/// 10^-348, 10^-340 and so on up to 10^340: 64 bits and an exponent of two.
#[rustfmt::skip]
const POWERS: [(u64, i32); 87] = [
    (0xfa8fd5a0081c0288, -1220), (0xbaaee17fa23ebf76, -1193), (0x8b16fb203055ac76, -1166),
    (0xcf42894a5dce35ea, -1140), (0x9a6bb0aa55653b2d, -1113), (0xe61acf033d1a45df, -1087),
    (0xab70fe17c79ac6ca, -1060), (0xff77b1fcbebcdc4f, -1034), (0xbe5691ef416bd60c, -1007), (0x8dd01fad907ffc3c, -980),
    (0xd3515c2831559a83, -954), (0x9d71ac8fada6c9b5, -927), (0xea9c227723ee8bcb, -901), (0xaecc49914078536d, -874),
    (0x823c12795db6ce57, -847), (0xc21094364dfb5637, -821), (0x9096ea6f3848984f, -794), (0xd77485cb25823ac7, -768),
    (0xa086cfcd97bf97f4, -741), (0xef340a98172aace5, -715), (0xb23867fb2a35b28e, -688), (0x84c8d4dfd2c63f3b, -661),
    (0xc5dd44271ad3cdba, -635), (0x936b9fcebb25c996, -608), (0xdbac6c247d62a584, -582), (0xa3ab66580d5fdaf6, -555),
    (0xf3e2f893dec3f126, -529), (0xb5b5ada8aaff80b8, -502), (0x87625f056c7c4a8b, -475), (0xc9bcff6034c13053, -449),
    (0x964e858c91ba2655, -422), (0xdff9772470297ebd, -396), (0xa6dfbd9fb8e5b88f, -369), (0xf8a95fcf88747d94, -343),
    (0xb94470938fa89bcf, -316), (0x8a08f0f8bf0f156b, -289), (0xcdb02555653131b6, -263), (0x993fe2c6d07b7fac, -236),
    (0xe45c10c42a2b3b06, -210), (0xaa242499697392d3, -183), (0xfd87b5f28300ca0e, -157), (0xbce5086492111aeb, -130),
    (0x8cbccc096f5088cc, -103), (0xd1b71758e219652c, -77), (0x9c40000000000000, -50), (0xe8d4a51000000000, -24),
    (0xad78ebc5ac620000, 3), (0x813f3978f8940984, 30), (0xc097ce7bc90715b3, 56), (0x8f7e32ce7bea5c70, 83),
    (0xd5d238a4abe98068, 109), (0x9f4f2726179a2245, 136), (0xed63a231d4c4fb27, 162), (0xb0de65388cc8ada8, 189),
    (0x83c7088e1aab65db, 216), (0xc45d1df942711d9a, 242), (0x924d692ca61be758, 269), (0xda01ee641a708dea, 295),
    (0xa26da3999aef774a, 322), (0xf209787bb47d6b85, 348), (0xb454e4a179dd1877, 375), (0x865b86925b9bc5c2, 402),
    (0xc83553c5c8965d3d, 428), (0x952ab45cfa97a0b3, 455), (0xde469fbd99a05fe3, 481), (0xa59bc234db398c25, 508),
    (0xf6c69a72a3989f5c, 534), (0xb7dcbf5354e9bece, 561), (0x88fcf317f22241e2, 588), (0xcc20ce9bd35c78a5, 614),
    (0x98165af37b2153df, 641), (0xe2a0b5dc971f303a, 667), (0xa8d9d1535ce3b396, 694), (0xfb9b7cd9a4a7443c, 720),
    (0xbb764c4ca7a44410, 747), (0x8bab8eefb6409c1a, 774), (0xd01fef10a657842c, 800), (0x9b10a4e5e9913129, 827),
    (0xe7109bfba19c0c9d, 853), (0xac2820d9623bf429, 880), (0x80444b5e7aa7cf85, 907), (0xbf21e44003acdd2d, 933),
    (0x8e679c2f5e44ff8f, 960), (0xd433179d9c8cb841, 986), (0x9e19db92b4e31ba9, 1013), (0xeb96bf6ebadf77d9, 1039),
    (0xaf87023b9bf0ee6b, 1066),
];

/// Product of two numbers with 64 bits, rounded.
fn times(a: (u64, i32), b: (u64, i32)) -> (u64, i32) {
    (((a.0 as u128 * b.0 as u128 + (1 << 63)) >> 64) as u64, a.1 + b.1 + 64)
}
/// All bits at the left.
fn full(f: u64, e: i32) -> (u64, i32) {
    let n = f.leading_zeros();
    (f << n, e - n as i32)
}
/// Digits of a number above zero, how many there are, and the power of ten of the last one.
pub fn digits(v: f64) -> ([u8; 20], usize, i32) {
    const HIDDEN: u64 = 1 << 52;
    let (part, e) = (v.to_bits() & (HIDDEN - 1), (v.to_bits() >> 52 & 0x7ff) as i32);
    let (f, e) = if e == 0 { (part, -1074) } else { (part | HIDDEN, e - 1075) };
    // Everything between these two reads back as this number.
    let high = full(2 * f + 1, e - 1);
    let step = if f == HIDDEN { 2 } else { 1 };
    let low = (((f << step) - 1) << (e - step - high.1), high.1);
    // A power of ten that brings the exponent between -60 and -32.
    let mut i = ((-(high.1 + 87) as f64 * 0.30102999566398114) as i32 + 348) / 8;
    let ten = loop {
        let p = POWERS[i as usize];
        match high.1 + p.1 + 64 {
            ..-60 => i += 1,
            -32.. => i -= 1,
            _ => break p,
        }
    };
    let (at, high, low) = (times(full(f, e), ten).0, times(high, ten), times(low, ten).0 + 1);
    let (shift, high) = (-high.1, high.0 - 1);
    // How far the number and the lower end are from the upper end.
    let (mut far, mut most) = (high - at, high - low);
    let (mut whole, mut rest) = (high >> shift, high & ((1 << shift) - 1));
    let (mut out, mut n, mut k) = ([0; 20], 0, 348 - 8 * i);
    let mut unit = 1_000_000_000;
    for kappa in (0..10).rev() {
        let d = whole / unit;
        if d != 0 || n != 0 {
            (out[n], n) = (b'0' + d as u8, n + 1);
        }
        whole -= d * unit;
        let left = (whole << shift) + rest;
        if left <= most {
            closer(&mut out[n - 1], most, left, unit << shift, far);
            return (out, n, k + kappa);
        }
        unit /= 10;
    }
    loop {
        (rest, most, far, k) = (rest * 10, most * 10, far.wrapping_mul(10), k - 1);
        let d = rest >> shift;
        if d != 0 || n != 0 {
            (out[n], n) = (b'0' + d as u8, n + 1);
        }
        rest &= (1 << shift) - 1;
        if rest < most {
            closer(&mut out[n - 1], most, rest, 1 << shift, far);
            return (out, n, k);
        }
    }
}
/// Lowers the last digit while that comes closer to the number.
fn closer(last: &mut u8, most: u64, mut left: u64, unit: u64, far: u64) {
    while left < far && most - left >= unit && (left + unit < far || far - left > left + unit - far) {
        *last -= 1;
        left += unit;
    }
}

#[cfg(test)]
mod tests {
    /// What Valkey 9.2.2 writes.
    #[test]
    fn as_valkey_writes_them() {
        let all = [
            (0.1, "0.1"),
            (0.4708243446584712, "0.47082434465847123"),
            (0.1318320038950931, "0.13183200389509309"),
            (3.14159, "3.14159"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e+308"),
            (f64::MIN_POSITIVE, "2.2250738585072014e-308"),
            (1e21, "1e+21"),
            (1.0 / 3.0, "0.3333333333333333"),
        ];
        for (v, text) in all {
            assert_eq!(String::from_utf8(crate::text::show_text(v)).unwrap(), text);
        }
    }
    /// Whatever is written reads back as the same number.
    #[test]
    fn reads_back() {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..200_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let v = f64::from_bits(x);
            if v.is_finite() {
                let t = String::from_utf8(crate::text::show_text(v)).unwrap();
                assert_eq!(t.parse::<f64>().unwrap().to_bits(), v.to_bits(), "{t}");
            }
        }
    }
}

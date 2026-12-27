//! Exact arithmetic for the reference model: a small sign-magnitude big integer and exact rationals
//! (floats decompose exactly into m * 2^e).
use std::cmp::Ordering;

#[derive(Clone, PartialEq, Eq, Debug, Hash, serde::Serialize, serde::Deserialize)]
pub struct Big {
    pub neg: bool,
    pub mag: Vec<u32>, // little endian, no trailing zero limbs; zero = empty, neg = false
}

fn trim(v: &mut Vec<u32>) {
    while v.last() == Some(&0) {
        v.pop();
    }
}

fn cmp_mag(a: &[u32], b: &[u32]) -> Ordering {
    if a.len() != b.len() {
        return a.len().cmp(&b.len());
    }
    for i in (0..a.len()).rev() {
        if a[i] != b[i] {
            return a[i].cmp(&b[i]);
        }
    }
    Ordering::Equal
}

fn add_mag(a: &[u32], b: &[u32]) -> Vec<u32> {
    let n = a.len().max(b.len());
    let mut r = Vec::with_capacity(n + 1);
    let mut c = 0u64;
    for i in 0..n {
        let s = *a.get(i).unwrap_or(&0) as u64 + *b.get(i).unwrap_or(&0) as u64 + c;
        r.push(s as u32);
        c = s >> 32;
    }
    if c > 0 {
        r.push(c as u32);
    }
    trim(&mut r);
    r
}

/// a - b, requires |a| >= |b|
fn sub_mag(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut r = Vec::with_capacity(a.len());
    let mut borrow = 0i64;
    for i in 0..a.len() {
        let mut d = a[i] as i64 - *b.get(i).unwrap_or(&0) as i64 - borrow;
        if d < 0 {
            d += 1 << 32;
            borrow = 1;
        } else {
            borrow = 0;
        }
        r.push(d as u32);
    }
    trim(&mut r);
    r
}

fn mul_mag(a: &[u32], b: &[u32]) -> Vec<u32> {
    if a.is_empty() || b.is_empty() {
        return vec![];
    }
    let mut r = vec![0u32; a.len() + b.len()];
    for (i, &x) in a.iter().enumerate() {
        let mut c = 0u64;
        for (j, &y) in b.iter().enumerate() {
            let t = r[i + j] as u64 + x as u64 * y as u64 + c;
            r[i + j] = t as u32;
            c = t >> 32;
        }
        let mut k = i + b.len();
        while c > 0 {
            let t = r[k] as u64 + c;
            r[k] = t as u32;
            c = t >> 32;
            k += 1;
        }
    }
    trim(&mut r);
    r
}

fn bitlen(a: &[u32]) -> usize {
    match a.last() {
        None => 0,
        Some(&top) => (a.len() - 1) * 32 + (32 - top.leading_zeros() as usize),
    }
}

fn bit(a: &[u32], i: usize) -> bool {
    a.get(i / 32).is_some_and(|w| (w >> (i % 32)) & 1 == 1)
}

fn shl_mag(a: &[u32], n: usize) -> Vec<u32> {
    if a.is_empty() {
        return vec![];
    }
    let (w, b) = (n / 32, n % 32);
    let mut r = vec![0u32; w];
    let mut c = 0u32;
    for &x in a {
        if b == 0 {
            r.push(x);
        } else {
            r.push((x << b) | c);
            c = x >> (32 - b);
        }
    }
    if c > 0 {
        r.push(c);
    }
    trim(&mut r);
    r
}

fn divrem_mag(a: &[u32], d: &[u32]) -> (Vec<u32>, Vec<u32>) {
    assert!(!d.is_empty(), "division by zero in model");
    if cmp_mag(a, d) == Ordering::Less {
        return (vec![], a.to_vec());
    }
    let n = bitlen(a);
    let mut q = vec![0u32; a.len()];
    let mut r: Vec<u32> = vec![];
    for i in (0..n).rev() {
        r = shl_mag(&r, 1);
        if bit(a, i) {
            if r.is_empty() {
                r.push(1);
            } else {
                r[0] |= 1;
            }
        }
        if cmp_mag(&r, d) != Ordering::Less {
            r = sub_mag(&r, d);
            q[i / 32] |= 1 << (i % 32);
        }
    }
    trim(&mut q);
    (q, r)
}

impl Big {
    pub fn zero() -> Big {
        Big { neg: false, mag: vec![] }
    }
    fn mk(neg: bool, mut mag: Vec<u32>) -> Big {
        trim(&mut mag);
        let neg = neg && !mag.is_empty();
        Big { neg, mag }
    }
    pub fn from_u128(v: u128) -> Big {
        Big::mk(false, vec![v as u32, (v >> 32) as u32, (v >> 64) as u32, (v >> 96) as u32])
    }
    pub fn from_i128(v: i128) -> Big {
        let mut b = Big::from_u128(v.unsigned_abs());
        b.neg = v < 0;
        Big::mk(b.neg, b.mag)
    }
    pub fn from_i64(v: i64) -> Big {
        Big::from_i128(v as i128)
    }
    pub fn is_zero(&self) -> bool {
        self.mag.is_empty()
    }
    pub fn neg(&self) -> Big {
        Big::mk(!self.neg, self.mag.clone())
    }
    pub fn abs(&self) -> Big {
        Big::mk(false, self.mag.clone())
    }
    pub fn add(&self, o: &Big) -> Big {
        if self.neg == o.neg {
            return Big::mk(self.neg, add_mag(&self.mag, &o.mag));
        }
        match cmp_mag(&self.mag, &o.mag) {
            Ordering::Less => Big::mk(o.neg, sub_mag(&o.mag, &self.mag)),
            _ => Big::mk(self.neg, sub_mag(&self.mag, &o.mag)),
        }
    }
    pub fn sub(&self, o: &Big) -> Big {
        self.add(&o.neg())
    }
    pub fn mul(&self, o: &Big) -> Big {
        Big::mk(self.neg != o.neg, mul_mag(&self.mag, &o.mag))
    }
    /// quotient truncated toward zero, remainder with the sign of the dividend
    pub fn divrem(&self, d: &Big) -> (Big, Big) {
        let (q, r) = divrem_mag(&self.mag, &d.mag);
        (Big::mk(self.neg != d.neg, q), Big::mk(self.neg, r))
    }
    pub fn shl(&self, n: usize) -> Big {
        Big::mk(self.neg, shl_mag(&self.mag, n))
    }
    pub fn pow10(n: u32) -> Big {
        let mut r = Big::from_u128(1);
        let ten = Big::from_u128(10);
        for _ in 0..n {
            r = r.mul(&ten);
        }
        r
    }
    pub fn pow2(n: usize) -> Big {
        Big::from_u128(1).shl(n)
    }
    pub fn bits(&self) -> usize {
        bitlen(&self.mag)
    }
    /// -2^(b-1) <= v < 2^(b-1)
    pub fn fits_signed(&self, b: usize) -> bool {
        let lim = Big::pow2(b - 1);
        if self.neg {
            cmp_mag(&self.mag, &lim.mag) != Ordering::Greater
        } else {
            cmp_mag(&self.mag, &lim.mag) == Ordering::Less
        }
    }
    pub fn fits_unsigned(&self, b: usize) -> bool {
        !self.neg && self.bits() <= b
    }
    pub fn fits_int(&self, bits: usize, signed: bool) -> bool {
        if signed {
            self.fits_signed(bits)
        } else {
            self.fits_unsigned(bits)
        }
    }
    /// two's complement little-endian bytes (wraps to `n` bytes)
    pub fn to_le_bytes(&self, n: usize) -> Vec<u8> {
        let mut bytes: Vec<u8> = (0..n).map(|i| (self.mag.get(i / 4).copied().unwrap_or(0) >> ((i % 4) * 8)) as u8).collect();
        if self.neg {
            // invert and add one
            let mut carry = 1u16;
            for b in bytes.iter_mut() {
                let v = (!*b) as u16 + carry;
                *b = v as u8;
                carry = v >> 8;
            }
        }
        bytes
    }
    pub fn from_le_bytes(b: &[u8], signed: bool) -> Big {
        let negative = signed && b.last().is_some_and(|x| x & 0x80 != 0);
        let mut bytes = b.to_vec();
        if negative {
            let mut carry = 1u16;
            for x in bytes.iter_mut() {
                let v = (!*x) as u16 + carry;
                *x = v as u8;
                carry = v >> 8;
            }
        }
        let mut mag = vec![0u32; bytes.len().div_ceil(4)];
        for (i, x) in bytes.iter().enumerate() {
            mag[i / 4] |= (*x as u32) << ((i % 4) * 8);
        }
        Big::mk(negative, mag)
    }
    pub fn parse(s: &str) -> Option<Big> {
        let (neg, d) = match s.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };
        if d.is_empty() || !d.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let mut r = Big::zero();
        let ten = Big::from_u128(10);
        for c in d.bytes() {
            r = r.mul(&ten).add(&Big::from_u128((c - b'0') as u128));
        }
        Some(Big::mk(neg, r.mag))
    }
    pub fn to_i128(&self) -> Option<i128> {
        if self.bits() > 127 {
            return None;
        }
        let mut v: i128 = 0;
        for (i, w) in self.mag.iter().enumerate() {
            v |= (*w as i128) << (32 * i);
        }
        Some(if self.neg { -v } else { v })
    }
}

impl std::fmt::Display for Big {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.is_zero() {
            return write!(f, "0");
        }
        let mut digits = vec![];
        let mut cur = self.mag.clone();
        let billion = [1_000_000_000u32];
        while !cur.is_empty() {
            let (q, r) = divrem_mag(&cur, &billion);
            digits.push(r.first().copied().unwrap_or(0));
            cur = q;
        }
        let mut s = String::new();
        if self.neg {
            s.push('-');
        }
        s.push_str(&digits.last().unwrap().to_string());
        for d in digits.iter().rev().skip(1) {
            s.push_str(&format!("{:09}", d));
        }
        write!(f, "{s}")
    }
}

impl Ord for Big {
    fn cmp(&self, o: &Big) -> Ordering {
        match (self.neg, o.neg) {
            (false, true) => Ordering::Greater,
            (true, false) => Ordering::Less,
            (false, false) => cmp_mag(&self.mag, &o.mag),
            (true, true) => cmp_mag(&o.mag, &self.mag),
        }
    }
}
impl PartialOrd for Big {
    fn partial_cmp(&self, o: &Big) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

/// decimal text of `unscaled / 10^scale` as ClickHouse prints it (no trailing zeros)
pub fn dec_text(u: &Big, scale: u32) -> String {
    let s = u.abs().to_string();
    let scale = scale as usize;
    let (ip, fp) = if s.len() > scale { (s[..s.len() - scale].to_string(), s[s.len() - scale..].to_string()) } else { ("0".to_string(), format!("{}{}", "0".repeat(scale - s.len()), s)) };
    let fp = fp.trim_end_matches('0');
    let mut r = String::new();
    if u.neg {
        r.push('-');
    }
    r.push_str(&ip);
    if !fp.is_empty() {
        r.push('.');
        r.push_str(fp);
    }
    r
}

/// An extended real number for comparisons.
#[derive(Clone, Debug, PartialEq)]
pub enum Num {
    NaN,
    PosInf,
    NegInf,
    /// num / den, den > 0
    Fin(Big, Big),
}

impl Num {
    pub fn int(v: Big) -> Num {
        Num::Fin(v, Big::from_u128(1))
    }
    pub fn dec(u: &Big, scale: u32) -> Num {
        Num::Fin(u.clone(), Big::pow10(scale))
    }
    pub fn f64(x: f64) -> Num {
        if x.is_nan() {
            return Num::NaN;
        }
        if x.is_infinite() {
            return if x > 0.0 { Num::PosInf } else { Num::NegInf };
        }
        let bits = x.to_bits();
        let neg = bits >> 63 == 1;
        let exp = ((bits >> 52) & 0x7ff) as i64;
        let frac = bits & ((1u64 << 52) - 1);
        let (m, e) = if exp == 0 { (frac, -1074i64) } else { (frac | (1u64 << 52), exp - 1075) };
        let mut mb = Big::from_u128(m as u128);
        if neg {
            mb = mb.neg();
        }
        if e >= 0 {
            Num::Fin(mb.shl(e as usize), Big::from_u128(1))
        } else {
            Num::Fin(mb, Big::pow2((-e) as usize))
        }
    }
    pub fn is_integer(&self) -> bool {
        match self {
            Num::Fin(n, d) => n.divrem(d).1.is_zero(),
            _ => false,
        }
    }
    /// truncated toward zero
    pub fn trunc(&self) -> Option<Big> {
        match self {
            Num::Fin(n, d) => Some(n.divrem(d).0),
            _ => None,
        }
    }
    /// value * 10^s truncated toward zero, and whether that lost digits
    pub fn scaled_trunc(&self, s: u32) -> Option<(Big, bool)> {
        match self {
            Num::Fin(n, d) => {
                let (q, r) = n.mul(&Big::pow10(s)).divrem(d);
                Some((q, !r.is_zero()))
            }
            _ => None,
        }
    }
}

/// None when either side is NaN (every ordered comparison is false)
pub fn num_cmp(a: &Num, b: &Num) -> Option<Ordering> {
    use Num::*;
    match (a, b) {
        (NaN, _) | (_, NaN) => None,
        (PosInf, PosInf) | (NegInf, NegInf) => Some(Ordering::Equal),
        (PosInf, _) | (_, NegInf) => Some(Ordering::Greater),
        (NegInf, _) | (_, PosInf) => Some(Ordering::Less),
        (Fin(an, ad), Fin(bn, bd)) => Some(an.mul(bd).cmp(&bn.mul(ad))),
    }
}

/// exact value of a decimal/scientific literal such as `-1.25e-3` (ClickHouse text of Int/Decimal)
pub fn parse_exact(s: &str) -> Option<Num> {
    let s = s.trim();
    match s {
        "inf" | "+inf" => return Some(Num::PosInf),
        "-inf" => return Some(Num::NegInf),
        "nan" | "-nan" | "+nan" => return Some(Num::NaN),
        _ => {}
    }
    let (mant, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (neg, m) = match mant.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, mant.strip_prefix('+').unwrap_or(mant)),
    };
    let (ip, fp) = match m.find('.') {
        Some(i) => (&m[..i], &m[i + 1..]),
        None => (m, ""),
    };
    if ip.is_empty() && fp.is_empty() {
        return None;
    }
    let digits = format!("{}{}", ip, fp);
    let mut n = Big::parse(if digits.is_empty() { "0" } else { &digits })?;
    if neg {
        n = n.neg();
    }
    let e = exp - fp.len() as i32;
    Some(if e >= 0 { Num::Fin(n.mul(&Big::pow10(e as u32)), Big::from_u128(1)) } else { Num::Fin(n, Big::pow10((-e) as u32)) })
}

/// correctly rounded f64 of an exact value (via a decimal string, which Rust parses correctly rounded)
pub fn to_f64(n: &Num) -> f64 {
    match n {
        Num::NaN => f64::NAN,
        Num::PosInf => f64::INFINITY,
        Num::NegInf => f64::NEG_INFINITY,
        Num::Fin(num, den) => {
            // den is 10^k or 2^k: produce enough digits
            let (q, r) = num.abs().divrem(den);
            let mut s = q.to_string();
            if !r.is_zero() {
                // 1100 fractional digits are exact for any den = 2^k, k <= 1100 and plenty for 10^k
                let (f, _) = r.mul(&Big::pow10(1100)).divrem(den);
                let fs = f.to_string();
                s.push('.');
                s.push_str(&"0".repeat(1100 - fs.len()));
                s.push_str(&fs);
            }
            let v: f64 = s.parse().unwrap();
            if num.neg { -v } else { v }
        }
    }
}

pub fn to_f32(n: &Num) -> f32 {
    match n {
        Num::Fin(num, den) => {
            let (q, r) = num.abs().divrem(den);
            let mut s = q.to_string();
            if !r.is_zero() {
                let (f, _) = r.mul(&Big::pow10(1100)).divrem(den);
                let fs = f.to_string();
                s.push('.');
                s.push_str(&"0".repeat(1100 - fs.len()));
                s.push_str(&fs);
            }
            let v: f32 = s.parse().unwrap();
            if num.neg { -v } else { v }
        }
        _ => to_f64(n) as f32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn basics() {
        let a = Big::parse("-123456789012345678901234567890").unwrap();
        assert_eq!(a.to_string(), "-123456789012345678901234567890");
        let b = Big::parse("987654321").unwrap();
        let (q, r) = a.divrem(&b);
        assert_eq!(q.mul(&b).add(&r), a);
        assert_eq!(dec_text(&Big::from_i64(-5), 2), "-0.05");
        assert_eq!(dec_text(&Big::from_i64(150), 2), "1.5");
        assert_eq!(Big::from_i64(-1).to_le_bytes(2), vec![0xff, 0xff]);
        assert_eq!(Big::from_le_bytes(&[0xff, 0xff], true), Big::from_i64(-1));
        assert!(Big::from_i64(-128).fits_signed(8));
        assert!(!Big::from_i64(128).fits_signed(8));
        assert_eq!(num_cmp(&Num::f64(0.1), &parse_exact("0.1").unwrap()), Some(Ordering::Greater));
        assert_eq!(to_f64(&parse_exact("0.1").unwrap()), 0.1);
        assert_eq!(to_f64(&Num::f64(1e-310)), 1e-310);
    }
}

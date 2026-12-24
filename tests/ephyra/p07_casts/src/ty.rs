//! ClickHouse data types and typed values: generation (valid by construction), SQL rendering and a
//! Rust model of `toString` for scalar types.
use crate::model::{dec_text, Big, Num};
use ephyra::Source;
use serde::{Deserialize, Serialize};

pub const TZS: &[&str] = &["UTC", "Asia/Kolkata", "America/New_York", "Australia/Lord_Howe", "Pacific/Chatham", "Europe/Moscow", "America/St_Johns"];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Ty {
    Int { bits: u16, signed: bool },
    F32,
    F64,
    Bool,
    /// precision, scale
    Dec(u8, u8),
    Str,
    FStr(u8),
    Date,
    Date32,
    /// time zone index into TZS (None = no explicit zone)
    DateTime(Option<u8>),
    DateTime64(u8, Option<u8>),
    Uuid,
    Ipv4,
    Ipv6,
    /// Enum8/Enum16: (name, value) pairs
    Enum(bool, Vec<(String, i16)>),
    Time,
    Time64(u8),
    Array(Box<Ty>),
    Tuple(Vec<Ty>, bool),
    Map(Box<Ty>, Box<Ty>),
    Nullable(Box<Ty>),
    LowCard(Box<Ty>),
    Variant(Vec<Ty>),
    Dynamic(u8),
    Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Val {
    Int(Big),
    F32(u32),
    F64(u64),
    Bool(bool),
    /// unscaled
    Dec(Big),
    Bytes(Vec<u8>),
    /// days since epoch
    Days(i32),
    /// seconds (DateTime, Time) or ticks (DateTime64, Time64)
    Ticks(i64),
    /// high and low halves
    Uuid((u64, u64)),
    Ip4(u32),
    Ip6([u8; 16]),
    Enum(usize),
    List(Vec<Val>),
    Pairs(Vec<(Val, Val)>),
    Null,
    /// variant member index or Dynamic inner type, value
    Var(usize, Box<Val>),
    Dyn(Box<Ty>, Box<Val>),
    JsonText(String),
}

pub fn dec_width(p: u8) -> u16 {
    match p {
        0..=9 => 32,
        10..=18 => 64,
        19..=38 => 128,
        39..=76 => 256,
        _ => 512,
    }
}
pub fn width_maxp(w: u16) -> u8 {
    match w {
        32 => 9,
        64 => 18,
        128 => 38,
        256 => 76,
        _ => 153,
    }
}

impl Ty {
    pub fn name(&self) -> String {
        match self {
            Ty::Int { bits, signed } => format!("{}Int{}", if *signed { "" } else { "U" }, bits),
            Ty::F32 => "Float32".into(),
            Ty::F64 => "Float64".into(),
            Ty::Bool => "Bool".into(),
            Ty::Dec(p, s) => format!("Decimal({p}, {s})"),
            Ty::Str => "String".into(),
            Ty::FStr(n) => format!("FixedString({n})"),
            Ty::Date => "Date".into(),
            Ty::Date32 => "Date32".into(),
            Ty::DateTime(None) => "DateTime".into(),
            Ty::DateTime(Some(z)) => format!("DateTime('{}')", TZS[*z as usize]),
            Ty::DateTime64(p, None) => format!("DateTime64({p})"),
            Ty::DateTime64(p, Some(z)) => format!("DateTime64({p}, '{}')", TZS[*z as usize]),
            Ty::Uuid => "UUID".into(),
            Ty::Ipv4 => "IPv4".into(),
            Ty::Ipv6 => "IPv6".into(),
            Ty::Enum(big, items) => {
                let parts: Vec<String> = items.iter().map(|(n, v)| format!("{} = {}", crate::sqlstr(n.as_bytes()), v)).collect();
                format!("Enum{}({})", if *big { 16 } else { 8 }, parts.join(", "))
            }
            Ty::Time => "Time".into(),
            Ty::Time64(p) => format!("Time64({p})"),
            Ty::Array(t) => format!("Array({})", t.name()),
            Ty::Tuple(ts, named) => {
                let parts: Vec<String> = ts.iter().enumerate().map(|(i, t)| if *named { format!("f{i} {}", t.name()) } else { t.name() }).collect();
                format!("Tuple({})", parts.join(", "))
            }
            Ty::Map(k, v) => format!("Map({}, {})", k.name(), v.name()),
            Ty::Nullable(t) => format!("Nullable({})", t.name()),
            Ty::LowCard(t) => format!("LowCardinality({})", t.name()),
            Ty::Variant(ts) => format!("Variant({})", ts.iter().map(|t| t.name()).collect::<Vec<_>>().join(", ")),
            Ty::Dynamic(0) => "Dynamic".into(),
            Ty::Dynamic(n) => format!("Dynamic(max_types={n})"),
            Ty::Json => "JSON".into(),
        }
    }
    pub fn is_scalar(&self) -> bool {
        !matches!(self, Ty::Array(_) | Ty::Tuple(..) | Ty::Map(..) | Ty::Nullable(_) | Ty::LowCard(_) | Ty::Variant(_) | Ty::Dynamic(_) | Ty::Json)
    }
    pub fn is_numeric(&self) -> bool {
        matches!(self, Ty::Int { .. } | Ty::F32 | Ty::F64 | Ty::Dec(..))
    }
    /// fixed-size in-memory value: reinterpretAsString applies
    pub fn fixed_size(&self) -> Option<usize> {
        Some(match self {
            Ty::Int { bits, .. } => *bits as usize / 8,
            Ty::F32 => 4,
            Ty::F64 => 8,
            Ty::Date => 2,
            Ty::Date32 => 4,
            Ty::DateTime(_) => 4,
            Ty::DateTime64(..) => 8,
            Ty::Uuid => 16,
            Ty::Ipv4 => 4,
            Ty::Dec(p, _) => dec_width(*p) as usize / 8,
            _ => return None,
        })
    }
    fn can_be_inside_nullable(&self) -> bool {
        !matches!(self, Ty::Array(_) | Ty::Tuple(..) | Ty::Map(..) | Ty::Nullable(_) | Ty::LowCard(_) | Ty::Variant(_) | Ty::Dynamic(_) | Ty::Json)
    }
    fn lc_ok(&self) -> bool {
        match self {
            Ty::Nullable(t) => t.lc_ok(),
            Ty::Str | Ty::FStr(_) | Ty::Date | Ty::Date32 | Ty::DateTime(_) | Ty::Int { .. } | Ty::F32 | Ty::F64 | Ty::Uuid | Ty::Ipv4 | Ty::Ipv6 => true,
            _ => false,
        }
    }
}

// ---------------------------------------------------------------- type generation

pub fn gen_int_ty(g: &mut Source) -> Ty {
    let bits = *g.pick(&[8u16, 16, 32, 64, 128, 256]);
    Ty::Int { bits, signed: g.bool() }
}

pub fn gen_dec_ty(g: &mut Source) -> Ty {
    let p = match g.int(0u8..=9) {
        0..=2 => g.int(1u8..=9),
        3..=5 => g.int(10u8..=18),
        6..=7 => g.int(19u8..=38),
        8 => g.int(39u8..=76),
        _ => g.int(77u8..=153),
    };
    let s = match g.int(0u8..=3) {
        0 => 0,
        1 => p,
        _ => g.int(0u8..=p),
    };
    Ty::Dec(p, s)
}

fn gen_enum(g: &mut Source) -> Ty {
    let big = g.bool_with(0.3);
    let n = g.int(1usize..=4);
    let names = ["a", "b", "x y", "it's", "\\", "é", "", "1", "-1", "null", "\"q\"", "a,b", "\t"];
    let mut items: Vec<(String, i16)> = vec![];
    for _ in 0..n {
        let nm = g.pick(&names).to_string();
        if items.iter().any(|(x, _)| *x == nm) {
            continue;
        }
        let v: i16 = if big { *g.pick(&[-32768i16, 32767, 0, 1, -1, 300, 1000]) } else { *g.pick(&[-128i16, 127, 0, 1, -1, 2, 42]) };
        if items.iter().any(|(_, y)| *y == v) {
            continue;
        }
        items.push((nm, v));
    }
    if items.is_empty() {
        items.push(("a".into(), 1));
    }
    Ty::Enum(big, items)
}

pub fn gen_scalar_ty(g: &mut Source) -> Ty {
    match g.int(0u32..=21) {
        0..=3 => gen_int_ty(g),
        4 => Ty::F32,
        5 => Ty::F64,
        6 => Ty::Bool,
        7..=9 => gen_dec_ty(g),
        10 => Ty::Str,
        11 => Ty::FStr(g.int(1u8..=6)),
        12 => Ty::Date,
        13 => Ty::Date32,
        14 => Ty::DateTime(if g.bool() { Some(g.int(0u8..=(TZS.len() as u8 - 1))) } else { None }),
        15 | 16 => Ty::DateTime64(g.int(0u8..=9), if g.bool_with(0.7) { Some(g.int(0u8..=(TZS.len() as u8 - 1))) } else { None }),
        17 => Ty::Uuid,
        18 => Ty::Ipv4,
        19 => Ty::Ipv6,
        20 => gen_enum(g),
        _ => {
            if g.bool() {
                Ty::Time
            } else {
                Ty::Time64(g.int(0u8..=9))
            }
        }
    }
}

pub fn gen_ty(g: &mut Source, depth: u32) -> Ty {
    if depth == 0 || g.bool_with(0.55) {
        return gen_scalar_ty(g);
    }
    match g.int(0u32..=8) {
        0 | 1 => Ty::Array(Box::new(gen_ty(g, depth - 1))),
        2 => {
            let n = g.int(1usize..=3);
            Ty::Tuple((0..n).map(|_| gen_ty(g, depth - 1)).collect(), g.bool())
        }
        3 => {
            let k = match g.int(0u32..=3) {
                0 => Ty::Str,
                1 => gen_int_ty(g),
                2 => Ty::Date,
                _ => Ty::LowCard(Box::new(Ty::Str)),
            };
            Ty::Map(Box::new(k), Box::new(gen_ty(g, depth - 1)))
        }
        4 => {
            let t = gen_scalar_ty(g);
            Ty::Nullable(Box::new(t))
        }
        5 => {
            let mut t = gen_scalar_ty(g);
            if !t.lc_ok() {
                t = Ty::Str;
            }
            if g.bool_with(0.3) {
                t = Ty::Nullable(Box::new(t));
            }
            Ty::LowCard(Box::new(t))
        }
        6 => gen_variant_ty(g, depth - 1),
        7 => Ty::Dynamic(*g.pick(&[0u8, 1, 2, 3])),
        _ => Ty::Json,
    }
}

pub fn gen_variant_ty(g: &mut Source, depth: u32) -> Ty {
    let n = g.int(1usize..=4);
    let mut ts: Vec<Ty> = vec![];
    for _ in 0..n {
        let t = if depth > 0 && g.bool_with(0.2) { Ty::Array(Box::new(gen_scalar_ty(g))) } else { gen_scalar_ty(g) };
        if ts.iter().any(|x| x.name() == t.name()) {
            continue;
        }
        ts.push(t);
    }
    Ty::Variant(ts)
}

// ---------------------------------------------------------------- value generation

fn rand_big(g: &mut Source, bits: usize, signed: bool) -> Big {
    let mut bytes = vec![0u8; bits / 8];
    for b in bytes.iter_mut() {
        *b = g.int(0u8..=255);
    }
    Big::from_le_bytes(&bytes, signed)
}

pub fn gen_int_val(g: &mut Source, bits: u16, signed: bool) -> Big {
    let b = bits as usize;
    let (lo, hi) = if signed { (Big::pow2(b - 1).neg(), Big::pow2(b - 1).sub(&Big::from_i64(1))) } else { (Big::zero(), Big::pow2(b).sub(&Big::from_i64(1))) };
    let one = Big::from_i64(1);
    let v = match g.int(0u32..=11) {
        0 => Big::zero(),
        1 => one.clone(),
        2 => lo.clone(),
        3 => hi.clone(),
        4 => lo.add(&one),
        5 => hi.sub(&one),
        6 | 7 => Big::from_i64(g.int(-130i64..=300)),
        8 => {
            let k = g.int(0usize..b);
            let p = Big::pow2(k);
            match g.int(0u32..=2) {
                0 => p,
                1 => p.sub(&one),
                _ => p.add(&one),
            }
        }
        9 => Big::pow10(g.int(0u32..=(b as u32 * 3 / 10))),
        _ => rand_big(g, b, signed),
    };
    let v = if signed && g.bool_with(0.3) { v.neg() } else { v };
    if v.fits_int(b, signed) {
        v
    } else if v.neg {
        lo
    } else {
        hi
    }
}

pub fn gen_f64(g: &mut Source) -> f64 {
    match g.int(0u32..=9) {
        0 => *g.pick(&[0.0, -0.0, 1.0, -1.0, f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MAX, f64::MIN, f64::MIN_POSITIVE, 5e-324, -5e-324, 0.1, 0.5, 1e16, 9007199254740992.0, 9007199254740993.0, 1.7976931348623157e308, 2.2250738585072009e-308]),
        1..=3 => g.f64_bits(),
        4..=5 => {
            let i = g.int(-1_000_000i64..=1_000_000) as f64;
            let d = *g.pick(&[1.0, 10.0, 100.0, 1000.0, 3.0, 7.0, 1e6, 1e-6]);
            i / d
        }
        6 => g.int(i64::MIN..=i64::MAX) as f64,
        7 => {
            let e = g.int(-320i32..=308);
            let m = g.int(1i64..=99999) as f64;
            (format!("{m}e{e}")).parse().unwrap()
        }
        _ => (g.int(-9007199254740995i64..=9007199254740995)) as f64,
    }
}

pub fn gen_f32(g: &mut Source) -> f32 {
    match g.int(0u32..=5) {
        0 => *g.pick(&[0.0f32, -0.0, 1.0, f32::NAN, f32::INFINITY, f32::NEG_INFINITY, f32::MAX, f32::MIN, f32::MIN_POSITIVE, 1e-45, 0.1, 16777216.0, 16777217.0]),
        1..=2 => g.f32_bits(),
        _ => gen_f64(g) as f32,
    }
}

pub fn gen_dec_val(g: &mut Source, p: u8, s: u8) -> Big {
    let lim = Big::pow10(p as u32);
    let one = Big::from_i64(1);
    let v = match g.int(0u32..=8) {
        0 => Big::zero(),
        1 => lim.sub(&one),
        2 => Big::pow10(s as u32),
        3 => Big::from_i64(g.int(-1000i64..=1000)),
        4 => Big::pow10(g.int(0u32..=(p as u32 - 1))),
        _ => {
            let k = g.int(1u32..=p as u32);
            let mut d = String::new();
            for i in 0..k {
                d.push((b'0' + g.int(if i == 0 { 1u8 } else { 0u8 }..=9)) as char);
            }
            Big::parse(&d).unwrap()
        }
    };
    // |v| < 10^p (the P range; values outside it do not parse from text)
    let v = if v.abs() >= lim { lim.sub(&one) } else { v };
    if g.bool_with(0.4) {
        v.neg()
    } else {
        v
    }
}

pub fn gen_bytes(g: &mut Source, max: usize) -> Vec<u8> {
    let n = g.int(0usize..=max);
    let mut v = vec![];
    for _ in 0..n {
        match g.int(0u32..=9) {
            0..=4 => v.push(*g.pick(b"abcxyz019 AZ")),
            5 => v.extend_from_slice(g.pick(&[&b"\t"[..], b"\n", b"\\", b"'", b"\"", b",", b";", b"\0", b"\r", b"{", b"}", b"[", b"]", b":", b"="])),
            6 => v.extend_from_slice(g.pick(&[&"é"[..], "日本", "😀", "\u{a0}", "\u{2028}"]).as_bytes()),
            7 => v.push(g.int(0x80u8..=0xff)),
            8 => v.extend_from_slice(g.pick(&[&b"NULL"[..], b"\\N", b"null", b"nan", b"inf", b"1", b"-0", b"true", b"1970-01-01", b"[1]", b"{}", b"()"])),
            _ => v.push(g.int(0u8..=0x1f)),
        }
    }
    v
}

const DATE_MAX: i32 = 65535; // Date: 1970-01-01 .. 2149-06-06
const DATE32_MIN: i32 = -25567; // 1900-01-01
const DATE32_MAX: i32 = 120529; // 2299-12-31

pub fn gen_days(g: &mut Source, lo: i32, hi: i32) -> i32 {
    match g.int(0u32..=5) {
        0 => lo,
        1 => hi,
        2 => 0,
        3 => *g.pick(&[59, 789, 10956, 11016, 18321, 19782, -1, -25508]).clamp(&lo, &hi),
        _ => g.int(lo..=hi),
    }
}

fn gen_secs(g: &mut Source) -> i64 {
    match g.int(0u32..=5) {
        0 => *g.pick(&[0i64, 4294967295, 1, 1700000000, 1604208600, 1604212200, 1616902200, 951782400]),
        1 => 1604208600 + g.int(-7200i64..=7200), // around a DST change
        _ => g.int(0i64..=4294967295),
    }
}

/// DateTime64 range: 1900-01-01 00:00:00 .. 2299-12-31 23:59:59.99999999
pub fn gen_ticks64(g: &mut Source, p: u8) -> i64 {
    let scale = 10i64.pow(p as u32);
    let lo = -2208988800i64;
    let hi = 10413791999i64;
    let secs = match g.int(0u32..=4) {
        0 => *g.pick(&[lo, hi, 0, -1, 1604208600]),
        1 => gen_secs(g),
        _ => g.int(lo..=hi),
    };
    let frac = if p == 0 { 0 } else { let r = g.int(0i64..scale); *g.pick(&[0, 1, scale - 1, r]) };
    // with p = 9 the upper limit of the range is lower: 2262-04-11 (Int64 nanoseconds)
    let secs = if p == 9 { secs.clamp(-9223372035, 9223372034) } else { secs };
    secs * scale + if secs < 0 { -frac } else { frac }
}

pub fn gen_val(g: &mut Source, t: &Ty) -> Val {
    match t {
        Ty::Int { bits, signed } => Val::Int(gen_int_val(g, *bits, *signed)),
        Ty::F32 => Val::F32(gen_f32(g).to_bits()),
        Ty::F64 => Val::F64(gen_f64(g).to_bits()),
        Ty::Bool => Val::Bool(g.bool()),
        Ty::Dec(p, s) => Val::Dec(gen_dec_val(g, *p, *s)),
        Ty::Str => Val::Bytes(gen_bytes(g, 8)),
        Ty::FStr(n) => Val::Bytes(gen_bytes(g, *n as usize).into_iter().take(*n as usize).collect()),
        Ty::Date => Val::Days(gen_days(g, 0, DATE_MAX)),
        Ty::Date32 => Val::Days(gen_days(g, DATE32_MIN, DATE32_MAX)),
        Ty::DateTime(_) => Val::Ticks(gen_secs(g)),
        Ty::DateTime64(p, _) => Val::Ticks(gen_ticks64(g, *p)),
        Ty::Uuid => Val::Uuid(match g.int(0u32..=3) {
            0 => (0, 0),
            1 => (u64::MAX, u64::MAX),
            _ => (g.int(0u64..=u64::MAX), g.int(0u64..=u64::MAX)),
        }),
        Ty::Ipv4 => Val::Ip4(match g.int(0u32..=3) {
            0 => *g.pick(&[0u32, u32::MAX, 0x7f000001, 0x01020304]),
            _ => g.int(0u32..=u32::MAX),
        }),
        Ty::Ipv6 => {
            let mut b = [0u8; 16];
            match g.int(0u32..=5) {
                0 => {
                    b[10] = 0xff;
                    b[11] = 0xff;
                    for x in &mut b[12..] {
                        *x = g.int(0u8..=255);
                    }
                }
                1 => {
                    for x in &mut b[12..] {
                        *x = g.int(0u8..=255);
                    }
                }
                2 => {
                    // sparse groups: zero runs of different lengths
                    for i in 0..8 {
                        if g.bool_with(0.4) {
                            b[2 * i] = g.int(0u8..=255);
                            b[2 * i + 1] = g.int(0u8..=255);
                        }
                    }
                }
                _ => {
                    for x in &mut b {
                        *x = g.int(0u8..=255);
                    }
                }
            }
            Val::Ip6(b)
        }
        Ty::Enum(_, items) => Val::Enum(g.index(items.len())),
        Ty::Time => Val::Ticks(match g.int(0u32..=3) {
            0 => *g.pick(&[0i64, 3599999, -3599999, 86399, -1, 1]),
            _ => g.int(-3599999i64..=3599999),
        }),
        Ty::Time64(p) => {
            let scale = 10i64.pow(*p as u32);
            let s = g.int(-3599999i64..=3599999);
            let f = if *p == 0 { 0 } else { g.int(0i64..scale) };
            Val::Ticks(s * scale + if s < 0 { -f } else { f })
        }
        Ty::Array(e) => {
            let r = g.int(0usize..=5); let n = *g.pick(&[0usize, 1, 2, 3, r]);
            Val::List((0..n).map(|_| gen_val(g, e)).collect())
        }
        Ty::Tuple(ts, _) => Val::List(ts.iter().map(|x| gen_val(g, x)).collect()),
        Ty::Map(k, v) => {
            let n = g.int(0usize..=3);
            let mut pairs: Vec<(Val, Val)> = vec![];
            for _ in 0..n {
                let kv = gen_val(g, k);
                if pairs.iter().any(|(x, _)| *x == kv) {
                    continue;
                }
                pairs.push((kv, gen_val(g, v)));
            }
            Val::Pairs(pairs)
        }
        Ty::Nullable(x) => {
            if g.bool_with(0.25) {
                Val::Null
            } else {
                gen_val(g, x)
            }
        }
        Ty::LowCard(x) => gen_val(g, x),
        Ty::Variant(ts) => {
            if g.bool_with(0.15) {
                Val::Null
            } else {
                let i = g.index(ts.len());
                Val::Var(i, Box::new(gen_val(g, &ts[i])))
            }
        }
        Ty::Dynamic(_) => {
            if g.bool_with(0.1) {
                Val::Null
            } else {
                let it = if g.bool_with(0.2) { Ty::Array(Box::new(gen_scalar_ty(g))) } else { gen_scalar_ty(g) };
                let v = gen_val(g, &it);
                Val::Dyn(Box::new(it), Box::new(v))
            }
        }
        Ty::Json => Val::JsonText(gen_json(g, 2)),
    }
}

fn json_str(g: &mut Source) -> String {
    let s = String::from_utf8_lossy(&gen_bytes(g, 5)).to_string();
    serde_json::to_string(&s).unwrap()
}

pub fn gen_json(g: &mut Source, depth: u32) -> String {
    let n = g.int(0usize..=4);
    // nested objects use other keys than the top level, so `a.b` never collides with `a: {b: ..}`
    let keys: &[&str] = if depth >= 2 { &["a", "b", "c", "a.b", "k k", "x", "_", "1", "é", "arr", "n"] } else { &["p", "q", "r s", "0"] };
    let mut parts = vec![];
    let mut used = vec![];
    for _ in 0..n {
        let k = *g.pick(keys);
        if used.contains(&k) {
            continue;
        }
        used.push(k);
        let v = gen_json_val(g, depth);
        parts.push(format!("{}:{}", serde_json::to_string(k).unwrap(), v));
    }
    format!("{{{}}}", parts.join(","))
}

fn gen_json_val(g: &mut Source, depth: u32) -> String {
    match g.int(0u32..=10) {
        0 => g.int(i64::MIN..=i64::MAX).to_string(),
        1 => g.int(-100i64..=100).to_string(),
        2 => (g.int(0u64..=u64::MAX)).to_string(),
        3 => {
            let f = gen_f64(g);
            if f.is_finite() { format!("{f:?}") } else { "1.5".into() }
        }
        4 => json_str(g),
        5 => g.pick(&["true", "false", "null"]).to_string(),
        6 if depth > 0 => gen_json(g, depth - 1),
        7 if depth > 0 => {
            let n = g.int(0usize..=3);
            let mut a = vec![];
            let homogeneous = g.bool();
            for _ in 0..n {
                a.push(if homogeneous { g.int(-5i64..=5).to_string() } else { gen_json_val(g, depth - 1) });
            }
            format!("[{}]", a.join(","))
        }
        8 => g.pick(&["\"2020-01-01\"", "\"2020-01-01 00:00:00\"", "\"00000000-0000-0000-0000-000000000000\"", "\"1.2.3.4\"", "\"1e3\"", "\"42\""]).to_string(),
        9 => format!("{}", g.int(-100000i64..=100000) as f64 / 100.0),
        _ => g.pick(&["0", "-0", "0.0", "1e308", "18446744073709551616", "-9223372036854775809", "1E2"]).to_string(),
    }
}

// ---------------------------------------------------------------- SQL rendering of values

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02X}")).collect()
}

pub fn uuid_text(u: (u64, u64)) -> String {
    let h = format!("{:016x}{:016x}", u.0, u.1);
    format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
}

/// A SQL expression of exactly type `t` with value `v`.
pub fn render(t: &Ty, v: &Val) -> String {
    let tn = t.name();
    match (t, v) {
        (_, Val::Null) => format!("CAST(NULL AS {tn})"),
        (Ty::Int { .. }, Val::Int(b)) => format!("CAST('{b}' AS {tn})"),
        (Ty::F32, Val::F32(bits)) => format!("reinterpretAsFloat32(unhex('{}'))", hex(&bits.to_le_bytes())),
        (Ty::F64, Val::F64(bits)) => format!("reinterpretAsFloat64(unhex('{}'))", hex(&bits.to_le_bytes())),
        (Ty::Bool, Val::Bool(b)) => format!("CAST({} AS Bool)", if *b { 1 } else { 0 }),
        (Ty::Dec(_, s), Val::Dec(u)) => format!("CAST('{}' AS {tn})", dec_text(u, *s as u32)),
        (Ty::Str, Val::Bytes(b)) => crate::sqlstr(b),
        (Ty::FStr(n), Val::Bytes(b)) => format!("toFixedString({}, {n})", crate::sqlstr(b)),
        (Ty::Date, Val::Days(d)) => format!("CAST(toUInt16({d}) AS Date)"),
        (Ty::Date32, Val::Days(d)) => format!("CAST(toInt32({d}) AS Date32)"),
        (Ty::DateTime(_), Val::Ticks(s)) => format!("CAST(toUInt32({s}) AS {tn})"),
        (Ty::DateTime64(p, _), Val::Ticks(x)) => format!("CAST(CAST('{}' AS Decimal128({p})) AS {tn})", dec_text(&Big::from_i64(*x), *p as u32)),
        (Ty::Uuid, Val::Uuid(u)) => format!("toUUID('{}')", uuid_text(*u)),
        (Ty::Ipv4, Val::Ip4(x)) => format!("CAST(toUInt32({x}) AS IPv4)"),
        (Ty::Ipv6, Val::Ip6(b)) => format!("toIPv6(IPv6NumToString(toFixedString(unhex('{}'), 16)))", hex(b)),
        (Ty::Enum(_, items), Val::Enum(i)) => format!("CAST({} AS {tn})", crate::sqlstr(items[*i].0.as_bytes())),
        (Ty::Time, Val::Ticks(s)) => format!("CAST(toInt32({s}) AS Time)"),
        (Ty::Time64(p), Val::Ticks(x)) => format!("CAST(CAST('{}' AS Decimal128({p})) AS {tn})", dec_text(&Big::from_i64(*x), *p as u32)),
        (Ty::Array(e), Val::List(xs)) => format!("CAST([{}] AS {tn})", xs.iter().map(|x| render(e, x)).collect::<Vec<_>>().join(", ")),
        (Ty::Tuple(ts, _), Val::List(xs)) => format!("CAST(tuple({}) AS {tn})", ts.iter().zip(xs).map(|(t, x)| render(t, x)).collect::<Vec<_>>().join(", ")),
        (Ty::Map(k, vt), Val::Pairs(ps)) => format!("CAST(map({}) AS {tn})", ps.iter().map(|(a, b)| format!("{}, {}", render(k, a), render(vt, b))).collect::<Vec<_>>().join(", ")),
        (Ty::Nullable(x), _) => format!("CAST({} AS {tn})", render(x, v)),
        (Ty::LowCard(x), _) => format!("CAST({} AS {tn})", render(x, v)),
        (Ty::Variant(ts), Val::Var(i, x)) => format!("CAST({} AS {tn})", render(&ts[*i], x)),
        (Ty::Dynamic(_), Val::Dyn(it, x)) => format!("CAST({} AS {tn})", render(it, x)),
        (Ty::Json, Val::JsonText(s)) => format!("CAST({} AS JSON)", crate::sqlstr(s.as_bytes())),
        _ => panic!("render: value {v:?} does not fit type {tn}"),
    }
}

// ---------------------------------------------------------------- model of toString for scalars

fn civil(days: i64) -> (i64, u32, u32) {
    // Howard Hinnant's days_from_civil inverse
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

pub fn date_text(days: i64) -> String {
    let (y, m, d) = civil(days);
    format!("{y:04}-{m:02}-{d:02}")
}

pub fn datetime_text(secs: i64) -> String {
    let days = secs.div_euclid(86400);
    let r = secs.rem_euclid(86400);
    format!("{} {:02}:{:02}:{:02}", date_text(days), r / 3600, (r / 60) % 60, r % 60)
}

pub fn ipv6_text(b: &[u8; 16]) -> String {
    let w: Vec<u16> = (0..8).map(|i| u16::from_be_bytes([b[2 * i], b[2 * i + 1]])).collect();
    let dotted = |x: &[u8]| format!("{}.{}.{}.{}", x[0], x[1], x[2], x[3]);
    if w[..5].iter().all(|x| *x == 0) && w[5] == 0xffff {
        return format!("::ffff:{}", dotted(&b[12..]));
    }
    if w[..6].iter().all(|x| *x == 0) && !(w[6] == 0 && w[7] <= 1) {
        return format!("::{}", dotted(&b[12..]));
    }
    // longest run of zero groups (length >= 2; the first one on ties)
    let (mut best, mut best_len) = (usize::MAX, 0);
    let mut i = 0;
    while i < 8 {
        if w[i] == 0 {
            let s = i;
            while i < 8 && w[i] == 0 {
                i += 1;
            }
            if i - s > best_len {
                best = s;
                best_len = i - s;
            }
        } else {
            i += 1;
        }
    }
    let g = |r: &[u16]| r.iter().map(|x| format!("{x:x}")).collect::<Vec<_>>().join(":");
    if best_len >= 2 {
        format!("{}::{}", g(&w[..best]), g(&w[best + best_len..]))
    } else {
        g(&w)
    }
}

/// what `toString(x)` must print for a scalar of a type the model knows. `Some(Expect::Float)` for floats:
/// compared by parsing.
pub enum Expect {
    Text(Vec<u8>),
    F64(f64),
    F32(f32),
    Unknown,
}

pub fn expect_text(t: &Ty, v: &Val) -> Expect {
    let s = |x: String| Expect::Text(x.into_bytes());
    match (t, v) {
        (Ty::Int { .. }, Val::Int(b)) => s(b.to_string()),
        (Ty::F64, Val::F64(b)) => Expect::F64(f64::from_bits(*b)),
        (Ty::F32, Val::F32(b)) => Expect::F32(f32::from_bits(*b)),
        (Ty::Bool, Val::Bool(b)) => s(b.to_string()),
        (Ty::Dec(_, sc), Val::Dec(u)) => s(dec_text(u, *sc as u32)),
        (Ty::Str, Val::Bytes(b)) => Expect::Text(b.clone()),
        (Ty::FStr(n), Val::Bytes(b)) => {
            // toString/CAST to String of a FixedString drops the trailing null bytes (observed; CAST
            // back pads them again, so the text round trip is lossless)
            let mut x = b.clone();
            x.resize(*n as usize, 0);
            while x.last() == Some(&0) {
                x.pop();
            }
            Expect::Text(x)
        }
        (Ty::Date | Ty::Date32, Val::Days(d)) => s(date_text(*d as i64)),
        (Ty::DateTime(z), Val::Ticks(x)) if z.is_none() || *z == Some(0) => s(datetime_text(*x)),
        (Ty::DateTime64(p, z), Val::Ticks(x)) if z.is_none() || *z == Some(0) => {
            let sc = 10i64.pow(*p as u32);
            let secs = x.div_euclid(sc);
            let fr = x.rem_euclid(sc);
            if *p == 0 { s(datetime_text(secs)) } else { s(format!("{}.{:0w$}", datetime_text(secs), fr, w = *p as usize)) }
        }
        (Ty::Uuid, Val::Uuid(u)) => s(uuid_text(*u)),
        (Ty::Ipv4, Val::Ip4(x)) => s(format!("{}.{}.{}.{}", x >> 24, (x >> 16) & 255, (x >> 8) & 255, x & 255)),
        (Ty::Ipv6, Val::Ip6(b)) => s(ipv6_text(b)),
        (Ty::Enum(_, items), Val::Enum(i)) => Expect::Text(items[*i].0.clone().into_bytes()),
        _ => Expect::Unknown,
    }
}

pub fn is_temporal_utc(t: &Ty) -> bool {
    matches!(t, Ty::Date | Ty::Date32 | Ty::DateTime(Some(0)) | Ty::DateTime64(_, Some(0)))
}

/// seconds since the epoch (UTC) of a Date/Date32/DateTime('UTC')/DateTime64(p, 'UTC') value
pub fn temporal_of(t: &Ty, v: &Val) -> Option<Num> {
    Some(match (t, v) {
        (Ty::Date | Ty::Date32, Val::Days(d)) => Num::int(Big::from_i64(*d as i64 * 86400)),
        (Ty::DateTime(Some(0)), Val::Ticks(x)) => Num::int(Big::from_i64(*x)),
        (Ty::DateTime64(p, Some(0)), Val::Ticks(x)) => Num::dec(&Big::from_i64(*x), *p as u32),
        _ => return None,
    })
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// `YYYY-MM-DD` or `YYYY-MM-DD hh:mm:ss[.frac]` (UTC) as seconds since the epoch
pub fn parse_temporal(s: &str) -> Option<Num> {
    let s = s.trim();
    if s.len() < 10 {
        return None;
    }
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let m: i64 = s.get(5..7)?.parse().ok()?;
    let d: i64 = s.get(8..10)?.parse().ok()?;
    let mut secs = days_from_civil(y, m, d) * 86400;
    if s.len() == 10 {
        return Some(Num::int(Big::from_i64(secs)));
    }
    let hh: i64 = s.get(11..13)?.parse().ok()?;
    let mi: i64 = s.get(14..16)?.parse().ok()?;
    let ss: i64 = s.get(17..19)?.parse().ok()?;
    secs += hh * 3600 + mi * 60 + ss;
    let frac = s.get(20..).unwrap_or("");
    let p = frac.len() as u32;
    let f: i64 = if frac.is_empty() { 0 } else { frac.parse().ok()? };
    let ticks = Big::from_i64(secs).mul(&Big::pow10(p)).add(&Big::from_i64(f));
    Some(Num::dec(&ticks, p))
}

/// exact numeric value of a numeric scalar
pub fn num_of(t: &Ty, v: &Val) -> Option<Num> {
    Some(match (t, v) {
        (Ty::Int { .. }, Val::Int(b)) => Num::int(b.clone()),
        (Ty::F32, Val::F32(b)) => Num::f64(f32::from_bits(*b) as f64),
        (Ty::F64, Val::F64(b)) => Num::f64(f64::from_bits(*b)),
        (Ty::Dec(_, s), Val::Dec(u)) => Num::dec(u, *s as u32),
        (Ty::Bool, Val::Bool(b)) => Num::int(Big::from_i64(*b as i64)),
        _ => return None,
    })
}

// ---------------------------------------------------------------- shrinking (same type)

pub fn shrink_val(t: &Ty, v: &Val) -> Vec<Val> {
    let mut out = vec![];
    match (t, v) {
        (Ty::Nullable(_) | Ty::Variant(_) | Ty::Dynamic(_), x) if *x != Val::Null => out.push(Val::Null),
        _ => {}
    }
    match (t, v) {
        (Ty::Int { .. }, Val::Int(b)) => {
            if !b.is_zero() {
                out.push(Val::Int(Big::zero()));
                let (h, _) = b.divrem(&Big::from_i64(2));
                if !h.is_zero() {
                    out.push(Val::Int(h));
                }
                if b.neg {
                    out.push(Val::Int(b.neg()).clone());
                }
            }
        }
        (Ty::Dec(..), Val::Dec(b)) => {
            if !b.is_zero() {
                out.push(Val::Dec(Big::zero()));
                let (h, _) = b.divrem(&Big::from_i64(10));
                if !h.is_zero() {
                    out.push(Val::Dec(h));
                }
            }
        }
        (Ty::F64, Val::F64(b)) if *b != 0 => {
            out.push(Val::F64(0));
            let f = f64::from_bits(*b);
            if f.is_finite() && f.trunc() != f {
                out.push(Val::F64(f.trunc().to_bits()));
            }
        }
        (Ty::F32, Val::F32(b)) if *b != 0 => out.push(Val::F32(0)),
        (Ty::Str | Ty::FStr(_), Val::Bytes(b)) => {
            for i in 0..b.len() {
                let mut c = b.clone();
                c.remove(i);
                out.push(Val::Bytes(c));
            }
        }
        (Ty::Array(e), Val::List(xs)) => {
            for i in 0..xs.len() {
                let mut c = xs.clone();
                c.remove(i);
                out.push(Val::List(c));
            }
            for i in 0..xs.len() {
                for s in shrink_val(e, &xs[i]) {
                    let mut c = xs.clone();
                    c[i] = s;
                    out.push(Val::List(c));
                }
            }
        }
        (Ty::Tuple(ts, _), Val::List(xs)) => {
            for i in 0..xs.len() {
                for s in shrink_val(&ts[i], &xs[i]) {
                    let mut c = xs.clone();
                    c[i] = s;
                    out.push(Val::List(c));
                }
            }
        }
        (Ty::Map(_, vt), Val::Pairs(ps)) => {
            for i in 0..ps.len() {
                let mut c = ps.clone();
                c.remove(i);
                out.push(Val::Pairs(c));
            }
            for i in 0..ps.len() {
                for s in shrink_val(vt, &ps[i].1) {
                    let mut c = ps.clone();
                    c[i].1 = s;
                    out.push(Val::Pairs(c));
                }
            }
        }
        (Ty::Nullable(x) | Ty::LowCard(x), v) if *v != Val::Null => out.extend(shrink_val(x, v)),
        (Ty::Variant(ts), Val::Var(i, x)) => out.extend(shrink_val(&ts[*i], x).into_iter().map(|s| Val::Var(*i, Box::new(s)))),
        (Ty::Dynamic(_), Val::Dyn(it, x)) => out.extend(shrink_val(it, x).into_iter().map(|s| Val::Dyn(it.clone(), Box::new(s)))),
        (Ty::Json, Val::JsonText(s)) if s != "{}" => {
            // drop top-level keys (only when the text is a flat object we generated: split at depth 0)
            let inner = &s[1..s.len() - 1];
            let mut parts = vec![];
            let (mut depth, mut start, mut in_str, mut esc) = (0i32, 0usize, false, false);
            for (i, c) in inner.char_indices() {
                if in_str {
                    if esc {
                        esc = false;
                    } else if c == '\\' {
                        esc = true;
                    } else if c == '"' {
                        in_str = false;
                    }
                    continue;
                }
                match c {
                    '"' => in_str = true,
                    '{' | '[' => depth += 1,
                    '}' | ']' => depth -= 1,
                    ',' if depth == 0 => {
                        parts.push(&inner[start..i]);
                        start = i + 1;
                    }
                    _ => {}
                }
            }
            parts.push(&inner[start..]);
            for i in 0..parts.len() {
                let mut c = parts.clone();
                c.remove(i);
                out.push(Val::JsonText(format!("{{{}}}", c.join(","))));
            }
        }
        _ => {}
    }
    out
}

/// simpler (type, value) pairs that keep the shape valid: unwrap wrappers and containers
pub fn shrink_tv(t: &Ty, v: &Val) -> Vec<(Ty, Val)> {
    let mut out = vec![];
    match (t, v) {
        (Ty::Nullable(x) | Ty::LowCard(x), v) if *v != Val::Null => out.push(((**x).clone(), v.clone())),
        (Ty::Array(e), Val::List(xs)) if !xs.is_empty() => out.push(((**e).clone(), xs[0].clone())),
        (Ty::Tuple(ts, _), Val::List(xs)) => {
            for (a, b) in ts.iter().zip(xs) {
                out.push((a.clone(), b.clone()));
            }
        }
        (Ty::Map(k, vt), Val::Pairs(ps)) if !ps.is_empty() => {
            out.push(((**k).clone(), ps[0].0.clone()));
            out.push(((**vt).clone(), ps[0].1.clone()));
        }
        (Ty::Variant(ts), Val::Var(i, x)) => {
            out.push((ts[*i].clone(), (**x).clone()));
            if ts.len() > 1 {
                // drop another member
                for j in 0..ts.len() {
                    if j != *i {
                        let mut c = ts.clone();
                        c.remove(j);
                        let ni = if j < *i { *i - 1 } else { *i };
                        out.push((Ty::Variant(c), Val::Var(ni, x.clone())));
                    }
                }
            }
        }
        (Ty::Dynamic(_), Val::Dyn(it, x)) => out.push(((**it).clone(), (**x).clone())),
        _ => {}
    }
    for s in shrink_val(t, v) {
        out.push((t.clone(), s));
    }
    out
}

pub fn ty_ok_in_nullable(t: &Ty) -> bool {
    t.can_be_inside_nullable()
}

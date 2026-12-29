//! Typed schema + row generator for the format round-trip harness, with a structural shrinker.
//! Every value is rendered as a SQL expression whose type is exactly the column type
//! (`CAST(<inner> AS <type>)` at every node), so the table is valid by construction.
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Ty {
    /// bits, signed
    I(u16, bool),
    F32,
    F64,
    BF16,
    /// precision, scale; `spell` picks Decimal32(S)-style spelling when it fits
    Dec(u16, u16),
    Date,
    Date32,
    DT(Option<String>),
    DT64(u8, Option<String>),
    Time,
    Time64(u8),
    Str,
    FStr(u16),
    Uuid,
    Ip4,
    Ip6,
    Enum8(Vec<(String, i32)>),
    Enum16(Vec<(String, i32)>),
    Bool,
    LC(Box<Ty>),
    Null(Box<Ty>),
    Arr(Box<Ty>),
    /// element names (all Some = named tuple)
    Tup(Vec<(Option<String>, Ty)>),
    Map(Box<Ty>, Box<Ty>),
    Var(Vec<Ty>),
    Dyn(Option<u8>),
    Json(JsonSpec),
    /// Nested(...) column type (with flatten_nested=0 it behaves as Array(Tuple(...)))
    Nested(Vec<(String, Ty)>),
    /// geo leaf: index into GEO_KINDS
    Geo(u8),
    /// Geometry = Variant(LineString, MultiLineString, MultiPolygon, Point, Polygon, Ring); value: Val::Var(i, text of GEOMETRY_ALTS[i])
    Geometry,
    /// IntervalX: index into INTERVAL_KINDS
    Interval(u8),
}

pub const GEO_KINDS: &[&str] = &["Point", "Ring", "LineString", "MultiLineString", "Polygon", "MultiPolygon"];
/// Geometry alternatives in the Variant's (sorted) order, as indexes into GEO_KINDS
pub const GEOMETRY_ALTS: &[u8] = &[2, 3, 5, 0, 4, 1];
pub const INTERVAL_KINDS: &[&str] = &["Nanosecond", "Microsecond", "Millisecond", "Second", "Minute", "Hour", "Day", "Week", "Month", "Quarter", "Year"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct JsonSpec {
    pub max_paths: Option<u8>,
    pub typed: Vec<(String, Ty)>,
    pub skip: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Val {
    /// raw text of a leaf value, parsed by CAST(text AS T)
    L(Vec<u8>),
    Null,
    Arr(Vec<Val>),
    Tup(Vec<Val>),
    Map(Vec<(Val, Val)>),
    /// variant alternative index, value
    Var(usize, Box<Val>),
    /// a Dynamic value with its concrete type
    Dyn(Ty, Box<Val>),
    /// JSON object text
    Json(String),
}

pub fn esc(bytes: &[u8]) -> String {
    let mut o = String::from("'");
    for &b in bytes {
        match b {
            b'\'' => o.push_str("\\'"),
            b'\\' => o.push_str("\\\\"),
            0x20..=0x7e => o.push(b as char),
            _ => o.push_str(&format!("\\x{:02X}", b)),
        }
    }
    o.push('\'');
    o
}

fn tz_sql(tz: &Option<String>) -> String {
    tz.as_ref().map(|t| format!(", '{t}'")).unwrap_or_default()
}

fn enum_sql(kind: &str, items: &[(String, i32)]) -> String {
    let parts: Vec<String> = items.iter().map(|(n, v)| format!("{} = {}", esc(n.as_bytes()), v)).collect();
    format!("{kind}({})", parts.join(", "))
}

pub fn ty_sql(t: &Ty) -> String {
    match t {
        Ty::I(b, s) => format!("{}Int{}", if *s { "" } else { "U" }, b),
        Ty::F32 => "Float32".into(),
        Ty::F64 => "Float64".into(),
        Ty::BF16 => "BFloat16".into(),
        Ty::Dec(p, s) => format!("Decimal({p}, {s})"),
        Ty::Date => "Date".into(),
        Ty::Date32 => "Date32".into(),
        Ty::DT(tz) => match tz {
            Some(z) => format!("DateTime('{z}')"),
            None => "DateTime".into(),
        },
        Ty::DT64(p, tz) => format!("DateTime64({p}{})", tz_sql(tz)),
        Ty::Time => "Time".into(),
        Ty::Time64(p) => format!("Time64({p})"),
        Ty::Str => "String".into(),
        Ty::FStr(n) => format!("FixedString({n})"),
        Ty::Uuid => "UUID".into(),
        Ty::Ip4 => "IPv4".into(),
        Ty::Ip6 => "IPv6".into(),
        Ty::Enum8(v) => enum_sql("Enum8", v),
        Ty::Enum16(v) => enum_sql("Enum16", v),
        Ty::Bool => "Bool".into(),
        Ty::LC(i) => format!("LowCardinality({})", ty_sql(i)),
        Ty::Null(i) => format!("Nullable({})", ty_sql(i)),
        Ty::Arr(i) => format!("Array({})", ty_sql(i)),
        Ty::Tup(es) => {
            let named = !es.is_empty() && es.iter().all(|e| e.0.is_some());
            let parts: Vec<String> = es
                .iter()
                .map(|(n, t)| if named { format!("{} {}", n.as_ref().unwrap(), ty_sql(t)) } else { ty_sql(t) })
                .collect();
            format!("Tuple({})", parts.join(", "))
        }
        Ty::Map(k, v) => format!("Map({}, {})", ty_sql(k), ty_sql(v)),
        Ty::Var(alts) => format!("Variant({})", alts.iter().map(ty_sql).collect::<Vec<_>>().join(", ")),
        Ty::Dyn(m) => match m {
            Some(n) => format!("Dynamic(max_types={n})"),
            None => "Dynamic".into(),
        },
        Ty::Json(s) => {
            let mut parts = vec![];
            if let Some(m) = s.max_paths {
                parts.push(format!("max_dynamic_paths={m}"));
            }
            for (p, t) in &s.typed {
                parts.push(format!("{p} {}", ty_sql(t)));
            }
            for p in &s.skip {
                parts.push(format!("SKIP {p}"));
            }
            if parts.is_empty() { "JSON".into() } else { format!("JSON({})", parts.join(", ")) }
        }
        Ty::Nested(fs) => {
            let parts: Vec<String> = fs.iter().map(|(n, t)| format!("{n} {}", ty_sql(t))).collect();
            format!("Nested({})", parts.join(", "))
        }
        Ty::Geo(k) => GEO_KINDS[*k as usize].into(),
        Ty::Geometry => "Geometry".into(),
        Ty::Interval(k) => format!("Interval{}", INTERVAL_KINDS[*k as usize]),
    }
}

/// SQL expression of type exactly `t` holding `v`
pub fn val_sql(t: &Ty, v: &Val) -> String {
    let ts = ty_sql(t);
    let inner = match (t, v) {
        (_, Val::Null) => "NULL".to_string(),
        (Ty::Null(i), v) | (Ty::LC(i), v) => val_sql(i, v),
        (_, Val::L(b)) => esc(b),
        (Ty::Arr(i), Val::Arr(es)) => format!("[{}]", es.iter().map(|e| val_sql(i, e)).collect::<Vec<_>>().join(", ")),
        (Ty::Nested(fs), Val::Arr(es)) => {
            let tt = Ty::Tup(fs.iter().map(|(n, t)| (Some(n.clone()), t.clone())).collect());
            let arr = format!("[{}]", es.iter().map(|e| val_sql(&tt, e)).collect::<Vec<_>>().join(", "));
            return format!("CAST({arr} AS {})", ty_sql(&Ty::Arr(Box::new(tt))));
        }
        (Ty::Tup(ts2), Val::Tup(es)) => {
            let parts: Vec<String> = ts2.iter().zip(es).map(|((_, t), e)| val_sql(t, e)).collect();
            format!("tuple({})", parts.join(", "))
        }
        (Ty::Map(kt, vt), Val::Map(kv)) => {
            let parts: Vec<String> = kv.iter().map(|(k, v)| format!("{}, {}", val_sql(kt, k), val_sql(vt, v))).collect();
            format!("map({})", parts.join(", "))
        }
        (Ty::Var(alts), Val::Var(i, x)) => val_sql(&alts[*i], x),
        (Ty::Geometry, Val::Var(i, x)) => val_sql(&Ty::Geo(GEOMETRY_ALTS[*i]), x),
        (Ty::Dyn(_), Val::Dyn(dt, x)) => val_sql(dt, x),
        (_, Val::Json(s)) => esc(s.as_bytes()),
        _ => panic!("val_sql: type/value mismatch {t:?} {v:?}"),
    };
    format!("CAST({inner} AS {ts})")
}

// ---------------------------------------------------------------- dates

/// (y, m, d) from days since 1970-01-01 (Howard Hinnant's civil_from_days)
fn civil(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn date_text(days: i64) -> String {
    let (y, m, d) = civil(days);
    format!("{y:04}-{m:02}-{d:02}")
}

fn dt_text(secs: i64) -> String {
    let days = secs.div_euclid(86400);
    let s = secs.rem_euclid(86400);
    format!("{} {:02}:{:02}:{:02}", date_text(days), s / 3600, s % 3600 / 60, s % 60)
}

// ---------------------------------------------------------------- generators

const TZS: &[&str] = &["UTC", "Asia/Tokyo", "America/New_York", "Europe/Moscow", "Asia/Kolkata", "Pacific/Chatham", "Australia/Lord_Howe", "Etc/GMT+12", "America/St_Johns", "Europe/Berlin"];
const NAMES: &[&str] = &["a", "b", "c", "x_1", "k", "v", "Abc", "z9"];
const ENUM_NAMES: &[&str] = &["a", "b", "hello", "c d", "x'y", "é", "\\", "", "\t", "1", "null", "NULL", "-"];

fn tz(g: &mut Source) -> Option<String> {
    if g.bool_with(0.3) { None } else { Some(g.pick(TZS).to_string()) }
}

pub struct Depth(pub u32);

/// leaf types
fn leaf(g: &mut Source) -> Ty {
    match g.int(0u32..=28) {
        0 => Ty::I(8, true),
        1 => Ty::I(8, false),
        2 => Ty::I(16, *g.pick(&[true, false])),
        3 => Ty::I(32, *g.pick(&[true, false])),
        4 | 5 => Ty::I(64, *g.pick(&[true, false])),
        6 => Ty::I(*g.pick(&[128u16, 256, 512]), *g.pick(&[true, false])),
        7 => Ty::F32,
        8 | 9 => Ty::F64,
        10 => Ty::BF16,
        11 | 12 => {
            let p = *g.pick(&[1u16, 4, 9, 10, 18, 19, 38, 39, 76, 77, 120, 153]);
            let s = g.int(0..=p);
            let s = if g.bool_with(0.3) { 0 } else if g.bool_with(0.3) { p } else { s };
            Ty::Dec(p, s)
        }
        13 => Ty::Date,
        14 => Ty::Date32,
        15 => Ty::DT(tz(g)),
        16 | 17 => Ty::DT64(g.int(0u8..=9), tz(g)),
        18 => {
            if g.bool() { Ty::Time } else { Ty::Time64(g.int(0u8..=9)) }
        }
        19 | 20 | 21 => Ty::Str,
        22 => Ty::FStr(*g.pick(&[1u16, 2, 3, 8, 16, 17])),
        23 => Ty::Uuid,
        24 => Ty::Ip4,
        25 => Ty::Ip6,
        26 => {
            let n = g.int(1usize..=4);
            let mut items = vec![];
            let sixteen = g.bool_with(0.4);
            let mut used = vec![];
            for _ in 0..n {
                let name = g.pick(ENUM_NAMES).to_string();
                if items.iter().any(|(x, _): &(String, i32)| *x == name) {
                    continue;
                }
                let v = if sixteen { *g.pick(&[-32768, -1, 0, 1, 2, 300, 32767]) } else { *g.pick(&[-128, -1, 0, 1, 2, 3, 127]) };
                if used.contains(&v) {
                    continue;
                }
                used.push(v);
                items.push((name, v));
            }
            if sixteen { Ty::Enum16(items) } else { Ty::Enum8(items) }
        }
        27 => {
            if g.bool_with(0.5) { Ty::Geo(g.int(0u8..=5)) } else if g.bool() { Ty::Geometry } else { Ty::Interval(g.int(0u8..=10)) }
        }
        _ => Ty::Bool,
    }
}

fn is_geo(t: &Ty) -> bool {
    matches!(t, Ty::Geo(_) | Ty::Geometry)
}

fn is_lc_ok(t: &Ty) -> bool {
    matches!(t, Ty::Str | Ty::FStr(_) | Ty::I(8..=64, _) | Ty::F32 | Ty::F64 | Ty::Date | Ty::Date32 | Ty::DT(_) | Ty::Uuid | Ty::Ip4 | Ty::Ip6)
}

fn is_map_key_ok(t: &Ty) -> bool {
    matches!(t, Ty::Str | Ty::FStr(_) | Ty::I(..) | Ty::Date | Ty::Date32 | Ty::DT(_) | Ty::Uuid | Ty::Ip4 | Ty::Ip6 | Ty::Enum8(_) | Ty::Enum16(_) | Ty::Bool)
        || matches!(t, Ty::LC(i) if matches!(**i, Ty::Str))
}

fn simple_ty(g: &mut Source) -> Ty {
    // a leaf, maybe nullable / low cardinality
    let l = leaf(g);
    match g.int(0u32..=9) {
        0 | 1 if !is_geo(&l) => Ty::Null(Box::new(l)),
        2 if is_lc_ok(&l) => Ty::LC(Box::new(l)),
        3 if is_lc_ok(&l) => Ty::LC(Box::new(Ty::Null(Box::new(l)))),
        _ => l,
    }
}

pub fn gen_ty(g: &mut Source, depth: u32) -> Ty {
    if depth == 0 {
        return simple_ty(g);
    }
    match g.int(0u32..=19) {
        0..=7 => simple_ty(g),
        8 | 9 => Ty::Arr(Box::new(gen_ty(g, depth - 1))),
        10 | 11 => {
            let n = g.int(1usize..=3);
            let named = g.bool_with(0.6);
            let mut es = vec![];
            for i in 0..n {
                let nm = if named { Some(format!("{}{}", g.pick(NAMES), i)) } else { None };
                es.push((nm, gen_ty(g, depth - 1)));
            }
            let t = Ty::Tup(es);
            // Nullable(Tuple) (enable_nullable_tuple_type) when every element can be inside Nullable
            if g.bool_with(0.2) { Ty::Null(Box::new(t)) } else { t }
        }
        12 | 13 => {
            let mut k = leaf(g);
            if !is_map_key_ok(&k) {
                k = Ty::Str;
            }
            if g.bool_with(0.15) {
                k = Ty::LC(Box::new(Ty::Str));
            }
            Ty::Map(Box::new(k), Box::new(gen_ty(g, depth - 1)))
        }
        14 | 15 => {
            let n = g.int(1usize..=4);
            let mut alts: Vec<Ty> = vec![];
            for _ in 0..n {
                let t = if g.bool_with(0.2) { Ty::Arr(Box::new(leaf(g))) } else { leaf(g) };
                if matches!(t, Ty::Geometry) {
                    continue;
                }
                if !alts.iter().any(|a| ty_sql(a) == ty_sql(&t)) {
                    alts.push(t);
                }
            }
            Ty::Var(alts)
        }
        16 => Ty::Dyn(if g.bool_with(0.4) { Some(g.int(0u8..=3)) } else { None }),
        17 => {
            let mut typed = vec![];
            if g.bool_with(0.3) {
                typed.push(("a.b".to_string(), g.pick(&[Ty::I(32, false), Ty::Str, Ty::Arr(Box::new(Ty::I(64, true))), Ty::F64]).clone()));
            }
            let skip = if g.bool_with(0.2) { vec!["c".to_string()] } else { vec![] };
            Ty::Json(JsonSpec { max_paths: if g.bool_with(0.3) { Some(g.int(0u8..=2)) } else { None }, typed, skip })
        }
        18 if depth >= 2 => {
            let n = g.int(1usize..=3);
            let fs = (0..n).map(|i| (format!("{}{}", g.pick(NAMES), i), simple_ty(g))).collect();
            Ty::Nested(fs)
        }
        _ => simple_ty(g),
    }
}

fn digits(g: &mut Source, n: usize) -> String {
    (0..n).map(|_| (b'0' + g.int(0u8..=9)) as char).collect()
}

const I128: [&str; 3] = ["-170141183460469231731687303715884105728", "170141183460469231731687303715884105727", "340282366920938463463374607431768211455"];
const I256: [&str; 3] = [
    "-57896044618658097711785492504343953926634992332820282019728792003956564819968",
    "57896044618658097711785492504343953926634992332820282019728792003956564819967",
    "115792089237316195423570985008687907853269984665640564039457584007913129639935",
];
const I512: [&str; 3] = [
    "-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048",
    "6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042047",
    "13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095",
];

fn int_text(g: &mut Source, bits: u16, signed: bool) -> String {
    if bits <= 64 {
        let (lo, hi): (i128, i128) = if signed { (-(1i128 << (bits - 1)), (1i128 << (bits - 1)) - 1) } else { (0, (1i128 << bits) - 1) };
        let v: i128 = match g.int(0u32..=9) {
            0 => lo,
            1 => hi,
            2 => 0,
            3 => 1,
            4 if signed => -1,
            5 => hi - 1,
            6 => g.int(-3i64..=3).into(),
            _ => {
                let x = g.int(i64::MIN..=i64::MAX) as i128;
                let span = hi - lo + 1;
                lo + x.rem_euclid(span)
            }
        };
        let v = v.clamp(lo, hi);
        return v.to_string();
    }
    let e = match bits {
        128 => I128,
        256 => I256,
        _ => I512,
    };
    match g.int(0u32..=7) {
        0 if signed => e[0].to_string(),
        1 if signed => e[1].to_string(),
        1 | 0 => e[2].to_string(),
        2 => "0".into(),
        3 => if signed { "-1".into() } else { "1".into() },
        4 => g.int(i64::MIN..=i64::MAX).to_string().trim_start_matches(if signed { "" } else { "-" }).to_string(),
        _ => {
            let maxd = e[1].len() - 1;
            let n = g.int(1..=maxd);
            let d = digits(g, n).trim_start_matches('0').to_string();
            let d = if d.is_empty() { "0".into() } else { d };
            if signed && g.bool() { format!("-{d}") } else { d }
        }
    }
}

fn float_text(g: &mut Source, f32ish: bool) -> String {
    let special = ["nan", "-nan", "inf", "-inf", "0", "-0", "1", "-1", "0.1", "0.5", "1e-45", "1.1754942e-38", "3.4028235e38", "-3.4028235e38", "1e-310", "2.2250738585072014e-308", "1.7976931348623157e308", "9007199254740993", "123456789.125"];
    if g.bool_with(0.5) {
        let x = g.pick(&special).to_string();
        // keep finite specials in range of the type (Float32/BFloat16 would turn them into inf)
        if f32ish && x.parse::<f64>().map(|v| v.is_finite() && (v.abs() > 3.0e38 || (v != 0.0 && v.abs() < 1e-44))).unwrap_or(false) {
            return "1.5".into();
        }
        return x;
    }
    if f32ish {
        let f = g.f32_bits();
        if f.is_finite() { format!("{:e}", f) } else { "nan".into() }
    } else {
        let f = g.f64_bits();
        if f.is_finite() { format!("{:e}", f) } else { "inf".into() }
    }
}

fn dec_text(g: &mut Source, p: u16, s: u16) -> String {
    let ip = (p - s) as usize;
    let (int_d, frac_d) = match g.int(0u32..=5) {
        0 => ("9".repeat(ip), "9".repeat(s as usize)),
        1 => (String::new(), if s > 0 { format!("{}1", "0".repeat(s as usize - 1)) } else { String::new() }),
        2 => ("0".into(), String::new()),
        _ => {
            let a = g.int(0..=ip);
            let b = g.int(0..=s as usize);
            (digits(g, a), digits(g, b))
        }
    };
    let int_d = if int_d.is_empty() { "0".to_string() } else { int_d };
    let sign = if g.bool_with(0.4) { "-" } else { "" };
    if frac_d.is_empty() { format!("{sign}{int_d}") } else { format!("{sign}{int_d}.{frac_d}") }
}

fn str_bytes(g: &mut Source, max: usize) -> Vec<u8> {
    let atoms: &[&[u8]] = &[
        b"a", b"b", b"xyz", b" ", b"", b"\t", b"\n", b"\r", b"\\", b"'", b"\"", b",", b";", b"|", b"\\N", b"NULL", b"null", b"\x00", b"\x01", b"\x7f", b"\xff", b"\xc3", b"\xc3\xa9", "日本".as_bytes(),
        "😀".as_bytes(), b"{", b"}", b"[", b"]", b":", b"=", b"/", b"0", b"-1", b"1e5", b"true", b"\x1b", b"&<>", b"\\x41", b"\"\"",
    ];
    let mut out = vec![];
    let n = g.int(0usize..=6);
    for _ in 0..n {
        out.extend_from_slice(g.pick(atoms));
        if out.len() >= max {
            break;
        }
    }
    out.truncate(max);
    out
}

pub fn gen_leaf_text(g: &mut Source, t: &Ty) -> Vec<u8> {
    let s: String = match t {
        Ty::I(b, s) => int_text(g, *b, *s),
        Ty::F32 | Ty::BF16 => float_text(g, true),
        Ty::F64 => float_text(g, false),
        Ty::Dec(p, s) => dec_text(g, *p, *s),
        Ty::Date => date_text(*g.pick(&[0i64, 1, 65535, 18000, 19000, 20000]) + if g.bool() { g.int(0i64..=40000) } else { 0 }).to_string(),
        Ty::Date32 => date_text(*g.pick(&[-25567i64, 120529, 0, -1, 19000, -10000, 100000]) + if g.bool() { g.int(-100i64..=100) } else { 0 }).clamp_date32(),
        Ty::DT(_) => dt_text(*g.pick(&[0i64, 86400, 4294967295 - 86400, 1700000000, 1000000000, 1585460000]) + g.int(0i64..=86400)),
        Ty::DT64(p, _) => {
            let base = *g.pick(&[-2208988800i64 + 86400, 0, 1700000000, 1585460000, -1, 7258118400 - 86400]);
            let secs = if *p == 9 { base.clamp(-9223372036, 9223372035) } else { base } + g.int(0i64..=86400);
            let mut s = dt_text(secs);
            if *p > 0 {
                s.push('.');
                s.push_str(&digits(g, *p as usize));
            }
            s
        }
        Ty::Time | Ty::Time64(_) => {
            let h = *g.pick(&[0i64, 1, 23, 24, 100, 999]);
            let m = g.int(0i64..=59);
            let sec = g.int(0i64..=59);
            let sign = if g.bool_with(0.3) { "-" } else { "" };
            let mut s = format!("{sign}{h:02}:{m:02}:{sec:02}");
            if let Ty::Time64(p) = t {
                if *p > 0 {
                    s.push('.');
                    s.push_str(&digits(g, *p as usize));
                }
            }
            s
        }
        Ty::Str => return str_bytes(g, 40),
        Ty::FStr(n) => return str_bytes(g, *n as usize),
        Ty::Uuid => {
            if g.bool_with(0.2) {
                "00000000-0000-0000-0000-000000000000".into()
            } else {
                let a = g.int(0u64..=u64::MAX);
                let b = g.int(0u64..=u64::MAX);
                let h = format!("{a:016x}{b:016x}");
                format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
            }
        }
        Ty::Ip4 => format!("{}.{}.{}.{}", g.int(0u8..=255), g.int(0u8..=255), g.int(0u8..=255), g.int(0u8..=255)),
        Ty::Ip6 => {
            if g.bool() {
                g.pick(&["::", "::1", "::ffff:1.2.3.4", "fe80::1", "2001:db8::ff00:42:8329", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"]).to_string()
            } else {
                (0..8).map(|_| format!("{:x}", g.int(0u16..=u16::MAX))).collect::<Vec<_>>().join(":")
            }
        }
        Ty::Enum8(v) | Ty::Enum16(v) => g.pick(v).0.clone(),
        Ty::Bool => g.pick(&["true", "false"]).to_string(),
        Ty::Interval(_) => g.pick(&["0", "1", "-1", "5", "9223372036854775807", "-9223372036854775808", "1000000"]).to_string(),
        Ty::Geo(k) => geo_text(g, *k),
        _ => panic!("not a leaf {t:?}"),
    };
    s.into_bytes()
}

fn geo_text(g: &mut Source, k: u8) -> String {
    let coord = |g: &mut Source| g.pick(&["0", "1", "-1.5", "1e300", "nan", "inf", "-0", "0.1", "180", "-90"]).to_string();
    let point = |g: &mut Source| format!("({},{})", coord(g), coord(g));
    let ring = |g: &mut Source| {
        let n = g.int(0usize..=4);
        format!("[{}]", (0..n).map(|_| point(g)).collect::<Vec<_>>().join(","))
    };
    let poly = |g: &mut Source| {
        let n = g.int(0usize..=2);
        format!("[{}]", (0..n).map(|_| ring(g)).collect::<Vec<_>>().join(","))
    };
    match k {
        0 => point(g),
        1 | 2 => ring(g),
        3 | 4 => poly(g),
        _ => {
            let n = g.int(0usize..=2);
            format!("[{}]", (0..n).map(|_| poly(g)).collect::<Vec<_>>().join(","))
        }
    }
}

trait ClampDate32 {
    fn clamp_date32(self) -> String;
}
impl ClampDate32 for String {
    fn clamp_date32(self) -> String {
        if self.as_str() < "1900-01-01" {
            "1900-01-01".into()
        } else if self.as_str() > "2299-12-31" {
            "2299-12-31".into()
        } else {
            self
        }
    }
}

fn json_scalar(g: &mut Source, depth: u32) -> String {
    match g.int(0u32..=11) {
        0 => g.int(-5i64..=5).to_string(),
        1 => g.pick(&["18446744073709551615", "-9223372036854775808", "9223372036854775807", "4294967296"]).to_string(),
        2 => g.pick(&["1.5", "-0.0", "1e300", "0.1", "3.0"]).to_string(),
        3 => g.pick(&["\"s\"", "\"\"", "\"2020-01-01\"", "\"a\\tb\"", "\"\\u00e9\"", "\"1\""]).to_string(),
        4 => g.pick(&["true", "false"]).to_string(),
        5 => "null".into(),
        6 => "[1, 2, 3]".into(),
        7 => "[\"a\", 1, null]".into(),
        8 => "[]".into(),
        9 => "[{\"x\": 1}, {\"y\": \"z\"}]".into(),
        _ if depth > 0 => json_obj(g, depth - 1),
        _ => "{}".into(),
    }
}

fn json_obj(g: &mut Source, depth: u32) -> String {
    let keys = ["a", "b", "c", "d.e", "k y", "é", "a.b", "1", ""];
    let n = g.int(0usize..=4);
    let mut used = vec![];
    let mut parts = vec![];
    for _ in 0..n {
        let k = *g.pick(&keys);
        // newjson.mdx "keys with dots": {"a": .., "a.b": ..} is stored as paths a and a.b and printed as a duplicate key
        if used.contains(&k) || (k == "a" && used.contains(&"a.b")) || (k == "a.b" && used.contains(&"a")) {
            continue;
        }
        used.push(k);
        parts.push(format!("\"{k}\": {}", json_scalar(g, depth)));
    }
    format!("{{{}}}", parts.join(", "))
}

fn dyn_value_ty(g: &mut Source) -> Ty {
    let leaf = |g: &mut Source| {
        let l = leaf(g);
        if matches!(l, Ty::Geometry) { Ty::Str } else { l }
    };
    match g.int(0u32..=9) {
        0 => Ty::Arr(Box::new(leaf(g))),
        1 => Ty::Tup(vec![(None, leaf(g)), (None, leaf(g))]),
        2 => {
            let l = leaf(g);
            Ty::Map(Box::new(Ty::Str), Box::new(l))
        }
        _ => leaf(g),
    }
}

pub fn gen_val(g: &mut Source, t: &Ty) -> Val {
    match t {
        Ty::Null(i) => {
            if g.bool_with(0.3) { Val::Null } else { gen_val(g, i) }
        }
        Ty::LC(i) => gen_val(g, i),
        Ty::Arr(i) => {
            let n = *g.weighted(&[(3, 0usize), (6, 1), (5, 2), (3, 3), (1, 7)]);
            Val::Arr((0..n).map(|_| gen_val(g, i)).collect())
        }
        Ty::Nested(fs) => {
            let n = *g.weighted(&[(3, 0usize), (6, 1), (5, 2), (1, 4)]);
            Val::Arr((0..n).map(|_| Val::Tup(fs.iter().map(|(_, t)| gen_val(g, t)).collect())).collect())
        }
        Ty::Tup(es) => Val::Tup(es.iter().map(|(_, t)| gen_val(g, t)).collect()),
        Ty::Map(k, v) => {
            let n = *g.weighted(&[(3, 0usize), (6, 1), (5, 2), (1, 4)]);
            let mut kv: Vec<(Val, Val)> = vec![];
            for _ in 0..n {
                let kk = gen_val(g, k);
                // unique keys mostly: duplicate keys are kept by Map but formats with objects may merge them
                if kv.iter().any(|(x, _)| *x == kk) && !g.bool_with(0.05) {
                    continue;
                }
                kv.push((kk, gen_val(g, v)));
            }
            Val::Map(kv)
        }
        Ty::Var(alts) => {
            if g.bool_with(0.15) {
                Val::Null
            } else {
                let i = g.index(alts.len());
                Val::Var(i, Box::new(gen_val(g, &alts[i])))
            }
        }
        Ty::Geometry => {
            if g.bool_with(0.15) {
                Val::Null
            } else {
                let i = g.index(GEOMETRY_ALTS.len());
                Val::Var(i, Box::new(Val::L(geo_text(g, GEOMETRY_ALTS[i]).into_bytes())))
            }
        }
        Ty::Dyn(_) => {
            if g.bool_with(0.15) {
                Val::Null
            } else {
                let dt = dyn_value_ty(g);
                let v = gen_val(g, &dt);
                Val::Dyn(dt, Box::new(v))
            }
        }
        Ty::Json(spec) => {
            let mut s = json_obj(g, 2);
            if !spec.typed.is_empty() && g.bool() {
                let tv = match &spec.typed[0].1 {
                    Ty::Str => "\"t\"".to_string(),
                    Ty::F64 => "2.5".into(),
                    Ty::Arr(_) => "[1, -2]".into(),
                    _ => "7".into(),
                };
                // replace a top-level "a" (it would conflict with the typed path a.b) and add a.b
                s = format!("{{\"a\": {{\"b\": {tv}}}, \"z\": 1}}");
            } else if !spec.typed.is_empty() {
                s = s.replace("\"a\": ", "\"aa\": ").replace("\"a.b\": ", "\"ab\": ");
            }
            Val::Json(s)
        }
        _ => Val::L(gen_leaf_text(g, t)),
    }
}

// ---------------------------------------------------------------- formats and settings

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Text,
    Binary,
    Columnar,
}

pub struct FmtInfo {
    pub name: &'static str,
    pub kind: Kind,
    pub weight: u32,
}

pub const FORMATS: &[FmtInfo] = &[
    FmtInfo { name: "Native", kind: Kind::Binary, weight: 4 },
    FmtInfo { name: "RowBinary", kind: Kind::Binary, weight: 2 },
    FmtInfo { name: "RowBinaryWithNamesAndTypes", kind: Kind::Binary, weight: 3 },
    FmtInfo { name: "TabSeparated", kind: Kind::Text, weight: 3 },
    FmtInfo { name: "TabSeparatedRaw", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "TabSeparatedWithNamesAndTypes", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "CSV", kind: Kind::Text, weight: 3 },
    FmtInfo { name: "CSVWithNamesAndTypes", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "CustomSeparated", kind: Kind::Text, weight: 3 },
    FmtInfo { name: "JSONEachRow", kind: Kind::Text, weight: 4 },
    FmtInfo { name: "JSONCompactEachRow", kind: Kind::Text, weight: 2 },
    FmtInfo { name: "JSON", kind: Kind::Text, weight: 2 },
    FmtInfo { name: "JSONCompact", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "JSONColumns", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "JSONColumnsWithMetadata", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "JSONStringsEachRow", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "TSKV", kind: Kind::Text, weight: 1 },
    FmtInfo { name: "Values", kind: Kind::Text, weight: 3 },
    FmtInfo { name: "BSONEachRow", kind: Kind::Binary, weight: 3 },
    FmtInfo { name: "MsgPack", kind: Kind::Binary, weight: 3 },
    FmtInfo { name: "Parquet", kind: Kind::Columnar, weight: 8 },
    FmtInfo { name: "Arrow", kind: Kind::Columnar, weight: 5 },
    FmtInfo { name: "ArrowStream", kind: Kind::Columnar, weight: 2 },
    FmtInfo { name: "ORC", kind: Kind::Columnar, weight: 5 },
    FmtInfo { name: "Avro", kind: Kind::Binary, weight: 3 },
    FmtInfo { name: "Protobuf", kind: Kind::Binary, weight: 1 },
    FmtInfo { name: "ProtobufList", kind: Kind::Binary, weight: 1 },
    FmtInfo { name: "Vortex", kind: Kind::Columnar, weight: 2 },
    FmtInfo { name: "Buffers", kind: Kind::Binary, weight: 1 },
];

pub fn fmt_info(name: &str) -> &'static FmtInfo {
    FORMATS.iter().find(|f| f.name == name).unwrap()
}

/// (setting, values, side): side 'w' = export only, 'r' = import only, 'b' = both (must match)
type S = (&'static str, &'static [&'static str], char);

const COMMON_W: &[S] = &[("max_block_size", &["1", "2", "3", "7"], 'w'), ("output_format_parallel_formatting", &["0", "1"], 'w')];
const COMMON_R: &[S] = &[("max_block_size", &["1", "2", "3"], 'r'), ("input_format_parallel_parsing", &["0", "1"], 'r'), ("max_threads", &["1", "4"], 'r')];

pub fn fmt_settings(f: &str) -> &'static [S] {
    match f {
        "Parquet" => &[
            ("output_format_parquet_use_custom_encoder", &["0", "1"], 'w'),
            ("input_format_parquet_use_native_reader_v3", &["0", "1"], 'r'),
            ("output_format_parquet_row_group_size", &["1", "2", "3"], 'w'),
            ("output_format_parquet_data_page_size", &["1", "64"], 'w'),
            ("output_format_parquet_batch_size", &["1", "2"], 'w'),
            ("output_format_parquet_compression_method", &["none", "snappy", "lz4", "gzip", "brotli", "zstd"], 'w'),
            ("output_format_parquet_string_as_string", &["0", "1"], 'w'),
            ("output_format_parquet_fixed_string_as_fixed_byte_array", &["0", "1"], 'w'),
            ("output_format_parquet_version", &["1.0", "2.4", "2.6", "2.latest"], 'w'),
            ("output_format_parquet_use_data_page_v2", &["0", "1"], 'w'),
            ("output_format_parquet_write_page_index", &["0", "1"], 'w'),
            ("output_format_parquet_write_bloom_filter", &["0", "1"], 'w'),
            ("output_format_parquet_max_dictionary_size", &["0", "1", "16"], 'w'),
            ("output_format_parquet_datetime_as_uint32", &["0", "1"], 'w'),
            ("output_format_parquet_date_as_uint16", &["0", "1"], 'w'),
            ("output_format_parquet_enum_as_byte_array", &["0", "1"], 'w'),
            ("output_format_parquet_wide_integer_as_decimal", &["0", "1"], 'w'),
            ("output_format_parquet_compliant_nested_types", &["0", "1"], 'w'),
            ("output_format_parquet_use_alp_encoding", &["0", "1"], 'w'),
            ("output_format_parquet_write_checksums", &["0", "1"], 'w'),
            ("output_format_parquet_parallel_encoding", &["0", "1"], 'w'),
            ("output_format_parquet_data_page_row_limit", &["1", "2"], 'w'),
            ("input_format_parquet_max_block_size", &["1", "2", "3"], 'r'),
            ("input_format_parquet_preserve_order", &["0", "1"], 'r'),
            ("input_format_parquet_enable_json_parsing", &["0", "1"], 'r'),
        ],
        "Arrow" | "ArrowStream" => &[
            ("output_format_arrow_use_native_writer", &["0", "1"], 'w'),
            ("input_format_arrow_use_native_reader", &["0", "1"], 'r'),
            ("output_format_arrow_low_cardinality_as_dictionary", &["0", "1"], 'w'),
            ("output_format_arrow_use_signed_indexes_for_dictionary", &["0", "1"], 'w'),
            ("output_format_arrow_use_64_bit_indexes_for_dictionary", &["0", "1"], 'w'),
            ("output_format_arrow_string_as_string", &["0", "1"], 'w'),
            ("output_format_arrow_fixed_string_as_fixed_byte_array", &["0", "1"], 'w'),
            ("output_format_arrow_compression_method", &["none", "lz4_frame", "zstd"], 'w'),
            ("output_format_arrow_uuid_as_fixed_byte_array", &["0", "1"], 'w'),
            ("output_format_arrow_date_as_uint16", &["0", "1"], 'w'),
            ("output_format_arrow_unsupported_types", &["binary", "text"], 'w'),
            ("output_format_arrow_record_batch_size", &["0", "1", "2"], 'w'),
            ("output_format_arrow_record_batch_size_bytes", &["0", "10"], 'w'),
        ],
        "ORC" => &[
            ("input_format_orc_use_fast_decoder", &["0", "1"], 'r'),
            ("output_format_orc_string_as_string", &["0", "1"], 'w'),
            ("output_format_orc_compression_method", &["none", "snappy", "lz4", "zlib", "zstd"], 'w'),
            ("output_format_orc_row_index_stride", &["1", "2", "10000"], 'w'),
            ("output_format_orc_dictionary_key_size_threshold", &["0", "0.5", "1"], 'w'),
            ("output_format_orc_compression_block_size", &["1024", "262144"], 'w'),
            ("input_format_orc_row_batch_size", &["1", "2", "100000"], 'r'),
            ("input_format_orc_dictionary_as_low_cardinality", &["0", "1"], 'r'),
            ("output_format_orc_writer_time_zone_name|input_format_orc_reader_time_zone_name", &["GMT", "Asia/Tokyo"], 'b'),
        ],
        "Native" => &[
            ("output_format_native_encode_types_in_binary_format|input_format_native_decode_types_in_binary_format", &["0", "1"], 'b'),
            ("output_format_native_use_flattened_dynamic_and_json_serialization", &["0", "1"], 'w'),
            ("output_format_native_write_json_as_string", &["0", "1"], 'w'),
        ],
        "RowBinary" | "RowBinaryWithNamesAndTypes" => &[
            ("output_format_binary_encode_types_in_binary_format|input_format_binary_decode_types_in_binary_format", &["0", "1"], 'b'),
            ("output_format_binary_write_json_as_string|input_format_binary_read_json_as_string", &["0", "1"], 'b'),
        ],
        "JSONEachRow" | "JSON" | "JSONCompactEachRow" | "JSONCompact" | "JSONColumns" | "JSONColumnsWithMetadata" | "JSONStringsEachRow" => &[
            ("output_format_json_quote_64bit_integers", &["0", "1"], 'w'),
            ("output_format_json_quote_64bit_floats", &["0", "1"], 'w'),
            ("output_format_json_quote_denormals", &["0", "1"], 'w'),
            ("output_format_json_quote_decimals", &["0", "1"], 'w'),
            ("output_format_json_named_tuples_as_objects|input_format_json_named_tuples_as_objects", &["0", "1"], 'b'),
            ("output_format_json_map_as_array_of_tuples|input_format_json_map_as_array_of_tuples", &["0", "1"], 'b'),
            ("output_format_json_escape_forward_slashes", &["0", "1"], 'w'),
            ("output_format_json_pretty_print", &["0", "1"], 'w'),
            ("output_format_json_skip_null_value_in_named_tuples", &["0", "1"], 'w'),
            ("output_format_json_array_of_rows", &["0", "1"], 'w'),
        ],
        "CSV" | "CSVWithNamesAndTypes" => &[
            ("format_csv_delimiter", &[",", ";", "|"], 'b'),
            ("output_format_csv_crlf_end_of_line", &["0", "1"], 'w'),
            ("output_format_csv_serialize_tuple_into_separate_columns|input_format_csv_deserialize_separate_columns_into_tuple", &["0", "1"], 'b'),
            ("format_csv_null_representation", &["\\N", "NULL"], 'b'),
            ("output_format_csv_header_serialize_tuple_into_separate_columns", &["0", "1"], 'w'),
            ("input_format_csv_empty_as_default", &["0", "1"], 'r'),
            ("input_format_csv_trim_whitespaces", &["0", "1"], 'r'),
        ],
        "CustomSeparated" => &[
            ("format_custom_escaping_rule", &["Escaped", "Quoted", "CSV", "JSON", "Raw"], 'b'),
            ("format_custom_field_delimiter", &["\t", ",", "|", "<>"], 'b'),
            ("format_custom_row_between_delimiter", &["", "\n;\n"], 'b'),
            ("format_custom_row_before_delimiter", &["", "<"], 'b'),
            ("format_custom_row_after_delimiter", &["\n", ">\n"], 'b'),
        ],
        "TabSeparated" | "TabSeparatedRaw" | "TabSeparatedWithNamesAndTypes" => &[
            ("output_format_tsv_crlf_end_of_line|input_format_tsv_crlf_end_of_line", &["0", "1"], 'b'),
            ("format_tsv_null_representation", &["\\N", "NULL"], 'b'),
        ],
        "Values" => &[("output_format_values_escape_quote_with_quote", &["0", "1"], 'w'), ("input_format_values_interpret_expressions", &["0", "1"], 'r')],
        "BSONEachRow" => &[("output_format_bson_string_as_string", &["0", "1"], 'w')],
        "MsgPack" => &[("output_format_msgpack_uuid_representation", &["bin", "str", "ext"], 'w')],
        "Avro" => &[("output_format_avro_codec", &["null", "deflate", "snappy", "zstd"], 'w'), ("output_format_avro_sync_interval", &["32", "16384"], 'w')],
        _ => &[],
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Case {
    pub cols: Vec<Ty>,
    pub rows: Vec<Vec<Val>>,
    pub fmt: String,
    pub wset: Vec<(String, String)>,
    pub rset: Vec<(String, String)>,
    /// replicate the rows this many times (multi-block files)
    pub repeat: u32,
}

pub fn gen_case(g: &mut Source) -> Case {
    let weights: Vec<(u32, usize)> = FORMATS.iter().enumerate().map(|(i, f)| (f.weight, i)).collect();
    let fi = *g.weighted(&weights);
    let fmt = FORMATS[fi].name.to_string();
    let ncols = *g.weighted(&[(4, 1usize), (4, 2), (2, 3), (1, 5)]);
    let depth = *g.weighted(&[(3, 0u32), (4, 1), (3, 2), (1, 3)]);
    let cols: Vec<Ty> = (0..ncols).map(|_| gen_ty(g, depth)).collect();
    let nrows = *g.weighted(&[(1, 0usize), (3, 1), (4, 3), (3, 6), (1, 12)]);
    let rows = (0..nrows).map(|_| cols.iter().map(|t| gen_val(g, t)).collect()).collect();
    let mut wset = vec![];
    let mut rset = vec![];
    let pick_settings = |g: &mut Source, list: &[S], p: f64, wset: &mut Vec<(String, String)>, rset: &mut Vec<(String, String)>| {
        for (name, vals, side) in list {
            if !g.bool_with(p) {
                continue;
            }
            let v = g.pick(vals).to_string();
            match side {
                'w' => wset.push((name.to_string(), v)),
                'r' => rset.push((name.to_string(), v)),
                _ => {
                    let (wn, rn) = name.split_once('|').unwrap_or((name, name));
                    wset.push((wn.to_string(), v.clone()));
                    rset.push((rn.to_string(), v));
                }
            }
        }
    };
    pick_settings(g, fmt_settings(&fmt), 0.35, &mut wset, &mut rset);
    pick_settings(g, COMMON_W, 0.25, &mut wset, &mut rset);
    pick_settings(g, COMMON_R, 0.25, &mut wset, &mut rset);
    let repeat = *g.weighted(&[(20, 1u32), (2, 3), (1, 7000)]);
    Case { cols, rows, fmt, wset, rset, repeat }
}

// ---------------------------------------------------------------- shrinking

fn shrink_val(t: &Ty, v: &Val, visit: &mut dyn FnMut(Val) -> ControlFlow<()>) -> ControlFlow<()> {
    match (t, v) {
        (_, Val::Null) => {}
        (Ty::Null(i), v) => {
            visit(Val::Null)?;
            shrink_val(i, v, visit)?;
        }
        (Ty::LC(i), v) => shrink_val(i, v, visit)?,
        (Ty::Arr(i), Val::Arr(es)) => {
            if !es.is_empty() {
                visit(Val::Arr(vec![]))?;
            }
            for k in 0..es.len() {
                if es.len() > 1 {
                    let mut e2 = es.clone();
                    e2.remove(k);
                    visit(Val::Arr(e2))?;
                }
            }
            for k in 0..es.len() {
                shrink_val(i, &es[k], &mut |x| {
                    let mut e2 = es.clone();
                    e2[k] = x;
                    visit(Val::Arr(e2))
                })?;
            }
        }
        (Ty::Nested(fs), Val::Arr(es)) => {
            let tt = Ty::Tup(fs.iter().map(|(n, t)| (Some(n.clone()), t.clone())).collect());
            shrink_val(&Ty::Arr(Box::new(tt)), v, visit)?;
        }
        (Ty::Tup(ts), Val::Tup(es)) => {
            for k in 0..es.len() {
                shrink_val(&ts[k].1, &es[k], &mut |x| {
                    let mut e2 = es.clone();
                    e2[k] = x;
                    visit(Val::Tup(e2))
                })?;
            }
        }
        (Ty::Map(kt, vt), Val::Map(kv)) => {
            if !kv.is_empty() {
                visit(Val::Map(vec![]))?;
            }
            for k in 0..kv.len() {
                if kv.len() > 1 {
                    let mut e2 = kv.clone();
                    e2.remove(k);
                    visit(Val::Map(e2))?;
                }
            }
            for k in 0..kv.len() {
                shrink_val(vt, &kv[k].1, &mut |x| {
                    let mut e2 = kv.clone();
                    e2[k].1 = x;
                    visit(Val::Map(e2))
                })?;
                let _ = kt;
            }
        }
        (Ty::Var(alts), Val::Var(i, x)) => {
            visit(Val::Null)?;
            shrink_val(&alts[*i], x, &mut |y| visit(Val::Var(*i, Box::new(y))))?;
        }
        (Ty::Geometry, Val::Var(..)) => visit(Val::Null)?,
        (Ty::Dyn(_), Val::Dyn(dt, x)) => {
            visit(Val::Null)?;
            shrink_val(dt, x, &mut |y| visit(Val::Dyn(dt.clone(), Box::new(y))))?;
        }
        (Ty::Json(_), Val::Json(s)) => {
            if s != "{}" {
                visit(Val::Json("{}".into()))?;
            }
        }
        (Ty::Str, Val::L(b)) | (Ty::FStr(_), Val::L(b)) => {
            if !b.is_empty() {
                visit(Val::L(vec![]))?;
                if b.len() > 1 {
                    visit(Val::L(b[..b.len() / 2].to_vec()))?;
                    visit(Val::L(b[b.len() / 2..].to_vec()))?;
                    visit(Val::L(b[1..].to_vec()))?;
                    visit(Val::L(b[..b.len() - 1].to_vec()))?;
                }
            }
        }
        (Ty::I(..), Val::L(b)) | (Ty::Dec(..), Val::L(b)) | (Ty::F32, Val::L(b)) | (Ty::F64, Val::L(b)) | (Ty::BF16, Val::L(b)) => {
            if b.as_slice() != b"0" {
                visit(Val::L(b"0".to_vec()))?;
            }
        }
        _ => {}
    }
    ControlFlow::Continue(())
}

/// simpler type for a column with the matching value transformation
fn shrink_col(t: &Ty, vals: &[Val], visit: &mut dyn FnMut(Ty, Vec<Val>) -> ControlFlow<()>) -> ControlFlow<()> {
    match t {
        Ty::LC(i) => visit((**i).clone(), vals.to_vec())?,
        Ty::Null(i) if vals.iter().all(|v| *v != Val::Null) => visit((**i).clone(), vals.to_vec())?,
        Ty::Tup(es) if es.len() > 1 => {
            for k in 0..es.len() {
                let mut e2 = es.clone();
                e2.remove(k);
                let v2: Vec<Val> = vals
                    .iter()
                    .map(|v| match v {
                        Val::Tup(xs) => {
                            let mut x2 = xs.clone();
                            x2.remove(k);
                            Val::Tup(x2)
                        }
                        o => o.clone(),
                    })
                    .collect();
                visit(Ty::Tup(e2), v2)?;
            }
        }
        Ty::Tup(es) if es.len() == 1 && vals.iter().all(|v| matches!(v, Val::Tup(_))) => {
            let v2 = vals.iter().map(|v| if let Val::Tup(x) = v { x[0].clone() } else { unreachable!() }).collect();
            visit(es[0].1.clone(), v2)?;
        }
        Ty::Var(alts) if alts.len() > 1 => {
            // drop an alternative no value uses
            for k in 0..alts.len() {
                if vals.iter().any(|v| matches!(v, Val::Var(i, _) if *i == k)) {
                    continue;
                }
                let mut a2 = alts.clone();
                a2.remove(k);
                let v2 = vals
                    .iter()
                    .map(|v| match v {
                        Val::Var(i, x) => Val::Var(if *i > k { i - 1 } else { *i }, x.clone()),
                        o => o.clone(),
                    })
                    .collect();
                visit(Ty::Var(a2), v2)?;
            }
        }
        Ty::Json(s) if *s != (JsonSpec { max_paths: None, typed: vec![], skip: vec![] }) => {
            if !s.typed.is_empty() && !s.skip.is_empty() {
                visit(Ty::Json(JsonSpec { skip: vec![], ..s.clone() }), vals.to_vec())?;
            }
            if s.max_paths.is_some() {
                visit(Ty::Json(JsonSpec { max_paths: None, ..s.clone() }), vals.to_vec())?;
            }
        }
        Ty::Dyn(Some(_)) => visit(Ty::Dyn(None), vals.to_vec())?,
        _ => {}
    }
    ControlFlow::Continue(())
}

/// the other half of an export/import setting pair ("output_x|input_y" entries), if any
pub fn pair_of(name: &str) -> Option<&'static str> {
    for f in FORMATS {
        for (n, _, side) in fmt_settings(f.name) {
            if *side == 'b' {
                if let Some((w, r)) = n.split_once('|') {
                    if w == name {
                        return Some(r);
                    }
                    if r == name {
                        return Some(w);
                    }
                }
            }
        }
    }
    None
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    if c.repeat > 1 {
        visit(Case { repeat: 1, ..c.clone() })?;
    }
    // drop rows
    if c.rows.len() > 1 {
        visit(Case { rows: c.rows[..c.rows.len() / 2].to_vec(), ..c.clone() })?;
        visit(Case { rows: c.rows[c.rows.len() / 2..].to_vec(), ..c.clone() })?;
    }
    for k in 0..c.rows.len() {
        let mut r2 = c.rows.clone();
        r2.remove(k);
        visit(Case { rows: r2, ..c.clone() })?;
    }
    // drop columns
    if c.cols.len() > 1 {
        for k in 0..c.cols.len() {
            let mut c2 = c.clone();
            c2.cols.remove(k);
            for r in c2.rows.iter_mut() {
                r.remove(k);
            }
            visit(c2)?;
        }
    }
    // drop settings
    for k in 0..c.wset.len() {
        let mut c2 = c.clone();
        let (name, _) = c2.wset.remove(k);
        // a paired setting goes away on both sides (dropping half of a pair makes a false failure)
        let other = pair_of(&name).unwrap_or("");
        c2.rset.retain(|(n, _)| *n != name && n != other);
        visit(c2)?;
    }
    for k in 0..c.rset.len() {
        let mut c2 = c.clone();
        let (name, _) = c2.rset.remove(k);
        let other = pair_of(&name).unwrap_or("");
        c2.wset.retain(|(n, _)| *n != name && n != other);
        visit(c2)?;
    }
    // simplify column types
    for k in 0..c.cols.len() {
        let vals: Vec<Val> = c.rows.iter().map(|r| r[k].clone()).collect();
        shrink_col(&c.cols[k], &vals, &mut |t2, v2| {
            let mut c2 = c.clone();
            c2.cols[k] = t2;
            for (r, v) in c2.rows.iter_mut().zip(v2) {
                r[k] = v;
            }
            visit(c2)
        })?;
    }
    // simplify values
    for (ri, r) in c.rows.iter().enumerate() {
        for (k, v) in r.iter().enumerate() {
            shrink_val(&c.cols[k], v, &mut |x| {
                let mut c2 = c.clone();
                c2.rows[ri][k] = x;
                visit(c2)
            })?;
        }
    }
    ControlFlow::Continue(())
}

/// family name of a type: wrappers outer to inner, leaves by class ("array_nullable_string")
pub fn family(t: &Ty) -> String {
    match t {
        Ty::I(b, _) if *b > 64 => "wideint".into(),
        Ty::I(..) => "int".into(),
        Ty::F32 | Ty::F64 => "float".into(),
        Ty::BF16 => "bfloat16".into(),
        Ty::Dec(p, _) => if *p > 76 { "decimal512".into() } else if *p > 38 { "decimal256".into() } else { "decimal".into() },
        Ty::Date | Ty::Date32 => "date".into(),
        Ty::DT(_) => "datetime".into(),
        Ty::DT64(..) => "datetime64".into(),
        Ty::Time | Ty::Time64(_) => "time".into(),
        Ty::Str => "string".into(),
        Ty::FStr(_) => "fixedstring".into(),
        Ty::Uuid => "uuid".into(),
        Ty::Ip4 | Ty::Ip6 => "ip".into(),
        Ty::Enum8(_) | Ty::Enum16(_) => "enum".into(),
        Ty::Bool => "bool".into(),
        Ty::LC(i) => format!("lc_{}", family(i)),
        Ty::Null(i) => format!("nullable_{}", family(i)),
        Ty::Arr(i) => format!("array_{}", family(i)),
        Ty::Tup(es) => format!("tuple{}", if es.len() == 1 { format!("_{}", family(&es[0].1)) } else { String::new() }),
        Ty::Map(_, v) => format!("map_{}", family(v)),
        Ty::Var(_) => "variant".into(),
        Ty::Dyn(_) => "dynamic".into(),
        Ty::Json(_) => "json".into(),
        Ty::Nested(_) => "nested".into(),
        Ty::Geo(_) => "geo".into(),
        Ty::Geometry => "geometry".into(),
        Ty::Interval(_) => "interval".into(),
    }
}

/// generator-side construct names (for coverage counters)
pub fn constructs(t: &Ty, out: &mut Vec<String>) {
    let name = match t {
        Ty::I(b, s) => format!("{}Int{}", if *s { "" } else { "U" }, b),
        Ty::Dec(p, _) => format!("Decimal{}", if *p <= 9 { 32 } else if *p <= 18 { 64 } else if *p <= 38 { 128 } else if *p <= 76 { 256 } else { 512 }),
        Ty::DT64(..) => "DateTime64".into(),
        Ty::Time64(_) => "Time64".into(),
        Ty::FStr(_) => "FixedString".into(),
        Ty::DT(_) => "DateTime".into(),
        Ty::Enum8(_) => "Enum8".into(),
        Ty::Enum16(_) => "Enum16".into(),
        Ty::Null(i) if matches!(**i, Ty::Tup(_)) => "Nullable(Tuple)".into(),
        Ty::LC(i) if matches!(**i, Ty::Null(_)) => "LowCardinality(Nullable)".into(),
        Ty::Tup(es) => if !es.is_empty() && es.iter().all(|e| e.0.is_some()) { "NamedTuple".into() } else { "Tuple".into() },
        Ty::Json(s) => if s.typed.is_empty() { "JSON".into() } else { "JSON(typed)".into() },
        Ty::Dyn(m) => if m.is_some() { "Dynamic(max_types)".into() } else { "Dynamic".into() },
        o => ty_sql(o).split('(').next().unwrap().to_string(),
    };
    out.push(name);
    match t {
        Ty::LC(i) | Ty::Null(i) | Ty::Arr(i) => constructs(i, out),
        Ty::Tup(es) => es.iter().for_each(|e| constructs(&e.1, out)),
        Ty::Map(k, v) => {
            constructs(k, out);
            constructs(v, out)
        }
        Ty::Var(a) => a.iter().for_each(|x| constructs(x, out)),
        Ty::Nested(fs) => fs.iter().for_each(|f| constructs(&f.1, out)),
        Ty::Json(s) => s.typed.iter().for_each(|x| constructs(&x.1, out)),
        _ => {}
    }
}

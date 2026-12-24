//! Cases: one per property family, generated typed and valid by construction, with shrinkers.
use crate::model::Big;
use crate::ty::*;
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

pub const FORMATS: &[&str] = &["TSV", "CSV", "JSONEachRow", "Values", "RowBinary", "Native", "JSONCompactEachRow", "CustomSeparated", "TSKV", "BSONEachRow", "MsgPack", "Parquet", "Arrow", "ORC", "Avro", "RowBinaryWithNamesAndTypes"];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Src {
    Typed(Ty, Val),
    Text(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Case {
    /// (a) text round trip and format round trip (`fmt` indexes FORMATS); `table`: also insert into a
    /// MergeTree column of type t and read back
    RoundTrip { t: Ty, v: Val, fmt: u8, table: bool },
    /// (b) reinterpretAsString / reinterpret inverse pairs, `via` a type of the same size
    Reinterpret { t: Ty, v: Val, via: Option<Ty> },
    /// (c) CAST(CAST(x AS w) AS t) = x
    Widen { t: Ty, v: Val, w: Ty },
    /// (d) accurateCast/accurateCastOrNull/toXOrNull vs a model of range checks
    Accurate { src: Src, to: Ty },
    /// (e) comparison consistency, greatest/least, if supertype, ORDER BY
    Compare { at: Ty, av: Val, bt: Ty, bv: Val, mat: bool, order_by: bool },
    /// (f) Decimal arithmetic vs exact model; op 0..3 = + - * /
    DecArith { at: Ty, av: Val, bt: Ty, bv: Val, op: u8, check: bool, mat: bool },
    /// (g) Variant/Dynamic insert-then-read; rows are Val::Var or Val::Null
    VarDyn { members: Vec<Ty>, rows: Vec<Val>, max_types: u8, engine: u8, optimize: bool },
}

impl Case {
    pub fn kind(&self) -> &'static str {
        match self {
            Case::RoundTrip { .. } => "roundtrip",
            Case::Reinterpret { .. } => "reinterpret",
            Case::Widen { .. } => "widen",
            Case::Accurate { .. } => "accurate",
            Case::Compare { .. } => "compare",
            Case::DecArith { .. } => "decarith",
            Case::VarDyn { .. } => "vardyn",
        }
    }
}

/// weights per case kind, adjustable from the environment (P07_WEIGHTS=rt,re,wi,ac,cmp,dec,vd)
pub fn weights() -> Vec<u32> {
    std::env::var("P07_WEIGHTS")
        .ok()
        .map(|s| s.split(',').map(|x| x.parse().unwrap()).collect())
        .unwrap_or(vec![4, 1, 3, 3, 3, 3, 2])
}

pub fn gen_case(g: &mut Source) -> Case {
    let w = weights();
    let items: Vec<(u32, u8)> = w.iter().enumerate().map(|(i, x)| (*x, i as u8)).collect();
    match *g.weighted(&items) {
        0 => {
            let t = gen_ty(g, 2);
            let v = gen_val(g, &t);
            Case::RoundTrip { t, v, fmt: g.int(0u8..=(FORMATS.len() as u8 - 1)), table: g.bool_with(0.3) }
        }
        1 if g.bool_with(0.3) => {
            let e = if g.bool() { gen_int_ty(g) } else if g.bool() { Ty::F32 } else { Ty::F64 };
            let t = Ty::Array(Box::new(e));
            let v = gen_val(g, &t);
            Case::Reinterpret { t, v, via: None }
        }
        1 => {
            let t = loop {
                let t = gen_scalar_ty(g);
                if t.fixed_size().is_some() {
                    break t;
                }
            };
            let v = gen_val(g, &t);
            let via = if g.bool() { same_size(g, t.fixed_size().unwrap()) } else { None };
            Case::Reinterpret { t, v, via }
        }
        2 => {
            let t = gen_ty(g, 1);
            let v = gen_val(g, &t);
            let ws = widenings(&t);
            if ws.is_empty() {
                return Case::Widen { w: Ty::Str, t: Ty::Str, v: Val::Bytes(vec![]) };
            }
            let w = ws[g.index(ws.len())].clone();
            Case::Widen { t, v, w }
        }
        3 => {
            let to = match g.int(0u32..=5) {
                0..=2 => gen_int_ty(g),
                3 | 4 => gen_dec_ty(g),
                _ => {
                    if g.bool() {
                        Ty::F32
                    } else {
                        Ty::F64
                    }
                }
            };
            let src = if g.bool_with(0.35) {
                Src::Text(gen_num_text(g))
            } else {
                let t = match g.int(0u32..=6) {
                    0..=2 => gen_int_ty(g),
                    3 => Ty::F32,
                    4 => Ty::F64,
                    5 => Ty::Bool,
                    _ => gen_dec_ty(g),
                };
                let v = gen_val(g, &t);
                Src::Typed(t, v)
            };
            Case::Accurate { src, to }
        }
        4 if g.bool_with(0.25) => {
            // temporal comparisons, UTC only (a Date compares as midnight in the time zone of the other side)
            let tt = |g: &mut Source| match g.int(0u32..=3) {
                0 => Ty::Date,
                1 => Ty::Date32,
                2 => Ty::DateTime(Some(0)),
                _ => Ty::DateTime64(g.int(0u8..=9), Some(0)),
            };
            let at = tt(g);
            let bt = tt(g);
            let av = gen_val(g, &at);
            let bv = if g.bool_with(0.4) { convert_temporal(&av, &at, &bt).unwrap_or_else(|| gen_val(g, &bt)) } else { gen_val(g, &bt) };
            Case::Compare { at, av, bt, bv, mat: g.bool(), order_by: g.bool_with(0.4) }
        }
        4 => {
            let at = gen_num_ty(g);
            let bt = if g.bool_with(0.3) { at.clone() } else { gen_num_ty(g) };
            let av = gen_val(g, &at);
            // equal values across types are interesting
            let bv = if g.bool_with(0.3) { convert_close(&av, &at, &bt).unwrap_or_else(|| gen_val(g, &bt)) } else { gen_val(g, &bt) };
            Case::Compare { at, av, bt, bv, mat: g.bool(), order_by: g.bool_with(0.4) }
        }
        5 => {
            let mut at = gen_dec_ty(g);
            let mut bt = gen_dec_ty(g);
            match g.int(0u32..=9) {
                0 | 1 => at = gen_int_ty(g),
                2 | 3 => bt = gen_int_ty(g),
                _ => {}
            }
            let av = gen_val(g, &at);
            let bv = gen_val(g, &bt);
            Case::DecArith { at, av, bt, bv, op: g.int(0u8..=3), check: g.bool_with(0.8), mat: g.bool() }
        }
        _ => {
            let Ty::Variant(members) = gen_variant_ty(g, 1) else { unreachable!() };
            let n = g.int(1usize..=6);
            let rows = (0..n)
                .map(|_| {
                    if g.bool_with(0.15) {
                        Val::Null
                    } else {
                        let i = g.index(members.len());
                        Val::Var(i, Box::new(gen_val(g, &members[i])))
                    }
                })
                .collect();
            Case::VarDyn { members, rows, max_types: *g.pick(&[0u8, 1, 2, 3]), engine: g.int(0u8..=2), optimize: g.bool() }
        }
    }
}

/// the same instant in another temporal type, when representable (and in range)
fn convert_temporal(v: &Val, from: &Ty, to: &Ty) -> Option<Val> {
    let n = temporal_of(from, v)?;
    match to {
        Ty::Date | Ty::Date32 => {
            let secs = n.trunc()?.to_i128()?;
            let d = secs.div_euclid(86400) as i32;
            let ok = if *to == Ty::Date { (0..=65535).contains(&d) } else { (-25567..=120529).contains(&d) };
            ok.then_some(Val::Days(d))
        }
        Ty::DateTime(_) => {
            let secs = n.trunc()?.to_i128()?;
            (0..=4294967295).contains(&secs).then_some(Val::Ticks(secs as i64))
        }
        Ty::DateTime64(p, _) => {
            let (q, _) = n.scaled_trunc(*p as u32)?;
            let t = q.to_i128()?;
            let lo = -2208988800i128 * 10i128.pow(*p as u32);
            let hi = if *p == 9 { 9223372034 * 10i128.pow(9) } else { 10413791999i128 * 10i128.pow(*p as u32) };
            (lo..=hi).contains(&t).then_some(Val::Ticks(t as i64))
        }
        _ => None,
    }
}

fn gen_num_ty(g: &mut Source) -> Ty {
    match g.int(0u32..=9) {
        0..=3 => gen_int_ty(g),
        4 => Ty::F32,
        5 | 6 => Ty::F64,
        7 => Ty::Bool,
        _ => gen_dec_ty(g),
    }
}

/// the value of `v: from` expressed in `to` when it is exactly representable (or near it for floats)
fn convert_close(v: &Val, from: &Ty, to: &Ty) -> Option<Val> {
    let n = num_of(from, v)?;
    match to {
        Ty::Int { bits, signed } => {
            let t = n.trunc()?;
            t.fits_int(*bits as usize, *signed).then_some(Val::Int(t))
        }
        Ty::F64 => Some(Val::F64(crate::model::to_f64(&n).to_bits())),
        Ty::F32 => Some(Val::F32(crate::model::to_f32(&n).to_bits())),
        Ty::Dec(p, s) => {
            let (q, _) = n.scaled_trunc(*s as u32)?;
            (q.abs() < Big::pow10(*p as u32)).then_some(Val::Dec(q))
        }
        Ty::Bool => {
            let t = n.trunc()?;
            (t == Big::zero() || t == Big::from_i64(1)).then_some(Val::Bool(!t.is_zero()))
        }
        _ => None,
    }
}

fn gen_num_text(g: &mut Source) -> String {
    let mut s = String::new();
    match g.int(0u32..=9) {
        0 => s.push('-'),
        1 => s.push('+'),
        _ => {}
    }
    if g.bool_with(0.15) {
        s.push_str(&"0".repeat(g.int(1usize..=3)));
    }
    let n = match g.int(0u32..=3) {
        0 => g.int(1usize..=3),
        1 => g.int(1usize..=10),
        2 => g.int(15usize..=40),
        _ => g.int(1usize..=80),
    };
    let edge = g.bool_with(0.3);
    for i in 0..n {
        let d = if edge { b'9' } else { b'0' + g.int(if i == 0 { 1u8 } else { 0 }..=9) };
        s.push(d as char);
    }
    if g.bool_with(0.15) {
        // a boundary integer exactly
        s = g.pick(&["127", "128", "-128", "-129", "255", "256", "32767", "32768", "-32769", "65535", "65536", "2147483647", "2147483648", "-2147483649", "4294967295", "4294967296", "9223372036854775807", "9223372036854775808", "-9223372036854775809", "18446744073709551615", "18446744073709551616", "170141183460469231731687303715884105727", "170141183460469231731687303715884105728", "340282366920938463463374607431768211455", "340282366920938463463374607431768211456", "-0", "0", "+0"]).to_string();
    }
    if g.bool_with(0.3) {
        s.push('.');
        let f = g.int(0usize..=12);
        for _ in 0..f {
            s.push((b'0' + g.int(0u8..=9)) as char);
        }
    }
    if g.bool_with(0.08) {
        s.push_str(g.pick(&["e2", "e-2", "E+1", "e0", "e40"]));
    }
    if g.bool_with(0.05) {
        s = match g.int(0u32..=4) {
            0 => format!(" {s}"),
            1 => format!("{s} "),
            2 => format!("{s}x"),
            3 => "".into(),
            _ => g.pick(&["nan", "inf", "-inf", "0x10", "1_000", "--1", ".", "-", "+"]).to_string(),
        };
    }
    s
}

fn same_size(g: &mut Source, n: usize) -> Option<Ty> {
    let c: Vec<Ty> = match n {
        1 => vec![Ty::Int { bits: 8, signed: true }, Ty::Int { bits: 8, signed: false }],
        2 => vec![Ty::Int { bits: 16, signed: true }, Ty::Int { bits: 16, signed: false }],
        4 => vec![Ty::Int { bits: 32, signed: true }, Ty::Int { bits: 32, signed: false }, Ty::F32],
        8 => vec![Ty::Int { bits: 64, signed: true }, Ty::Int { bits: 64, signed: false }, Ty::F64],
        16 => vec![Ty::Int { bits: 128, signed: true }, Ty::Int { bits: 128, signed: false }],
        32 => vec![Ty::Int { bits: 256, signed: true }, Ty::Int { bits: 256, signed: false }],
        _ => vec![],
    };
    if c.is_empty() {
        None
    } else {
        Some(c[g.index(c.len())].clone())
    }
}

/// max decimal digits of an integer type
fn int_digits(bits: u16, signed: bool) -> u8 {
    match (bits, signed) {
        (8, _) => 3,
        (16, _) => 5,
        (32, _) => 10,
        (64, true) => 19,
        (64, false) => 20,
        (128, _) => 39,
        _ => 78,
    }
}

/// wider types W such that CAST(CAST(x AS W) AS T) = x for every x of T
pub fn widenings(t: &Ty) -> Vec<Ty> {
    let mut out = vec![];
    match t {
        Ty::Int { bits, signed } => {
            for b in [16u16, 32, 64, 128, 256] {
                if b > *bits {
                    out.push(Ty::Int { bits: b, signed: *signed });
                    if !*signed {
                        out.push(Ty::Int { bits: b, signed: true });
                    }
                }
            }
            if *bits <= 32 {
                out.push(Ty::F64);
            }
            if *bits <= 16 {
                out.push(Ty::F32);
            }
            let d = int_digits(*bits, *signed);
            for s in [0u8, 2, 10] {
                if d + s <= 153 {
                    out.push(Ty::Dec((d + s).max(d + s), s));
                }
            }
            out.push(Ty::Str);
        }
        Ty::F32 => {
            out.push(Ty::F64);
            out.push(Ty::Str);
        }
        Ty::F64 => out.push(Ty::Str),
        Ty::Bool => {
            out.push(Ty::Int { bits: 8, signed: false });
            out.push(Ty::Int { bits: 64, signed: true });
            out.push(Ty::Str);
        }
        Ty::Dec(p, s) => {
            for (dp, ds) in [(0u8, 0u8), (1, 0), (1, 1), (10, 5), (20, 0), (40, 20), (80, 30)] {
                let (np, ns) = (p + dp, s + ds);
                if np <= 153 && np - ns >= p - s {
                    out.push(Ty::Dec(np, ns));
                }
            }
            out.push(Ty::Str);
        }
        Ty::Date => {
            out.extend([Ty::Date32, Ty::DateTime64(0, Some(0)), Ty::DateTime64(3, Some(0)), Ty::Int { bits: 32, signed: true }, Ty::Int { bits: 16, signed: false }, Ty::Str]);
        }
        Ty::Date32 => out.extend([Ty::DateTime64(0, Some(0)), Ty::DateTime64(6, Some(0)), Ty::Int { bits: 32, signed: true }, Ty::Int { bits: 64, signed: true }, Ty::Str]),
        Ty::DateTime(z) => out.extend([Ty::DateTime64(0, *z), Ty::DateTime64(3, *z), Ty::DateTime64(8, *z), Ty::Int { bits: 32, signed: false }, Ty::Int { bits: 64, signed: true }, Ty::Str]),
        Ty::DateTime64(p, z) => {
            for np in *p + 1..=9 {
                if np != 9 || *p == 9 {
                    out.push(Ty::DateTime64(np, *z));
                }
            }
            out.push(Ty::Str);
        }
        Ty::Uuid => out.push(Ty::Str),
        Ty::Ipv4 => out.extend([Ty::Ipv6, Ty::Int { bits: 32, signed: false }, Ty::Str]),
        Ty::Ipv6 => out.push(Ty::Str),
        Ty::Enum(big, items) => {
            out.push(Ty::Str);
            let mut more = items.clone();
            if !more.iter().any(|(n, _)| n == "zz_extra") {
                let v = (-100..100).find(|v| !more.iter().any(|(_, x)| x == v)).unwrap();
                more.push(("zz_extra".into(), v));
            }
            out.push(Ty::Enum(true, more.clone()));
            if !*big {
                out.push(Ty::Enum(false, more));
            }
            out.push(Ty::Int { bits: 16, signed: true });
        }
        Ty::Time => out.extend([Ty::Time64(0), Ty::Time64(3), Ty::Int { bits: 32, signed: true }, Ty::Str]),
        Ty::Time64(p) => {
            for np in *p + 1..=9 {
                out.push(Ty::Time64(np));
            }
            out.push(Ty::Str);
        }
        Ty::Str => out.push(Ty::LowCard(Box::new(Ty::Str))),
        Ty::FStr(_) => out.push(Ty::Str),
        Ty::Array(e) => {
            for w in widenings(e) {
                out.push(Ty::Array(Box::new(w)));
            }
            out.push(Ty::Str);
        }
        Ty::Tuple(ts, named) => {
            for (i, e) in ts.iter().enumerate() {
                for w in widenings(e).into_iter().take(3) {
                    let mut c = ts.clone();
                    c[i] = w;
                    out.push(Ty::Tuple(c, *named));
                }
            }
            out.push(Ty::Str);
        }
        Ty::Map(k, v) => {
            for w in widenings(v).into_iter().take(4) {
                out.push(Ty::Map(k.clone(), Box::new(w)));
            }
            out.push(Ty::Str);
        }
        Ty::Nullable(e) => {
            for w in widenings(e) {
                if ty_ok_in_nullable(&w) {
                    out.push(Ty::Nullable(Box::new(w)));
                }
            }
            out.push(Ty::Variant(vec![(**e).clone()]));
        }
        Ty::LowCard(e) => {
            out.push((**e).clone());
            if !matches!(**e, Ty::Nullable(_)) {
                out.push(Ty::LowCard(Box::new(Ty::Nullable(e.clone()))));
            }
        }
        Ty::Variant(_) => {
            // CAST between Variant types is allowed only towards an extension (data-types/variant), so a
            // wider Variant cannot be cast back: only Dynamic
            out.push(Ty::Dynamic(0));
        }
        Ty::Dynamic(n) => out.push(Ty::Dynamic(*n + 2)),
        Ty::Json => out.extend([Ty::Str, Ty::Dynamic(0)]),
    }
    // generic wrappers
    if !matches!(t, Ty::Nullable(_) | Ty::LowCard(_) | Ty::Variant(_) | Ty::Dynamic(_) | Ty::Json) {
        if ty_ok_in_nullable(t) {
            out.push(Ty::Nullable(Box::new(t.clone())));
        }
        out.push(Ty::Variant(vec![t.clone(), Ty::Str]));
        out.push(Ty::Dynamic(0));
        out.push(Ty::Array(Box::new(t.clone())).clone());
    }
    out.retain(|w| w.name() != t.name());
    // CAST(String AS Map(..)) is not implemented: no detour through String for types with a Map
    fn has_map(t: &Ty) -> bool {
        match t {
            Ty::Map(..) => true,
            Ty::Array(e) | Ty::Nullable(e) | Ty::LowCard(e) => has_map(e),
            Ty::Tuple(ts, _) | Ty::Variant(ts) => ts.iter().any(has_map),
            _ => false,
        }
    }
    if has_map(t) {
        out.retain(|w| *w != Ty::Str);
    }
    // Variant(T, String) is not a widening when T is String
    out.retain(|w| !matches!(w, Ty::Variant(ts) if ts.iter().enumerate().any(|(i, a)| ts.iter().skip(i + 1).any(|b| a.name() == b.name()))));
    // Array(T) as a widening of T makes no sense for CAST: drop it
    out.retain(|w| !matches!(w, Ty::Array(e) if e.name() == t.name()));
    out
}

// ---------------------------------------------------------------- shrinking

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    match c {
        Case::RoundTrip { t, v, fmt, table } => {
            if *table {
                visit(Case::RoundTrip { t: t.clone(), v: v.clone(), fmt: *fmt, table: false })?;
            }
            for (t2, v2) in shrink_tv(t, v) {
                visit(Case::RoundTrip { t: t2, v: v2, fmt: *fmt, table: *table })?;
            }
        }
        Case::Reinterpret { t, v, via } => {
            if via.is_some() {
                visit(Case::Reinterpret { t: t.clone(), v: v.clone(), via: None })?;
            }
            for v2 in shrink_val(t, v) {
                visit(Case::Reinterpret { t: t.clone(), v: v2, via: via.clone() })?;
            }
        }
        Case::Widen { t, v, w } => {
            for v2 in shrink_val(t, v) {
                visit(Case::Widen { t: t.clone(), v: v2, w: w.clone() })?;
            }
            // a simpler (t, w) pair: unwrap containers on both sides together
            match (t, v, w) {
                (Ty::Array(e), Val::List(xs), Ty::Array(we)) if !xs.is_empty() => visit(Case::Widen { t: (**e).clone(), v: xs[0].clone(), w: (**we).clone() })?,
                (Ty::Nullable(e), x, Ty::Nullable(we)) if *x != Val::Null => visit(Case::Widen { t: (**e).clone(), v: x.clone(), w: (**we).clone() })?,
                _ => {}
            }
        }
        Case::Accurate { src, to } => match src {
            Src::Typed(t, v) => {
                for v2 in shrink_val(t, v) {
                    visit(Case::Accurate { src: Src::Typed(t.clone(), v2), to: to.clone() })?;
                }
            }
            Src::Text(s) => {
                for i in 0..s.len() {
                    if s.is_char_boundary(i) && s.is_char_boundary(i + 1) {
                        let mut c = s.clone();
                        c.remove(i);
                        visit(Case::Accurate { src: Src::Text(c), to: to.clone() })?;
                    }
                }
            }
        },
        Case::Compare { at, av, bt, bv, mat, order_by } => {
            if *mat {
                visit(Case::Compare { at: at.clone(), av: av.clone(), bt: bt.clone(), bv: bv.clone(), mat: false, order_by: *order_by })?;
            }
            for a2 in shrink_val(at, av) {
                visit(Case::Compare { at: at.clone(), av: a2, bt: bt.clone(), bv: bv.clone(), mat: *mat, order_by: *order_by })?;
            }
            for b2 in shrink_val(bt, bv) {
                visit(Case::Compare { at: at.clone(), av: av.clone(), bt: bt.clone(), bv: b2, mat: *mat, order_by: *order_by })?;
            }
        }
        Case::DecArith { at, av, bt, bv, op, check, mat } => {
            if *mat {
                visit(Case::DecArith { at: at.clone(), av: av.clone(), bt: bt.clone(), bv: bv.clone(), op: *op, check: *check, mat: false })?;
            }
            for a2 in shrink_val(at, av) {
                visit(Case::DecArith { at: at.clone(), av: a2, bt: bt.clone(), bv: bv.clone(), op: *op, check: *check, mat: *mat })?;
            }
            for b2 in shrink_val(bt, bv) {
                visit(Case::DecArith { at: at.clone(), av: av.clone(), bt: bt.clone(), bv: b2, op: *op, check: *check, mat: *mat })?;
            }
        }
        Case::VarDyn { members, rows, max_types, engine, optimize } => {
            if *optimize {
                visit(Case::VarDyn { members: members.clone(), rows: rows.clone(), max_types: *max_types, engine: *engine, optimize: false })?;
            }
            if *engine != 0 {
                visit(Case::VarDyn { members: members.clone(), rows: rows.clone(), max_types: *max_types, engine: 0, optimize: false })?;
            }
            for i in 0..rows.len() {
                if rows.len() > 1 {
                    let mut r = rows.clone();
                    r.remove(i);
                    visit(Case::VarDyn { members: members.clone(), rows: r, max_types: *max_types, engine: *engine, optimize: *optimize })?;
                }
            }
            // drop an unused member
            for j in 0..members.len() {
                if members.len() > 1 && !rows.iter().any(|r| matches!(r, Val::Var(i, _) if *i == j)) {
                    let mut m = members.clone();
                    m.remove(j);
                    let r: Vec<Val> = rows.iter().map(|r| match r { Val::Var(i, x) if *i > j => Val::Var(i - 1, x.clone()), o => o.clone() }).collect();
                    visit(Case::VarDyn { members: m, rows: r, max_types: *max_types, engine: *engine, optimize: *optimize })?;
                }
            }
            let ty = Ty::Variant(members.clone());
            for i in 0..rows.len() {
                for s in shrink_val(&ty, &rows[i]) {
                    let mut r = rows.clone();
                    r[i] = s;
                    visit(Case::VarDyn { members: members.clone(), rows: r, max_types: *max_types, engine: *engine, optimize: *optimize })?;
                }
            }
        }
    }
    ControlFlow::Continue(())
}

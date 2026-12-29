//! The oracles. Every check returns Err(Fail) for a finding; ordinary (expected) exceptions and
//! documented differences are counted in Stats.
use crate::case::{Case, Src, FORMATS};
use crate::model::{self, dec_text, num_cmp, parse_exact, Big, Num};
use crate::ty::*;
use crate::{sqlstr, Fail, Stats};
use chdriver::{msg_words, ChErr, Ch};
use std::cmp::Ordering;
use std::time::Duration;

pub const SETTINGS: &[(&str, &str)] = &[
    // newjson: a literal at `a` and a nested path `a.b` print as two keys `a`; this setting reads them back
    ("type_json_allow_duplicated_key_with_literal_and_nested_object", "1"),
    ("allow_suspicious_low_cardinality_types", "1"),
    ("allow_suspicious_variant_types", "1"),
    ("allow_suspicious_types_in_order_by", "1"),
    ("allow_suspicious_types_in_group_by", "1"),
    ("enable_time_time64_type", "1"),
    ("max_execution_time", "20"),
];

pub struct Ctx {
    pub ch: Ch,
    agent: ureq::Agent,
    pub st: Stats,
    /// statements of the current check, for case.sql
    pub log: Vec<String>,
    pub db: String,
}

pub enum E {
    /// ordinary exception (code, message)
    Err(i32, String),
    /// a finding (crash, hang, LOGICAL_ERROR)
    Bug(Fail),
}

impl From<Fail> for E {
    fn from(f: Fail) -> E {
        E::Bug(f)
    }
}

/// known (already recorded) bugs masked during search: P07_KNOWN=a,b,c (repro does not set it)
pub fn known(k: &str) -> bool {
    std::env::var("P07_KNOWN").is_ok_and(|v| v.split(',').any(|x| x == k))
}

fn fail(sig: &str, tag: &str, msg: String) -> Fail {
    Fail { sig: sig.to_string(), tag: tag.to_string(), msg }
}

/// family name of a type for signatures: outer constructor plus the leaf of the first path
pub fn fam(t: &Ty) -> String {
    match t {
        Ty::Int { bits, signed } => format!("{}int{}", if *signed { "" } else { "u" }, bits),
        Ty::F32 => "float32".into(),
        Ty::F64 => "float64".into(),
        Ty::Bool => "bool".into(),
        Ty::Dec(p, _) => format!("decimal{}", dec_width(*p)),
        Ty::Str => "string".into(),
        Ty::FStr(_) => "fixedstring".into(),
        Ty::Date => "date".into(),
        Ty::Date32 => "date32".into(),
        Ty::DateTime(_) => "datetime".into(),
        Ty::DateTime64(..) => "datetime64".into(),
        Ty::Uuid => "uuid".into(),
        Ty::Ipv4 => "ipv4".into(),
        Ty::Ipv6 => "ipv6".into(),
        Ty::Enum(..) => "enum".into(),
        Ty::Time => "time".into(),
        Ty::Time64(_) => "time64".into(),
        Ty::Array(e) => format!("array_{}", fam(e)),
        Ty::Tuple(ts, _) => format!("tuple_{}", ts.first().map(fam).unwrap_or_default()),
        Ty::Map(_, v) => format!("map_{}", fam(v)),
        Ty::Nullable(e) => format!("nullable_{}", fam(e)),
        Ty::LowCard(e) => format!("lowcardinality_{}", fam(e)),
        Ty::Variant(_) => "variant".into(),
        Ty::Dynamic(_) => "dynamic".into(),
        Ty::Json => "json".into(),
    }
}

fn unhex(s: &[u8]) -> Vec<u8> {
    let s = std::str::from_utf8(s).unwrap_or("");
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap_or(b'?')).collect()
}

fn show(b: &[u8]) -> String {
    String::from_utf8_lossy(b).escape_debug().to_string()
}

/// hex of toString(e); a NULL decodes to `\\N`
pub fn hx(e: &str) -> String {
    format!("ifNull(hex(toString({e})), '5C4E')")
}

impl Ctx {
    pub fn new(ch: Ch, seed: u64) -> Ctx {
        let agent = ureq::AgentBuilder::new().timeout(Duration::from_secs(60)).build();
        let db = format!("p07_{}_{}", std::process::id(), seed % 1000);
        let mut c = Ctx { ch, agent, st: Stats::default(), log: vec![], db };
        let _ = c.raw(&format!("CREATE DATABASE IF NOT EXISTS {}", c.db), &[]);
        c
    }

    fn raw(&mut self, sql: &str, extra: &[(&str, &str)]) -> Result<Vec<u8>, ChErr> {
        self.st.queries += 1;
        let mut r = self.agent.post(&self.ch.base);
        for (k, v) in SETTINGS.iter().chain(extra.iter()) {
            r = r.query(k, v);
        }
        match r.send_bytes(sql.as_bytes()) {
            Ok(resp) => {
                let mut v = vec![];
                std::io::Read::read_to_end(&mut resp.into_reader(), &mut v).map_err(|e| ChErr::Transport(e.to_string()))?;
                Ok(v)
            }
            Err(ureq::Error::Status(_, resp)) => {
                let code = resp.header("X-ClickHouse-Exception-Code").and_then(|c| c.parse().ok()).unwrap_or(-1);
                let body = resp.into_string().unwrap_or_default();
                Err(ChErr::Server { code, msg: body.trim().to_string() })
            }
            Err(e) => Err(ChErr::Transport(e.to_string())),
        }
    }

    /// run a statement; bugs become E::Bug, other exceptions E::Err
    pub fn q(&mut self, sql: &str, extra: &[(&str, &str)]) -> Result<Vec<u8>, E> {
        let mut logged = String::new();
        for (k, v) in extra {
            logged.push_str(&format!("SET {k} = {v};\n"));
        }
        logged.push_str(sql);
        self.log.push(logged);
        match self.raw(sql, extra) {
            Ok(v) => Ok(v),
            Err(e) => {
                if let Some(sig) = self.ch.bug_signature(&e) {
                    if sig == "crash" {
                        let tail = self.ch.server_log_tail(20);
                        self.ch.ensure_up();
                        let _ = self.raw(&format!("CREATE DATABASE IF NOT EXISTS {}", self.db), &[]);
                        return Err(E::Bug(fail("crash", "", format!("{}\n{}\nlog:\n{}", sql, e.msg(), tail))));
                    }
                    return Err(E::Bug(Fail { sig: sig.clone(), tag: String::new(), msg: format!("{}\n{}", sql, e.msg()) }));
                }
                Err(E::Err(e.code().unwrap_or(-1), e.msg().to_string()))
            }
        }
    }

    /// one TSV row of hex()-wrapped columns, decoded
    pub fn row(&mut self, sql: &str, extra: &[(&str, &str)]) -> Result<Vec<Vec<u8>>, E> {
        let out = self.q(&format!("{sql} FORMAT TSV"), extra)?;
        let line = out.split(|c| *c == b'\n').next().unwrap_or(&[]);
        Ok(line.split(|c| *c == b'\t').map(unhex).collect())
    }
}

/// statements of the last check as a script for `clickhouse client --multiquery`
pub fn script(c: &Case) -> String {
    let mut s = String::from("-- p07_casts case (session settings used by the harness)\n");
    for (k, v) in SETTINGS {
        s.push_str(&format!("SET {k} = {v};\n"));
    }
    s.push_str(&format!("-- {}\n", serde_json::to_string(c).unwrap()));
    s
}

pub fn last_script(ctx: &Ctx, c: &Case) -> String {
    let mut s = script(c);
    s.push_str(&format!("CREATE DATABASE IF NOT EXISTS {};\n", ctx.db));
    for st in &ctx.log {
        s.push_str(st);
        s.push_str(";\n");
    }
    s
}

pub fn check(ctx: &mut Ctx, c: &Case) -> Result<(), Fail> {
    ctx.log.clear();
    let r = match c {
        Case::RoundTrip { t, v, fmt, table } => roundtrip(ctx, t, v, *fmt, *table),
        Case::Reinterpret { t, v, via } => reinterpret(ctx, t, v, via.as_ref()),
        Case::Widen { t, v, w } => widen(ctx, t, v, w),
        Case::Accurate { src, to } => accurate(ctx, src, to),
        Case::Compare { at, av, bt, bv, mat, order_by } => compare(ctx, at, av, bt, bv, *mat, *order_by),
        Case::DecArith { at, av, bt, bv, op, check, mat } => decarith(ctx, at, av, bt, bv, *op, *check, *mat),
        Case::VarDyn { members, rows, max_types, engine, optimize } => vardyn(ctx, members, rows, *max_types, *engine, *optimize),
    };
    match r {
        Ok(()) => Ok(()),
        Err(E::Bug(mut f)) => {
            f.msg = format!("{}\n\n-- statements:\n{};\n", f.msg, ctx.log.join(";\n"));
            Err(f)
        }
        Err(E::Err(code, msg)) => {
            // an exception that the check did not expect: the generator made something invalid
            // (test bug) or ClickHouse rejects a valid input; reported for triage
            Err(Fail { sig: format!("unexpected_error__{}__{}", c.kind(), msg_words(&msg)), tag: String::new(), msg: format!("code {code}: {msg}\n\n-- statements:\n{};\n", ctx.log.join(";\n")) })
        }
    }
}

fn float_text_eq(text: &[u8], e: &Expect) -> bool {
    let s = String::from_utf8_lossy(text);
    let s = s.trim();
    let parse64 = |s: &str| -> Option<f64> {
        match s {
            "nan" | "-nan" => Some(f64::NAN),
            "inf" => Some(f64::INFINITY),
            "-inf" => Some(f64::NEG_INFINITY),
            _ => s.parse::<f64>().ok(),
        }
    };
    match e {
        Expect::F64(x) => parse64(s).is_some_and(|y| (x.is_nan() && y.is_nan()) || x.to_bits() == y.to_bits()),
        Expect::F32(x) => parse64(s).map(|y| y as f32).is_some_and(|y| (x.is_nan() && y.is_nan()) || x.to_bits() == y.to_bits()),
        _ => false,
    }
}

fn has_float(t: &Ty) -> bool {
    match t {
        Ty::F32 | Ty::F64 => true,
        Ty::Array(e) | Ty::Nullable(e) | Ty::LowCard(e) | Ty::Map(_, e) => has_float(e),
        Ty::Tuple(ts, _) | Ty::Variant(ts) => ts.iter().any(has_float),
        Ty::Dynamic(_) | Ty::Json => true,
        _ => false,
    }
}

fn contains(t: &Ty, f: &dyn Fn(&Ty) -> bool) -> bool {
    if f(t) {
        return true;
    }
    match t {
        Ty::Array(e) | Ty::Nullable(e) | Ty::LowCard(e) => contains(e, f),
        Ty::Map(k, v) => contains(k, f) || contains(v, f),
        Ty::Tuple(ts, _) | Ty::Variant(ts) => ts.iter().any(|x| contains(x, f)),
        _ => false,
    }
}

// ------------------------------------------------------------------------------------------ (a)

fn roundtrip(ctx: &mut Ctx, t: &Ty, v: &Val, fmt: u8, table: bool) -> Result<(), E> {
    let x = render(t, v);
    let tn = t.name();
    ctx.st.construct(&format!("type:{}", fam(t)));
    // 1. toString against the model, and CAST(toString(x) AS T) is a fixed point
    let r = ctx.row(&format!("SELECT {}, {} FROM (SELECT {x} AS x)", hx("x"), hx("toTypeName(x)")), &[])?;
    let top_null_variant = matches!(t, Ty::Variant(_) | Ty::Dynamic(_)) && *v == Val::Null;
    let r2 = match ctx.row(&format!("SELECT {} FROM (SELECT {x} AS x)", hx(&format!("CAST(toString(x) AS {tn})"))), &[]) {
        Ok(r2) => r2,
        Err(E::Err(_, m)) if m.contains("Unsupported types to CAST AS Map") => {
            // CAST(String AS Map(..)) is not implemented (a limitation; counted)
            ctx.st.experr("cast_string_to_map_unsupported");
            vec![r[0].clone()]
        }
        Err(E::Err(code, m)) if top_null_variant => {
            if known("variant_null_text") {
                ctx.st.mask("variant_null_text");
                vec![r[0].clone()]
            } else {
                return Err(fail("variant_null_text", &fam(t), format!("x = {x}: toString(x) = {}, CAST(toString(x) AS {tn}) throws: code {code}: {m}", show(&r[0]))).into());
            }
        }
        Err(E::Err(code, m)) if m.contains("Cannot parse text value of type Variant") && contains(t, &|x| matches!(x, Ty::Variant(ts) if ts.iter().any(|m| !m.is_scalar() && contains(m, &|y| matches!(y, Ty::Dec(..)))))) => {
            if known("variant_nested_decimal_text") {
                ctx.st.mask("variant_nested_decimal_text_parse");
                vec![r[0].clone()]
            } else {
                return Err(fail("variant_nested_decimal_text", &fam(t), format!("x = {x}: toString(x) = {}, CAST(toString(x) AS {tn}) throws: code {code}: {m}", show(&r[0]))).into());
            }
        }
        Err(e) => return Err(e),
    };
    let (s, typename, s2) = (&r[0], &r[1], &r2[0]);
    match expect_text(t, v) {
        Expect::Text(want) => {
            if *s != want {
                return Err(fail("tostring_model", &fam(t), format!("toString({x}):\n  got  {}\n  want {}", show(s), show(&want))).into());
            }
        }
        e @ (Expect::F64(_) | Expect::F32(_)) => {
            if !float_text_eq(s, &e) {
                return Err(fail("tostring_model", &fam(t), format!("toString({x}) = {} does not parse back to the same float", show(s))).into());
            }
        }
        Expect::Unknown => {}
    }
    if s2 != s && matches!(t, Ty::Json) && s2.as_slice() == String::from_utf8_lossy(s).replace(":-0}", ":0}").replace(":-0,", ":0,").as_bytes() {
        // JSON prints Float64 -0 as -0, which is inferred back as Int64 0 (type inference; counted)
        ctx.st.mask("json_negative_zero_reinferred");
    } else if s2 != s && contains(t, &|x| matches!(x, Ty::Variant(ts) if ts.iter().any(|m| matches!(m, Ty::Enum(_, items) if items.iter().any(|(n, _)| n.eq_ignore_ascii_case("null")))))) {
        // the text `null` reads back as a Variant NULL (the NULL literal wins; counted)
        ctx.st.mask("variant_enum_named_null_text");
    } else if s2 != s && top_null_variant && known("variant_null_text") {
        ctx.st.mask("variant_null_text");
    } else if s2 != s && known("variant_nested_decimal_text") && contains(t, &|x| matches!(x, Ty::Variant(ts) if ts.iter().any(|m| !m.is_scalar() && contains(m, &|y| matches!(y, Ty::Dec(..)))))) {
        // the nested Decimal member does not parse, another member takes the text (same finding)
        ctx.st.mask("variant_nested_decimal_text_other_member");
    } else if s2 != s && contains(t, &|x| matches!(x, Ty::Dynamic(_) | Ty::Json)) && !matches!(t, Ty::Json) {
        // parsing text into Dynamic infers the type again (data-types/dynamic, "Converting a String column
        // to a Dynamic column through parsing"): types are not preserved through text (counted)
        ctx.st.mask("dynamic_text_reinference");
    } else if s2 != s && contains(t, &|x| matches!(x, Ty::Variant(ts) if similar_members(ts))) {
        // allow_suspicious_variant_types: similar members make text parsing ambiguous (counted)
        ctx.st.mask("variant_similar_members_text_ambiguity");
    } else if s2 != s {
        return Err(fail("text_roundtrip", &fam(t), format!("x = {x} ({})\n  toString(x)                   = {}\n  toString(CAST(toString(x) AS T)) = {}", show(typename), show(s), show(s2))).into());
    }
    // 2. a format round trip: SELECT x FORMAT F, then read it back with format(F, 'x T', data)
    let f = FORMATS[fmt as usize % FORMATS.len()];
    ctx.st.construct(&format!("format:{f}"));
    let mut fs: Vec<(&str, &str)> = vec![("output_format_json_quote_denormals", "1")];
    if f == "Native" || f.starts_with("RowBinary") {
        fs.push(("output_format_native_encode_types_in_binary_format", "0"));
    }
    match ctx.q(&format!("SELECT {x} AS x FORMAT {f}"), &fs) {
        Ok(data) => {
            let structure = sqlstr(format!("x {tn}").as_bytes());
            let q = format!("SELECT {} FROM format({f}, {structure}, {})", hx("x"), sqlstr(&data));
            match ctx.row(&q, &[]) {
                Ok(r) => {
                    let back = r.first().cloned().unwrap_or_default();
                    if back != *s {
                        if let Some(k) = format_mask(f, t, s, &back) {
                            ctx.st.mask(&k);
                        } else {
                            return Err(fail("format_roundtrip", &format!("{}_{}", f.to_lowercase(), fam(t)), format!("x = {x}\n  toString(x)              = {}\n  after {f} round trip = {}\n  data: {}", show(s), show(&back), show(&data))).into());
                        }
                    }
                }
                Err(E::Err(_, m)) if known("orc_lc_ipv6") && f == "ORC" && m.contains("to type LowCardinality") && contains(t, &|x| matches!(x, Ty::LowCard(_))) => {
                    // https://github.com/ClickHouse/ClickHouse/issues/140724
                    ctx.st.mask("orc_lowcardinality_ipv6_issue_140724");
                }
                Err(E::Err(_, m)) if known("variant_nested_decimal_text") && m.contains("value of type Variant") && contains(t, &|x| matches!(x, Ty::Variant(ts) if ts.iter().any(|m| !m.is_scalar() && contains(m, &|y| matches!(y, Ty::Dec(..)))))) => {
                    ctx.st.mask("variant_nested_decimal_text_parse_format");
                }
                Err(E::Err(code, m)) => {
                    if let Some(k) = format_unsupported(f, t, &m) {
                        ctx.st.experr(&k);
                    } else {
                        return Err(fail("format_parse_error", &format!("{}_{}", f.to_lowercase(), fam(t)), format!("x = {x}: output of FORMAT {f} does not parse back: code {code}: {m}\n  data: {}", show(&data))).into());
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Err(E::Err(code, m)) => ctx.st.experr(&format!("format_out:{f}:{code}:{}", msg_words(&m))),
        Err(e) => return Err(e),
    }
    // 3. insert-then-read through a MergeTree column of type T
    if table {
        let tbl = format!("{}.rt", ctx.db);
        ctx.q(&format!("DROP TABLE IF EXISTS {tbl}"), &[])?;
        let lc_key = matches!(t, Ty::Dynamic(_) | Ty::Json | Ty::Variant(_)) || contains(t, &|x| matches!(x, Ty::Dynamic(_) | Ty::Json | Ty::Variant(_)));
        let order = if lc_key { "tuple()" } else { "tuple()" };
        ctx.q(&format!("CREATE TABLE {tbl} (k UInt8, x {tn}) ENGINE = MergeTree ORDER BY {order} SETTINGS min_bytes_for_wide_part = {}", if fmt % 2 == 0 { 0 } else { 1_000_000_000 }), &[])?;
        ctx.q(&format!("INSERT INTO {tbl} SELECT 1, {x}"), &[])?;
        ctx.q(&format!("INSERT INTO {tbl} SELECT 2, {x}"), &[])?;
        ctx.q(&format!("OPTIMIZE TABLE {tbl} FINAL"), &[])?;
        let out = ctx.q(&format!("SELECT {} FROM {tbl} ORDER BY k FORMAT TSV", hx("x")), &[])?;
        for line in out.split(|c| *c == b'\n').filter(|l| !l.is_empty()) {
            let back = unhex(line);
            if back != *s {
                return Err(fail("table_roundtrip", &fam(t), format!("x = {x}\n  toString(x) = {}\n  read back   = {}", show(s), show(&back))).into());
            }
        }
        ctx.q(&format!("DROP TABLE {tbl}"), &[])?;
    }
    Ok(())
}

pub fn similar_members(ts: &[Ty]) -> bool {
    let group = |t: &Ty| match t {
        Ty::Int { .. } | Ty::F32 | Ty::F64 | Ty::Dec(..) | Ty::Bool => 1,
        Ty::Date | Ty::Date32 | Ty::DateTime(_) | Ty::DateTime64(..) | Ty::Time | Ty::Time64(_) => 2,
        Ty::Str | Ty::FStr(_) | Ty::Enum(..) | Ty::Uuid => 3,
        Ty::Ipv4 | Ty::Ipv6 => 4,
        _ => 0,
    };
    ts.iter().enumerate().any(|(i, a)| group(a) != 0 && ts.iter().skip(i + 1).any(|b| group(a) == group(b)))
}

/// documented lossy format conversions (each counted)
fn format_mask(f: &str, t: &Ty, _s: &[u8], _back: &[u8]) -> Option<String> {
    let binary = matches!(f, "RowBinary" | "Native" | "RowBinaryWithNamesAndTypes");
    if !binary && contains(t, &|x| matches!(x, Ty::Dynamic(_) | Ty::Json)) {
        return Some(format!("format_dynamic_reinference:{f}"));
    }
    if !binary && contains(t, &|x| matches!(x, Ty::Variant(ts) if similar_members(ts))) {
        return Some(format!("format_variant_similar_members:{f}"));
    }
    if known("variant_nested_decimal_text") && contains(t, &|x| matches!(x, Ty::Variant(ts) if ts.iter().any(|m| !m.is_scalar() && contains(m, &|y| matches!(y, Ty::Dec(..)))))) {
        return Some("variant_nested_decimal_text_other_member_format".into());
    }
    if f == "BSONEachRow" && contains(t, &|x| matches!(x, Ty::Map(..))) && _s.iter().any(|c| *c >= 0x80 || *c == 0 || *c == b'\\') {
        // BSON document keys are UTF-8 cstrings: invalid UTF-8 in Map keys is replaced (counted)
        return Some("bson_map_key_utf8".into());
    }
    if f == "BSONEachRow" && contains(t, &|x| matches!(x, Ty::DateTime64(p, _) if *p > 3)) {
        // formats/BSONEachRow: DateTime64 <-> \x09 datetime (milliseconds)
        return Some("bson_datetime64_milliseconds".into());
    }
    None
}

/// formats that cannot read a type back (the message says so)
fn format_unsupported(f: &str, _t: &Ty, m: &str) -> Option<String> {
    let w = msg_words(m);
    if m.contains("is not supported") || m.contains("not supported") || m.contains("Unsupported") || m.contains("UNKNOWN_TYPE") || m.contains("is not compatible with") || m.contains("are not compatible") || (matches!(f, "Arrow" | "Parquet" | "ORC") && m.contains("Conversion between Variant types is allowed only")) {
        return Some(format!("format_in_unsupported:{f}:{w}"));
    }
    None
}

// ------------------------------------------------------------------------------------------ (b)

fn reinterpret_bytes(t: &Ty, v: &Val) -> Option<Vec<u8>> {
    let n = t.fixed_size()?;
    let b = match (t, v) {
        (Ty::Int { .. }, Val::Int(x)) => x.to_le_bytes(n),
        (Ty::Dec(..), Val::Dec(x)) => x.to_le_bytes(n),
        (Ty::F32, Val::F32(x)) => x.to_le_bytes().to_vec(),
        (Ty::F64, Val::F64(x)) => x.to_le_bytes().to_vec(),
        (Ty::Date, Val::Days(d)) => (*d as u16).to_le_bytes().to_vec(),
        (Ty::Date32, Val::Days(d)) => d.to_le_bytes().to_vec(),
        (Ty::DateTime(_), Val::Ticks(s)) => (*s as u32).to_le_bytes().to_vec(),
        (Ty::DateTime64(..), Val::Ticks(s)) => s.to_le_bytes().to_vec(),
        (Ty::Ipv4, Val::Ip4(x)) => x.to_le_bytes().to_vec(),
        (Ty::Uuid, Val::Uuid(u)) => {
            let mut b = u.0.to_le_bytes().to_vec();
            b.extend(u.1.to_le_bytes());
            b
        }
        _ => return None,
    };
    let mut b = b;
    while b.last() == Some(&0) {
        b.pop();
    }
    Some(b)
}

fn reinterpret_array(ctx: &mut Ctx, t: &Ty, v: &Val) -> Result<(), E> {
    // reinterpretAsString of an Array of fixed-size elements copies the element bytes verbatim
    // (native order, no trailing-zero trimming) and reinterpret(.., 'Array(T)') reads them back
    let (Ty::Array(e), Val::List(xs)) = (t, v) else { unreachable!() };
    let x = render(t, v);
    let tn = t.name();
    ctx.st.construct(&format!("reinterpret:array_{}", fam(e)));
    let mut want = vec![];
    for el in xs {
        let n = e.fixed_size().unwrap();
        let mut b = match (&**e, el) {
            (Ty::Int { .. }, Val::Int(x)) => x.to_le_bytes(n),
            (Ty::F32, Val::F32(x)) => x.to_le_bytes().to_vec(),
            (Ty::F64, Val::F64(x)) => x.to_le_bytes().to_vec(),
            _ => unreachable!(),
        };
        want.append(&mut b);
    }
    let r = ctx.row(&format!("SELECT {}, {}, {} FROM (SELECT {x} AS x)", "hex(reinterpretAsString(x))", hx("x"), hx(&format!("reinterpret(reinterpretAsString(x), {})", sqlstr(tn.as_bytes())))), &[])?;
    if r[0] != want {
        return Err(fail("reinterpret_array_model", &fam(e), format!("x = {x}: hex(reinterpretAsString(x)) = {:02X?}, model {:02X?}", r[0], want)).into());
    }
    if r[2] != r[1] {
        return Err(fail("reinterpret_array_roundtrip", &fam(e), format!("x = {x}: toString(x) = {}, reinterpret(reinterpretAsString(x), '{tn}') = {}", show(&r[1]), show(&r[2]))).into());
    }
    Ok(())
}

fn reinterpret(ctx: &mut Ctx, t: &Ty, v: &Val, via: Option<&Ty>) -> Result<(), E> {
    if matches!(t, Ty::Array(_)) {
        return reinterpret_array(ctx, t, v);
    }
    let x = render(t, v);
    let tn = t.name();
    ctx.st.construct(&format!("reinterpret:{}", fam(t)));
    let back = match t {
        Ty::Uuid => "reinterpretAsUUID(s)".to_string(),
        _ => format!("reinterpret(s, {})", sqlstr(tn.as_bytes())),
    };
    let fsback = match t {
        Ty::Uuid => "reinterpretAsUUID(fs)".to_string(),
        _ => format!("reinterpret(fs, {})", sqlstr(tn.as_bytes())),
    };
    let mut cols = vec![hx("reinterpretAsString(x)"), hx("x"), hx(&back), hx(&fsback)];
    if let Some(w) = via {
        cols.push(format!("hex(reinterpretAsString(reinterpret(reinterpret(x, {}), {})))", sqlstr(w.name().as_bytes()), sqlstr(tn.as_bytes())));
    }
    let q = format!("SELECT {} FROM (SELECT {x} AS x, reinterpretAsString(x) AS s, reinterpretAsFixedString(x) AS fs)", cols.join(", "));
    let r = match ctx.row(&q, &[]) {
        Ok(r) => r,
        Err(E::Err(code, m)) if m.contains("Cannot reinterpret") || m.contains("is not supported") => {
            ctx.st.experr(&format!("reinterpret_unsupported:{}:{code}", fam(t)));
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    if let Some(want) = reinterpret_bytes(t, v) {
        if r[0] != want {
            return Err(fail("reinterpret_model", &fam(t), format!("hex(reinterpretAsString({x})) = {:02X?}, model {:02X?}", r[0], want)).into());
        }
    }
    if r[2] != r[1] {
        return Err(fail("reinterpret_roundtrip", &fam(t), format!("x = {x}\n toString(x) = {}\n reinterpret(reinterpretAsString(x), T) = {}", show(&r[1]), show(&r[2]))).into());
    }
    if r[3] != r[1] {
        return Err(fail("reinterpret_fixedstring_roundtrip", &fam(t), format!("x = {x}\n toString(x) = {}\n reinterpret(reinterpretAsFixedString(x), T) = {}", show(&r[1]), show(&r[3]))).into());
    }
    if let Some(w) = via {
        if r[4] != r[0] {
            return Err(fail("reinterpret_via", &format!("{}_{}", fam(t), fam(w)), format!("x = {x}: bytes {:02X?} -> via {} -> {:02X?}", r[0], w.name(), r[4])).into());
        }
    }
    Ok(())
}

// ------------------------------------------------------------------------------------------ (c)

fn widen(ctx: &mut Ctx, t: &Ty, v: &Val, w: &Ty) -> Result<(), E> {
    let x = render(t, v);
    let (tn, wn) = (t.name(), w.name());
    ctx.st.construct(&format!("widen:{}->{}", fam(t), fam(w)));
    let mut cols = vec![hx("x"), hx(&format!("CAST(CAST(x AS {wn}) AS {tn})")), hx(&format!("CAST(x AS {wn})"))];
    let acc = ty_ok_in_nullable(t);
    if acc {
        cols.push(hx(&format!("accurateCastOrNull(CAST(x AS {wn}), {})", sqlstr(tn.as_bytes()))));
    }
    let r = ctx.row(&format!("SELECT {} FROM (SELECT {x} AS x)", cols.join(", ")), &[])?;
    let rc = ctx.row(&format!("SELECT {} FROM (SELECT materialize({x}) AS x FROM numbers(3)) LIMIT 1 OFFSET 2", cols.join(", ")), &[("max_block_size", "2")])?;
    if rc != r {
        return Err(fail("const_vs_column", &format!("widen_{}_{}", fam(t), fam(w)), format!("x = {x}: constant {:?}, column {:?}", r.iter().map(|c| show(c)).collect::<Vec<_>>(), rc.iter().map(|c| show(c)).collect::<Vec<_>>())).into());
    }
    if r[1] != r[0] {
        return Err(fail("widen_roundtrip", &format!("{}_{}", fam(t), fam(w)), format!("x = {x}\n  toString(x)                     = {}\n  CAST(CAST(x AS {wn}) AS {tn}) = {}\n  CAST(x AS {wn})               = {}", show(&r[0]), show(&r[1]), show(&r[2]))).into());
    }
    if acc && r[3] != r[0] {
        return Err(fail("widen_accurate_back", &format!("{}_{}", fam(t), fam(w)), format!("x = {x}\n  toString(x) = {}\n  accurateCastOrNull(CAST(x AS {wn}), '{tn}') = {}", show(&r[0]), show(&r[3]))).into());
    }
    // numeric widenings keep the value exactly
    if let (Some(n), true) = (num_of(t, v), w.is_numeric()) {
        let s = String::from_utf8_lossy(&r[2]).to_string();
        let got = match w {
            Ty::F32 | Ty::F64 => s.parse::<f64>().ok().map(Num::f64).or_else(|| parse_exact(&s)),
            _ => parse_exact(&s),
        };
        if got.as_ref().and_then(|g| num_cmp(g, &n)) != Some(Ordering::Equal) && !matches!(n, Num::NaN) {
            return Err(fail("widen_value", &format!("{}_{}", fam(t), fam(w)), format!("x = {x}: CAST(x AS {wn}) = {s}, model value {n:?}")).into());
        }
    }
    Ok(())
}

// ------------------------------------------------------------------------------------------ (d)

/// the model's value of a numeric text, or None when the text is not a number for the target kind
fn text_num(s: &str, to: &Ty) -> Option<Num> {
    let b = s.as_bytes();
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    match to {
        Ty::Int { signed, .. } => {
            if body.is_empty() || !body.bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            if !signed && b[0] == b'-' {
                return None;
            }
            Some(Num::int(Big::parse(s)?))
        }
        _ => {
            // [+-] digits [. digits] [e [+-] digits]
            let (mant, exp) = match body.find(['e', 'E']) {
                Some(i) => (&body[..i], Some(&body[i + 1..])),
                None => (body, None),
            };
            let (ip, fp) = match mant.find('.') {
                Some(i) => (&mant[..i], Some(&mant[i + 1..])),
                None => (mant, None),
            };
            if !ip.bytes().all(|c| c.is_ascii_digit()) || !fp.unwrap_or("").bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            if ip.is_empty() && fp.unwrap_or("").is_empty() {
                return None;
            }
            if let Some(e) = exp {
                let eb = e.strip_prefix(['+', '-']).unwrap_or(e);
                if eb.is_empty() || !eb.bytes().all(|c| c.is_ascii_digit()) {
                    return None;
                }
            }
            parse_exact(s)
        }
    }
}

enum Want {
    Val(Num),
    Null,
    /// the model does not decide
    Any,
}

fn accurate_model(src: &Src, to: &Ty, st: &mut Stats) -> Want {
    let (n, from_dec, from_float, from_text) = match src {
        Src::Typed(t, v) => (num_of(t, v).unwrap(), matches!(t, Ty::Dec(..)), matches!(t, Ty::F32 | Ty::F64), false),
        Src::Text(s) if matches!(to, Ty::Dec(..)) && s.contains(['e', 'E']) && s.bytes().filter(|c| c.is_ascii_digit()).count() > width_maxp(dec_width(match to { Ty::Dec(p, _) => *p, _ => 0 })) as usize => {
            // more mantissa digits than the type holds: the parser gives up before applying the exponent
            st.mask("decimal_text_exponent_long_mantissa");
            return Want::Any;
        }
        Src::Text(s) => match text_num(s, to) {
            Some(n) => (n, false, false, true),
            None if matches!(to, Ty::F32 | Ty::F64) => return Want::Any,
            None if matches!(to, Ty::Dec(..)) && known("dec_sign_only") && ["+", "-", ".", "+.", "-."].contains(&s.as_str()) => {
                st.mask("decimal_text_sign_only_parses_as_zero");
                return Want::Any;
            }
            None => return Want::Null,
        },
    };
    match to {
        Ty::Int { bits, signed } => {
            let Some(tr) = n.trunc() else { return Want::Null };
            if !n.is_integer() {
                if from_dec {
                    // Decimal -> Int truncates the fraction (counted)
                    st.mask("accurate_decimal_to_int_truncates");
                } else {
                    return Want::Null;
                }
            }
            if tr.fits_int(*bits as usize, *signed) { Want::Val(Num::int(tr)) } else { Want::Null }
        }
        Ty::Dec(p, s) => {
            let Some((q, lost)) = n.scaled_trunc(*s as u32) else { return Want::Null };
            if lost {
                if from_float {
                    return Want::Any;
                }
                st.mask("accurate_decimal_scale_truncates");
            }
            let mut fits = q.abs() < Big::pow10(*p as u32);
            if !fits && from_text && q.abs() < Big::pow10(width_maxp(dec_width(*p)) as u32) {
                // docs say the P range is checked on conversion from a string; ClickHouse checks the
                // precision of the underlying type only (recorded once as a finding, then counted)
                if known("decimal_string_range") {
                    ctx_mask_hack(st, "decimal_string_range_unchecked");
                    fits = true;
                } else {
                    return Want::Null;
                }
            }
            if !fits {
                // in memory a Decimal(P, S) holds the full native range; the P range is checked on
                // conversion from a string only (docs: data-types/decimal)
                let native = q.fits_signed(dec_width(*p) as usize);
                if from_text || !native {
                    return Want::Null;
                }
                return Want::Any;
            }
            Want::Val(Num::dec(&q, *s as u32))
        }
        Ty::F64 => {
            if from_float || matches!(n, Num::NaN | Num::PosInf | Num::NegInf) {
                return Want::Any;
            }
            let f = model::to_f64(&n);
            if num_cmp(&Num::f64(f), &n) == Some(Ordering::Equal) { Want::Val(n) } else if from_text || from_dec { Want::Any } else { Want::Null }
        }
        Ty::F32 => {
            if matches!(n, Num::NaN | Num::PosInf | Num::NegInf) {
                return Want::Any;
            }
            let f = model::to_f32(&n);
            if num_cmp(&Num::f64(f as f64), &n) == Some(Ordering::Equal) { Want::Val(n) } else if from_text || from_dec { Want::Any } else { Want::Null }
        }
        _ => Want::Any,
    }
}

fn ctx_mask_hack(st: &mut Stats, k: &str) {
    st.mask(k)
}

fn to_fn(to: &Ty) -> Option<String> {
    Some(match to {
        Ty::Int { bits, signed } => format!("to{}Int{bits}", if *signed { "" } else { "U" }),
        Ty::F32 => "toFloat32".into(),
        Ty::F64 => "toFloat64".into(),
        _ => return None,
    })
}

fn accurate(ctx: &mut Ctx, src: &Src, to: &Ty) -> Result<(), E> {
    let x = match src {
        Src::Typed(t, v) => render(t, v),
        Src::Text(s) => sqlstr(s.as_bytes()),
    };
    let srcfam = match src {
        Src::Typed(t, _) => fam(t),
        Src::Text(_) => "string".into(),
    };
    ctx.st.construct(&format!("accurate:{srcfam}->{}", fam(to)));
    let tn = sqlstr(to.name().as_bytes());
    let mut cols = vec![hx(&format!("accurateCastOrNull(x, {tn})")), hx(&format!("accurateCastOrDefault(x, {tn})")), hx(&format!("CAST(NULL AS {})", "Nullable(String)"))];
    // toXOrNull / toXOrZero for strings
    let ornull = match (src, to) {
        (Src::Text(_), Ty::Dec(p, s)) => Some(format!("toDecimal{}OrNull(x, {s})", dec_width(*p))),
        (Src::Text(_), _) => to_fn(to).map(|f| format!("{f}OrNull(x)")),
        _ => None,
    };
    if let Some(f) = &ornull {
        cols[2] = hx(f);
    }
    let r = ctx.row(&format!("SELECT {} FROM (SELECT {x} AS x)", cols.join(", ")), &[])?;
    // the same conversion over a column (batch path) agrees with the constant (per-value) path
    let rc = ctx.row(&format!("SELECT {} FROM (SELECT materialize({x}) AS x FROM numbers(3)) LIMIT 1 OFFSET 2", cols.join(", ")), &[("max_block_size", "2")])?;
    if rc != r {
        return Err(fail("const_vs_column", &format!("accurate_{srcfam}_{}", fam(to)), format!("x = {x}: constant {:?}, column {:?}", r.iter().map(|c| show(c)).collect::<Vec<_>>(), rc.iter().map(|c| show(c)).collect::<Vec<_>>())).into());
    }
    let got_null = r[0] == b"\\N";
    let acc = match ctx.q(&format!("SELECT {} FROM (SELECT {x} AS x) FORMAT TSV", hx(&format!("accurateCast(x, {tn})"))), &[]) {
        Ok(v) => Some(unhex(v.split(|c| *c == b'\n').next().unwrap_or(&[]))),
        Err(E::Err(..)) => None,
        Err(e) => return Err(e),
    };
    let tag = format!("{srcfam}_{}", fam(to));
    // consistency: accurateCast throws iff accurateCastOrNull is NULL, same value otherwise
    match (&acc, got_null) {
        (None, false) => return Err(fail("accurate_consistency", &tag, format!("x = {x}: accurateCast throws, accurateCastOrNull = {}", show(&r[0]))).into()),
        (Some(a), true) => return Err(fail("accurate_consistency", &tag, format!("x = {x}: accurateCast = {}, accurateCastOrNull is NULL", show(a))).into()),
        (Some(a), false) if *a != r[0] => return Err(fail("accurate_consistency", &tag, format!("x = {x}: accurateCast = {}, accurateCastOrNull = {}", show(a), show(&r[0]))).into()),
        _ => {}
    }
    // accurateCastOrDefault = the value, or the default of the type when NULL
    if !got_null && r[1] != r[0] {
        return Err(fail("accurate_ordefault", &tag, format!("x = {x}: accurateCastOrDefault = {}, accurateCastOrNull = {}", show(&r[1]), show(&r[0]))).into());
    }
    if let Some(f) = &ornull {
        if r[2] != r[0] {
            return Err(fail("ornull_vs_accurate", &tag, format!("x = {x}: {f} = {}, accurateCastOrNull = {}", show(&r[2]), show(&r[0]))).into());
        }
    }
    // the model
    let want = accurate_model(src, to, &mut ctx.st);
    let got = String::from_utf8_lossy(&r[0]).to_string();
    match want {
        Want::Any => ctx.st.mask("accurate_model_undecided"),
        Want::Null => {
            if !got_null {
                return Err(fail("accurate_model_null", &tag, format!("x = {x} to {}: model NULL (not representable / not a number), got {got}", to.name())).into());
            }
        }
        Want::Val(_) if got_null && known("f32dec") && matches!(src, Src::Typed(Ty::F32 | Ty::F64, _)) && matches!(to, Ty::Dec(..)) => {
            ctx.st.mask("float_to_decimal_rounded_in_float_arithmetic");
        }
        Want::Val(n) => {
            if got_null {
                return Err(fail("accurate_model_value", &tag, format!("x = {x} to {}: model {n:?}, got NULL", to.name())).into());
            }
            let g = match to {
                Ty::F32 => parse_as(&got, "Float32"),
                Ty::F64 => parse_as(&got, "Float64"),
                _ => parse_exact(&got),
            };
            if g.as_ref().and_then(|g| num_cmp(g, &n)) != Some(Ordering::Equal) {
                if known("f32dec") && matches!(src, Src::Typed(Ty::F32 | Ty::F64, _)) && matches!(to, Ty::Dec(..)) {
                    ctx.st.mask("float_to_decimal_rounded_in_float_arithmetic");
                    return Ok(());
                }
                return Err(fail("accurate_model_value", &tag, format!("x = {x} to {}: model {}, got {got}", to.name(), num_text(&n))).into());
            }
        }
    }
    Ok(())
}

fn num_text(n: &Num) -> String {
    match n {
        Num::Fin(a, d) => {
            // d is 10^k or 2^k; print as a decimal with up to 40 fractional digits
            let (q, r) = a.abs().divrem(d);
            if r.is_zero() {
                return format!("{}{}", if a.neg { "-" } else { "" }, q);
            }
            let (f, _) = r.mul(&Big::pow10(40)).divrem(d);
            let u = q.mul(&Big::pow10(40)).add(&f);
            let u = if a.neg { u.neg() } else { u };
            dec_text(&u, 40) + "..."
        }
        o => format!("{o:?}"),
    }
}

// ------------------------------------------------------------------------------------------ (e)

/// the value printed for a result of ClickHouse type `rt` (by name), as a number
fn parse_as(text: &str, rt: &str) -> Option<Num> {
    if rt.starts_with("Date") {
        return parse_temporal(text);
    }
    if rt.contains("Float32") {
        let f: f32 = match text {
            "nan" | "-nan" => f32::NAN,
            "inf" => f32::INFINITY,
            "-inf" => f32::NEG_INFINITY,
            s => s.parse().ok()?,
        };
        return Some(Num::f64(f as f64));
    }
    if rt.contains("Float") {
        let f: f64 = match text {
            "nan" | "-nan" => f64::NAN,
            "inf" => f64::INFINITY,
            "-inf" => f64::NEG_INFINITY,
            s => s.parse().ok()?,
        };
        return Some(Num::f64(f));
    }
    match text {
        "true" => return Some(Num::int(Big::from_i64(1))),
        "false" => return Some(Num::int(Big::zero())),
        _ => {}
    }
    parse_exact(text)
}

/// `value` converted to the result type `rt`: floats round to nearest
fn in_type(n: &Num, rt: &str) -> Num {
    if rt.contains("Float32") {
        return Num::f64(model::to_f32(n) as f64);
    }
    if rt.contains("Float64") {
        return Num::f64(model::to_f64(n));
    }
    n.clone()
}

fn is_dec(t: &Ty) -> bool {
    matches!(t, Ty::Dec(..))
}
fn is_float(t: &Ty) -> bool {
    matches!(t, Ty::F32 | Ty::F64)
}

#[allow(clippy::too_many_arguments)]
fn compare(ctx: &mut Ctx, at: &Ty, av: &Val, bt: &Ty, bv: &Val, mat: bool, order_by: bool) -> Result<(), E> {
    let (mut a, mut b) = (render(at, av), render(bt, bv));
    if mat {
        a = format!("materialize({a})");
        b = format!("materialize({b})");
    }
    let tag = format!("{}_{}", fam(at), fam(bt));
    ctx.st.construct(&format!("compare:{tag}"));
    let na = num_of(at, av).or_else(|| temporal_of(at, av)).unwrap();
    let nb = num_of(bt, bv).or_else(|| temporal_of(bt, bv)).unwrap();
    // Decimal vs Float: compared after converting the Decimal to Float64 (Decimal/Float operations
    // are "not defined" and "lose precision": data-types/decimal)
    let dec_float = (is_dec(at) && is_float(bt)) || (is_float(at) && is_dec(bt));
    let (ma, mb) = if dec_float {
        let f = |t: &Ty, n: &Num| if is_dec(t) { Num::f64(model::to_f64(n)) } else { n.clone() };
        (f(at, &na), f(bt, &nb))
    } else {
        (na.clone(), nb.clone())
    };
    let c = num_cmp(&ma, &mb);
    if dec_float && c != num_cmp(&na, &nb) {
        ctx.st.mask("decimal_float_compare_via_float64");
    }
    if dec_float {
        // Decimal -> Float64 is not correctly rounded (unscaled / 10^S in double): skip operands
        // within a few ulps of each other (counted)
        let (fa, fb) = (model::to_f64(&ma), model::to_f64(&mb));
        if fa.is_finite() && fb.is_finite() && (fa - fb).abs() <= 4.0 * f64::EPSILON * fa.abs().max(fb.abs()) {
            ctx.st.mask("decimal_float_compare_near");
            return Ok(());
        }
    }
    let cols = [
        "toString(a < b)".to_string(),
        "toString(a = b)".into(),
        "toString(a > b)".into(),
        "toString(a <= b)".into(),
        "toString(a >= b)".into(),
        "toString(a != b)".into(),
        "toString(greatest(a, b))".into(),
        "toTypeName(greatest(a, b))".into(),
        "toString(least(a, b))".into(),
        "toTypeName(least(a, b))".into(),
        "toString(if(1, a, b))".into(),
        "toString(if(0, a, b))".into(),
        "toTypeName(if(1, a, b))".into(),
        "dynamicType(CAST(if(1, a, b) AS Dynamic))".into(),
        "dynamicType(CAST(if(0, a, b) AS Dynamic))".into(),
    ];
    // three groups: comparisons, greatest/least, if; a group that the analyzer rejects (no
    // supertype, illegal types) is counted and skipped
    let mut s: Vec<String> = vec![String::new(); cols.len()];
    let mut ok_group = [true; 3];
    for (gi, range) in [(0usize, 0..6usize), (1, 6..10), (2, 10..15)] {
        let q = format!("SELECT {} FROM (SELECT {a} AS a, {b} AS b)", cols[range.clone()].iter().map(|c| format!("hex({c})")).collect::<Vec<_>>().join(", "));
        match ctx.row(&q, &[]) {
            Ok(r) => {
                for (i, x) in range.clone().zip(r) {
                    s[i] = String::from_utf8_lossy(&x).to_string();
                }
            }
            Err(E::Err(407, m)) if gi == 0 => {
                if known("deccmp") {
                    ctx.st.mask("decimal_compare_overflow_exception");
                    return Ok(());
                }
                return Err(fail("decimal_compare_overflow", &tag, format!("a = {a} ({}), b = {b} ({}): comparison throws: {m}", at.name(), bt.name())).into());
            }
            Err(E::Err(407, m)) => {
                if known("decgreatest") {
                    ctx.st.mask(&format!("decimal_supertype_overflow_exception_group{gi}"));
                    ok_group[gi] = false;
                    continue;
                }
                return Err(fail(if gi == 1 { "greatest_decimal_overflow" } else { "if_decimal_overflow" }, &tag, format!("a = {a} ({}), b = {b} ({}): {} throws: {m}", at.name(), bt.name(), if gi == 1 { "greatest/least" } else { "if" })).into());
            }
            Err(E::Err(code, m)) if gi > 0 && (code == 386 || code == 43 || m.contains("supertype")) => {
                ctx.st.experr(&format!("compare_group{gi}_rejected:{tag}:{}", msg_words(&m)));
                ok_group[gi] = false;
            }
            Err(e) => return Err(e),
        }
    }
    let want = |o: Option<Ordering>, f: fn(Ordering) -> bool| if o.is_some_and(f) { "1" } else { "0" };
    let expect = [
        want(c, |o| o == Ordering::Less),
        want(c, |o| o == Ordering::Equal),
        want(c, |o| o == Ordering::Greater),
        want(c, |o| o != Ordering::Greater),
        want(c, |o| o != Ordering::Less),
        if c == Some(Ordering::Equal) { "0" } else { "1" },
    ];
    let names = ["<", "=", ">", "<=", ">=", "!="];
    for i in 0..6 {
        if s[i] != expect[i] {
            return Err(fail("compare_op", &tag, format!("a = {a} ({}), b = {b} ({}): a {} b = {}, model {} (exact a {}, b {})", at.name(), bt.name(), names[i], s[i], expect[i], num_text(&na), num_text(&nb))).into());
        }
    }
    // greatest/least: the value of the larger/smaller argument, in the result type
    if !ok_group[1] {
    } else if matches!(na, Num::NaN) || matches!(nb, Num::NaN) {
        ctx.st.mask("greatest_least_nan_skipped");
    } else {
        let (hi, lo) = if c == Some(Ordering::Less) { (&nb, &na) } else { (&na, &nb) };
        // for equal values pick either
        for (k, which, val) in [(6usize, "greatest", hi), (8, "least", lo)] {
            let rt = &s[k + 1];
            if rt.starts_with("Variant") || rt.starts_with("Dynamic") {
                ctx.st.mask("greatest_least_variant_result");
                continue;
            }
            let got = parse_as(&s[k], rt);
            let exp = in_type(val, rt);
            let ok = got.as_ref().and_then(|g| num_cmp(g, &exp)) == Some(Ordering::Equal);
            if !ok {
                if dec_float {
                    ctx.st.mask("greatest_least_decimal_float");
                    continue;
                }
                if rt.contains("Float") && !(is_float(at) && is_float(bt)) {
                    // the value converted to a float supertype (int64/float -> Float64 is lossy by design)
                    ctx.st.mask("greatest_least_float_supertype");
                    continue;
                }
                if known("decgreatest") && rt.starts_with("Decimal") {
                    ctx.st.mask("greatest_least_decimal_result_type_too_narrow");
                    continue;
                }
                if known("dtgreatest") && rt.starts_with("DateTime(") && (matches!(at, Ty::Date | Ty::Date32) || matches!(bt, Ty::Date | Ty::Date32)) {
                    ctx.st.mask("greatest_least_date_beyond_datetime_range");
                    continue;
                }
                return Err(fail(&format!("{which}_value"), &tag, format!("a = {a} ({}), b = {b} ({}): {which} = {} :: {rt}, model {} (exact a {}, b {})", at.name(), bt.name(), s[k], num_text(&exp), num_text(&na), num_text(&nb))).into());
            }
        }
    }
    // if(c, a, b): the chosen argument keeps its value in the supertype
    let rt = &s[12];
    let if_pairs = if ok_group[2] { vec![(10usize, &na, &s[13], at), (11, &nb, &s[14], bt)] } else { vec![] };
    for (k, val, dt, t) in if_pairs {
        if rt.starts_with("Variant") {
            // the Variant result must hold the chosen argument with its own type
            let tn = t.name().replace(", ", ",");
            if dt.replace(", ", ",") != tn && !(matches!(t, Ty::Dec(..)) && dt.starts_with("Decimal")) {
                return Err(fail("if_variant_type", &tag, format!("a = {a}, b = {b}: if(..) :: {rt} holds {dt}, want {}", t.name())).into());
            }
        }
        let got = parse_as(&s[k], if rt.starts_with("Variant") { dt } else { rt });
        let exp = if rt.starts_with("Variant") { val.clone() } else { in_type(val, rt) };
        if matches!(exp, Num::NaN) {
            continue;
        }
        if got.as_ref().and_then(|g| num_cmp(g, &exp)) != Some(Ordering::Equal) {
            if rt.contains("Float") && !(is_float(at) && is_float(bt)) {
                ctx.st.mask("if_float_supertype");
                continue;
            }
            if known("bool_supertype") && rt == "Bool" {
                ctx.st.mask("bool_supertype_loses_values");
                continue;
            }
            if known("decgreatest") && rt.starts_with("Decimal") {
                ctx.st.mask("if_decimal_result_type_too_narrow");
                continue;
            }
            return Err(fail("if_value", &tag, format!("a = {a} ({}), b = {b} ({}): if({}, a, b) = {} :: {rt}, want {}", at.name(), bt.name(), if k == 10 { 1 } else { 0 }, s[k], num_text(val))).into());
        }
    }
    // ORDER BY agrees with greatest/least: max and min of a two-row union
    if order_by && !matches!(na, Num::NaN) && !matches!(nb, Num::NaN) {
        let q = format!("SELECT hex(toString(x)), hex(toTypeName(x)) FROM (SELECT {a} AS x UNION ALL SELECT {b} AS x) ORDER BY x DESC");
        match ctx.q(&format!("{q} FORMAT TSV"), &[]) {
            Ok(out) => {
                let lines: Vec<Vec<Vec<u8>>> = out.split(|c| *c == b'\n').filter(|l| !l.is_empty()).map(|l| l.split(|c| *c == b'\t').map(unhex).collect()).collect();
                if lines.len() == 2 {
                    let t0 = String::from_utf8_lossy(&lines[0][1]).to_string();
                    if t0.starts_with("Variant") {
                        // Variant values of different types order by type name first (data-types/variant)
                        ctx.st.mask("orderby_variant_union");
                        return Ok(());
                    }
                    if dec_float {
                        ctx.st.mask("orderby_decimal_float");
                        return Ok(());
                    }
                    let v0 = parse_as(&String::from_utf8_lossy(&lines[0][0]), &t0);
                    let v1 = parse_as(&String::from_utf8_lossy(&lines[1][0]), &String::from_utf8_lossy(&lines[1][1]));
                    if let (Some(v0), Some(v1)) = (v0, v1) {
                        if num_cmp(&v0, &v1) == Some(Ordering::Less) {
                            return Err(fail("orderby_desc", &tag, format!("a = {a}, b = {b}: ORDER BY x DESC gives {:?} before {:?} ({t0})", num_text(&v0), num_text(&v1))).into());
                        }
                    }
                }
            }
            Err(E::Err(..)) => ctx.st.experr("orderby_union_error"),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

// ------------------------------------------------------------------------------------------ (f)

#[allow(clippy::too_many_arguments)]
fn decarith(ctx: &mut Ctx, at: &Ty, av: &Val, bt: &Ty, bv: &Val, op: u8, check: bool, mat: bool) -> Result<(), E> {
    // operands: Decimal(P, S), or an integer ("the result is Decimal of the same size as an argument":
    // the integer must fit the native width of the Decimal, and counts with scale 0)
    let opnd = |t: &Ty, v: &Val| -> (Option<u8>, u32, Big) {
        match (t, v) {
            (Ty::Dec(p, s), Val::Dec(u)) => (Some(*p), *s as u32, u.clone()),
            (Ty::Int { .. }, Val::Int(x)) => (None, 0, x.clone()),
            _ => unreachable!(),
        }
    };
    let (pa, s1, ua) = opnd(at, av);
    let (pb, s2, ub) = opnd(bt, bv);
    let (mut a, mut b) = (render(at, av), render(bt, bv));
    if mat {
        a = format!("materialize({a})");
        b = format!("materialize({b})");
    }
    let opc = ["+", "-", "*", "/"][op as usize];
    let opn = ["plus", "minus", "multiply", "divide"][op as usize];
    let w = pa.map(dec_width).unwrap_or(0).max(pb.map(dec_width).unwrap_or(0));
    let maxp = width_maxp(w);
    let bits = w as usize;
    let int_side = if pa.is_none() { "_intleft" } else if pb.is_none() { "_intright" } else { "" };
    let tag = format!("{opn}_decimal{w}{int_side}");
    ctx.st.construct(&format!("decarith:{opn}:{w}{int_side}:{}", if check { "checked" } else { "unchecked" }));
    let int_dividend = pa.is_none() && op == 3;
    let int_over = (pa.is_none() && !ua.fits_signed(bits)) || (pb.is_none() && !ub.fits_signed(bits));
    // an integer dividend is brought to the scale of the divisor (observed: Int / Decimal(P, S) is Decimal(.., S))
    let (ua, s1) = if int_dividend { (ua.mul(&Big::pow10(s2)), s2) } else { (ua, s1) };
    // "Decimal of the same size as an argument": with an integer operand the result keeps the P of the Decimal
    let res_p = match (pa, pb) {
        (Some(_), Some(_)) => maxp,
        (Some(p), None) | (None, Some(p)) => p,
        _ => unreachable!(),
    };
    let checked_native = check && w <= 64;
    let fits = |x: &Big| x.fits_signed(bits);
    // model: Ok((unscaled, scale)) | Err(must_throw: bool) ; None = undecided (unchecked overflow)
    enum M {
        V(Big, u32),
        Throw(&'static str),
        Undecided(&'static str),
        /// a value or an exception are both acceptable; the value must be this one
        ValueOrThrow(Big, u32, &'static str),
    }
    let m = if int_over {
        if check { M::Throw("int_operand_does_not_fit") } else { M::Undecided("decimal_unchecked_int_operand") }
    } else {
        match op {
        0 | 1 => {
            let s = s1.max(s2);
            let xa = ua.mul(&Big::pow10(s - s1));
            let xb = ub.mul(&Big::pow10(s - s2));
            let scaled_over = !fits(&xa) || !fits(&xb);
            let r = if op == 0 { xa.add(&xb) } else { xa.sub(&xb) };
            if scaled_over {
                if checked_native { M::Throw("scale_up_overflow") } else { M::Undecided("decimal_unchecked_scale_up_overflow") }
            } else if !fits(&r) {
                if check { M::Throw("sum_overflow") } else { M::Undecided("decimal_unchecked_overflow") }
            } else {
                M::V(r, s)
            }
        }
        2 => {
            let s = s1 + s2;
            if s > maxp as u32 {
                M::Throw("scale_out_of_bounds")
            } else {
                let r = ua.mul(&ub);
                if !fits(&r) {
                    if checked_native { M::Throw("product_overflow") } else { M::Undecided("decimal_unchecked_overflow") }
                } else {
                    M::V(r, s)
                }
            }
        }
        _ => {
            if ub.is_zero() {
                M::Throw("division_by_zero")
            } else if check && s1 + s2 > maxp as u32 && !int_dividend {
                // observed: the division throws "Overflow during decimal division" whenever S1 + S2
                // exceeds the precision of the result type, whatever the values (undocumented; counted)
                M::Throw("divide_scale_sum_exceeds_precision")
            } else {
                let num = ua.mul(&Big::pow10(s2));
                let (q, _) = num.divrem(&ub);
                if check && int_dividend && s1 + s2 > maxp as u32 && fits(&q) && (fits(&num) || w <= 64) {
                    // Int / Decimal(P, S) with 2 S > max precision: Decimal32/64 throw, wider types compute
                    M::ValueOrThrow(q, s1, "int_dividend_scale_sum")
                } else if !fits(&num) {
                    if fits(&q) {
                        if checked_native { M::ValueOrThrow(q, s1, "dividend_scale_up_overflow") } else { M::Undecided("decimal_unchecked_scale_up_overflow") }
                    } else if checked_native {
                        M::Throw("quotient_overflow")
                    } else {
                        M::Undecided("decimal_unchecked_overflow")
                    }
                } else if !fits(&q) {
                    if check { M::Throw("quotient_overflow") } else { M::Undecided("decimal_unchecked_overflow") }
                } else {
                    M::V(q, s1)
                }
            }
        }
    }
    };
    let settings = [("decimal_check_overflow", if check { "1" } else { "0" })];
    let q = format!("SELECT hex(toString(r)), hex(toTypeName(r)) FROM (SELECT {a} {opc} {b} AS r)");
    let got = match ctx.row(&q, &settings) {
        Ok(r) => Ok((String::from_utf8_lossy(&r[0]).to_string(), String::from_utf8_lossy(&r[1]).to_string())),
        Err(E::Err(code, msg)) => Err((code, msg)),
        Err(e) => return Err(e),
    };
    let ctxs = format!("a = {a} :: {}, b = {b} :: {}, a {opc} b, decimal_check_overflow = {}", at.name(), bt.name(), check as u8);
    let check_val = |ctx: &mut Ctx, u: &Big, s: u32, text: &str, rt: &str| -> Result<(), E> {
        let want_t = format!("Decimal({res_p}, {s})");
        if rt != want_t {
            return Err(fail("decarith_type", &tag, format!("{ctxs}: result type {rt}, docs say {want_t}")).into());
        }
        let want = dec_text(u, s);
        if text != want {
            return Err(fail("decarith_value", &tag, format!("{ctxs}: got {text}, model {want}")).into());
        }
        let _ = ctx;
        Ok(())
    };
    match (m, got) {
        (M::V(u, s), Ok((text, rt))) => check_val(ctx, &u, s, &text, &rt)?,
        (M::V(_, _), Err((_, msg))) if op == 3 && s1 < s2 && msg.contains("scale is less than") && !int_dividend => {
            // docs: "divide: S = S1"; ClickHouse rejects S1 < S2 (counted, a doc gap)
            ctx.st.experr("decimal_divide_scale_less_than_divisor_scale")
        }
        (M::V(u, s), Err((code, msg))) => return Err(fail("decarith_unexpected_error", &tag, format!("{ctxs}: model {}, got code {code}: {msg}", dec_text(&u, s))).into()),
        (M::Throw(why), Ok((text, rt))) => return Err(fail("decarith_missing_error", &format!("{tag}_{why}"), format!("{ctxs}: model throws ({why}), got {text} :: {rt}")).into()),
        (M::Throw(why), Err(_)) => ctx.st.experr(&format!("decarith_throw:{why}")),
        (M::ValueOrThrow(..), Err((_, msg))) if op == 3 && s1 < s2 && !int_dividend && msg.contains("scale is less than") => ctx.st.experr("decimal_divide_scale_less_than_divisor_scale"),
        (M::Undecided(k), _) => ctx.st.mask(k),
        (M::ValueOrThrow(_, _, k), Err(_)) => ctx.st.mask(&format!("{k}_threw")),
        (M::ValueOrThrow(u, s, k), Ok((text, rt))) => {
            ctx.st.mask(&format!("{k}_value"));
            check_val(ctx, &u, s, &text, &rt)?
        }
    }
    Ok(())
}

// ------------------------------------------------------------------------------------------ (g)

fn vardyn(ctx: &mut Ctx, members: &[Ty], rows: &[Val], max_types: u8, engine: u8, optimize: bool) -> Result<(), E> {
    let vt = Ty::Variant(members.to_vec());
    let dt = Ty::Dynamic(max_types);
    let tbl = format!("{}.vd", ctx.db);
    ctx.st.construct(&format!("vardyn:engine{engine}:members{}", members.len()));
    for m in members {
        ctx.st.construct(&format!("variant_member:{}", fam(m)));
    }
    ctx.q(&format!("DROP TABLE IF EXISTS {tbl}"), &[])?;
    let eng = match engine {
        0 => "Memory".to_string(),
        1 => "MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0".to_string(),
        _ => "MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 1000000000".to_string(),
    };
    ctx.q(&format!("CREATE TABLE {tbl} (id UInt32, v {}, d {}) ENGINE = {eng}", vt.name(), dt.name()), &[])?;
    // one insert per two rows: several parts, several Dynamic type sets
    for (chunk_i, chunk) in rows.chunks(2).enumerate() {
        let sel: Vec<String> = chunk
            .iter()
            .enumerate()
            .map(|(j, r)| {
                let id = chunk_i * 2 + j;
                let inner = match r {
                    Val::Var(i, x) => render(&members[*i], x),
                    _ => "NULL".into(),
                };
                format!("SELECT {id} AS id, CAST({inner} AS {}) AS v, CAST({inner} AS {}) AS d", vt.name(), dt.name())
            })
            .collect();
        // CAST(String AS Variant/Dynamic) parses the string (data-types/variant): disable inference so a
        // String value stays a String
        ctx.q(&format!("INSERT INTO {tbl} {}", sel.join(" UNION ALL ")), &[("cast_string_to_variant_use_inference", "0"), ("cast_string_to_dynamic_use_inference", "0")])?;
    }
    if optimize && engine != 0 {
        ctx.q(&format!("OPTIMIZE TABLE {tbl} FINAL"), &[])?;
    }
    for (id, r) in rows.iter().enumerate() {
        let (tname_expr, x, mt) = match r {
            Val::Var(i, x) => (format!("toTypeName({})", render(&members[*i], x)), render(&members[*i], x), Some(&members[*i])),
            _ => ("'None'".into(), "NULL".into(), None),
        };
        let mut cols = vec![
            hx("variantType(v)"),
            format!("hex({tname_expr})"),
            hx("v"),
            hx(&x),
            hx("dynamicType(d)"),
            hx("d"),
            hx("isNull(d)"),
            hx("isNull(v)"),
        ];
        // CAST to an extension of the Variant keeps the member type (data-types/variant, "Converting a
        // Variant to another Variant")
        let ext = [Ty::Str, Ty::Int { bits: 64, signed: true }, Ty::Array(Box::new(Ty::Int { bits: 8, signed: false })), Ty::Uuid]
            .into_iter()
            .find(|e| !members.iter().any(|m| m.name() == e.name()))
            .unwrap();
        let mut ext_members = members.to_vec();
        ext_members.push(ext);
        let ext_t = Ty::Variant(ext_members).name();
        cols.push(hx(&format!("variantType(CAST(v AS {ext_t}))")));
        if let Some(m) = mt {
            let mn = sqlstr(m.name().as_bytes());
            cols.push(hx(&format!("variantElement(v, {mn})")));
            cols.push(hx(&format!("CAST(v AS {})", m.name())));
            cols.push(hx(&format!("dynamicElement(d, {mn})")));
            cols.push(hx(&format!("CAST(d AS {})", vt.name())));
        }
        let res = ctx.row(&format!("SELECT {} FROM {tbl} WHERE id = {id}", cols.join(", ")), &[("cast_string_to_variant_use_inference", "0"), ("cast_string_to_dynamic_use_inference", "0")])?;
        let s = |i: usize| show(&res[i]);
        let what = format!("row {id}: inserted {x}");
        if res[0] != res[1] {
            return Err(fail("variant_type", &mt.map(fam).unwrap_or("null".into()), format!("{what}: variantType(v) = {}, toTypeName(x) = {}", s(0), s(1))).into());
        }
        if mt.is_some() && res[2] != res[3] {
            return Err(fail("variant_value", &mt.map(fam).unwrap_or_default(), format!("{what}: toString(v) = {}, toString(x) = {}", s(2), s(3))).into());
        }
        let dyn_want: &[u8] = if mt.is_some() { &res[1] } else { b"None" };
        if res[4] != dyn_want {
            return Err(fail("dynamic_type", &mt.map(fam).unwrap_or("null".into()), format!("{what}: dynamicType(d) = {}, want {}", s(4), show(dyn_want))).into());
        }
        if mt.is_some() && res[5] != res[3] {
            return Err(fail("dynamic_value", &mt.map(fam).unwrap_or_default(), format!("{what}: toString(d) = {}, toString(x) = {}", s(5), s(3))).into());
        }
        let null_want: &[u8] = if mt.is_none() { b"1" } else { b"0" };
        if res[6] != null_want || res[7] != null_want {
            return Err(fail("variant_isnull", &mt.map(fam).unwrap_or("null".into()), format!("{what}: isNull(d) = {}, isNull(v) = {}", s(6), s(7))).into());
        }
        if res[8] != res[0] {
            return Err(fail("variant_extension_type", &mt.map(fam).unwrap_or("null".into()), format!("{what}: variantType(CAST(v AS {ext_t})) = {}, variantType(v) = {}", s(8), s(0))).into());
        }
        if let Some(m) = mt {
            if res[9] != res[3] {
                return Err(fail("variant_element", &fam(m), format!("{what}: variantElement(v, '{}') = {}, want {}", m.name(), s(9), s(3))).into());
            }
            if res[10] != res[3] {
                return Err(fail("variant_cast_member", &fam(m), format!("{what}: CAST(v AS {}) = {}, want {}", m.name(), s(10), s(3))).into());
            }
            if res[11] != res[3] {
                return Err(fail("dynamic_element", &fam(m), format!("{what}: dynamicElement(d, '{}') = {}, want {}", m.name(), s(11), s(3))).into());
            }
            if res[12] != res[3] {
                return Err(fail("dynamic_to_variant", &fam(m), format!("{what}: CAST(d AS {}) = {}, want {}", vt.name(), s(12), s(3))).into());
            }
        }
    }
    ctx.q(&format!("DROP TABLE {tbl}"), &[])?;
    Ok(())
}

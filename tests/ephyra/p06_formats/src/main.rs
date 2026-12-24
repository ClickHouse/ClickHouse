//! p06_formats: data format round trip for ClickHouse, driven by an ephyra generator.
//!
//!   p06_formats search <seed> <secs> <out>   search, findings in <out>/findings/<sig>/<n>/
//!   p06_formats sample <seed> <n>            print generated cases as SQL
//!   p06_formats repro <case.json>            re-run a saved case (exit 1 = reproduces)
mod gen;

use chdriver::{msg_words, Ch, ChErr, LOGICAL_ERROR};
use ephyra::{Config, GenExt, Run, Source};
use gen::{Case, Ty, Val};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::Read;
use std::rc::Rc;
use std::time::{Duration, Instant};

const COMMON: &[(&str, &str)] = &[
    ("allow_suspicious_low_cardinality_types", "1"),
    ("allow_suspicious_variant_types", "1"),
    ("allow_suspicious_fixed_string_types", "1"),
    ("allow_suspicious_types_in_order_by", "1"),
    ("flatten_nested", "0"),
    ("enable_time_time64_type", "1"),
    ("enable_nullable_tuple_type", "1"),
    ("allow_experimental_bigint_types", "1"),
];

struct H {
    ch: Ch,
    agent: ureq::Agent,
}

impl H {
    fn new(n: u32) -> H {
        H { ch: Ch::new(n), agent: ureq::AgentBuilder::new().timeout(Duration::from_secs(60)).build() }
    }
    /// raw bytes of the answer
    fn q(&self, sql: &str) -> Result<Vec<u8>, ChErr> {
        let mut r = self.agent.post(&self.ch.base);
        for (k, v) in COMMON {
            r = r.query(k, v);
        }
        match r.send_string(sql) {
            Ok(resp) => {
                let mut v = vec![];
                resp.into_reader().take(64 << 20).read_to_end(&mut v).map_err(|e| ChErr::Transport(e.to_string()))?;
                // an exception after the first bytes of the body are sent
                if let Some(i) = find(&v, b"Code: ") {
                    if find(&v[i..], b"DB::Exception").is_some() {
                        let body = String::from_utf8_lossy(&v[i..]).to_string();
                        let code = body[6..].split(|c: char| !c.is_ascii_digit()).next().and_then(|s| s.parse().ok()).unwrap_or(-1);
                        if code == LOGICAL_ERROR || body.contains("(LOGICAL_ERROR)") {
                            return Err(ChErr::Server { code, msg: body });
                        }
                    }
                }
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
}

fn find(h: &[u8], n: &[u8]) -> Option<usize> {
    h.windows(n.len()).position(|w| w == n)
}

fn setting_lit(v: &str) -> String {
    // integers bare, everything else quoted: a float literal for a String setting (output_format_parquet_version=1.0)
    // is a BAD_GET exception, and string literals convert to numeric settings
    if !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) { v.to_string() } else { gen::esc(v.as_bytes()) }
}

fn settings_clause(extra: &[(String, String)]) -> String {
    if extra.is_empty() {
        return String::new();
    }
    let parts: Vec<String> = extra.iter().map(|(k, v)| format!("{k}={}", setting_lit(v))).collect();
    format!(" SETTINGS {}", parts.join(", "))
}

/// expression that makes the concrete types inside Variant/Dynamic/JSON visible in text
fn tag_expr(e: &str, t: &Ty, depth: u32) -> Option<String> {
    let x = format!("x{depth}");
    match t {
        Ty::Var(_) | Ty::Geometry => Some(format!("toString(variantType({e}))")),
        Ty::Dyn(_) => Some(format!("dynamicType({e})")),
        Ty::Json(_) => Some(format!("toString(JSONAllPathsWithTypes({e}))")),
        Ty::Arr(i) => tag_expr(&x, i, depth + 1).map(|inner| format!("arrayMap({x} -> {inner}, {e})")),
        Ty::Null(i) | Ty::LC(i) => tag_expr(e, i, depth),
        Ty::Map(_, v) => tag_expr(&x, v, depth + 1).map(|inner| format!("arrayMap({x} -> {inner}, mapValues({e}))")),
        Ty::Tup(es) => {
            let parts: Vec<String> =
                es.iter().enumerate().filter_map(|(i, (_, et))| tag_expr(&format!("tupleElement({e}, {})", i + 1), et, depth + 1)).collect();
            if parts.is_empty() { None } else { Some(format!("tuple({})", parts.join(", "))) }
        }
        Ty::Nested(fs) => {
            let parts: Vec<String> =
                fs.iter().enumerate().filter_map(|(i, (_, et))| tag_expr(&format!("tupleElement({x}, {})", i + 1), et, depth + 1)).collect();
            if parts.is_empty() { None } else { Some(format!("arrayMap({x} -> tuple({}), {e})", parts.join(", "))) }
        }
        _ => None,
    }
}

pub struct Rendered {
    pub setup: Vec<String>,
    pub export: String,
    pub read_orig: String,
    pub read_file: String,
    pub describe: Option<String>,
    /// output column index -> case column index (None = id)
    pub colmap: Vec<Option<usize>>,
    /// output column index is a type-tag column
    pub is_tag: Vec<bool>,
}

fn ext(fmt: &str) -> String {
    fmt.to_ascii_lowercase()
}

pub fn file_path(c: &Case) -> String {
    format!("p06/data.{}", ext(&c.fmt))
}

/// the structure string of the table (as `system.columns` would give; computed locally)
fn structure(c: &Case) -> String {
    let mut s = vec!["id UInt32".to_string()];
    for (i, t) in c.cols.iter().enumerate() {
        s.push(format!("c{i} {}", gen::ty_sql(t)));
    }
    s.join(", ")
}

fn wset(c: &Case) -> Vec<(String, String)> {
    let mut w: Vec<(String, String)> = c.wset.clone();
    if c.repeat > 1 {
        w.retain(|(k, _)| !(k == "max_block_size" || k.ends_with("row_group_size") || k.ends_with("batch_size") || k.ends_with("page_row_limit") || k.ends_with("index_stride")));
    }
    w.push(("engine_file_truncate_on_insert".into(), "1".into()));
    w
}

fn rset(c: &Case) -> Vec<(String, String)> {
    let mut r = c.rset.clone();
    if c.repeat > 1 {
        r.retain(|(k, _)| !(k == "max_block_size" || k.ends_with("max_block_size") || k.ends_with("batch_size")));
    }
    r
}

pub fn render(c: &Case) -> Rendered {
    let st = structure(c);
    let mut setup = vec!["DROP TABLE IF EXISTS t".to_string()];
    setup.push(format!("CREATE TABLE t ({st}) ENGINE = MergeTree ORDER BY id{}", settings_clause(&[])));
    if !c.rows.is_empty() {
        let sel: Vec<String> = c
            .rows
            .iter()
            .enumerate()
            .map(|(ri, r)| {
                let mut cols = vec![format!("{}::UInt32 AS id", ri + 1)];
                for (k, v) in r.iter().enumerate() {
                    cols.push(format!("{} AS c{k}", gen::val_sql(&c.cols[k], v)));
                }
                format!("SELECT {}", cols.join(", "))
            })
            .collect();
        setup.push(format!("INSERT INTO t SELECT * FROM ({}){}", sel.join(" UNION ALL "), settings_clause(&[])));
        if c.repeat > 1 {
            let names: Vec<String> = (0..c.cols.len()).map(|i| format!("c{i}")).collect();
            let rest = if names.is_empty() { String::new() } else { format!(", {}", names.join(", ")) };
            setup.push(format!(
                "INSERT INTO t SELECT id + 100 * (number + 1) AS id{rest} FROM t, numbers({}) ORDER BY id{}",
                c.repeat - 1,
                settings_clause(&[])
            ));
        }
    }
    let path = file_path(c);
    let export = format!("INSERT INTO FUNCTION file('{path}', '{}', {}) SELECT * FROM t ORDER BY id{}", c.fmt, gen::esc(st.as_bytes()), settings_clause(&wset(c)));
    let mut sel = vec!["id".to_string()];
    let mut colmap = vec![None];
    let mut is_tag = vec![false];
    for (i, t) in c.cols.iter().enumerate() {
        sel.push(format!("c{i}"));
        colmap.push(Some(i));
        is_tag.push(false);
        if let Some(tg) = tag_expr(&format!("c{i}"), t, 0) {
            sel.push(tg);
            colmap.push(Some(i));
            is_tag.push(true);
        }
    }
    let sel = sel.join(", ");
    // the case's read settings also go on the table query: they can change how the comparison output is
    // formatted (format_tsv_null_representation), and they do nothing else to a MergeTree read
    let read_orig = format!("SELECT {sel} FROM t ORDER BY id{} FORMAT TabSeparated", settings_clause(&rset(c)));
    let read_file = format!("SELECT {sel} FROM file('{path}', '{}', {}) ORDER BY id{} FORMAT TabSeparated", c.fmt, gen::esc(st.as_bytes()), settings_clause(&rset(c)));
    let describe = if matches!(c.fmt.as_str(), "Native" | "RowBinaryWithNamesAndTypes") {
        Some(format!("DESCRIBE TABLE file('{path}', '{}'){} FORMAT TabSeparated", c.fmt, settings_clause(&rset(c))))
    } else {
        None
    };
    Rendered { setup, export, read_orig, read_file, describe, colmap, is_tag }
}

#[derive(Debug, Clone)]
pub struct Fail {
    /// oracle: roundtrip, readback, inference, crash, logical
    pub oracle: &'static str,
    pub fmt: String,
    pub family: String,
    pub msg: String,
}

impl Fail {
    fn eph_sig(&self) -> String {
        format!("{}__{}", self.oracle, self.fmt)
    }
    fn signature(&self) -> String {
        format!("{}__{}__{}", self.oracle, self.fmt, self.family)
    }
}

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    pub ok: u64,
    pub setup_err: BTreeMap<String, u64>,
    pub export_err: BTreeMap<String, u64>,
    pub masked: BTreeMap<String, u64>,
    pub per_format: BTreeMap<String, u64>,
    pub per_format_ok: BTreeMap<String, u64>,
    pub constructs: BTreeMap<String, u64>,
    pub settings_used: BTreeMap<String, u64>,
    pub rows_total: u64,
    pub repeat_cases: u64,
}

fn words(e: &ChErr) -> String {
    match e {
        ChErr::Server { msg, .. } => msg_words(msg),
        ChErr::Transport(m) => format!("transport_{}", msg_words(m)),
    }
}

fn err_short(e: &ChErr) -> String {
    let m = e.msg();
    let m = m.split("Exception: ").nth(1).unwrap_or(m);
    m.chars().take(400).collect()
}

/// family of a whole case (first column) when no column is singled out
fn case_family(c: &Case) -> String {
    c.cols.first().map(gen::family).unwrap_or_else(|| "nocols".into())
}

/// exact family for errors: the column the server names in the message, else the only column
fn err_family(c: &Case, msg: &str) -> String {
    for (i, t) in c.cols.iter().enumerate() {
        let n = format!("c{i}");
        if msg.contains(&format!("'{n}'")) || msg.contains(&format!("`{n}`")) || msg.contains(&format!("column {n}")) || msg.contains(&format!("{n}:")) {
            return gen::family(t);
        }
    }
    case_family(c)
}

fn bug(h: &H, e: &ChErr, c: &Case, phase: &str) -> Option<Fail> {
    let sig = h.ch.bug_signature(e)?;
    if sig == "crash" {
        h.ch.ensure_up();
    }
    let oracle: &'static str = if sig.starts_with("logical") { "logical" } else if sig == "hang" { "hang" } else { "crash" };
    Some(Fail { oracle, fmt: c.fmt.clone(), family: format!("{}_{}", phase, err_family(c, e.msg())), msg: format!("{phase}: {sig}: {}", err_short(e)) })
}

/// documented lossy cases (narrow): returns the mask class name when the case is exempt from the row comparison
fn lossy_mask(c: &Case) -> Option<&'static str> {
    fn any_leaf(v: &Val, p: &dyn Fn(&[u8]) -> bool) -> bool {
        match v {
            Val::L(b) => p(b),
            Val::Null | Val::Json(_) => false,
            Val::Arr(x) | Val::Tup(x) => x.iter().any(|y| any_leaf(y, p)),
            Val::Map(kv) => kv.iter().any(|(a, b)| any_leaf(a, p) || any_leaf(b, p)),
            Val::Var(_, x) | Val::Dyn(_, x) => any_leaf(x, p),
        }
    }
    let raw = c.fmt == "TabSeparatedRaw" || (c.fmt == "CustomSeparated" && c.wset.iter().any(|(k, v)| k == "format_custom_escaping_rule" && v == "Raw"));
    if raw {
        // TabSeparatedRaw.mdx: "When parsing with this format, tabs or line-feeds are not allowed in each field."
        let bad = |b: &[u8]| b.iter().any(|&x| x == b'\t' || x == b'\n' || x == b'\r') || b == b"\\N" || b.is_empty();
        if c.rows.iter().any(|r| r.iter().any(|v| any_leaf(v, &bad))) {
            return Some("raw_unescaped_tab_newline");
        }
    }
    let any = |p: &dyn Fn(&[u8]) -> bool| c.rows.iter().any(|r| r.iter().any(|v| any_leaf(v, p)));
    let wset_is = |k: &str, v: &str| c.wset.iter().any(|(a, b)| a == k && b == v);
    let json_family = c.fmt.starts_with("JSON") || (c.fmt == "CustomSeparated" && wset_is("format_custom_escaping_rule", "JSON"));
    if json_family && !wset_is("output_format_json_quote_denormals", "1") {
        // output-format.mdx, output_format_json_quote_denormals: "Enables +nan, -nan, +inf, -inf outputs in JSON output format" (off: null)
        // (geo leaves hold several coordinates: "(nan,inf)")
        let nonfinite = |b: &[u8]| matches!(b, b"nan" | b"-nan" | b"inf" | b"-inf") || (b.first() == Some(&b'(') || b.first() == Some(&b'[')) && (find(b, b"nan").is_some() || find(b, b"inf").is_some());
        if any(&nonfinite) {
            return Some("json_nonfinite_float_as_null");
        }
    }
    if json_family && any(&|b: &[u8]| std::str::from_utf8(b).is_err()) {
        // JSON.mdx: "Invalid UTF-8 sequences are changed to the replacement character"
        // (output_format_json_validate_utf8 is never set here; JSON/JSONCompact/JSONColumnsWithMetadata always validate)
        if matches!(c.fmt.as_str(), "JSON" | "JSONCompact" | "JSONColumnsWithMetadata") {
            return Some("json_invalid_utf8_replaced");
        }
    }
    fn has_dt64_sub_ms(t: &Ty) -> bool {
        match t {
            Ty::DT64(p, _) => *p > 3,
            Ty::LC(i) | Ty::Null(i) | Ty::Arr(i) => has_dt64_sub_ms(i),
            Ty::Tup(es) => es.iter().any(|e| has_dt64_sub_ms(&e.1)),
            Ty::Nested(fs) => fs.iter().any(|e| has_dt64_sub_ms(&e.1)),
            Ty::Map(k, v) => has_dt64_sub_ms(k) || has_dt64_sub_ms(v),
            Ty::Var(a) => a.iter().any(has_dt64_sub_ms),
            _ => false,
        }
    }
    fn has_nullable(t: &Ty) -> bool {
        match t {
            Ty::Null(_) => true,
            Ty::LC(i) | Ty::Arr(i) => has_nullable(i),
            Ty::Tup(es) => es.iter().any(|e| has_nullable(&e.1)),
            Ty::Nested(fs) => fs.iter().any(|e| has_nullable(&e.1)),
            Ty::Map(k, v) => has_nullable(k) || has_nullable(v),
            _ => false,
        }
    }
    if c.fmt.starts_with("Protobuf") && any(&|b: &[u8]| b == b"-0" || find(b, b"-0,").is_some() || find(b, b"-0)").is_some()) {
        // proto3 does not write a field equal to its default; -0.0 == 0.0, so -0 comes back as 0
        return Some("protobuf_negative_zero_is_default");
    }
    if c.fmt.starts_with("TabSeparated") && c.wset.iter().any(|(k, v)| k == "format_tsv_null_representation" && v == "NULL") && any(&|b: &[u8]| b == b"NULL") {
        // a custom format_tsv_null_representation equal to a string value: the value reads back as NULL (user's choice)
        return Some("tsv_null_representation_collides_with_value");
    }
    if c.fmt == "JSONStringsEachRow" && any(&|b: &[u8]| b == b"null") {
        // finding R18 (JSONStringsEachRow reads the string "null" as NULL, while it writes NULL as "ᴺᵁᴸᴸ")
        return Some("known_R18_jsonstrings_null_string");
    }
    if c.fmt.starts_with("Protobuf") && c.cols.iter().any(has_nullable) {
        // Protobuf.mdx: "Mapped Nullable(...) columns resolve to NULL when the field is absent"; proto3 does not
        // write a field holding the type default (0, ''), and a repeated field cannot hold NULL
        return Some("protobuf_nullable_default_absent");
    }
    fn map_str_keys(v: &Val, bad: &dyn Fn(&[u8]) -> bool) -> bool {
        match v {
            Val::Map(kv) => kv.iter().any(|(k, x)| matches!(k, Val::L(b) if bad(b)) || map_str_keys(x, bad)),
            Val::Arr(x) | Val::Tup(x) => x.iter().any(|y| map_str_keys(y, bad)),
            Val::Var(_, x) | Val::Dyn(_, x) => map_str_keys(x, bad),
            _ => false,
        }
    }
    if c.fmt == "BSONEachRow" && c.rows.iter().any(|r| r.iter().any(|v| map_str_keys(v, &|b: &[u8]| b.contains(&0) || std::str::from_utf8(b).is_err()))) {
        // BSON spec: a document key is a cstring (UTF-8, no NUL); BSONEachRow.mdx: Map -> `\x03` document
        return Some("bson_map_key_cstring");
    }
    if c.fmt == "CustomSeparated" {
        let rule = c.wset.iter().find(|(k, _)| k == "format_custom_escaping_rule").map(|x| x.1.as_str()).unwrap_or("Escaped");
        let delim_ok = |k: &str, dflt: &str| {
            let d = c.wset.iter().find(|(a, _)| a == k).map(|x| x.1.as_str()).unwrap_or(dflt);
            d.starts_with('\t') || d.starts_with('\n')
        };
        // "'Escaped' serialization requires delimiter after String field to start with '\t' or '\n'" (BAD_ARGUMENTS of the reader)
        if (rule == "Escaped" || rule == "Raw") && (!delim_ok("format_custom_field_delimiter", "\t") || !delim_ok("format_custom_row_after_delimiter", "\n")) {
            return Some("custom_escaped_needs_tab_newline_delimiter");
        }
    }
    if c.fmt.starts_with("CSVWithNames")
        && !wset_is("output_format_csv_header_serialize_tuple_into_separate_columns", "0")
        && !wset_is("output_format_csv_serialize_tuple_into_separate_columns", "0")
        && c.cols.iter().any(|t| matches!(t, Ty::Tup(_)))
    {
        // FormatFactorySettings.h, output_format_csv_header_serialize_tuple_into_separate_columns (26.7): "a flattened
        // header is not read back into a Tuple by name when input_format_with_names_use_header = 1"
        return Some("csv_flattened_tuple_header_not_read_back");
    }
    if c.fmt == "TabSeparatedRaw" && wset_is("output_format_tsv_crlf_end_of_line", "1") {
        // known real bug R3: TabSeparatedRaw ignores input_format_tsv_crlf_end_of_line (TabSeparated honours it)
        return Some("known_R3_tsvraw_crlf");
    }
    if c.fmt == "BSONEachRow" && c.cols.iter().any(has_dt64_sub_ms) {
        // BSONEachRow.mdx: DateTime64 -> `\x09` datetime (BSON spec: int64 milliseconds since the epoch)
        return Some("bson_datetime64_millisecond_precision");
    }
    let json_has_backslash = c.rows.iter().any(|r| r.iter().any(|v| {
        fn j(v: &Val) -> bool {
            match v {
                Val::Json(s) => s.contains('\\'),
                Val::Arr(x) | Val::Tup(x) => x.iter().any(j),
                Val::Map(kv) => kv.iter().any(|(a, b)| j(a) || j(b)),
                Val::Var(_, x) | Val::Dyn(_, x) => j(x),
                _ => false,
            }
        }
        j(v)
    }));
    if c.fmt == "Values" && wset_is("output_format_values_escape_quote_with_quote", "1") && (json_has_backslash || any(&|b: &[u8]| b.contains(&b'\\'))) {
        // escape_quote_with_quote=1 writes PostgreSQL-style literals (writeQuotedStringPostgreSQL): backslash is not escaped
        return Some("values_postgresql_quoting_backslash");
    }
    None
}

/// Variant/Dynamic/JSON values in text formats are parsed by type inference (variant.mdx "Reading Variant type from the data",
/// dynamic.mdx "Reading Dynamic type from the data"): the concrete type after the round trip may differ.
fn inference_mask(c: &Case, col: usize) -> Option<&'static str> {
    fn has_dyn(t: &Ty) -> bool {
        match t {
            Ty::Var(_) | Ty::Dyn(_) | Ty::Json(_) | Ty::Geometry => true,
            Ty::LC(i) | Ty::Null(i) | Ty::Arr(i) => has_dyn(i),
            Ty::Tup(es) => es.iter().any(|e| has_dyn(&e.1)),
            Ty::Nested(fs) => fs.iter().any(|e| has_dyn(&e.1)),
            Ty::Map(k, v) => has_dyn(k) || has_dyn(v),
            _ => false,
        }
    }
    if !has_dyn(&c.cols[col]) {
        return None;
    }
    let w = |k: &str| c.wset.iter().any(|(a, v)| a == k && v == "1");
    fn has_json_or_dyn(t: &Ty) -> bool {
        match t {
            Ty::Dyn(_) | Ty::Json(_) => true,
            Ty::LC(i) | Ty::Null(i) | Ty::Arr(i) => has_json_or_dyn(i),
            Ty::Tup(es) => es.iter().any(|e| has_json_or_dyn(&e.1)),
            Ty::Nested(fs) => fs.iter().any(|e| has_json_or_dyn(&e.1)),
            Ty::Map(k, v) => has_json_or_dyn(k) || has_json_or_dyn(v),
            _ => false,
        }
    }
    let textual = gen::fmt_info(&c.fmt).kind == gen::Kind::Text
        || c.wset.iter().any(|(k, v)| k == "output_format_arrow_unsupported_types" && v == "text")
        // JSON written as a JSON string is parsed again with type inference
        || w("output_format_binary_write_json_as_string")
        || w("output_format_native_write_json_as_string")
        // Parquet.mdx: Dynamic <-> Parquet VARIANT, JSON <-> Parquet JSON (a string): other type systems
        || (c.fmt == "Parquet" && has_json_or_dyn(&c.cols[col]));
    if textual { Some("text_variant_dynamic_inference") } else { None }
}

pub fn check(h: &H, c: &Case, st: &mut Stats) -> Result<(), Fail> {
    let r = render(c);
    *st.per_format.entry(c.fmt.clone()).or_default() += 1;
    for (k, _) in c.wset.iter().chain(c.rset.iter()) {
        *st.settings_used.entry(k.clone()).or_default() += 1;
    }
    let mut cs = vec![];
    for t in &c.cols {
        gen::constructs(t, &mut cs);
    }
    cs.sort();
    cs.dedup();
    for x in cs {
        *st.constructs.entry(x).or_default() += 1;
    }
    st.rows_total += (c.rows.len() as u64) * c.repeat as u64;
    if c.repeat > 1 {
        st.repeat_cases += 1;
    }
    for s in &r.setup {
        if let Err(e) = h.q(s) {
            if let Some(f) = bug(h, &e, c, "setup") {
                return Err(f);
            }
            *st.setup_err.entry(words(&e)).or_default() += 1;
            return Ok(());
        }
    }
    if let Err(e) = h.q(&r.export) {
        if let Some(f) = bug(h, &e, c, "export") {
            return Err(f);
        }
        *st.export_err.entry(format!("{}|{}", c.fmt, words(&e))).or_default() += 1;
        return Ok(());
    }
    let a = match h.q(&r.read_orig) {
        Ok(a) => a,
        Err(e) => {
            if let Some(f) = bug(h, &e, c, "read_table") {
                return Err(f);
            }
            *st.setup_err.entry(format!("read_table|{}", words(&e))).or_default() += 1;
            return Ok(());
        }
    };
    let b = match h.q(&r.read_file) {
        Ok(b) => b,
        Err(e) => {
            if let Some(f) = bug(h, &e, c, "import") {
                return Err(f);
            }
            // P2: what the format wrote, it reads back with the same structure
            if let Some(m) = lossy_mask(c) {
                *st.masked.entry(format!("{}|{m}|readback", c.fmt)).or_default() += 1;
                return Ok(());
            }
            return Err(Fail { oracle: "readback", fmt: c.fmt.clone(), family: err_family(c, e.msg()), msg: format!("import of the exported file fails: {}", err_short(&e)) });
        }
    };
    if a != b {
        if let Some(m) = lossy_mask(c) {
            *st.masked.entry(format!("{}|{m}", c.fmt)).or_default() += 1;
            return Ok(());
        }
        let la: Vec<&[u8]> = a.split(|&x| x == b'\n').collect();
        let lb: Vec<&[u8]> = b.split(|&x| x == b'\n').collect();
        let mut col = None;
        let mut tag_diff = false;
        let mut detail = String::new();
        for (i, (x, y)) in la.iter().zip(lb.iter()).enumerate() {
            if x != y {
                let fx: Vec<&[u8]> = x.split(|&q| q == b'\t').collect();
                let fy: Vec<&[u8]> = y.split(|&q| q == b'\t').collect();
                for k in 0..fx.len().max(fy.len()) {
                    if fx.get(k) != fy.get(k) {
                        col = r.colmap.get(k).copied().flatten();
                        tag_diff = r.is_tag.get(k).copied().unwrap_or(false);
                        detail = format!(
                            "row {i} field {k}: table {:?} file {:?}",
                            String::from_utf8_lossy(fx.get(k).copied().unwrap_or(b"<missing>")),
                            String::from_utf8_lossy(fy.get(k).copied().unwrap_or(b"<missing>"))
                        );
                        break;
                    }
                }
                break;
            }
        }
        if detail.is_empty() {
            detail = format!("row count: table {} lines, file {} lines", la.len(), lb.len());
        }
        if tag_diff && c.fmt == "Parquet" {
            // Parquet.mdx: Dynamic <-> Parquet VARIANT; the Variant encoding spec has no unsigned integers, enums, ...:
            // only the concrete type inside Variant/Dynamic changed (values compared equal before the tag column)
            *st.masked.entry(format!("{}|parquet_variant_type_mapping", c.fmt)).or_default() += 1;
            return Ok(());
        }
        if let Some(m) = col.and_then(|i| inference_mask(c, i)) {
            *st.masked.entry(format!("{}|{m}", c.fmt)).or_default() += 1;
            return Ok(());
        }
        let family = col.map(|i| gen::family(&c.cols[i])).unwrap_or_else(|| "rows".into());
        return Err(Fail { oracle: "roundtrip", fmt: c.fmt.clone(), family, msg: format!("rows differ: {detail}") });
    }
    if let Some(d) = &r.describe {
        match h.q(d) {
            Ok(out) => {
                let want: Vec<String> = structure(c).split(", ").map(|s| s.replacen(' ', "\t", 1)).collect();
                // the structure string splits inside types; compare via the server's own type names instead
                // DESCRIBE pretty-prints long Tuple types over several lines (escaped `\n` and indentation)
                let unpretty = |x: &str| x.replace("\\n", "").chars().filter(|ch| *ch != ' ').collect::<String>();
                let got: String = String::from_utf8_lossy(&out).lines().map(|l| unpretty(&l.splitn(3, '\t').take(2).collect::<Vec<_>>().join("\t")) + "\n").collect();
                let canon = h.q(&format!("SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position FORMAT TabSeparated")).unwrap_or_default();
                let canon: String = String::from_utf8_lossy(&canon).lines().map(|l| unpretty(l) + "\n").collect();
                let _ = want;
                // NativeWriter.cpp: "For compatibility, we will not send explicit timezone parameter in DateTime data type
                // to older clients": the Native output format writes with client revision 0, a top-level DateTime('tz') is "DateTime"
                let canon = if c.fmt == "Native" && !c.wset.iter().any(|(k, v)| k == "output_format_native_encode_types_in_binary_format" && v == "1") {
                    canon.lines().map(|l| match l.split_once('\t') {
                        Some((n, t)) if t.starts_with("DateTime(") => {
                            *st.masked.entry("Native|native_rev0_datetime_without_tz".into()).or_default() += 1;
                            format!("{n}\tDateTime\n").replace(' ', "")
                        }
                        _ => l.to_string() + "\n",
                    }).collect()
                } else {
                    canon
                };
                if got != canon {
                    let gl: Vec<&str> = got.lines().collect();
                    let cl: Vec<&str> = canon.lines().collect();
                    let k = (0..gl.len().max(cl.len())).find(|&k| gl.get(k) != cl.get(k)).unwrap_or(0);
                    let family = if k >= 1 && k - 1 < c.cols.len() { gen::family(&c.cols[k - 1]) } else { "columns".into() };
                    return Err(Fail { oracle: "inference", fmt: c.fmt.clone(), family, msg: format!("schema inference: table {:?} vs file {:?}", cl.get(k), gl.get(k)) });
                }
            }
            Err(e) => {
                if let Some(f) = bug(h, &e, c, "describe") {
                    return Err(f);
                }
                return Err(Fail { oracle: "inference", fmt: c.fmt.clone(), family: err_family(c, e.msg()), msg: format!("DESCRIBE fails: {}", err_short(&e)) });
            }
        }
    }
    if let Some(f) = pushdown(h, c, st)? {
        let _ = f;
    }
    st.ok += 1;
    *st.per_format_ok.entry(c.fmt.clone()).or_default() += 1;
    Ok(())
}

fn filterable(t: &Ty) -> bool {
    match t {
        Ty::Null(i) | Ty::LC(i) => filterable(i),
        Ty::Arr(_) | Ty::Tup(_) | Ty::Map(..) | Ty::Var(_) | Ty::Dyn(_) | Ty::Json(_) | Ty::Nested(_) | Ty::Geo(_) | Ty::Geometry => false,
        _ => true,
    }
}

/// P4 (Parquet/ORC): a filter evaluated on the file (with row-group/stripe/page/bloom/dictionary pruning) selects the
/// same rows as the filter evaluated on the table. Docs: input_format_parquet_filter_push_down / *_bloom_filter_push_down /
/// input_format_orc_filter_push_down: "skip row groups/stripes ... depending on WHERE/PREWHERE expressions and min/max statistics".
pub fn pushdown_queries(c: &Case) -> Option<Vec<(String, String)>> {
    if !matches!(c.fmt.as_str(), "Parquet" | "ORC") || c.rows.is_empty() {
        return None;
    }
    let col = c.cols.iter().position(filterable)?;
    let path = file_path(c);
    let st = gen::esc(structure(c).as_bytes());
    let k = c.rows.len() / 2 + 1;
    let mut rs = rset(c);
    rs.retain(|(n, _)| n != "max_block_size");
    let src_t = "t".to_string();
    let src_f = format!("file('{path}', '{}', {st})", c.fmt);
    let preds = [
        format!("c{col} >= (SELECT c{col} FROM t WHERE id = {k})"),
        format!("c{col} < (SELECT c{col} FROM t WHERE id = {k})"),
        format!("c{col} IN (SELECT c{col} FROM t WHERE id % 2 = 1)"),
        format!("c{col} = (SELECT c{col} FROM t WHERE id = {k})"),
        format!("isNull(c{col})"),
    ];
    Some(
        preds
            .iter()
            .map(|p| {
                let q = |src: &str, set: &[(String, String)]| format!("SELECT groupArray(id) FROM (SELECT id FROM {src} WHERE {p} ORDER BY id){} FORMAT TabSeparated", settings_clause(set));
                (q(&src_t, &[]), q(&src_f, &rs))
            })
            .collect(),
    )
}

fn pushdown(h: &H, c: &Case, st: &mut Stats) -> Result<Option<()>, Fail> {
    let Some(qs) = pushdown_queries(c) else { return Ok(None) };
    let col = c.cols.iter().position(filterable).unwrap();
    for (qt, qf) in qs {
        let a = match h.q(&qt) {
            Ok(a) => a,
            Err(e) => {
                if let Some(f) = bug(h, &e, c, "filter_table") {
                    return Err(f);
                }
                *st.masked.entry(format!("pushdown_table_err|{}", words(&e))).or_default() += 1;
                continue;
            }
        };
        let b = match h.q(&qf) {
            Ok(b) => b,
            Err(e) => {
                if let Some(f) = bug(h, &e, c, "filter_file") {
                    return Err(f);
                }
                return Err(Fail { oracle: "pushdown", fmt: c.fmt.clone(), family: gen::family(&c.cols[col]), msg: format!("filter on the file fails: {}", err_short(&e)) });
            }
        };
        *st.masked.entry("pushdown_checked".into()).or_default() += 1;
        if a != b {
            return Err(Fail {
                oracle: "pushdown",
                fmt: c.fmt.clone(),
                family: gen::family(&c.cols[col]),
                msg: format!("filter selects different rows: table {} file {} ({qf})", String::from_utf8_lossy(&a).trim(), String::from_utf8_lossy(&b).trim()),
            });
        }
    }
    Ok(Some(()))
}

fn property(h: &H, c: &Case, st: &mut Stats) {
    if let Err(f) = check(h, c, st) {
        ephyra::signature(f.eph_sig());
        panic!("SIG:{}|{}", f.eph_sig(), f.msg);
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen::gen_case(g)).with_shrink(gen::shrink_case)
}

pub fn sql_script(c: &Case) -> String {
    let r = render(c);
    let mut s = format!("-- format {} ; repeat {}\n", c.fmt, c.repeat);
    for (k, v) in COMMON {
        s.push_str(&format!("SET {k} = {v};\n"));
    }
    for x in &r.setup {
        s.push_str(x);
        s.push_str(";\n");
    }
    s.push_str(&r.export);
    s.push_str(";\n-- original:\n");
    s.push_str(&r.read_orig);
    s.push_str(";\n-- read back:\n");
    s.push_str(&r.read_file);
    s.push_str(";\n");
    if let Some(d) = &r.describe {
        s.push_str(d);
        s.push_str(";\n");
    }
    if let Some(qs) = pushdown_queries(c) {
        s.push_str("-- filters (table, file):\n");
        for (a, b) in qs {
            s.push_str(&format!("{a};\n{b};\n"));
        }
    }
    s
}

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Case,
}

fn write_finding(out: &str, n: u64, f: &Fail, c: &Case, seed: &str) {
    let sig = f.signature();
    let dir = format!("{out}/findings/{sig}/{n}");
    std::fs::create_dir_all(&dir).unwrap();
    let fj = serde_json::json!({"signature": sig, "oracle": f.oracle, "format": f.fmt, "family": f.family, "message": f.msg, "seed": seed});
    std::fs::write(format!("{dir}/finding.json"), serde_json::to_string_pretty(&fj).unwrap()).unwrap();
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&CaseFile { signature: sig.clone(), case: c.clone() }).unwrap()).unwrap();
    std::fs::write(format!("{dir}/case.sql"), sql_script(c)).unwrap();
}

fn write_stats(h: &H, out: &str, cases: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let _ = h;
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let n: u32 = std::env::var("CH_SERVER").ok().and_then(|s| s.parse().ok()).unwrap_or(6);
    let h = Rc::new(H::new(n));
    h.ch.ensure_up();
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last_stats = Instant::now();
    let mut cov = h.ch.feature_coverage();
    let mut round = 0u64;
    // triaged signatures (oracle__format__family prefixes), one per line: counted, not shrunk or saved again
    let known: Vec<String> = std::env::var("P06_KNOWN")
        .ok()
        .and_then(|p| std::fs::read_to_string(p).ok())
        .map(|t| t.lines().map(|l| l.split('#').next().unwrap().trim().to_string()).filter(|l| !l.is_empty()).collect())
        .unwrap_or_default();
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let round_budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(round_budget).no_regressions().name("roundtrip").max_size(20);
        config.shrink.timeout_ms = Some(90_000);
        let (h2, st2) = (h.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| property(&h2, &c, &mut st2.borrow_mut()));
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if last_stats.elapsed() > Duration::from_secs(5) {
                if last_stats.elapsed() > Duration::from_secs(5) {
                    cov = h.ch.feature_coverage();
                }
                write_stats(&h, out, cases, &st.borrow(), &sigs, t0, &cov);
                last_stats = Instant::now();
            }
            if tested.failed() {
                failed = true;
                break;
            }
        }
        if !failed {
            continue;
        }
        let orig = run.failure().cloned().unwrap();
        let mut scratch = Stats::default();
        let Some(first) = check(&h, &orig, &mut scratch).err() else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        if known.iter().any(|k| first.signature().starts_with(k.as_str())) {
            *sigs.entry(format!("known:{}", first.signature())).or_default() += 1;
            continue;
        }
        if sigs.get(&first.signature()).copied().unwrap_or(0) >= 2 {
            *sigs.entry(first.signature()).or_default() += 1;
            continue;
        }
        let ts = Instant::now();
        let shrunk = if first.oracle == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        if std::env::var("P06_DEBUG").is_ok() {
            let rep = run.finish();
            eprintln!("shrink {:?} {:?} {:?}", ts.elapsed(), rep.status, rep.health);
        }
        let mut c = shrunk;
        let mut f = check(&h, &c, &mut scratch).err();
        if f.as_ref().map(|f| f.eph_sig()) != Some(first.eph_sig()) {
            c = orig.clone();
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = check(&h, &c, &mut scratch).err().map(|g| g.signature());
        if again.as_deref() != Some(f.signature().as_str()) {
            *sigs.entry(format!("flaky_{}", f.eph_sig())).or_default() += 1;
            continue;
        }
        let count = sigs.entry(f.signature()).or_default();
        *count += 1;
        if *count <= 3 {
            write_finding(out, *count, &f, &c, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        }
        eprintln!("[{:>5.0}s] finding {} : {}", t0.elapsed().as_secs_f64(), f.signature(), f.msg.chars().take(200).collect::<String>());
    }
    cov = h.ch.feature_coverage();
    write_stats(&h, out, cases, &st.borrow(), &sigs, t0, &cov);
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).unwrap();
    let cf: CaseFile = serde_json::from_str(&text).unwrap();
    let n: u32 = std::env::var("CH_SERVER").ok().and_then(|s| s.parse().ok()).unwrap_or(6);
    let h = H::new(n);
    h.ch.ensure_up();
    let mut st = Stats::default();
    match check(&h, &cf.case, &mut st) {
        Err(f) => {
            println!("{}: {}", f.signature(), f.msg);
            if f.signature() == cf.signature { 1 } else { 3 }
        }
        Ok(()) => {
            println!("passed: {:?}", st.masked);
            0
        }
    }
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen::gen_case(&mut g);
        println!("{}\n", sql_script(&c));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let msg = info.payload().downcast_ref::<String>().map(|s| s.as_str()).unwrap_or("");
        if !msg.starts_with("SIG:") {
            prev(info);
        }
    }));
    match args.get(1).map(|s| s.as_str()) {
        Some("search") => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") => std::process::exit(repro(&args[2])),
        Some("sample") => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        _ => {
            eprintln!("usage: p06_formats search <seed> <secs> <out> | sample <seed> <n> | repro <case.json>");
            std::process::exit(2);
        }
    }
}

//! p10_format_ast: parser / AST formatter round trip and query-text equivalence for ClickHouse.
//!
//!   p10_format_ast search <seed> <secs> <out>
//!   p10_format_ast repro <case.json>       (exit 1 reproduces, 0 not)
//!   p10_format_ast sample <seed> <n>
mod gen;

use chdriver::{lit, Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::Write;
use std::ops::ControlFlow;
use std::process::{Command, Stdio};
use std::rc::Rc;
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Cli {
    Plain,
    Oneline,
    Hilite,
    Wrap(u32),
    MaxLine(u32),
    Comments,
}

#[derive(Clone, Debug)]
pub struct Case {
    pub stmt: gen::E,
    pub exec: bool,
    pub decor: u64,
    pub cli: Vec<Cli>,
    /// P3b: run the query with `t`/`tb` read through `remote('127.0.0.2:<tcp>')` and compare with local
    pub remote: bool,
    /// P3c: CREATE VIEW over the query, DETACH/ATTACH (reparse of stored metadata), compare results
    pub view: bool,
    /// P3d: the statement is an executable CREATE TABLE: run it, SHOW CREATE, DETACH/ATTACH, SHOW CREATE again
    pub ddl: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Rendered {
    pub q: String,
    pub exec: bool,
    pub cli: Vec<Cli>,
    #[serde(default)]
    pub remote: bool,
    #[serde(default)]
    pub view: bool,
    #[serde(default)]
    pub ddl: bool,
}

pub fn render(c: &Case) -> Rendered {
    let mut q = gen::render(&c.stmt);
    if c.decor != 0 {
        q = gen::decorate(&q, c.decor);
    }
    Rendered { q, exec: c.exec, cli: c.cli.clone(), remote: c.remote && c.exec, view: c.view && c.exec, ddl: c.ddl }
}

fn gen_case(g: &mut Source) -> Case {
    let ddl = g.bool_with(DDL_RATE.load(std::sync::atomic::Ordering::Relaxed) as f64 / 100.0);
    let exec = !ddl && g.bool_with(0.55);
    let stmt = if ddl { gen::ddl_exec(g) } else if exec { gen::exec_query(g) } else { gen::syntax_stmt(g) };
    let mut exec = exec;
    let r = gen::render(&stmt);
    if r.contains("PARALLEL WITH") {
        exec = false;
    }
    let decor = if g.bool_with(0.2) { g.int(1u64..=u64::MAX) } else { 0 };
    let mut cli = Vec::new();
    if g.bool_with(0.12) {
        let modes = [Cli::Plain, Cli::Oneline, Cli::Hilite, Cli::Wrap(0), Cli::MaxLine(0), Cli::Comments];
        let n = g.int(1usize..=3);
        for _ in 0..n {
            let m = match g.pick(&modes) {
                Cli::Wrap(_) => Cli::Wrap(g.int(8u32..=100)),
                Cli::MaxLine(_) => Cli::MaxLine(g.int(10u32..=200)),
                m => m.clone(),
            };
            if !cli.contains(&m) {
                cli.push(m);
            }
        }
    }
    let remote = exec && g.bool_with(0.35);
    let view = exec && g.bool_with(0.25);
    Case { stmt, exec, decor, cli, remote, view, ddl }
}

pub static DDL_RATE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(10);

fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    if c.decor != 0 {
        visit(Case { decor: 0, ..c.clone() })?;
    }
    if !c.cli.is_empty() {
        visit(Case { cli: vec![], ..c.clone() })?;
        if c.cli.len() > 1 {
            for i in 0..c.cli.len() {
                let mut c2 = c.clone();
                c2.cli.remove(i);
                visit(c2)?;
            }
        }
    }
    if c.remote {
        visit(Case { remote: false, ..c.clone() })?;
    }
    if c.view {
        visit(Case { view: false, ..c.clone() })?;
    }
    if c.exec {
        visit(Case { exec: false, ..c.clone() })?;
    }
    gen::shrink(&c.stmt, &mut |s| visit(Case { stmt: s, ..c.clone() }))
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen_case(g)).with_shrink(shrink_case)
}

#[derive(Debug, Clone)]
pub struct Fail {
    pub sig: String,
    pub msg: String,
}

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    exec_cases: u64,
    syntax_cases: u64,
    /// EXPLAIN AST of the original query failed: (code -> count); the generator made something the parser rejects
    explain_err: BTreeMap<String, u64>,
    /// formatQuery failed while EXPLAIN AST also failed (not checked further)
    both_parse_err: u64,
    ast_checked: u64,
    exec_both_ok: u64,
    remote_cases: u64,
    remote_both_ok: u64,
    remote_both_err: u64,
    /// remote fails while local works: reported in stats (needs triage), not a failure by itself
    remote_err_only: BTreeMap<String, u64>,
    local_err_only: BTreeMap<String, u64>,
    view_cases: u64,
    ddl_cases: u64,
    exec_both_err_same_code: u64,
    exec_err_kinds: BTreeMap<String, u64>,
    /// masked: same rows in a different order (no total ORDER BY)
    masked_exec_order_only: u64,
    /// masked: EXPLAIN AST differs only because a query parameter was substituted differently (none expected)
    cli_runs: u64,
    cli_err: BTreeMap<String, u64>,
    masked: BTreeMap<String, u64>,
    tags: BTreeMap<String, u64>,
    ms_format: u64,
    ms_explain: u64,
    ms_exec: u64,
    ms_cli: u64,
}

const PARAMS: &[(&str, &str)] = &[("param_p_i", "3"), ("param_p_s", "abc"), ("param_p_t", "t"), ("param_p_db", "db")];

fn qp(ch: &Ch, sql: &str, extra: &[(&str, &str)]) -> Result<Result<String, ChErr>, Fail> {
    let mut s: Vec<(&str, &str)> = PARAMS.to_vec();
    s.extend_from_slice(extra);
    let r = ch.q_with(sql, &s);
    if let Err(e) = &r {
        if let Some(sig) = ch.bug_signature(e) {
            if sig == "crash" {
                ch.ensure_up();
            }
            return Err(Fail { sig, msg: format!("{}\nSQL: {}", e.msg(), sql) });
        }
    }
    Ok(r)
}

fn code_of(e: &ChErr) -> String {
    match e.code() {
        Some(c) => c.to_string(),
        None => "transport".into(),
    }
}

fn nows(s: &str) -> String {
    s.chars().filter(|c| !c.is_whitespace()).collect()
}

fn strip_ansi(s: &str) -> String {
    let mut o = String::new();
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        if c == '\u{1b}' {
            if it.peek() == Some(&'[') {
                it.next();
                for d in it.by_ref() {
                    if d.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
            continue;
        }
        o.push(c);
    }
    o
}

fn clickhouse_bin() -> String {
    chdriver::clickhouse_bin().to_string_lossy().to_string()
}

fn run_cli(args: &[String], input: &str) -> Result<String, String> {
    let mut child = Command::new(clickhouse_bin())
        .arg("format")
        // formatQuery shows secrets; the CLI hides them unless asked
        .arg("--show_secrets")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    child.stdin.take().unwrap().write_all(input.as_bytes()).map_err(|e| e.to_string())?;
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    } else {
        Err(format!("exit {:?}: {}", out.status.code(), String::from_utf8_lossy(&out.stderr)))
    }
}

fn fq(ch: &Ch, q: &str) -> Result<Result<(String, String), ChErr>, Fail> {
    let sql = format!("SELECT formatQuery({0}), formatQuerySingleLine({0}) FORMAT JSONCompactEachRow", lit(q));
    Ok(qp(ch, &sql, &[])?.map(|s| {
        let v: Vec<String> = serde_json::from_str(s.trim()).unwrap_or_default();
        (v.first().cloned().unwrap_or_default(), v.get(1).cloned().unwrap_or_default())
    }))
}

fn explain(ch: &Ch, q: &str) -> Result<Result<String, ChErr>, Fail> {
    qp(ch, &format!("EXPLAIN AST {q}"), &[])
}

/// read `t` and `tb` through a single remote shard (127.0.0.2 is this same server)
pub fn remotify(q: &str, tcp: u32) -> String {
    if q.contains("default.t.") || q.contains("FROM t x") || q.contains("FROM t select_alias") {
        return q.to_string();
    }
    let mut out = String::new();
    let b = q.as_bytes();
    let mut i = 0;
    while i < q.len() {
        let rest = &q[i..];
        let mut done = false;
        for tbl in ["tb", "t"] {
            let pat = format!("FROM {tbl}");
            if rest.starts_with(&pat) && (i == 0 || !b[i - 1].is_ascii_alphanumeric()) {
                let after = rest.as_bytes().get(pat.len()).copied();
                if after.map_or(true, |c| c == b' ' || c == b')' || c == b'\n') {
                    out.push_str(&format!("FROM remote('127.0.0.2:{tcp}', default.{tbl})"));
                    // keep the table name as alias unless the query gives one
                    let tail = &q[i + pat.len()..];
                    if !tail.trim_start().starts_with("AS ") {
                        out.push_str(&format!(" AS {tbl}"));
                    }
                    i += pat.len();
                    done = true;
                    break;
                }
            }
        }
        if !done {
            let c = rest.chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
        }
    }
    out
}

fn has_top_order(q: &str) -> bool {
    q.contains("ORDER BY")
}

fn fail(sig: &str, msg: String) -> Fail {
    Fail { sig: sig.to_string(), msg }
}

/// The properties. Err = a finding.
pub fn check(ch: &Ch, r: &Rendered, st: &mut Stats) -> Result<(), Fail> {
    let q = &r.q;
    let t = Instant::now();
    let a = explain(ch, q)?;
    let f = fq(ch, q)?;
    st.ms_explain += t.elapsed().as_millis() as u64;
    let (f1, s1) = match (&a, f) {
        (Err(e), Err(_)) => {
            st.both_parse_err += 1;
            if std::env::var("P10_SHOW_ERR").is_ok() {
                eprintln!("PARSE_ERR {}: {q}\n  {}", code_of(e), e.msg().lines().next().unwrap_or(""));
            }
            *st.explain_err.entry(code_of(e)).or_default() += 1;
            return Ok(());
        }
        (Ok(_), Err(e)) => {
            // UNKNOWN_QUERY_PARAMETER etc. cannot happen in formatQuery; any error is a finding
            return Err(fail("format_fails", format!("EXPLAIN AST works but formatQuery fails: {}\nQ: {q}", e.msg())));
        }
        (Err(e), Ok(x)) => {
            *st.explain_err.entry(code_of(e)).or_default() += 1;
            x
        }
        (Ok(_), Ok(x)) => x,
    };
    // P1: idempotence and agreement of the multi-line and single-line forms
    let t = Instant::now();
    let ff = fq(ch, &f1)?;
    let sf = fq(ch, &s1)?;
    st.ms_format += t.elapsed().as_millis() as u64;
    let (f1f, f1s) = match ff {
        Ok(x) => x,
        Err(e) => return Err(fail("ml_unparseable", format!("formatQuery output does not parse: {}\nQ: {q}\nformatted:\n{f1}", e.msg()))),
    };
    let (s1f, s1s) = match sf {
        Ok(x) => x,
        Err(e) => return Err(fail("sl_unparseable", format!("formatQuerySingleLine output does not parse: {}\nQ: {q}\nformatted: {s1}", e.msg()))),
    };
    if f1f != f1 {
        return Err(fail("ml_not_idempotent", format!("Q: {q}\nformatQuery(q):\n{f1}\nformatQuery(formatQuery(q)):\n{f1f}")));
    }
    if s1s != s1 {
        return Err(fail("sl_not_idempotent", format!("Q: {q}\nsingle(q): {s1}\nsingle(single(q)): {s1s}")));
    }
    if f1s != s1 {
        return Err(fail("ml_reparse_differs", format!("Q: {q}\nsingle(q): {s1}\nsingle(formatQuery(q)): {f1s}\nformatQuery(q):\n{f1}")));
    }
    if s1f != f1 {
        return Err(fail("sl_reparse_differs", format!("Q: {q}\nformatQuery(q):\n{f1}\nformatQuery(single(q)):\n{s1f}")));
    }
    if nows(&f1) != nows(&s1) {
        return Err(fail("ml_vs_sl_text", format!("Q: {q}\nformatQuery(q):\n{f1}\nsingle(q): {s1}")));
    }
    // P2: EXPLAIN AST of the original and of both formatted forms
    if let Ok(a0) = &a {
        st.ast_checked += 1;
        let t = Instant::now();
        let a1 = explain(ch, &f1)?;
        let a2 = explain(ch, &s1)?;
        st.ms_explain += t.elapsed().as_millis() as u64;
        match a1 {
            Ok(x) if &x == a0 => {}
            Ok(x) => return Err(fail("ast_ml_differs", format!("Q: {q}\nformatted:\n{f1}\nEXPLAIN AST q:\n{a0}\nEXPLAIN AST formatted:\n{x}"))),
            Err(e) => return Err(fail("ast_ml_error", format!("Q: {q}\nformatted:\n{f1}\nerror: {}", e.msg()))),
        }
        match a2 {
            Ok(x) if &x == a0 => {}
            Ok(x) => return Err(fail("ast_sl_differs", format!("Q: {q}\nsingle: {s1}\nEXPLAIN AST q:\n{a0}\nEXPLAIN AST single:\n{x}"))),
            Err(e) => return Err(fail("ast_sl_error", format!("Q: {q}\nsingle: {s1}\nerror: {}", e.msg()))),
        }
    }
    // P3: execution equivalence over the fixed dataset
    if r.exec {
        st.exec_cases += 1;
        let t = Instant::now();
        let set: &[(&str, &str)] = &[("max_threads", "1"), ("default_format", "TSVWithNamesAndTypes"), ("max_result_rows", "5000"), ("max_execution_time", "20")];
        let x = qp(ch, q, set)?;
        let y = qp(ch, &f1, set)?;
        st.ms_exec += t.elapsed().as_millis() as u64;
        match (x, y) {
            (Ok(x), Ok(y)) => {
                st.exec_both_ok += 1;
                if x != y {
                    if chdriver::sorted_lines(&x) == chdriver::sorted_lines(&y) {
                        st.masked_exec_order_only += 1;
                    } else {
                        return Err(fail("exec_rows_differ", format!("Q: {q}\nformatted:\n{f1}\nresult q:\n{x}\nresult formatted:\n{y}")));
                    }
                }
            }
            (Err(x), Err(y)) => {
                if x.code() != y.code() {
                    return Err(fail("exec_err_code_differs", format!("Q: {q}\nformatted:\n{f1}\nerr q: {}\nerr formatted: {}", x.msg(), y.msg())));
                }
                st.exec_both_err_same_code += 1;
                let k: String = chdriver::msg_words(x.msg());
                *st.exec_err_kinds.entry(format!("{}:{}", code_of(&x), k)).or_default() += 1;
            }
            (Ok(x), Err(y)) => return Err(fail("exec_err_mismatch", format!("Q: {q}\nformatted:\n{f1}\nresult q:\n{x}\nerr formatted: {}", y.msg()))),
            (Err(x), Ok(y)) => return Err(fail("exec_err_mismatch", format!("Q: {q}\nformatted:\n{f1}\nerr q: {}\nresult formatted:\n{y}", x.msg()))),
        }
        if r.remote {
            let rq = remotify(q, ch.tcp_port());
            if rq != *q {
                st.remote_cases += 1;
                let x = qp(ch, q, set)?;
                let y = qp(ch, &rq, set)?;
                match (x, y) {
                    (Ok(x), Ok(y)) => {
                        st.remote_both_ok += 1;
                        if x != y {
                            if chdriver::sorted_lines(&x) == chdriver::sorted_lines(&y) {
                                *st.masked.entry("remote_order_only".into()).or_default() += 1;
                            } else {
                                return Err(fail("remote_rows_differ", format!("Q: {q}\nremote Q: {rq}\nlocal:\n{x}\nremote:\n{y}")));
                            }
                        }
                    }
                    (Err(_), Err(_)) => st.remote_both_err += 1,
                    (Ok(x), Err(y)) => {
                        let k = format!("{}:{}", code_of(&y), chdriver::msg_words(y.msg()));
                        *st.remote_err_only.entry(k).or_default() += 1;
                        if std::env::var("P10_SHOW_ERR").is_ok() {
                            eprintln!("REMOTE_ERR Q: {q}\n  {}\n", y.msg().lines().next().unwrap_or(""));
                        }
                        let _ = x;
                    }
                    (Err(x), Ok(_)) => {
                        let k = format!("{}:{}", code_of(&x), chdriver::msg_words(x.msg()));
                        *st.local_err_only.entry(k).or_default() += 1;
                    }
                }
            }
        }
        if r.view && !q.contains("{p") && !q.contains("FORMAT ") && !q.contains("SETTINGS") {
            check_view(ch, q, set, st)?;
        }
    } else {
        st.syntax_cases += 1;
    }
    if r.ddl {
        check_ddl(ch, q, st)?;
    }
    // P4: the `clickhouse format` CLI agrees with formatQuery
    if !r.cli.is_empty() {
        let t = Instant::now();
        let plain = run_cli(&[], q);
        st.cli_runs += 1;
        let plain = match plain {
            Ok(p) => p,
            Err(e) => {
                let k: String = e.chars().take(80).collect();
                *st.cli_err.entry(k).or_default() += 1;
                return Err(fail("cli_fails", format!("Q: {q}\nclickhouse format failed: {e}")));
            }
        };
        // INSERT with inline data: the data is not part of the AST, formatQuery prints `FORMAT <fmt>` without it,
        // the CLI copies the data after the formatted query (intended). Compare only the part before the data.
        let inline_data = q.trim_start().to_ascii_uppercase().starts_with("INSERT") && (f1.contains("FORMAT ") || s1.contains("FORMAT "));
        if inline_data {
            *st.masked.entry("cli_insert_inline_data".into()).or_default() += 1;
        }
        if !inline_data && r.cli.contains(&Cli::Plain) && plain.trim_end() != f1.trim_end() {
            return Err(fail("cli_plain_differs", format!("Q: {q}\nformatQuery:\n{f1}\nclickhouse format:\n{plain}")));
        }
        for m in &r.cli {
            st.cli_runs += 1;
            let args: Vec<String> = match m {
                Cli::Plain => continue,
                Cli::Oneline => vec!["--oneline".into()],
                Cli::Hilite => vec!["--hilite".into()],
                Cli::Wrap(w) => vec!["--wrap_width".into(), w.to_string()],
                Cli::MaxLine(n) => vec!["--max_line_length".into(), n.to_string()],
                Cli::Comments => vec!["--comments".into()],
            };
            let out = match run_cli(&args, q) {
                Ok(o) => o,
                Err(e) => return Err(fail("cli_mode_fails", format!("Q: {q}\nclickhouse format {args:?} failed: {e}"))),
            };
            let o = out.trim_end();
            match m {
                Cli::Plain => {}
                Cli::Oneline => {
                    if !inline_data && o != s1.trim_end() {
                        return Err(fail("cli_oneline_differs", format!("Q: {q}\nformatQuerySingleLine: {s1}\nclickhouse format --oneline: {o}")));
                    }
                }
                Cli::Hilite => {
                    if strip_ansi(o).trim_end() != plain.trim_end() {
                        return Err(fail("cli_hilite_differs", format!("Q: {q}\nplain:\n{plain}\nhilite stripped:\n{}", strip_ansi(o))));
                    }
                }
                Cli::Wrap(_) | Cli::Comments | Cli::MaxLine(_) if !inline_data => {
                    // the output must parse back to the same query
                    match fq(ch, o)? {
                        Ok((_, s)) if s == s1 => {}
                        Ok((_, s)) => {
                            return Err(fail("cli_reparse_differs", format!("Q: {q}\nmode {args:?}\noutput:\n{o}\nsingle(q): {s1}\nsingle(output): {s}")))
                        }
                        Err(e) => return Err(fail("cli_output_unparseable", format!("Q: {q}\nmode {args:?}\noutput:\n{o}\nerror: {}", e.msg()))),
                    }
                    if let Cli::MaxLine(n) = m {
                        // "format in single line queries with length less than specified"
                        let expect = if q.chars().count() < *n as usize { s1.trim_end() } else { f1.trim_end() };
                        if o != expect {
                            st.masked.entry("cli_max_line_shape".into()).and_modify(|x| *x += 1).or_insert(1);
                            if std::env::var("P10_SHOW_ERR").is_ok() {
                                eprintln!("MAXLINE n={n} sl_len={}\n{o}\n", s1.chars().count());
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        st.ms_cli += t.elapsed().as_millis() as u64;
    }
    Ok(())
}

fn check_ddl(ch: &Ch, q: &str, st: &mut Stats) -> Result<(), Fail> {
    let _ = qp(ch, "ATTACH TABLE ddl_t", &[])?;
    let _ = qp(ch, "DROP TABLE IF EXISTS ddl_t SYNC", &[])?;
    if let Err(e) = qp(ch, q, &[])? {
        *st.masked.entry(format!("ddl_create_err_{}", code_of(&e))).or_default() += 1;
        return Ok(());
    }
    st.ddl_cases += 1;
    let show1 = match qp(ch, "SHOW CREATE TABLE ddl_t FORMAT TSVRaw", &[])? {
        Ok(s) => s,
        Err(e) => return Err(fail("ddl_show_create_err", format!("Q: {q}\nSHOW CREATE TABLE error: {}", e.msg()))),
    };
    if let Err(e) = qp(ch, "DETACH TABLE ddl_t", &[])? {
        return Err(fail("ddl_detach_err", format!("Q: {q}\n{}", e.msg())));
    }
    if let Err(e) = qp(ch, "ATTACH TABLE ddl_t", &[])? {
        return Err(fail("ddl_attach_err", format!("Q: {q}\nSHOW CREATE TABLE before:\n{show1}\nATTACH error: {}", e.msg())));
    }
    let show2 = qp(ch, "SHOW CREATE TABLE ddl_t FORMAT TSVRaw", &[])?.unwrap_or_default();
    if show1 != show2 {
        return Err(fail("ddl_show_create_changes", format!("Q: {q}\nbefore:\n{show1}\nafter DETACH/ATTACH:\n{show2}")));
    }
    let _ = qp(ch, "DROP TABLE IF EXISTS ddl_t SYNC", &[])?;
    Ok(())
}

fn check_view(ch: &Ch, q: &str, set: &[(&str, &str)], st: &mut Stats) -> Result<(), Fail> {
    let _ = qp(ch, "DROP VIEW IF EXISTS v", &[])?;
    let x = match qp(ch, q, set)? {
        Ok(x) => x,
        Err(_) => return Ok(()),
    };
    if let Err(e) = qp(ch, &format!("CREATE VIEW v AS {q}"), &[])? {
        *st.masked.entry(format!("view_create_err_{}", code_of(&e))).or_default() += 1;
        return Ok(());
    }
    st.view_cases += 1;
    let show1 = qp(ch, "SHOW CREATE VIEW v FORMAT TSVRaw", &[])?.unwrap_or_default();
    let y = qp(ch, "SELECT * FROM v", set)?;
    // rows only: the header of a view can differ by design (DDL normalizes function names: `first_value` -> `any`)
    let body = |s: &str| -> Vec<String> { chdriver::sorted_lines(&s.lines().skip(2).collect::<Vec<_>>().join("\n")) };
    let compare = |y: &Result<String, ChErr>, what: &str| -> Result<(), Fail> {
        match y {
            Ok(y) if body(y) == body(&x) => Ok(()),
            // known: a view whose column is an unaliased subquery expression cannot be read,
            // https://github.com/ClickHouse/ClickHouse/issues/115648
            Err(e) if e.msg().contains("_subquery_") && e.code() == Some(47) => Ok(()),
            Ok(y) => Err(fail("view_rows_differ", format!("Q: {q}\n{what}\nSHOW CREATE VIEW:\n{show1}\nquery:\n{x}\nview:\n{y}"))),
            Err(e) => Err(fail("view_select_err", format!("Q: {q}\n{what}\nSHOW CREATE VIEW:\n{show1}\nquery:\n{x}\nview error: {}", e.msg()))),
        }
    };
    if let Err(e) = &y {
        if e.msg().contains("_subquery_") && e.code() == Some(47) {
            *st.masked.entry("view_known_115648".into()).or_default() += 1;
            return Ok(());
        }
    }
    if let (Ok(yv), Ok(_)) = (&y, Ok::<(), ()>(())) {
        if yv.lines().next() != x.lines().next() {
            *st.masked.entry("view_header_normalized".into()).or_default() += 1;
        }
    }
    compare(&y, "fresh view")?;
    if let Err(e) = qp(ch, "DETACH TABLE v", &[])? {
        return Err(fail("view_detach_err", format!("Q: {q}\n{}", e.msg())));
    }
    if let Err(e) = qp(ch, "ATTACH TABLE v", &[])? {
        return Err(fail("view_attach_err", format!("Q: {q}\nSHOW CREATE VIEW before:\n{show1}\nATTACH error: {}", e.msg())));
    }
    let show2 = qp(ch, "SHOW CREATE VIEW v FORMAT TSVRaw", &[])?.unwrap_or_default();
    if show1 != show2 {
        return Err(fail("view_show_create_changes", format!("Q: {q}\nbefore:\n{show1}\nafter DETACH/ATTACH:\n{show2}")));
    }
    let z = qp(ch, "SELECT * FROM v", set)?;
    compare(&z, "after DETACH/ATTACH")?;
    let _ = has_top_order;
    Ok(())
}

fn property(ch: &Ch, r: &Rendered, st: &mut Stats) {
    if let Err(f) = check(ch, r, st) {
        // one panic site per oracle class, so shrinking does not drift between them
        match f.sig.as_str() {
            "crash" => panic!("SIG:{}|{}", f.sig, f.msg),
            "hang" => panic!("SIG:{}|{}", f.sig, f.msg),
            s if s.starts_with("logical_error") => panic!("SIG:{}|{}", f.sig, f.msg),
            s if s.starts_with("exec_") => panic!("SIG:{}|{}", f.sig, f.msg),
            s if s.starts_with("ast_") => panic!("SIG:{}|{}", f.sig, f.msg),
            s if s.starts_with("cli_") => panic!("SIG:{}|{}", f.sig, f.msg),
            s if s.starts_with("remote_") => panic!("SIG:{}|{}", f.sig, f.msg),
            s if s.starts_with("view_") => panic!("SIG:{}|{}", f.sig, f.msg),
            s if s.starts_with("ddl_") => panic!("SIG:{}|{}", f.sig, f.msg),
            _ => panic!("SIG:{}|{}", f.sig, f.msg),
        }
    }
}

fn setup(ch: &Ch) {
    ch.ensure_up();
    // a view left detached by an interrupted case
    let _ = ch.q("ATTACH TABLE v");
    let _ = ch.q("DROP VIEW IF EXISTS v");
    let _ = ch.q("ATTACH TABLE ddl_t");
    let _ = ch.q("DROP TABLE IF EXISTS ddl_t SYNC");
    let stmts = [
        "DROP TABLE IF EXISTS t",
        "DROP TABLE IF EXISTS t2",
        "DROP TABLE IF EXISTS tb",
        "CREATE TABLE t (a Int32, b Nullable(Int32), s String, arr Array(Int32), tup Tuple(x Int32, y String), m Map(String, Int32), d Date, f Float64) ENGINE = MergeTree ORDER BY a",
        "INSERT INTO t SELECT number, if(number % 3 = 0, NULL, toInt32(number * 7 % 11) - 5), ['', 'a', 'ab', 'b\\'c', 'Ab', 'тест'][number % 6 + 1], arrayMap(x -> toInt32(x), range(number % 4)), (toInt32(number % 5) - 2, toString(number % 3)), map('k', toInt32(number), 'z', -toInt32(number)), toDate('2020-01-01') + number * 17, (toInt32(number % 7) - 3) / 4 FROM numbers(20)",
        "CREATE TABLE t2 (a Int32, c String) ENGINE = MergeTree ORDER BY a",
        "INSERT INTO t2 SELECT number * 2, toString(number) FROM numbers(10)",
        "CREATE TABLE tb AS t",
        "INSERT INTO tb SELECT number, if(number % 3 = 0, NULL, toInt32(number * 7 % 11) - 5), ['', 'a', 'ab', 'b\\'c', 'Ab', 'тест'][number % 6 + 1], arrayMap(x -> toInt32(x), range(number % 4)), (toInt32(number % 5) - 2, toString(number % 3)), map('k', toInt32(number), 'z', -toInt32(number)), toDate('2020-01-01') + number % 1000, (toInt32(number % 7) - 3) / 4 FROM numbers(100000)",
        "OPTIMIZE TABLE tb FINAL",
    ];
    for s in stmts {
        ch.q(s).unwrap_or_else(|e| panic!("setup failed: {s}: {e:?}"));
    }
}

fn case_script(r: &Rendered) -> String {
    let mut s = String::from("-- p10_format_ast case. Setup: the tables t, t2, tb of `p10_format_ast setup` (see REPORT.md).\n");
    s.push_str("-- the query under test:\n");
    s.push_str(&format!("SELECT formatQuery({0}) AS ml, formatQuerySingleLine({0}) AS sl FORMAT Vertical;\n", lit(&r.q)));
    s.push_str(&format!("SELECT formatQuerySingleLine(formatQuery({0})) = formatQuerySingleLine({0}) AS ml_reparse_same, formatQuery(formatQuery({0})) = formatQuery({0}) AS idempotent;\n", lit(&r.q)));
    s
}

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Rendered,
}

fn write_finding(out: &str, n: u64, f: &Fail, r: &Rendered, seed: &str) {
    let dir = format!("{out}/findings/{}/{n}", f.sig);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(format!("{dir}/case.sql"), case_script(r)).unwrap();
    std::fs::write(format!("{dir}/query.sql"), &r.q).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), format!("signature: {}\nseed: {seed}\n\n{}", f.sig, f.msg)).unwrap();
    let cf = CaseFile { signature: f.sig.clone(), case: r.clone() };
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&cf).unwrap()).unwrap();
}

fn write_stats(out: &str, cases: u64, failures: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("failures".into(), failures.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(10));
    setup(&ch);
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut failures = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last_stats = Instant::now();
    let mut round = 0u64;
    let cov0 = serde_json::Value::Null;
    write_stats(out, 0, 0, &st.borrow(), &sigs, t0, &cov0);
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let round_budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(round_budget).no_regressions().name("format_ast");
        config.shrink.timeout_ms = Some(30_000);
        let (ch2, st2) = (ch.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| {
            let r = render(&c);
            let mut s = st2.borrow_mut();
            gen::tags(&c.stmt, &mut |t| *s.tags.entry(t.to_string()).or_default() += 1);
            property(&ch2, &r, &mut s);
        });
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if last_stats.elapsed() > Duration::from_secs(5) {
                write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov0);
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
        failures += 1;
        let orig = run.failure().cloned().unwrap();
        let mut scratch = Stats::default();
        let Some(first) = check(&ch, &render(&orig), &mut scratch).err() else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        if sigs.get(&first.sig).copied().unwrap_or(0) >= 3 {
            *sigs.entry(first.sig.clone()).or_default() += 1;
            continue;
        }
        let shrunk = if first.sig == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        let mut r = render(&shrunk);
        let mut f = check(&ch, &r, &mut scratch).err();
        if f.as_ref().map(|f| &f.sig) != Some(&first.sig) {
            r = render(&orig);
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = check(&ch, &r, &mut scratch).err().map(|g| g.sig);
        if again.as_deref() != Some(f.sig.as_str()) {
            *sigs.entry(format!("flaky_{}", f.sig)).or_default() += 1;
            continue;
        }
        let count = sigs.entry(f.sig.clone()).or_default();
        *count += 1;
        if *count <= 3 {
            write_finding(out, *count, &f, &r, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        }
        write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov0);
    }
    let cov = ch.feature_coverage();
    write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov);
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).unwrap();
    let cf: CaseFile = serde_json::from_str(&text).unwrap();
    let ch = Ch::from_env(10);
    setup(&ch);
    let mut st = Stats::default();
    match check(&ch, &cf.case, &mut st) {
        Err(f) => {
            println!("{}: {}", f.sig, f.msg);
            if f.sig == cf.signature {
                1
            } else {
                0
            }
        }
        Ok(()) => {
            println!("passed");
            0
        }
    }
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g);
        let r = render(&c);
        println!("-- exec={} cli={:?} remote={} view={} ddl={}\n{};\n", r.exec, r.cli, r.remote, r.view, r.ddl, r.q);
    }
}

/// check one query text given on stdin (exploration helper)
fn one(exec: bool) {
    let mut q = String::new();
    std::io::Read::read_to_string(&mut std::io::stdin(), &mut q).unwrap();
    let ch = Ch::from_env(10);
    let mut st = Stats::default();
    let r = Rendered { q: q.trim_end().trim_end_matches(';').to_string(), exec, cli: vec![Cli::Plain, Cli::Oneline, Cli::Hilite, Cli::Wrap(20), Cli::Comments], remote: exec, view: exec, ddl: std::env::var("P10_DDL").is_ok() };
    match check(&ch, &r, &mut st) {
        Err(f) => println!("FAIL {}: {}", f.sig, f.msg),
        Ok(()) => println!("ok {:?}", st),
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
    if let Ok(r) = std::env::var("P10_DDL_RATE") {
        DDL_RATE.store(r.parse().unwrap(), std::sync::atomic::Ordering::Relaxed);
    }
    if let Ok(r) = std::env::var("P10_KW_RATE") {
        gen::KW_RATE.store(r.parse().unwrap(), std::sync::atomic::Ordering::Relaxed);
    }
    match args.get(1).map(|s| s.as_str()) {
        Some("search") => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") => std::process::exit(repro(&args[2])),
        Some("sample") => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        Some("setup") => setup(&Ch::from_env(10)),
        Some("one") => one(args.get(2).map(|s| s == "exec").unwrap_or(false)),
        _ => {
            eprintln!("usage: p10_format_ast search <seed> <secs> <out> | repro <case.json> | sample <seed> <n> | setup | one [exec]");
            std::process::exit(2);
        }
    }
}

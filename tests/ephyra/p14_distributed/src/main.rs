//! p14_distributed: property-based tests of distributed query execution in ClickHouse: parallel replicas,
//! `Distributed` tables, `cluster()`, and a mixed-version `Distributed` cluster.
//!
//!   p14_distributed search <seed> <secs> <out>   search; findings in <out>/findings/<sig>/<n>/, stats in <out>/stats.json
//!   p14_distributed repro <case.sql|case.json>   replay a saved case (reads case.json next to case.sql); exit 1 = reproduces
//!   p14_distributed sample <seed> <n>            print generated cases
//!
//! Server number 14 (HTTP 18114, TCP 19114); the previous release, when used, runs as server 64 (TCP 19164).
//!
//! Properties (each run compares with the same query on the local table, with the same semantic settings):
//!
//! P1 `pr`: parallel replicas equal local. A generated query (filters, PREWHERE, FINAL on ReplacingMergeTree,
//!    GROUP BY with/without keys, -If/-State/-Merge/-Distinct/-Array combinators, WITH TOTALS/ROLLUP/CUBE, HAVING,
//!    DISTINCT, window functions, JOINs with a small right table, FROM subqueries, IN subqueries, ORDER BY ALL,
//!    LIMIT, LIMIT BY) over a MergeTree table with several parts returns the same rows with
//!    `enable_parallel_replicas` 1/2, `parallel_replicas_for_non_replicated_merge_tree = 1`, `max_parallel_replicas`
//!    2/3/100, `cluster_for_parallel_replicas` = `p14_pr` (one shard, replicas 127.0.0.1 and 127.0.0.2 of this
//!    server), all `parallel_replicas_mode`s (custom key with range bounds, sampling key) and the other
//!    `parallel_replicas_*` settings, read from the table, `cluster('p14_pr', ...)`, a `Distributed` table over
//!    `p14_pr`, a sharded `Distributed` table over 2 shards x 2 replicas, and a `Merge` table.
//!    Source: docs of `enable_parallel_replicas` and `parallel_replicas_*` in `src/Core/Settings.cpp` (an
//!    optimization must not change the result; the range bounds "will not cause any additional data to be filtered").
//! P2 `dist`: a `Distributed` table over 2 shards (databases `p14_s1`, `p14_s2` through the cluster's
//!    `default_database`), filled through the `Distributed` table (`distributed_foreground_insert = 1`) or directly
//!    by the same sharding key, returns the same rows as the union of the shards (the full local table), under
//!    `prefer_localhost_replica`, `optimize_distributed_group_by_sharding_key`, `optimize_skip_unused_shards`,
//!    `distributed_aggregation_memory_efficient`, `distributed_push_down_limit`, GLOBAL IN / GLOBAL JOIN,
//!    `distributed_product_mode` (global, allow; local only when both tables are sharded by the join key) and
//!    `prefer_global_in_and_join`, with the analyzer on or off. Not compared (expected result not derivable):
//!    `FINAL` when the sharding key does not determine the sorting key, RIGHT/FULL JOIN (each shard emits the
//!    unmatched right rows), `distributed_group_by_no_merge`. Also: rows inserted through the `Distributed` table
//!    land on the shard selected by `key % 2`. Source: docs of the `Distributed` engine and the settings.
//!    `distributed_group_by_no_merge` 1/2: the union of the per-shard local results (value 2: ORDER BY and LIMIT on top),
//!    only for shapes where this is the documented result (no TOTALS/ROLLUP, window, LIMIT BY, FROM subquery).
//! P3 `mixed` (cross-version, only with `CLICKHOUSE_PREV_BIN`): P2 where the second shard is the previous release.
//! P4 `insert`: `INSERT INTO dist_o SELECT * FROM dist WHERE ..` with `parallel_distributed_insert_select` 0/1/2, and
//!    `INSERT INTO o SELECT ..` with parallel replicas, write exactly the rows of the local SELECT.
//! P5 always: no LOGICAL_ERROR, no crash, no hang (`TIMEOUT_EXCEEDED` of a variant whose local query succeeded).
//!
//! Signatures: `<prop>_diff__<mode>__<query feature>` / `<prop>_err__<error code>__<two words>` / `crash` / `hang` /
//! `logical_error__<words>`; known bugs in `known.txt`, the method and the masks in `REPORT.md`.
//!
//! Environment: `EPHYRA_HOME`, `EPHYRA_SRV`, `CLICKHOUSE_BIN` (binary under test, through chdriver/srv.sh),
//! `CLICKHOUSE_PREV_BIN` (previous release, enables P3), `CH_SERVER` (server number override, default 14).
mod gen;

use chdriver::{Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use gen::*;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

const SERVER: u32 = 14;
const OLD_SERVER: u32 = SERVER + 50;
const SECRET: &str = "p14secret";

#[derive(Default, Serialize, Debug)]
pub struct Stats {
    discards: BTreeMap<String, u64>,
    masked: BTreeMap<String, u64>,
    checks: BTreeMap<String, u64>,
    constructs: BTreeMap<String, u64>,
    skipped: BTreeMap<String, u64>,
}

fn inc(m: &mut BTreeMap<String, u64>, k: impl Into<String>) { *m.entry(k.into()).or_default() += 1; }

#[derive(Debug, Clone)]
pub struct Fail {
    sig: String,
    msg: String,
    script: String,
}

fn prev_bin() -> Option<String> { std::env::var("CLICKHOUSE_PREV_BIN").ok().filter(|s| !s.is_empty()) }

fn tcp(n: u32) -> u32 { 19100 + n }

pub fn clusters_xml() -> String {
    let p = tcp(SERVER);
    let rep = |db: &str, host: &str, port: u32| {
        let d = if db.is_empty() { String::new() } else { format!("<default_database>{db}</default_database>") };
        format!("<replica>{d}<host>{host}</host><port>{port}</port></replica>")
    };
    format!(
        "<clickhouse><remote_servers>\n\
         <p14_pr><secret>{SECRET}</secret><shard>{}{}</shard></p14_pr>\n\
         <p14_shards><secret>{SECRET}</secret><shard>{}</shard><shard>{}</shard></p14_shards>\n\
         <p14_shards_rep><secret>{SECRET}</secret><shard><internal_replication>true</internal_replication>{}{}</shard>\
         <shard><internal_replication>true</internal_replication>{}{}</shard></p14_shards_rep>\n\
         <p14_mixed><shard>{}</shard><shard>{}</shard></p14_mixed>\n\
         </remote_servers></clickhouse>\n",
        rep("", "127.0.0.1", p),
        rep("", "127.0.0.2", p),
        rep("p14_s1", "127.0.0.1", p),
        rep("p14_s2", "127.0.0.2", p),
        rep("p14_s1", "127.0.0.1", p),
        rep("p14_s1", "127.0.0.2", p),
        rep("p14_s2", "127.0.0.1", p),
        rep("p14_s2", "127.0.0.2", p),
        rep("p14_s1", "127.0.0.1", p),
        rep("p14_s2", "127.0.0.1", tcp(OLD_SERVER)),
    )
}

/// start the previous-release server N+50 (its own binary through `CLICKHOUSE_BIN`)
fn ensure_old_up(old: &Ch) -> bool {
    if old.alive() {
        return true;
    }
    let Some(bin) = prev_bin() else { return false };
    let st = std::process::Command::new(chdriver::srv_sh()).args(["start", &OLD_SERVER.to_string()]).env("CLICKHOUSE_BIN", bin).status();
    matches!(st, Ok(s) if s.success()) && old.alive()
}

// ---------------------------------------------------------------- rendering

const OPS: &[&str] = &["=", "!=", "<", "<=", ">", ">="];

struct RCtx {
    t: String,
    r: String,
    global: bool,
}

fn rctx_local() -> RCtx { RCtx { t: "p14.t".into(), r: "p14.r".into(), global: false } }

fn rctx(v: &Variant) -> RCtx {
    let t = match v.src {
        Src::Table => "p14.t",
        Src::ClusterFn => "cluster('p14_pr', p14, t)",
        Src::DistPr => "p14.dist_pr",
        Src::DistRep => "p14.dist_rep",
        Src::Merge => "p14.mrg",
        Src::Dist => "p14.dist",
        Src::Mixed => "p14.dist_mixed",
    };
    let (r, global) = if !v.is_sharded() || v.pr {
        ("p14.r", false)
    } else {
        match v.rsrc {
            RSrc::Local => ("p14.r", false),
            RSrc::Global => ("p14.dist_r", true),
            RSrc::Product(_) | RSrc::PreferGlobal => ("p14.dist_r", false),
        }
    };
    RCtx { t: t.into(), r: r.into(), global }
}

fn pred(p: &Pred, cx: &RCtx) -> String {
    match p {
        Pred::Cmp(c, op, v) => format!("{} {} {}", NUMC[*c as usize], OPS[*op as usize], v),
        Pred::InList(c, vals) => format!("{} IN ({})", NUMC[*c as usize], vals.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(", ")),
        Pred::InSub { not, src, thr } => {
            let gl = if *src == 0 && cx.global { "GLOBAL " } else { "" };
            let not = if *not { "NOT " } else { "" };
            if *src == 0 {
                format!("a.k {gl}{not}IN (SELECT k FROM {} WHERE w > {thr})", cx.r)
            } else {
                format!("a.k {not}IN (SELECT k FROM p14.t WHERE v > {})", i32::from(*thr) * 10)
            }
        }
        Pred::StrEq(i) => format!("a.s = {}", chdriver::lit(STRS[*i as usize])),
        Pred::StrLt(i) => format!("a.s < {}", chdriver::lit(STRS[*i as usize])),
        Pred::Like(i) => format!("a.s LIKE '{}%'", ["a", "b", "z", ""][*i as usize]),
        Pred::Has(x) => format!("has(a.arr, {x})"),
        Pred::IsNull(b) => format!("a.n IS {}NULL", if *b { "" } else { "NOT " }),
        Pred::And(a, b) => format!("({}) AND ({})", pred(a, cx), pred(b, cx)),
        Pred::Or(a, b) => format!("({}) OR ({})", pred(a, cx), pred(b, cx)),
        Pred::Not(a) => format!("NOT ({})", pred(a, cx)),
    }
}

fn from_clause(q: &Query, cx: &RCtx) -> String {
    let fin = if q.final_ { " FINAL" } else { "" };
    let mut s = match &q.sub {
        Some(p) => format!(" FROM (SELECT * FROM {} AS a{fin} WHERE {}) AS a", cx.t, pred(p, cx)),
        None => format!(" FROM {} AS a{fin}", cx.t),
    };
    if let Some(j) = &q.join {
        let gl = if cx.global { "GLOBAL " } else { "" };
        let right = match j.rsub {
            Some(x) => format!("(SELECT * FROM {} WHERE w > {x})", cx.r),
            None => cx.r.clone(),
        };
        let on = ["a.k = b.k", "a.k = b.k AND a.g < b.w", "a.k = b.k AND a.g = b.k % 4"][j.on as usize];
        s.push_str(&format!(" {gl}{} JOIN {right} AS b ON {on}", JOINS[j.kind as usize]));
    }
    if let Some(p) = &q.prewhere {
        s.push_str(&format!(" PREWHERE {}", pred(p, cx)));
    }
    if let Some(p) = &q.where_ {
        s.push_str(&format!(" WHERE {}", pred(p, cx)));
    }
    s
}

fn items(list: &[String]) -> String { list.iter().enumerate().map(|(i, e)| format!("{e} AS c{i}")).collect::<Vec<_>>().join(", ") }

fn render_query(q: &Query, cx: &RCtx) -> String {
    let mut sql = render_body(q, cx);
    sql.push_str(&render_tail(q));
    sql
}

fn render_tail(q: &Query) -> String {
    let mut sql = String::from(" ORDER BY ALL");
    if let Some(n) = q.limit_by {
        sql.push_str(&format!(" LIMIT {n} BY c0"));
    }
    if let Some((n, off)) = q.limit {
        sql.push_str(&format!(" LIMIT {n}"));
        if off > 0 {
            sql.push_str(&format!(" OFFSET {off}"));
        }
    }
    sql
}

/// `SELECT * FROM <src> AS a [WHERE ..]`, the source of INSERT SELECT
fn render_insert_select(q: &Query, cx: &RCtx) -> String {
    let mut s = format!("SELECT * FROM {} AS a", cx.t);
    if let Some(p) = &q.where_ {
        s.push_str(&format!(" WHERE {}", pred(p, cx)));
    }
    s
}

fn render_body(q: &Query, cx: &RCtx) -> String {
    let from = from_clause(q, cx);
    let sql = match &q.shape {
        Shape::Agg { keys, aggs, modif, having } => {
            let ks: Vec<String> = keys.iter().map(|&i| KEYS[i as usize].0.to_string()).collect();
            let mut all = ks.clone();
            all.extend(aggs.iter().map(|&i| AGGS[i as usize].0.to_string()));
            let mut s = format!("SELECT {}{from}", items(&all));
            if !ks.is_empty() {
                s.push_str(&format!(" GROUP BY {}", ks.join(", ")));
            }
            s.push_str(MODIFS[*modif as usize]);
            if let Some(h) = having {
                s.push_str(&format!(" HAVING {}", HAVINGS[*h as usize]));
            }
            s
        }
        Shape::Plain { cols, distinct } => {
            let cs: Vec<String> = cols.iter().map(|&i| COLS[i as usize].0.to_string()).collect();
            format!("SELECT {}{}{from}", if *distinct { "DISTINCT " } else { "" }, items(&cs))
        }
        Shape::Window { cols, wins } => {
            let mut cs: Vec<String> = cols.iter().map(|&i| COLS[i as usize].0.to_string()).collect();
            cs.extend(wins.iter().map(|&i| WINS[i as usize].to_string()));
            format!("SELECT {}{from}", items(&cs))
        }
        Shape::StateMerge { key, states } => {
            let inner: Vec<String> = states.iter().enumerate().map(|(j, &i)| format!("{} AS s{j}", STATES[i as usize].0)).collect();
            let outer: Vec<String> = states.iter().enumerate().map(|(j, &i)| format!("{}(s{j}) AS c{}", STATES[i as usize].1, j + 1)).collect();
            format!(
                "SELECT kk AS c0, {} FROM (SELECT {} AS kk, {}{from} GROUP BY kk) GROUP BY kk",
                outer.join(", "),
                KEYS[*key as usize].0,
                inner.join(", ")
            )
        }
    };
    sql
}

fn num_lit(v: i64, scale: i64) -> String {
    let sign = if v < 0 { "-" } else { "" };
    let a = v.abs();
    if scale == 100 {
        format!("{sign}{}.{:02}", a / 100, a % 100)
    } else {
        format!("{sign}{}.{:02}", a / 4, (a % 4) * 25)
    }
}

const COLS_DDL: &str = "k UInt32, g UInt8, s String, d Decimal(18, 2), n Nullable(Int32), v Int64, f Float64, ts Date, id UInt32, ver UInt32, arr Array(UInt8)";
const COLS_LIST: &str = "k, g, s, d, n, v, f, ts, id, ver, arr";

fn row_lit(i: usize, r: &Row) -> String {
    let arr: Vec<String> = r.arr.iter().map(|x| x.to_string()).collect();
    format!(
        "({}, {}, {}, {}, {}, {}, {}, '2020-01-01'::Date + {}, {i}, {i}, [{}])",
        r.k,
        r.g,
        chdriver::lit(STRS[r.s as usize]),
        num_lit(i64::from(r.d), 100),
        r.n.map(|x| x.to_string()).unwrap_or_else(|| "NULL".into()),
        r.v,
        num_lit(i64::from(r.f), 4),
        r.ts,
        arr.join(", ")
    )
}

#[derive(Default, Clone, Copy)]
struct Needs {
    shards: bool,
    rep: bool,
    dist_pr: bool,
    merge: bool,
    mixed: bool,
    /// output tables of INSERT SELECT: `p14.o`, and `p14_s{1,2}.o` behind `p14.dist_o`
    ins_local: bool,
    ins_dist: bool,
}

fn table_ddl(c: &Case, name: &str) -> String {
    let t = &c.tab;
    let engine = match t.engine {
        Engine::MergeTree => "MergeTree".to_string(),
        Engine::Replacing => "ReplacingMergeTree(ver)".to_string(),
    };
    let part = if t.part == 0 { String::new() } else { format!(" PARTITION BY {}", PARTS[t.part as usize]) };
    let sample = if t.order == 5 { " SAMPLE BY intHash32(id)" } else { "" };
    format!(
        "CREATE TABLE {name} ({COLS_DDL}) ENGINE = {engine}{part} ORDER BY {}{sample} SETTINGS index_granularity = {}, min_bytes_for_wide_part = {}",
        ORDERS[t.order as usize],
        t.gran,
        if t.wide { 0 } else { 1_000_000_000 }
    )
}

const DROPS: &[&str] = &[
    "p14.dist", "p14.dist_r", "p14.dist_pr", "p14.dist_rep", "p14.dist_mixed", "p14.mrg", "p14.tm1", "p14.tm2", "p14.t", "p14.r",
    "p14_s1.t", "p14_s2.t", "p14_s1.r", "p14_s2.r", "p14.dist_o", "p14_s1.o", "p14_s2.o", "p14.o",
];

fn setup(c: &Case, nd: Needs) -> Vec<String> {
    let mut v = vec![
        "CREATE DATABASE IF NOT EXISTS p14".to_string(),
        "CREATE DATABASE IF NOT EXISTS p14_s1".to_string(),
        "CREATE DATABASE IF NOT EXISTS p14_s2".to_string(),
    ];
    for t in DROPS {
        v.push(format!("DROP TABLE IF EXISTS {t} SYNC"));
    }
    v.push(table_ddl(c, "p14.t"));
    v.push("SYSTEM STOP MERGES p14.t".into());
    let ch = c.tab.chunks.max(1) as usize;
    for part in 0..ch {
        let rows: Vec<String> = c.rows.iter().enumerate().filter(|(i, _)| i % ch == part).map(|(i, r)| row_lit(i, r)).collect();
        if !rows.is_empty() {
            v.push(format!("INSERT INTO p14.t ({COLS_LIST}) SETTINGS optimize_on_insert = 0 VALUES {}", rows.join(", ")));
        }
    }
    if c.bulk > 0 {
        let bc = u32::from(c.bulk_chunks.max(1));
        let step = c.bulk.div_ceil(bc);
        let strs: Vec<String> = STRS.iter().map(|s| chdriver::lit(s)).collect();
        let mut start = 0;
        while start < c.bulk {
            let n = step.min(c.bulk - start);
            v.push(format!(
                "INSERT INTO p14.t ({COLS_LIST}) SELECT number % 23, number % 4, arrayElement([{}], number % {} + 1), \
                 toDecimal64(toInt64((number * 37) % 1000) - 500, 2) / 100, if(number % 5 = 0, NULL, toInt32(number % 7) - 3), \
                 toInt64((number * 7919) % 201) - 100, (toInt64((number * 13) % 41) - 20) / 4, toDate('2020-01-01') + (number % 60), \
                 1000 + number, 1000 + number, arrayMap(x -> toUInt8((number + x) % 5), range(number % 3)) \
                 FROM numbers({start}, {n}) SETTINGS optimize_on_insert = 0",
                strs.join(", "),
                STRS.len()
            ));
            start += n;
        }
    }
    v.push("CREATE TABLE p14.r (k UInt32, name String, w Int32) ENGINE = MergeTree ORDER BY k".into());
    if !c.rrows.is_empty() {
        let rows: Vec<String> = c.rrows.iter().map(|r| format!("({}, {}, {})", r.k, chdriver::lit(NAMES[r.name as usize]), r.w)).collect();
        v.push(format!("INSERT INTO p14.r VALUES {}", rows.join(", ")));
    }
    let skey = SKEYS[c.skey as usize];
    if nd.shards {
        for i in 1..=2 {
            v.push(format!("CREATE TABLE p14_s{i}.t AS p14.t"));
            v.push(format!("SYSTEM STOP MERGES p14_s{i}.t"));
            v.push(format!("CREATE TABLE p14_s{i}.r AS p14.r"));
            v.push(format!("INSERT INTO p14_s{i}.r SELECT * FROM p14.r WHERE k % 2 = {}", i - 1));
        }
        v.push(format!("CREATE TABLE p14.dist AS p14.t ENGINE = Distributed(p14_shards, '', t, {skey})"));
        v.push("CREATE TABLE p14.dist_r AS p14.r ENGINE = Distributed(p14_shards, '', r, k)".into());
        for part in 0..ch {
            if c.via_dist {
                v.push(format!(
                    "INSERT INTO p14.dist SELECT * FROM p14.t WHERE id % {ch} = {part} SETTINGS distributed_foreground_insert = 1, optimize_on_insert = 0"
                ));
            } else {
                for i in 1..=2 {
                    v.push(format!(
                        "INSERT INTO p14_s{i}.t SELECT * FROM p14.t WHERE ({skey}) % 2 = {} AND id % {ch} = {part} SETTINGS optimize_on_insert = 0",
                        i - 1
                    ));
                }
            }
        }
        if nd.rep {
            v.push(format!("CREATE TABLE p14.dist_rep AS p14.t ENGINE = Distributed(p14_shards_rep, '', t, {skey})"));
        }
        if nd.mixed {
            v.push(format!("CREATE TABLE p14.dist_mixed AS p14.t ENGINE = Distributed(p14_mixed, '', t, {skey})"));
        }
    }
    let o_ddl = |name: &str| format!("CREATE TABLE {name} ({COLS_DDL}) ENGINE = MergeTree ORDER BY id");
    if nd.ins_local {
        v.push(o_ddl("p14.o"));
    }
    if nd.ins_dist {
        v.push(o_ddl("p14_s1.o"));
        v.push(o_ddl("p14_s2.o"));
        v.push("CREATE TABLE p14.dist_o AS p14_s1.o ENGINE = Distributed(p14_shards, '', o, id)".into());
    }
    if nd.dist_pr {
        v.push("CREATE TABLE p14.dist_pr AS p14.t ENGINE = Distributed(p14_pr, p14, t)".into());
    }
    if nd.merge {
        for i in 1..=2 {
            v.push(format!("CREATE TABLE p14.tm{i} AS p14.t"));
            v.push(format!("SYSTEM STOP MERGES p14.tm{i}"));
            v.push(format!("INSERT INTO p14.tm{i} SELECT * FROM p14.t WHERE k % 2 = {} SETTINGS optimize_on_insert = 0", i - 1));
        }
        v.push("CREATE TABLE p14.mrg AS p14.t ENGINE = Merge(p14, '^tm[12]$')".into());
    }
    v
}

/// statements for the previous-release server: the second shard and full copies of `t` and `r` (for `IN`/`JOIN`)
fn setup_old(c: &Case) -> Vec<String> {
    let p = tcp(SERVER);
    let mut v = vec!["CREATE DATABASE IF NOT EXISTS p14".to_string(), "CREATE DATABASE IF NOT EXISTS p14_s2".to_string()];
    for t in ["p14.t", "p14.r", "p14_s2.t"] {
        v.push(format!("DROP TABLE IF EXISTS {t} SYNC"));
    }
    for t in ["p14.t", "p14_s2.t"] {
        v.push(table_ddl(c, t));
        v.push(format!("SYSTEM STOP MERGES {t}"));
        let (db, tb) = t.split_once('.').unwrap();
        v.push(format!("INSERT INTO {t} SELECT * FROM remote('127.0.0.1:{p}', {db}, {tb}) SETTINGS optimize_on_insert = 0"));
    }
    v.push("CREATE TABLE p14.r (k UInt32, name String, w Int32) ENGINE = MergeTree ORDER BY k".into());
    v.push(format!("INSERT INTO p14.r SELECT * FROM remote('127.0.0.1:{p}', p14, r)"));
    v
}

fn cleanup_stmts() -> Vec<String> {
    let mut v: Vec<String> = DROPS.iter().map(|t| format!("DROP TABLE IF EXISTS {t} SYNC")).collect();
    for d in ["p14", "p14_s1", "p14_s2"] {
        v.push(format!("DROP DATABASE IF EXISTS {d} SYNC"));
    }
    v
}

fn with_settings(sql: &str, s: &[(String, String)]) -> String {
    if s.is_empty() {
        sql.to_string()
    } else {
        let kv: Vec<String> = s.iter().map(|(k, v)| format!("{k} = {}", if v.parse::<i64>().is_ok() { v.clone() } else { chdriver::lit(v) })).collect();
        format!("{sql} SETTINGS {}", kv.join(", "))
    }
}

// ---------------------------------------------------------------- applicability and classification

/// the sharding key determines the deduplication (sorting) key, so FINAL per shard = FINAL of the union
fn colocated_final(c: &Case) -> bool {
    match c.tab.order {
        0 => c.skey == 0,
        2 => c.skey == 0 || c.skey == 3,
        _ => false,
    }
}

fn uses_right(q: &Query) -> bool {
    fn p_uses(p: &Pred) -> bool {
        match p {
            Pred::InSub { src: 0, .. } => true,
            Pred::And(a, b) | Pred::Or(a, b) => p_uses(a) || p_uses(b),
            Pred::Not(a) => p_uses(a),
            _ => false,
        }
    }
    q.join.is_some() || q.where_.as_ref().is_some_and(p_uses)
}

/// None = the expected result is derivable for this variant; Some(reason) = skip it
fn not_applicable(c: &Case, v: &Variant) -> Option<&'static str> {
    let q = &c.q;
    if v.src == Src::Mixed && prev_bin().is_none() {
        return Some("no_prev_bin");
    }
    if v.insert {
        // INSERT SELECT * WHERE <where>: no FINAL, no shape
        if v.pr && v.get("parallel_replicas_mode").is_some_and(|m| m.starts_with("custom_key")) && v.get("serialize_query_plan") == Some("1") {
            return Some("custom_key_serialize_query_plan_not_implemented");
        }
        if v.get("parallel_replicas_mode") == Some("sampling_key") && c.tab.order != 5 {
            return Some("sampling_key_without_sample_by");
        }
        if v.rsrc == RSrc::Product(2) && uses_right(q) && c.skey != 0 {
            return Some("product_local_not_colocated");
        }
        return None;
    }
    if let Some(nm) = v.get("distributed_group_by_no_merge") {
        let shape_ok = match &q.shape {
            Shape::Agg { modif, .. } => *modif == 0,
            Shape::Plain { .. } => true,
            _ => false,
        };
        // with a FROM subquery only the subquery runs on the shards and the outer query aggregates once on the
        // initiator, so the per-shard union is not the result
        if !shape_ok || q.sub.is_some() || q.limit_by.is_some() || (nm == "1" && q.limit.is_some()) {
            return Some("no_merge_result_not_derivable");
        }
    }
    if v.is_sharded() {
        if q.final_ && !colocated_final(c) {
            return Some("final_not_colocated");
        }
        if q.join.as_ref().is_some_and(|j| j.kind == 2 || j.kind == 3) {
            return Some("right_full_join_on_shards");
        }
        if v.rsrc == RSrc::Product(2) && !v.pr && uses_right(q) && c.skey != 0 {
            return Some("product_local_not_colocated");
        }
        if v.src == Src::Mixed && !matches!(v.rsrc, RSrc::Local | RSrc::Global) {
            return Some("mixed_product_mode");
        }
    }
    if let Some(r) = custom_key_unsafe(c, v) {
        return Some(r);
    }
    if v.get("parallel_replicas_mode") == Some("sampling_key") && c.tab.order != 5 {
        return Some("sampling_key_without_sample_by");
    }
    None
}

/// the custom key determines the value of one of the expressions (all rows of a group are on one replica)
fn ck_determined(ck: &str, exprs: &[&str]) -> bool {
    let col = match ck {
        "k" => "a.k",
        "g" => "a.g",
        "cityHash64(s)" => "a.s",
        _ => return false,
    };
    exprs.contains(&col)
}

/// Custom-key parallel replicas on a single-shard cluster make the replicas virtual shards whose results the
/// initiator does not merge (`distributed_group_by_no_merge = 2`), "only sound when the custom key determines the
/// GROUP BY keys": https://github.com/ClickHouse/ClickHouse/issues/50593 and
/// https://github.com/ClickHouse/ClickHouse/issues/113907, closed as not planned. Compare only the merge-safe
/// shapes there. On any cluster, LIMIT BY (https://github.com/ClickHouse/ClickHouse/issues/111555) and DISTINCT
/// (https://github.com/ClickHouse/ClickHouse/issues/111746) are applied per replica: known, open.
fn custom_key_unsafe(c: &Case, v: &Variant) -> Option<&'static str> {
    if !v.pr || !v.get("parallel_replicas_mode").is_some_and(|m| m.starts_with("custom_key")) {
        return None;
    }
    let ck = v.get("parallel_replicas_custom_key").unwrap_or("");
    let q = &c.q;
    // explicit guard: "Parallel replicas with custom key are not supported with serialize_query_plan enabled"
    // (NOT_IMPLEMENTED, also with enable_parallel_replicas = 1; tests/queries/0_stateless/05258_*)
    if v.get("serialize_query_plan") == Some("1") {
        return Some("custom_key_serialize_query_plan_not_implemented");
    }
    if q.limit_by.is_some() {
        return Some("custom_key_limit_by_per_replica_111555");
    }
    if matches!(q.shape, Shape::Plain { distinct: true, .. }) {
        return Some("custom_key_distinct_per_replica_111746");
    }
    if v.src == Src::DistRep {
        return None;
    }
    // single shard: no merge on the initiator
    match &q.shape {
        Shape::Agg { keys, modif, .. } => {
            if *modif != 0 {
                return Some("custom_key_no_merge_50593");
            }
            let ks: Vec<&str> = keys.iter().map(|&i| KEYS[i as usize].0).collect();
            if !ck_determined(ck, &ks) {
                return Some("custom_key_no_merge_50593");
            }
        }
        Shape::StateMerge { key, .. } => {
            if !ck_determined(ck, &[KEYS[*key as usize].0]) {
                return Some("custom_key_no_merge_50593");
            }
        }
        _ => {}
    }
    if q.final_ {
        let order_cols: &[&str] = match c.tab.order {
            0 => &["a.k"],
            2 => &["a.g", "a.k"],
            _ => &[],
        };
        if !ck_determined(ck, order_cols) {
            return Some("custom_key_final_per_replica_50593");
        }
    }
    None
}

fn needs(c: &Case, vs: &[&Variant]) -> Needs {
    let mut n = Needs::default();
    for v in vs {
        match v.src {
            Src::Dist => n.shards = true,
            Src::DistRep => {
                n.shards = true;
                n.rep = true;
            }
            Src::Mixed => {
                n.shards = true;
                n.mixed = true;
            }
            Src::DistPr => n.dist_pr = true,
            Src::Merge => n.merge = true,
            _ => {}
        }
        if v.insert {
            if v.pr {
                n.ins_local = true;
            } else {
                n.ins_dist = true;
            }
        }
    }
    let _ = c;
    n
}

/// a short stable name of the most specific query feature, for signatures
fn feature(q: &Query) -> &'static str {
    fn has_insub(p: &Pred) -> bool {
        match p {
            Pred::InSub { .. } => true,
            Pred::And(a, b) | Pred::Or(a, b) => has_insub(a) || has_insub(b),
            Pred::Not(a) => has_insub(a),
            _ => false,
        }
    }
    if q.sub.is_some() && q.join.is_some() && q.where_.as_ref().is_some_and(has_insub) {
        return "subquery_join_in";
    }
    if q.final_ {
        return "final";
    }
    if q.join.is_some() {
        return "join";
    }
    if q.where_.as_ref().is_some_and(has_insub) {
        return "in_subquery";
    }
    match &q.shape {
        Shape::Window { .. } => return "window",
        Shape::StateMerge { .. } => return "state_merge",
        Shape::Agg { modif, .. } if *modif == 1 => return "totals",
        Shape::Agg { modif, .. } if *modif > 1 => return "rollup",
        _ => {}
    }
    if q.limit_by.is_some() {
        return "limit_by";
    }
    if q.limit.is_some() {
        return "limit";
    }
    match &q.shape {
        Shape::Agg { keys, .. } if keys.is_empty() => "global_agg",
        Shape::Agg { .. } => "group_by",
        Shape::Plain { distinct: true, .. } => "distinct",
        _ => "plain",
    }
}

fn diff_sig(c: &Case, v: &Variant) -> String {
    if let Some(nm) = v.get("distributed_group_by_no_merge") {
        return format!("dist_no_merge{nm}_diff__{}", feature(&c.q));
    }
    if v.insert {
        let mode = v.get("parallel_distributed_insert_select").unwrap_or("default");
        return format!("insert_{}_pdis{mode}_diff__rows", if v.pr { "pr" } else { "dist" });
    }
    match v.prop() {
        "pr" => {
            let mode = v.get("parallel_replicas_mode").unwrap_or("read_tasks");
            let mode = if mode.starts_with("custom_key") { "custom_key" } else { mode };
            format!("pr_diff__{mode}__{}", feature(&c.q))
        }
        p => format!("{p}_diff__{}", feature(&c.q)),
    }
}

/// a variant error that is a documented limitation, not a bug: the mask class
fn masked_error(c: &Case, v: &Variant, e: &ChErr) -> Option<String> {
    let words = err_name(e.msg());
    let code = e.code().unwrap_or(-1);
    // MEMORY_LIMIT_EXCEEDED, TOO_MANY_SIMULTANEOUS_QUERIES
    if code == 241 || code == 202 {
        return Some("resource".into());
    }
    if v.pr && v.get("enable_parallel_replicas") == Some("2") {
        return Some(format!("pr_forced_unsupported__{words}"));
    }
    if c.base.iter().any(|(k, val)| k == "enable_analyzer" && val == "0") {
        return Some(format!("old_analyzer__{words}"));
    }
    None
}

/// the error code name at the end of the innermost exception, lowercased (`unknown_identifier`), else its first words
fn err_name(msg: &str) -> String {
    let inner = msg.rsplit("DB::Exception: ").next().unwrap_or(msg);
    let mut best: Option<&str> = None;
    let mut rest = inner;
    while let Some(i) = rest.find('(') {
        let tail = &rest[i + 1..];
        if let Some(j) = tail.find(')') {
            let name = &tail[..j];
            if name.len() > 2 && name.chars().all(|ch| ch.is_ascii_uppercase() || ch == '_') {
                best = Some(name);
            }
        }
        rest = tail;
    }
    let words: Vec<String> = chdriver::msg_words(inner).split('_').take(2).map(|w| w.to_string()).collect();
    match best {
        Some(n) => format!("{}__{}", n.to_ascii_lowercase(), words.join("_")),
        None => chdriver::msg_words(inner),
    }
}

// ---------------------------------------------------------------- the case runner

struct Ctx<'a> {
    ch: &'a Ch,
    st: &'a mut Stats,
    log: Vec<String>,
}

impl Ctx<'_> {
    fn q(&mut self, sql: &str, s: &[(String, String)], prop: &str) -> Result<Result<String, ChErr>, Fail> {
        self.log.push(with_settings(sql, s));
        let sv: Vec<(&str, &str)> = s.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let r = self.ch.q_with(sql, &sv);
        if let Err(e) = &r {
            if let Some(sig) = self.ch.bug_signature(e) {
                if sig == "crash" {
                    self.ch.ensure_up();
                }
                let sig = if sig == "hang" { format!("{prop}_hang") } else { sig };
                let tail = if sig == "crash" { format!("\nserver log:\n{}", self.ch.server_log_tail(30)) } else { String::new() };
                return Err(Fail { sig, msg: format!("{}{tail}", e.msg().chars().take(2000).collect::<String>()), script: self.script() });
            }
        }
        Ok(r)
    }
    fn script(&self) -> String { self.log.iter().map(|s| format!("{s};\n")).collect() }
}

fn merged(base: &[(String, String)], v: &[(String, String)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = base.iter().filter(|(k, _)| !v.iter().any(|(k2, _)| k2 == k)).cloned().collect();
    out.extend(v.iter().cloned());
    out.push(("max_execution_time".into(), "20".into()));
    out
}

fn comment_block(title: &str, text: &str) -> String {
    let mut s = format!("-- {title}\n");
    for l in text.lines() {
        s.push_str(&format!("--   {l}\n"));
    }
    s
}

pub fn run_case(ch: &Ch, old: Option<&Ch>, c: &Case, st: &mut Stats) -> Result<(), Fail> {
    let mut active: Vec<&Variant> = Vec::new();
    for v in &c.variants {
        match not_applicable(c, v) {
            Some(r) => inc(&mut st.skipped, format!("{}__{r}", v.prop())),
            None => active.push(v),
        }
    }
    if active.is_empty() {
        inc(&mut st.discards, "no_applicable_variant");
        return Ok(());
    }
    let nd = needs(c, &active);
    let mut cx = Ctx { ch, st, log: Vec::new() };
    for stmt in setup(c, nd) {
        if let Err(e) = cx.q(&stmt, &[], "setup")? {
            inc(&mut cx.st.discards, format!("setup__{}", chdriver::msg_words(e.msg())));
            return Ok(());
        }
    }
    // the rows inserted through the `Distributed` table are on the shard of their key
    if nd.shards && c.via_dist {
        let skey = SKEYS[c.skey as usize];
        let sql = format!(
            "SELECT (SELECT count() FROM p14_s1.t WHERE ({skey}) % 2 != 0) + (SELECT count() FROM p14_s2.t WHERE ({skey}) % 2 != 1), \
             (SELECT count() FROM p14_s1.t) + (SELECT count() FROM p14_s2.t) - (SELECT count() FROM p14.t)"
        );
        inc(&mut cx.st.checks, "dist_insert_placement");
        match cx.q(&sql, &[], "dist")? {
            Ok(r) if r.trim() == "0\t0" => {}
            Ok(r) => return Err(Fail { sig: "dist_insert__misplaced_rows".into(), msg: format!("misplaced, missing: {r}"), script: cx.script() }),
            Err(e) => return Err(Fail { sig: "dist_insert__check_failed".into(), msg: e.msg().into(), script: cx.script() }),
        }
    }
    let mut old_ok = false;
    if nd.mixed {
        if let Some(o) = old {
            if ensure_old_up(o) {
                old_ok = true;
                for stmt in setup_old(c) {
                    if let Err(e) = o.q(&stmt) {
                        inc(&mut cx.st.skipped, format!("mixed_setup__{}", chdriver::msg_words(e.msg())));
                        old_ok = false;
                        break;
                    }
                }
            }
        }
    }
    let setup_len = cx.log.len();
    let base_sql = render_query(&c.q, &rctx_local());
    let base_set = merged(&c.base, &[("enable_parallel_replicas".into(), "0".into())]);
    let expected = match cx.q(&base_sql, &base_set, "local")? {
        Ok(r) => r,
        Err(e) => {
            inc(&mut cx.st.discards, format!("base__{}", chdriver::msg_words(e.msg())));
            return Ok(());
        }
    };
    inc(&mut cx.st.constructs, format!("feature_{}", feature(&c.q)));
    if c.bulk > 0 {
        inc(&mut cx.st.constructs, "bulk");
    }
    if expected.is_empty() {
        inc(&mut cx.st.constructs, "empty_result");
    }
    for v in active {
        if v.src == Src::Mixed && !old_ok {
            inc(&mut cx.st.skipped, "mixed__old_server_unavailable");
            continue;
        }
        let prop = v.prop();
        inc(&mut cx.st.checks, format!("{prop}_{}", v.src_name()));
        for (k, val) in v.settings() {
            inc(&mut cx.st.constructs, format!("set_{k}={val}"));
        }
        let set = merged(&c.base, &v.settings());
        // keep only the setup, the expected query and this variant in the script
        cx.log.truncate(setup_len + 1);
        let mut exp_owned: Option<(String, String)> = None;
        let mut sorted = false;
        let (sql, r) = if v.insert {
            let (out, readback) = if v.pr {
                ("p14.o", "SELECT * FROM p14.o ORDER BY ALL".to_string())
            } else {
                ("p14.dist_o", "SELECT * FROM (SELECT * FROM p14_s1.o UNION ALL SELECT * FROM p14_s2.o) ORDER BY ALL".to_string())
            };
            let tr: &[&str] = if v.pr { &["p14.o"] } else { &["p14_s1.o", "p14_s2.o"] };
            for t in tr {
                if let Err(e) = cx.q(&format!("TRUNCATE TABLE {t}"), &[], prop)? {
                    inc(&mut cx.st.skipped, format!("insert_truncate__{}", err_name(e.msg())));
                }
            }
            let exp_sql = format!("{} ORDER BY ALL", render_insert_select(&c.q, &rctx_local()));
            let exp = match cx.q(&exp_sql, &base_set, "local")? {
                Ok(x) => x,
                Err(e) => {
                    inc(&mut cx.st.discards, format!("insert_base__{}", err_name(e.msg())));
                    continue;
                }
            };
            exp_owned = Some((exp, exp_sql));
            let ins = format!("INSERT INTO {out} {}", render_insert_select(&c.q, &rctx(v)));
            match cx.q(&ins, &set, prop)? {
                Ok(_) => (ins, cx.q(&readback, &[], prop)?),
                Err(e) => (ins, Err(e)),
            }
        } else if let Some(nm) = v.get("distributed_group_by_no_merge") {
            // every shard returns its own complete result: the union of the local results on the shards
            let shard = |i: u32| RCtx { t: format!("p14_s{i}.t"), r: "p14.r".into(), global: false };
            let union = format!("SELECT * FROM ({} UNION ALL {})", render_body(&c.q, &shard(1)), render_body(&c.q, &shard(2)));
            let exp_sql = if nm == "2" {
                // ORDER BY and LIMIT on the initiator
                format!("{union}{}", render_tail(&c.q))
            } else {
                sorted = true;
                union
            };
            let exp = match cx.q(&exp_sql, &base_set, "local")? {
                Ok(x) => x,
                Err(e) => {
                    inc(&mut cx.st.discards, format!("no_merge_base__{}", err_name(e.msg())));
                    continue;
                }
            };
            exp_owned = Some((exp, exp_sql));
            let sql = render_query(&c.q, &rctx(v));
            let r = cx.q(&sql, &set, prop)?;
            (sql, r)
        } else {
            let sql = render_query(&c.q, &rctx(v));
            let r = cx.q(&sql, &set, prop)?;
            (sql, r)
        };
        let (expected, base_sql) = match &exp_owned {
            Some((e, q)) => (e.as_str(), q.as_str()),
            None => (expected.as_str(), base_sql.as_str()),
        };
        let mut head = String::new();
        if v.src == Src::Mixed {
            head.push_str(&comment_block(
                &format!("statements on the previous release (server {OLD_SERVER}, TCP {}), after the setup above:", tcp(OLD_SERVER)),
                &setup_old(c).iter().map(|s| format!("{s};")).collect::<Vec<_>>().join("\n"),
            ));
        }
        match r {
            Ok(got) => {
                let same = if sorted { chdriver::sorted_lines(&got) == chdriver::sorted_lines(expected) } else { got == expected };
                if !same {
                    let mut script = cx.script();
                    script.push_str(&head);
                    script.push_str(&comment_block("expected (the first SELECT)", &expected));
                    script.push_str(&comment_block("actual (the second SELECT)", &got));
                    return Err(Fail {
                        sig: diff_sig(c, v),
                        msg: format!(
                            "variant {:?} rsrc {:?}\nexpected:\n{}\nactual:\n{}\nexpected query: {}\nactual query: {}",
                            v.src,
                            v.rsrc,
                            expected.chars().take(3000).collect::<String>(),
                            got.chars().take(3000).collect::<String>(),
                            with_settings(base_sql, &base_set),
                            with_settings(&sql, &set)
                        ),
                        script,
                    });
                }
            }
            Err(e) => {
                if e.code() == Some(159) {
                    let mut script = cx.script();
                    script.push_str(&head);
                    return Err(Fail { sig: format!("{prop}_hang"), msg: e.msg().chars().take(2000).collect(), script });
                }
                if let Some(m) = masked_error(c, v, &e) {
                    inc(&mut cx.st.masked, m);
                    continue;
                }
                let mut script = cx.script();
                script.push_str(&head);
                script.push_str(&comment_block("expected (the first SELECT)", &expected));
                return Err(Fail {
                    sig: format!("{prop}_err__{}", err_name(e.msg())),
                    msg: format!("expected:\n{}\nerror: {}\nquery: {}", expected.chars().take(2000).collect::<String>(), e.msg().chars().take(1500).collect::<String>(), with_settings(&sql, &set)),
                    script,
                });
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- property and search

thread_local! {
    /// while shrinking: the signature being shrunk; other failures count as passes so shrinking cannot drift
    static TARGET: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// the part of a signature that shrinking keeps: a diff signature without its query-feature suffix, which
/// shrinking may change (the final signature is the one of the shrunk case)
fn sig_base(sig: &str) -> &str {
    match sig.rsplit_once("__") {
        Some((b, _)) if sig.contains("_diff__") => b,
        _ => sig,
    }
}

fn property(ch: &Ch, old: Option<&Ch>, c: &Case, st: &mut Stats) {
    if let Err(f) = run_case(ch, old, c, st) {
        let other = TARGET.with(|t| t.borrow().as_ref().is_some_and(|s| s != sig_base(&f.sig)));
        if other {
            return;
        }
        ephyra::signature(&f.sig);
        panic!("SIG:{}|{}", f.sig, f.msg);
    }
}

fn case_gen(mixed: bool) -> impl ephyra::Gen<Value = Case> { (move |g: &mut Source| gen_case(g, mixed)).with_shrink(shrink_case) }

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Case,
}

fn write_finding(out: &str, f: &Fail, c: &Case, seed: &str) {
    let head = format!(
        "-- signature: {}\n-- {seed}\n-- needs the server config in finding.txt (clusters p14_pr, p14_shards, p14_shards_rep, p14_mixed on TCP port {}; \
         adjust the ports)\n",
        f.sig,
        tcp(SERVER)
    );
    let detail = format!("{}\n\n-- server config (config.d/p14_clusters.xml):\n{}", f.msg, clusters_xml());
    let dir = chdriver::save_finding(std::path::Path::new(out), &f.sig, &format!("{head}{}", f.script), &detail);
    let cf = CaseFile { signature: f.sig.clone(), case: c.clone() };
    std::fs::write(dir.join("case.json"), serde_json::to_string_pretty(&cf).unwrap()).unwrap();
}

fn write_stats(out: &str, cases: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    let disc: u64 = st.discards.values().sum();
    let masked: u64 = st.masked.values().sum();
    m.insert("cases".into(), cases.into());
    m.insert("discarded".into(), disc.into());
    m.insert("masked_total".into(), masked.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

/// every setting value the generator can produce must be accepted by the server
fn check_settings(ch: &Ch) -> Result<(), String> {
    let mut seen: BTreeMap<(String, String), ()> = BTreeMap::new();
    for i in 0..400 {
        let mut g = Source::new(i, 20);
        let c = gen_case(&mut g, true);
        for v in &c.variants {
            for kv in v.settings() {
                seen.insert(kv, ());
            }
        }
        for kv in c.base {
            seen.insert(kv, ());
        }
    }
    let mut bad = Vec::new();
    for (k, v) in seen.keys() {
        if let Err(e) = ch.q_with("SELECT 1", &[(k.as_str(), v.as_str())]) {
            bad.push(format!("{k}={v}: {}", e.msg().lines().next().unwrap_or("")));
        }
    }
    if bad.is_empty() {
        Ok(())
    } else {
        Err(bad.join("\n"))
    }
}

fn setup_servers() -> (Rc<Ch>, Option<Rc<Ch>>) {
    let ch = Rc::new(Ch::from_env(SERVER));
    ch.install_config("p14_clusters", &clusters_xml());
    ch.ensure_up();
    let old = if prev_bin().is_some() {
        let o = Ch::new(OLD_SERVER);
        if ensure_old_up(&o) {
            Some(Rc::new(o))
        } else {
            eprintln!("previous release server {OLD_SERVER} does not start: mixed-version property disabled");
            None
        }
    } else {
        None
    };
    (ch, old)
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let (ch, old) = setup_servers();
    if !ch.alive() {
        eprintln!("server {SERVER} is not up");
        std::process::exit(2);
    }
    if let Err(bad) = check_settings(&ch) {
        eprintln!("settings rejected by the server:\n{bad}");
        std::process::exit(2);
    }
    let mixed = old.is_some();
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last = Instant::now();
    let mut round = 0u64;
    let nullcov = serde_json::Value::Null;
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(budget).no_regressions().name("p14_distributed");
        config.shrink.timeout_ms = Some(120_000);
        let (ch2, st2, old2) = (ch.clone(), st.clone(), old.clone());
        let mut run = Run::new(&config, case_gen(mixed), move |c: Case| property(&ch2, old2.as_deref(), &c, &mut st2.borrow_mut()));
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if last.elapsed() > Duration::from_secs(5) {
                write_stats(out, cases, &st.borrow(), &sigs, t0, &nullcov);
                last = Instant::now();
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
        let Err(first) = run_case(&ch, old.as_deref(), &orig, &mut scratch) else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        let n = sigs.get(&first.sig).copied().unwrap_or(0);
        if n >= 5 {
            *sigs.entry(first.sig.clone()).or_default() += 1;
            continue;
        }
        TARGET.with(|t| *t.borrow_mut() = Some(sig_base(&first.sig).to_string()));
        let hang = first.sig.ends_with("_hang");
        let shrunk = if hang { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        TARGET.with(|t| *t.borrow_mut() = None);
        let (mut c, mut f) = (shrunk.clone(), run_case(&ch, old.as_deref(), &shrunk, &mut scratch).err());
        if f.as_ref().map(|f| sig_base(&f.sig)) != Some(sig_base(&first.sig)) {
            c = orig.clone();
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = run_case(&ch, old.as_deref(), &c, &mut scratch).err().map(|g| g.sig);
        if again.as_deref() != Some(f.sig.as_str()) {
            *sigs.entry(format!("flaky_{}", f.sig)).or_default() += 1;
            continue;
        }
        *sigs.entry(f.sig.clone()).or_default() += 1;
        write_finding(out, &f, &c, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        eprintln!("FINDING {} ({} cases)", f.sig, cases);
    }
    let cov = ch.feature_coverage();
    write_stats(out, cases, &st.borrow(), &sigs, t0, &cov);
    for s in cleanup_stmts() {
        let _ = ch.q(&s);
    }
    if let Some(o) = &old {
        for d in ["p14", "p14_s2"] {
            let _ = o.q(&format!("DROP DATABASE IF EXISTS {d} SYNC"));
        }
    }
    eprintln!("done: {cases} cases, {} signatures", sigs.len());
}

fn repro(path: &str) -> i32 {
    let p = std::path::Path::new(path);
    let json = if p.extension().is_some_and(|e| e == "sql") { p.with_file_name("case.json") } else { p.to_path_buf() };
    let Ok(text) = std::fs::read_to_string(&json) else {
        eprintln!("cannot read {}", json.display());
        return 2;
    };
    let cf: CaseFile = serde_json::from_str(&text).unwrap();
    let (ch, old) = setup_servers();
    for attempt in 0..3 {
        let mut st = Stats::default();
        match run_case(&ch, old.as_deref(), &cf.case, &mut st) {
            // the query-feature suffix of a diff signature may change with the harness: the base must match
            Err(f) if f.sig == cf.signature || sig_base(&f.sig) == sig_base(&cf.signature) => {
                println!("reproduced {} (attempt {}):\n{}", f.sig, attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.sig, f.msg),
            Ok(()) => println!("passed; skipped {:?} discards {:?} masked {:?}", st.skipped, st.discards, st.masked),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g, prev_bin().is_some());
        println!("-- case {i}: table {:?} rows {} bulk {} skey {} via_dist {} base {:?}", c.tab, c.rows.len(), c.bulk, SKEYS[c.skey as usize], c.via_dist, c.base);
        println!("{};", render_query(&c.q, &rctx_local()));
        for v in &c.variants {
            let na = not_applicable(&c, v).map(|r| format!(" (skipped: {r})")).unwrap_or_default();
            println!("--   [{}] {}{na}", v.prop(), with_settings(&render_query(&c.q, &rctx(v)), &v.settings()));
        }
        println!();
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
        Some("search") if args.len() == 5 => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") if args.len() == 3 => std::process::exit(repro(&args[2])),
        Some("sample") if args.len() == 4 => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        _ => {
            eprintln!("usage: p14_distributed search <seed> <secs> <out> | repro <case.sql> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}

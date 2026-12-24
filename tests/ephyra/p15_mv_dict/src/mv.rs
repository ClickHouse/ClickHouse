//! Incremental and refreshable materialized views.
use crate::gen::*;
use crate::{db, Ctx, Stats, Stop};
use chdriver::lit;

fn row_json(r: &Row) -> String {
    serde_json::json!({"id": r.id, "k": r.k, "v": r.v, "s": STRS[r.s as usize], "n": r.n, "arr": r.arr}).to_string()
}

fn row_tsv(r: &Row) -> String {
    let n = r.n.map(|x| x.to_string()).unwrap_or_else(|| "\\N".into());
    let arr: Vec<String> = r.arr.iter().map(|x| x.to_string()).collect();
    format!("{}\t{}\t{}\t{}\t{}\t[{}]", r.id, r.k, r.v, STRS[r.s as usize], n, arr.join(","))
}

pub fn row_lit(r: &Row) -> String {
    let n = r.n.map(|x| x.to_string()).unwrap_or_else(|| "NULL".into());
    let arr: Vec<String> = r.arr.iter().map(|x| x.to_string()).collect();
    format!("({}, {}, {}, {}, {}, [{}])", r.id, r.k, r.v, lit(STRS[r.s as usize]), n, arr.join(", "))
}

/// the reference rows: all inserted rows once, `b` = index of the insert (batch)
fn ref_rows(b: usize, rows: &[Row]) -> Vec<String> {
    rows.iter()
        .map(|r| {
            let s = row_lit(r);
            format!("{}, {b})", &s[..s.len() - 1])
        })
        .collect()
}

/// the SELECT of a view over `src` (a table name or a parenthesized subquery). `plain`: the aggregating kinds as plain
/// aggregates (refreshable views, expected results), else -State/-SimpleState columns for the incremental targets
pub fn select(kind: &MvKind, filter: u8, src: &str, plain: bool) -> String {
    let f = FILTERS[filter as usize];
    let db = db();
    match kind {
        MvKind::Proj(e) => format!("SELECT id, k, {} AS x FROM {src} WHERE {f}", PROJ[*e as usize]),
        MvKind::ArrayJoin(left) => format!("SELECT id, k, a FROM {src} {}ARRAY JOIN arr AS a WHERE {f}", if *left { "LEFT " } else { "" }),
        MvKind::Join(left) => format!(
            "SELECT l.id AS id, l.k AS k, r.name AS name, r.w AS w FROM {src} AS l {} JOIN {db}.dim AS r ON l.k = r.dk WHERE {f}",
            if *left { "LEFT" } else { "INNER" }
        ),
        MvKind::AggState(key) => {
            let kx = AGG_KEYS[*key as usize];
            let fs = if plain { AGG_FUNCS.iter().map(|(p, _)| p.to_string()).collect::<Vec<_>>() } else { AGG_FUNCS.iter().map(|(_, s)| s.to_string()).collect() };
            let cols: Vec<String> = fs.iter().enumerate().map(|(i, e)| format!("{e} AS a{i}")).collect();
            format!("SELECT {kx} AS kk, {} FROM {src} WHERE {f} GROUP BY kk", cols.join(", "))
        }
        MvKind::Summing(key) => {
            let kx = AGG_KEYS[*key as usize];
            format!("SELECT {kx} AS kk, sum(v) AS sv, count() AS c, sum(length(arr)) AS sl FROM {src} WHERE {f} GROUP BY kk")
        }
        MvKind::Simple(key) => {
            let kx = AGG_KEYS[*key as usize];
            let fs: Vec<String> = SIMPLE_FUNCS.iter().enumerate().map(|(i, (p, a))| if plain { format!("{p}({a}) AS a{i}") } else { format!("{p}SimpleState({a}) AS a{i}") }).collect();
            format!("SELECT {kx} AS kk, {} FROM {src} WHERE {f} GROUP BY kk", fs.join(", "))
        }
    }
}

/// (plain aggregate, -State form) over the source; the -Merge form is derived by name
const AGG_FUNCS: &[(&str, &str)] = &[
    ("sum(v)", "sumState(v)"),
    ("count()", "countState()"),
    ("uniqExact(s)", "uniqExactState(s)"),
    ("max(n)", "maxState(n)"),
    ("argMax(s, id)", "argMaxState(s, id)"),
    ("groupArraySorted(4)(id)", "groupArraySortedState(4)(id)"),
    ("avg(v)", "avgState(v)"),
    ("groupBitXor(id)", "groupBitXorState(id)"),
    ("sumIf(v, coalesce(n, 0) > 0)", "sumIfState(v, coalesce(n, 0) > 0)"),
    ("min(arr)", "minState(arr)"),
];
const AGG_MERGE: &[&str] =
    &["sumMerge", "countMerge", "uniqExactMerge", "maxMerge", "argMaxMerge", "groupArraySortedMerge(4)", "avgMerge", "groupBitXorMerge", "sumIfMerge", "minMerge"];
const SIMPLE_FUNCS: &[(&str, &str)] = &[("max", "v"), ("sum", "v"), ("min", "s"), ("groupBitOr", "id"), ("sum", "toInt64(n)")];

/// (name suffix, readback query over the target table `t`, expected query over the reference rows `refsrc`)
fn readbacks(kind: &MvKind, filter: u8, t: &str, refsrc: &str) -> Vec<(String, String, String)> {
    let exp = format!("{} ORDER BY kk", select(kind, filter, refsrc, true));
    let n = kind.name();
    match kind {
        MvKind::AggState(_) => {
            let merged: Vec<String> = AGG_MERGE.iter().enumerate().map(|(i, m)| format!("{m}(a{i})")).collect();
            let fin: Vec<String> = (0..AGG_MERGE.len()).map(|i| format!("finalizeAggregation(a{i})")).collect();
            vec![
                (format!("{n}_merge"), format!("SELECT kk, {} FROM {t} GROUP BY kk ORDER BY kk", merged.join(", ")), exp.clone()),
                (format!("{n}_final"), format!("SELECT kk, {} FROM {t} FINAL ORDER BY kk", fin.join(", ")), exp),
            ]
        }
        MvKind::Summing(_) => vec![
            (format!("{n}_merge"), format!("SELECT kk, sum(sv), sum(c), sum(sl) FROM {t} GROUP BY kk ORDER BY kk"), exp.clone()),
            (format!("{n}_final"), format!("SELECT kk, sv, c, sl FROM {t} FINAL ORDER BY kk"), exp),
        ],
        MvKind::Simple(_) => {
            let re: Vec<String> = SIMPLE_FUNCS.iter().enumerate().map(|(i, (p, _))| format!("{p}(a{i})")).collect();
            let cols: Vec<String> = (0..SIMPLE_FUNCS.len()).map(|i| format!("a{i}")).collect();
            vec![
                (format!("{n}_merge"), format!("SELECT kk, {} FROM {t} GROUP BY kk ORDER BY kk", re.join(", ")), exp.clone()),
                (format!("{n}_final"), format!("SELECT kk, {} FROM {t} FINAL ORDER BY kk", cols.join(", ")), exp),
            ]
        }
        _ => vec![(n.to_string(), format!("SELECT * FROM {t} ORDER BY ALL"), format!("SELECT * FROM ({}) ORDER BY ALL", select(kind, filter, refsrc, true)))],
    }
}

fn chain_select(kind: u8, src: &str) -> String {
    match kind {
        0 => format!("SELECT id, k * 2 AS k2 FROM {src} WHERE id % 2 = 0"),
        _ => format!("SELECT k, count() AS c, sum(id) AS si FROM {src} GROUP BY k"),
    }
}

fn chain_readback(kind: u8, t: &str, src: &str) -> (String, String, String) {
    match kind {
        0 => ("chain_proj".into(), format!("SELECT * FROM {t} ORDER BY ALL"), format!("SELECT * FROM ({}) ORDER BY ALL", chain_select(0, src))),
        _ => (
            "chain_summing".into(),
            format!("SELECT k, sum(c), sum(si) FROM {t} GROUP BY k ORDER BY k"),
            format!("SELECT k, count(), sum(id) FROM {src} GROUP BY k ORDER BY k"),
        ),
    }
}

fn target_engine(kind: &MvKind, dedup: bool, alt: bool) -> String {
    let w = if dedup { ", non_replicated_deduplication_window = 1000" } else { "" };
    if alt {
        return match kind {
            MvKind::Summing(_) => format!("MergeTree ORDER BY tuple() SETTINGS index_granularity = 2{w}"),
            _ => "Memory".into(),
        };
    }
    match kind {
        MvKind::AggState(_) | MvKind::Simple(_) => format!("AggregatingMergeTree ORDER BY kk SETTINGS allow_nullable_key = 1{w}"),
        MvKind::Summing(_) => format!("SummingMergeTree ORDER BY kk SETTINGS allow_nullable_key = 1{w}"),
        _ => format!("MergeTree ORDER BY tuple() SETTINGS index_granularity = 3{w}"),
    }
}

fn chain_engine(kind: u8, dedup: bool) -> String {
    let w = if dedup { " SETTINGS non_replicated_deduplication_window = 1000" } else { "" };
    match kind {
        0 => format!("MergeTree ORDER BY tuple(){w}"),
        _ => format!("SummingMergeTree ORDER BY k{w}"),
    }
}

fn src_engine(e: u8, part_by: bool, extra: &str) -> String {
    let pb = if part_by { " PARTITION BY k % 2" } else { "" };
    match e {
        0 => format!("MergeTree{pb} ORDER BY id SETTINGS non_replicated_deduplication_window = 1000{extra}"),
        1 => format!("ReplacingMergeTree{pb} ORDER BY id SETTINGS non_replicated_deduplication_window = 1000{extra}"),
        2 => "Null".into(),
        _ => "Memory".into(),
    }
}

fn common_setup(dims: &[(u8, u8, i32)], batches: &[(usize, &[Row])]) -> Vec<String> {
    let db = db();
    let mut v = vec![
        format!("DROP DATABASE IF EXISTS {db} SYNC"),
        format!("CREATE DATABASE {db}"),
        format!("CREATE TABLE {db}.ref ({SRC_COLS}, b UInt16) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2"),
        format!("CREATE TABLE {db}.dim (dk UInt8, name String, w Int32) ENGINE = MergeTree ORDER BY dk"),
    ];
    // one part per batch, so an INSERT ... SELECT can read several streams
    for &(b, rows) in batches.iter() {
        let rows = ref_rows(b, rows);
        if !rows.is_empty() {
            v.push(format!("INSERT INTO {db}.ref ({SRC_NAMES}, b) SETTINGS async_insert = 0 VALUES {}", rows.join(", ")));
        }
    }
    if !dims.is_empty() {
        let d: Vec<String> = dims.iter().map(|(k, s, w)| format!("({k}, {}, {w})", lit(STRS[*s as usize]))).collect();
        v.push(format!("INSERT INTO {db}.dim SETTINGS async_insert = 0 VALUES {}", d.join(", ")));
    }
    v
}

/// statements up to the views, for `sample`
pub fn mv_ddl_preview(m: &MvCase) -> Vec<String> {
    let db = db();
    let mut v = vec![format!("CREATE TABLE {db}.src ({SRC_COLS}) ENGINE = {}", src_engine(m.src_engine, m.part_by, ""))];
    for (i, d) in m.mvs.iter().enumerate() {
        v.push(format!("-- mv{i} ({}): {}", if d.to_table { "TO" } else { "inner" }, select(&d.kind, d.filter, &format!("{db}.src"), false)));
    }
    if let Some(c) = &m.chain {
        v.push(format!("-- chain over mv{}: {}", c.parent, chain_select(c.kind, "<parent>")));
    }
    for (i, ins) in m.inserts.iter().enumerate() {
        v.push(format!("-- insert {i}: {} rows, {:?}", ins.rows.len(), Ins { rows: vec![], ..ins.clone() }));
    }
    v
}

/// a reused token deduplicates only when the previous insert wrote one block with that token (a shrunk case may break
/// this: such a case is not applicable)
fn mv_valid(m: &MvCase) -> bool {
    let single = |i: &Ins| i.method != 1 && i.max_insert_block_size.is_none() && i.min_insert_block_size_rows.is_none() && i.max_block_size.is_none();
    m.inserts.iter().enumerate().all(|(b, i)| {
        if i.retry && !(m.src_dedup() && m.dedup_dep && (i.method != 1 || i.token || i.order_all)) {
            return false;
        }
        if i.no_dedup && m.src_engine != 0 {
            return false;
        }
        if !i.reuse_token {
            return true;
        }
        let Some(p) = b.checked_sub(1).map(|j| &m.inserts[j]) else { return false };
        m.src_dedup() && m.dedup_dep && !m.part_by && p.token && !p.no_dedup && !p.reuse_token && !p.rows.is_empty() && single(p) && single(i) && !i.rows.is_empty()
    })
}

pub fn run_mv(cx: &mut Ctx, m: &MvCase) -> Result<(), Stop> {
    let db = db();
    if !mv_valid(m) {
        Stats::inc(&mut cx.st.discards, "mv_invalid_after_shrink");
        return Err(Stop::Discard);
    }
    // the reference rows: an insert deduplicated by a reused token is not there, an insert retried without
    // deduplication is there twice (the copy in batch 30000 + b, which INSERT ... SELECT does not read)
    let mut batches: Vec<(usize, &[Row])> = Vec::new();
    for (b, i) in m.inserts.iter().enumerate() {
        if i.reuse_token {
            // INSERT ... SELECT is never generated with a reused token, the rows are only in the VALUES
            continue;
        }
        batches.push((b, i.rows.as_slice()));
        if i.retry && i.no_dedup {
            batches.push((30000 + b, i.rows.as_slice()));
        }
    }
    for s in common_setup(&m.dims, &batches) {
        cx.setup(&s, "setup")?;
    }
    for (b, i) in m.inserts.iter().enumerate() {
        if i.bulk > 0 && i.method == 1 {
            let copies: &[usize] = if i.retry && i.no_dedup { &[0, 30000] } else { &[0] };
            for &c in copies {
                cx.setup(
                    &format!(
                        "INSERT INTO {db}.ref ({SRC_NAMES}, b) SETTINGS async_insert = 0 SELECT {} + number, number % 5, toInt32(number % 101) - 50, \
                         ['', 'a', 'b', 'ab', ' x', 'zz', 'é'][number % 7 + 1], if(number % 4 = 0, NULL, toInt16(number % 11) - 5), \
                         arrayMap(x -> toUInt8(x), range(number % 4)), {} FROM numbers({})",
                        1_000_000 * (b + 1),
                        b + c,
                        i.bulk
                    ),
                    "setup_bulk",
                )?;
            }
        }
    }
    cx.setup(&format!("CREATE TABLE {db}.src ({SRC_COLS}) ENGINE = {}", src_engine(m.src_engine, m.part_by, "")), "create_src")?;
    let src = format!("{db}.src");
    let refsrc = format!("(SELECT {ALL_NAMES} FROM {db}.ref)");
    let dedup = m.dedup_dep;
    // view i reads into `targets[i]`
    let mut targets = Vec::new();
    for (i, d) in m.mvs.iter().enumerate() {
        let sel = select(&d.kind, d.filter, &src, false);
        let eng = target_engine(&d.kind, dedup, d.alt_target);
        if let Some(j) = d.into {
            cx.setup(&format!("CREATE MATERIALIZED VIEW {db}.mv{i} TO {db}.t{j} AS {sel}"), &format!("create_mv_{}", d.kind.name()))?;
            targets.push(format!("{db}.t{j}"));
        } else if d.to_table {
            cx.setup(&format!("CREATE TABLE {db}.t{i} ENGINE = {eng} EMPTY AS {sel}"), &format!("create_target_{}", d.kind.name()))?;
            cx.setup(&format!("CREATE MATERIALIZED VIEW {db}.mv{i} TO {db}.t{i} AS {sel}"), &format!("create_mv_{}", d.kind.name()))?;
            targets.push(format!("{db}.t{i}"));
        } else {
            cx.setup(&format!("CREATE MATERIALIZED VIEW {db}.mv{i} ENGINE = {eng} AS {sel}"), &format!("create_mv_{}", d.kind.name()))?;
            targets.push(format!("{db}.mv{i}"));
        }
    }
    if let Some(c) = &m.chain {
        let sel = chain_select(c.kind, &targets[c.parent as usize]);
        let eng = chain_engine(c.kind, dedup);
        if c.to_table {
            cx.setup(&format!("CREATE TABLE {db}.tc ENGINE = {eng} EMPTY AS {sel}"), "create_chain_target")?;
            cx.setup(&format!("CREATE MATERIALIZED VIEW {db}.mvc TO {db}.tc AS {sel}"), "create_chain_mv")?;
        } else {
            cx.setup(&format!("CREATE MATERIALIZED VIEW {db}.mvc ENGINE = {eng} AS {sel}"), "create_chain_mv")?;
        }
    }

    for (b, ins) in m.inserts.iter().enumerate() {
        if ins.rows.is_empty() && ins.method != 1 {
            continue;
        }
        let mut s: Vec<String> = vec![
            format!("async_insert = {}", (ins.method == 2 || ins.method == 4) as u8),
            "wait_for_async_insert = 1".into(),
            format!("deduplicate_blocks_in_dependent_materialized_views = {}", dedup as u8),
        ];
        if ins.parallel_view { s.push("parallel_view_processing = 1".into()); }
        // bulk inserts: blocks of 100..400 rows instead of 1..4 (a part per block)
        let scale: u32 = if ins.bulk > 0 { 100 } else { 1 };
        if let Some(x) = ins.max_insert_block_size { s.push(format!("max_insert_block_size = {}", x as u32 * scale)); }
        if let Some(x) = ins.min_insert_block_size_rows { s.push(format!("min_insert_block_size_rows = {}, min_insert_block_size_bytes = 0", x as u32 * scale)); }
        if let Some(x) = ins.max_block_size { s.push(format!("max_block_size = {}", x as u32 * scale)); }
        if ins.reuse_token {
            s.push(format!("insert_deduplication_token = 'tok{}'", b - 1));
        } else if ins.token {
            s.push(format!("insert_deduplication_token = 'tok{b}'"));
        }
        if ins.no_dedup {
            s.push(if ins.method == 1 { "deduplicate_insert_select = 'disable'".into() } else { "deduplicate_insert = 'disable'".into() });
        }
        if ins.threads {
            s.push("max_insert_threads = 4, max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1".into());
        }
        let sql = if ins.method == 1 {
            let ord = if ins.threads { String::new() } else if ins.order_all { " ORDER BY ALL".into() } else { " ORDER BY id".into() };
            format!("INSERT INTO {src} ({SRC_NAMES}) SETTINGS {} SELECT {SRC_NAMES} FROM {db}.ref WHERE b = {b}{ord}", s.join(", "))
        } else if ins.method == 3 {
            let rows: Vec<String> = ins.rows.iter().map(row_json).collect();
            format!("INSERT INTO {src} ({SRC_NAMES}) SETTINGS {} FORMAT JSONEachRow\n{}\n", s.join(", "), rows.join("\n"))
        } else if ins.method == 4 {
            let rows: Vec<String> = ins.rows.iter().map(row_tsv).collect();
            format!("INSERT INTO {src} ({SRC_NAMES}) SETTINGS {} FORMAT TSV\n{}\n", s.join(", "), rows.join("\n"))
        } else {
            let rows: Vec<String> = ins.rows.iter().map(row_lit).collect();
            format!("INSERT INTO {src} ({SRC_NAMES}) SETTINGS {} VALUES {}", s.join(", "), rows.join(", "))
        };
        let what = format!("insert_m{}", ins.method);
        cx.must(&sql, &what)?;
        if ins.retry {
            cx.must(&sql, &format!("{what}_retry"))?;
        }
    }
    cx.must("SYSTEM FLUSH ASYNC INSERT QUEUE", "flush_async")?;

    let retried = m.inserts.iter().any(|i| i.retry && !i.no_dedup);
    let sfx = if m.inserts.iter().any(|i| i.reuse_token) {
        "_token_reuse"
    } else if m.inserts.iter().any(|i| i.no_dedup) {
        "_no_dedup"
    } else if retried {
        "_retry"
    } else {
        ""
    };
    if m.src_engine != 2 {
        cx.check(
            &format!("source{sfx}"),
            &format!("SELECT {ALL_NAMES} FROM {db}.ref ORDER BY id"),
            &format!("SELECT {ALL_NAMES} FROM {src} ORDER BY id"),
        )?;
    }
    // the rows behind target i: the source rows that pass the filter of each view writing into it (a row that passes
    // two filters is there twice); all kinds are row-wise before their GROUP BY, so the view's SELECT over these rows
    // with no filter gives the expected contents
    let rows_into = |i: usize| -> String {
        let parts: Vec<String> = m
            .mvs
            .iter()
            .enumerate()
            .filter(|(x, v)| *x == i || v.into == Some(i as u8))
            .map(|(_, v)| format!("SELECT {ALL_NAMES} FROM {db}.ref WHERE {}", FILTERS[v.filter as usize]))
            .collect();
        format!("({})", parts.join(" UNION ALL "))
    };
    let check_all = |cx: &mut Ctx, phase: &str| -> Result<(), Stop> {
        for (i, d) in m.mvs.iter().enumerate() {
            if d.into.is_some() {
                continue;
            }
            let shared = m.mvs.iter().any(|v| v.into == Some(i as u8));
            let (f, rs) = if shared { (0, rows_into(i)) } else { (d.filter, refsrc.clone()) };
            let sh = if shared { "_shared" } else { "" };
            for (name, got, exp) in readbacks(&d.kind, f, &targets[i], &rs) {
                if d.alt_target && name.ends_with("_final") {
                    continue;
                }
                let name = if d.alt_target { format!("{name}_alt") } else { name };
                cx.check(&format!("{name}{sh}{phase}{sfx}"), &exp, &got)?;
            }
        }
        if let Some(c) = &m.chain {
            let p = &m.mvs[c.parent as usize];
            let psrc = format!("({})", select(&p.kind, 0, &rows_into(c.parent as usize), true));
            let t = if c.to_table { format!("{db}.tc") } else { format!("{db}.mvc") };
            let (name, got, exp) = chain_readback(c.kind, &t, &psrc);
            cx.check(&format!("{name}{phase}{sfx}"), &exp, &got)?;
        }
        Ok(())
    };
    check_all(cx, "")?;
    if m.optimize {
        let mut seen = std::collections::BTreeSet::new();
        for (i, t) in targets.iter().enumerate() {
            let owner = m.mvs[i].into.map(|j| j as usize).unwrap_or(i);
            let memory = m.mvs[owner].alt_target && !m.mvs[owner].kind.is_agg();
            if !memory && seen.insert(t.clone()) {
                cx.must(&format!("OPTIMIZE TABLE {t} FINAL"), "optimize")?;
            }
        }
        check_all(cx, "_optimized")?;
    }
    Ok(())
}

// ---------------------------------------------------------------- refreshable views

pub fn rmv_ddl_preview(r: &RmvCase) -> Vec<String> {
    let db = db();
    let mut v = vec![format!(
        "-- mode {} to_table {} empty {} refresh_after {:?} dep {:?}",
        r.mode, r.to_table, r.empty, r.refresh_after, r.dep
    )];
    v.push(select(&r.kind, r.filter, &format!("{db}.src"), true));
    v
}

fn rmv_expected(r: &RmvCase, refreshes: &[usize]) -> String {
    let db = db();
    let q = |cond: String| format!("SELECT * FROM ({})", select(&r.kind, r.filter, &format!("(SELECT {ALL_NAMES} FROM {db}.ref WHERE {cond})"), true));
    let parts: Vec<String> = match r.mode {
        0 => refreshes.last().map(|&j| vec![q(format!("b <= {j}"))]).unwrap_or_default(),
        1 => refreshes.iter().map(|&j| q(format!("b <= {j}"))).collect(),
        _ => {
            let mut prev: i64 = -1;
            refreshes
                .iter()
                .map(|&j| {
                    let s = q(format!("b > {prev} AND b <= {j}"));
                    prev = j as i64;
                    s
                })
                .collect()
        }
    };
    if parts.is_empty() {
        q("0".into())
    } else {
        parts.join(" UNION ALL ")
    }
}

pub fn run_rmv(cx: &mut Ctx, r: &RmvCase) -> Result<(), Stop> {
    let db = db();
    let batches: Vec<(usize, &[Row])> = r.batches.iter().enumerate().map(|(i, b)| (i, b.as_slice())).collect();
    for s in common_setup(&r.dims, &batches) {
        cx.setup(&s, "setup")?;
    }
    let extra = if r.mode == 2 { ", enable_block_number_column = 1, enable_block_offset_column = 1" } else { "" };
    cx.setup(&format!("CREATE TABLE {db}.src ({SRC_COLS}) ENGINE = {}", src_engine(0, false, extra)), "create_src")?;
    let ins = |b: usize| format!("INSERT INTO {db}.src ({SRC_NAMES}) SETTINGS async_insert = 0 SELECT {SRC_NAMES} FROM {db}.ref WHERE b = {b} ORDER BY id");
    cx.must(&ins(0), "insert")?;
    let sel = select(&r.kind, r.filter, &format!("{db}.src"), true);
    let mode = ["", " APPEND", " APPEND INCREMENTAL"][r.mode as usize];
    let empty = if r.empty { " EMPTY" } else { "" };
    let mname = format!("{}{}", ["replace", "append", "incremental"][r.mode as usize], if r.schedule == 2 { "_long_period" } else { "" });
    let sched = ["AFTER 10 YEAR", "EVERY 10 YEAR", "AFTER 100 YEAR"][r.schedule as usize];
    let kname = r.kind.name();
    let target = if r.to_table {
        cx.setup(&format!("CREATE TABLE {db}.rt ENGINE = MergeTree ORDER BY tuple() EMPTY AS {sel}"), "create_rmv_target")?;
        cx.setup(&format!("CREATE MATERIALIZED VIEW {db}.rmv REFRESH {sched}{mode} TO {db}.rt{empty} AS {sel}"), &format!("create_rmv_{mname}"))?;
        format!("{db}.rt")
    } else {
        cx.setup(
            &format!("CREATE MATERIALIZED VIEW {db}.rmv REFRESH {sched}{mode} ENGINE = MergeTree ORDER BY tuple(){empty} AS {sel}"),
            &format!("create_rmv_{mname}"),
        )?;
        format!("{db}.rmv")
    };
    if let Some(dk) = r.dep {
        let s2 = chain_select(dk, &target);
        cx.setup(
            &format!("CREATE MATERIALIZED VIEW {db}.rmv2 REFRESH DEPENDS ON {db}.rmv ENGINE = {} EMPTY AS {s2}", chain_engine(dk, false)),
            "create_rmv_dep",
        )?;
    }
    let mut refreshes: Vec<usize> = Vec::new();
    if !r.empty {
        refreshes.push(0);
    }
    cx.must(&format!("SYSTEM WAIT VIEW {db}.rmv"), "wait_view")?;
    let check = |cx: &mut Ctx, refreshes: &[usize], step: usize| -> Result<(), Stop> {
        let exp = format!("SELECT * FROM ({}) ORDER BY ALL", rmv_expected(r, refreshes));
        cx.check(&format!("{mname}_{kname}"), &exp, &format!("SELECT * FROM {target} ORDER BY ALL"))?;
        if let Some(dk) = r.dep {
            // the dependent view refreshes after the dependency; refresh it explicitly too (replace mode: idempotent)
            cx.must(&format!("SYSTEM REFRESH VIEW {db}.rmv2"), "refresh_dep")?;
            cx.must(&format!("SYSTEM WAIT VIEW {db}.rmv2"), "wait_dep")?;
            let (name, got, exp) = chain_readback(dk, &format!("{db}.rmv2"), &format!("({})", rmv_expected(r, refreshes)));
            cx.check(&format!("depends_on_{name}"), &exp, &got)?;
        }
        let _ = step;
        Ok(())
    };
    check(cx, &refreshes, 0)?;
    for b in 1..r.batches.len() {
        cx.must(&ins(b), "insert")?;
        if r.refresh_after[b] {
            cx.must(&format!("SYSTEM REFRESH VIEW {db}.rmv"), "refresh_view")?;
            cx.must(&format!("SYSTEM WAIT VIEW {db}.rmv"), "wait_view")?;
            refreshes.push(b);
            check(cx, &refreshes, b)?;
        }
    }
    Stats::inc(&mut cx.st.constructs, format!("rmv_refreshes_{}", refreshes.len()));
    Ok(())
}

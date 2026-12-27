//! Running a case against the server: the reference table on the plain local disk and one table per
//! cache disk under test receive the same statements; reads of the cache tables must return what the
//! reference returns, and the cache state is checked against its documented invariants.
use crate::disks::{cache_chain, cache_setting, CACHES, PLAIN};
use crate::gen::*;
use chdriver::{msg_words, Ch, ChErr};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

pub const DB: &str = "p13";
pub const REF: &str = "p13.r";

pub fn tname(ti: usize) -> String {
    format!("p13.t{ti}")
}

#[derive(Default, Serialize, Debug)]
pub struct Stats {
    pub search_cases: u64,
    pub discards: BTreeMap<String, u64>,
    pub masked: BTreeMap<String, u64>,
    pub checks: BTreeMap<String, u64>,
    pub ops: BTreeMap<String, u64>,
    pub failpoints: BTreeMap<String, u64>,
    pub settings: BTreeMap<String, u64>,
    pub fp_errors: BTreeMap<String, u64>,
    pub skipped: BTreeMap<String, u64>,
}

pub fn bump(m: &mut BTreeMap<String, u64>, k: impl Into<String>) {
    *m.entry(k.into()).or_default() += 1;
}

#[derive(Debug, Clone)]
pub struct Fail {
    pub sig: String,
    pub msg: String,
    pub script: String,
}

/// error codes that are an ordinary outcome of a read with small buffers/limits, not a cache bug
const RESOURCE_CODES: &[i32] = &[
    159, /* TIMEOUT_EXCEEDED */
    241, /* MEMORY_LIMIT_EXCEEDED */
    202, /* TOO_MANY_SIMULTANEOUS_QUERIES */
    243, /* NOT_ENOUGH_SPACE: temporary data does not fit into the cache (`temporary_data_in_cache` docs) */
];

pub struct Ex<'a> {
    pub ch: Option<&'a Ch>,
    pub c: &'a Case,
    pub st: &'a mut Stats,
    pub log: Vec<String>,
    /// targets still identical to the reference (a write that failed under a failpoint makes it diverge)
    live: Vec<bool>,
    session: Vec<(&'static str, String)>,
    step: usize,
    err_log_start: u64,
}

impl<'a> Ex<'a> {
    pub fn new(ch: Option<&'a Ch>, c: &'a Case, st: &'a mut Stats) -> Ex<'a> {
        let session = vec![
            ("mutations_sync", "2".to_string()),
            ("lightweight_deletes_sync", "2".to_string()),
            ("alter_sync", "2".to_string()),
            ("enable_filesystem_cache_on_write_operations", if c.schema.cow { "1" } else { "0" }.to_string()),
        ];
        let mut log = vec![format!("CREATE DATABASE IF NOT EXISTS {DB}")];
        for (k, v) in &session {
            log.push(format!("SET {k} = {v}"));
        }
        Ex { ch, c, st, log, live: vec![true; c.targets.len()], session, step: 0, err_log_start: 0 }
    }

    pub fn script(&self) -> String {
        self.log.iter().map(|s| if s.starts_with("--") { format!("{s}\n") } else { format!("{s};\n") }).collect()
    }

    fn fail(&self, sig: impl Into<String>, msg: impl Into<String>) -> Fail {
        let msg: String = msg.into();
        Fail { sig: sig.into(), msg: format!("step {} ({}): {}", self.step, self.cur_op(), msg.chars().take(3000).collect::<String>()), script: self.script() }
    }

    fn cur_op(&self) -> &'static str {
        if self.step == 0 {
            "setup"
        } else if self.step <= self.c.ops.len() {
            self.c.ops[self.step - 1].kind()
        } else {
            "final"
        }
    }

    /// run and log one statement; a bug-signature error is a failure, other errors are returned
    fn q(&mut self, sql: &str) -> Result<Result<String, ChErr>, Fail> {
        self.log.push(sql.to_string());
        self.q_nolog(sql)
    }

    fn q_nolog(&mut self, sql: &str) -> Result<Result<String, ChErr>, Fail> {
        let Some(ch) = self.ch else { return Ok(Ok(String::new())) };
        let sv: Vec<(&str, &str)> = self.session.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let r = ch.q_with(sql, &sv);
        if let Err(e) = &r {
            self.classify(e)?;
        }
        Ok(r)
    }

    fn classify(&self, e: &ChErr) -> Result<(), Fail> {
        let Some(ch) = self.ch else { return Ok(()) };
        if let Some(sig) = ch.bug_signature(e) {
            let mut msg = e.msg().to_string();
            if sig == "crash" {
                msg.push_str("\n--- server log ---\n");
                msg.push_str(&ch.server_log_tail(30));
                ch.ensure_up();
            }
            return Err(self.fail(sig, msg));
        }
        Ok(())
    }

    /// a statement that must succeed (setup, cleanup, introspection)
    fn must(&mut self, sql: &str) -> Result<String, Fail> {
        match self.q(sql)? {
            Ok(s) => Ok(s),
            Err(e) => Err(self.fail("harness_error", format!("{sql}: {}", e.msg()))),
        }
    }

    fn intro(&mut self, sql: &str) -> Result<String, Fail> {
        match self.q_nolog(sql)? {
            Ok(s) => Ok(s),
            Err(e) => Err(self.fail("harness_error", format!("{sql}: {}", e.msg()))),
        }
    }

    fn set_fps(&mut self, fps: &[String], on: bool) -> Result<(), Fail> {
        for f in fps {
            if on {
                bump(&mut self.st.failpoints, f.clone());
            }
            self.must(&format!("SYSTEM {} FAILPOINT {f}", if on { "ENABLE" } else { "DISABLE" }))?;
        }
        Ok(())
    }

    fn fin(&self) -> bool {
        self.c.schema.engine == Engine::Replacing
    }

    fn ti(&self, t: u8) -> usize {
        t as usize % self.c.targets.len()
    }

    fn disk(&self, ti: usize) -> &'static str {
        CACHES[self.c.targets[ti] as usize].name
    }

    /// all caches the case reads through (the targets and the caches below them)
    fn caches(&self) -> Vec<&'static str> {
        // the temporary data cache takes the spills of the reads with external sort/aggregation
        let mut v = vec![crate::disks::TMP_CACHE];
        for t in &self.c.targets {
            for c in cache_chain(*t as usize) {
                if !v.contains(&c) {
                    v.push(c);
                }
            }
        }
        v
    }

    fn ddl(&self, table: &str, disk: &str) -> String {
        let s = &self.c.schema;
        let mut idx = String::new();
        if s.idx & 1 != 0 {
            idx.push_str(", INDEX iv v TYPE minmax GRANULARITY 1");
        }
        if s.idx & 2 != 0 {
            idx.push_str(", INDEX is s TYPE bloom_filter GRANULARITY 2");
        }
        if s.idx & 4 != 0 {
            idx.push_str(", INDEX inn n TYPE set(16) GRANULARITY 1");
        }
        format!(
            "CREATE TABLE {table} (k UInt32, p UInt8, v Int64, s String{}, n Nullable(Int32), arr Array(UInt16), ver UInt64{idx}) \
             ENGINE = {}{} ORDER BY k SETTINGS disk = '{disk}', index_granularity = {}, min_bytes_for_wide_part = {}, old_parts_lifetime = 1",
            if s.s_codec_none { " CODEC(NONE)" } else { "" },
            if s.engine == Engine::Replacing { "ReplacingMergeTree(ver)" } else { "MergeTree" },
            if s.part_by { " PARTITION BY p" } else { "" },
            s.granularity,
            if s.wide { 0 } else { 1_000_000_000 }
        )
    }

    fn all_tables(&self) -> Vec<String> {
        let mut v = vec![REF.to_string()];
        v.extend((0..self.c.targets.len()).map(tname));
        v
    }

    pub fn run(&mut self) -> Result<(), Fail> {
        self.err_log_start = self.err_log_len();
        let r = self.run_inner();
        // always leave the server clean: failpoints off, tables dropped
        if self.ch.is_some() {
            if let Some(ch) = self.ch {
                ch.ensure_up();
            }
            for (f, _) in crate::disks::FAILPOINTS {
                let _ = self.q_nolog(&format!("SYSTEM DISABLE FAILPOINT {f}"));
            }
            for t in self.all_tables() {
                let _ = self.q_nolog(&format!("DROP TABLE IF EXISTS {t} SYNC"));
            }
        }
        r?;
        self.scan_err_log()
    }

    fn run_inner(&mut self) -> Result<(), Fail> {
        for t in self.all_tables() {
            self.must(&format!("DROP TABLE IF EXISTS {t} SYNC"))?;
        }
        let ddl = self.ddl(REF, PLAIN);
        self.must(&ddl)?;
        for ti in 0..self.c.targets.len() {
            let ddl = self.ddl(&tname(ti), self.disk(ti));
            self.must(&ddl)?;
        }
        let ops = self.c.ops.clone();
        for (i, op) in ops.iter().enumerate() {
            self.step = i + 1;
            bump(&mut self.st.ops, op.kind());
            self.log.push(format!("-- step {}: {}", i + 1, op.kind()));
            let quiesce = self.apply(op, i)?;
            self.segment_checks()?;
            if quiesce {
                self.quiescent_checks(false)?;
            }
        }
        self.step = ops.len() + 1;
        self.log.push("-- final checks".into());
        self.final_checks()
    }

    // ------------------------------------------------------------ operations

    /// returns whether the cache should be checked at a quiescent point afterwards
    fn apply(&mut self, op: &Op, i: usize) -> Result<bool, Fail> {
        let fin = self.fin();
        match op {
            Op::Insert(ins, fps) => {
                let ver = (i as u64 + 1) * 1_000_000;
                if let Err(e) = self.q(&render_insert(ins, REF, ver))? {
                    bump(&mut self.st.discards, format!("ref_insert__{}", msg_words(e.msg())));
                    return Ok(false);
                }
                for ti in 0..self.c.targets.len() {
                    if !self.live[ti] {
                        continue;
                    }
                    self.set_fps(fps, true)?;
                    let r = self.q(&render_insert(ins, &tname(ti), ver));
                    self.set_fps(fps, false)?;
                    if let Err(e) = r? {
                        self.write_failed(ti, "insert", &e, !fps.is_empty())?;
                    }
                }
                Ok(!fps.is_empty())
            }
            Op::Query(t, q, s, fps) => {
                let ti = self.ti(*t);
                if !self.live[ti] {
                    bump(&mut self.st.skipped, "query_on_diverged_target");
                    return Ok(false);
                }
                let Some(expected) = self.ref_result(q)? else { return Ok(false) };
                for (k, _) in s {
                    bump(&mut self.st.settings, k.clone());
                }
                self.set_fps(fps, true)?;
                let sql = format!("{}{}", render_query(q, &tname(ti), fin), render_settings(s));
                let r = self.q(&sql);
                self.set_fps(fps, false)?;
                let r = r?;
                if fps.is_empty() {
                    self.compare(&expected, r, &format!("transparency__{}", q.kind.tag()), s)?;
                    return Ok(false);
                }
                match r {
                    Ok(got) => {
                        bump(&mut self.st.checks, "failpoint_result");
                        if got != expected && self.ch.is_some() {
                            return Err(self.fail(format!("failpoint_result__{}", fps[0]), diff_msg(&expected, &got)));
                        }
                    }
                    Err(e) => bump(&mut self.st.fp_errors, format!("{}__{}", fps[0], e.code().unwrap_or(-1))),
                }
                // with the failpoints off again, the cache serves correct data
                let sql = render_query(q, &tname(ti), fin);
                let r = self.q(&sql)?;
                self.compare(&expected, r, &format!("after_failpoint__{}", fps[0]), &vec![])?;
                Ok(true)
            }
            Op::Concurrent(qs, drop) => {
                // races with a concurrent drop are rare: two rounds, the second one on a warm cache
                let r = self.concurrent(qs, *drop)?;
                if *drop {
                    self.concurrent(qs, *drop)?;
                }
                Ok(r)
            }
            Op::DropCache(t) => {
                match t {
                    None => self.must("SYSTEM DROP FILESYSTEM CACHE")?,
                    Some(t) => {
                        let ti = self.ti(*t);
                        let d = self.disk(ti);
                        self.must(&format!("SYSTEM DROP FILESYSTEM CACHE '{d}'"))?
                    }
                };
                Ok(true)
            }
            Op::DropOtherCaches => {
                for q in ["SYSTEM DROP MARK CACHE", "SYSTEM DROP UNCOMPRESSED CACHE", "SYSTEM DROP QUERY CONDITION CACHE", "SYSTEM DROP PAGE CACHE"] {
                    if let Err(e) = self.q(q)? {
                        bump(&mut self.st.skipped, format!("drop_other_cache__{}", msg_words(e.msg())));
                    }
                }
                Ok(false)
            }
            Op::SyncCache(t) => {
                let d = self.disk(self.ti(*t));
                self.must(&format!("SYSTEM SYNC FILESYSTEM CACHE '{d}'"))?;
                Ok(true)
            }
            Op::Optimize(f, fps) => {
                let sql = |t: &str| format!("OPTIMIZE TABLE {t}{}", if *f { " FINAL" } else { "" });
                if let Err(e) = self.q(&sql(REF))? {
                    bump(&mut self.st.discards, format!("ref_optimize__{}", msg_words(e.msg())));
                }
                for ti in 0..self.c.targets.len() {
                    self.set_fps(fps, true)?;
                    let r = self.q(&sql(&tname(ti)));
                    self.set_fps(fps, false)?;
                    if let Err(e) = r? {
                        // a failed merge leaves the data as it was: the target stays comparable
                        if fps.is_empty() {
                            bump(&mut self.st.masked, format!("optimize_error__{}", msg_words(e.msg())));
                        } else {
                            bump(&mut self.st.fp_errors, format!("optimize__{}", e.code().unwrap_or(-1)));
                        }
                    }
                }
                Ok(!fps.is_empty())
            }
            Op::Update(p) => self.mutation("update", &|t| format!("ALTER TABLE {t} UPDATE v = v + 1, s = concat(s, 'u') WHERE {}", render_pred(p))),
            Op::Delete(p) => self.mutation("delete", &|t| format!("ALTER TABLE {t} DELETE WHERE {}", render_pred(p))),
            Op::LwDelete(p) => self.mutation("lw_delete", &|t| format!("DELETE FROM {t} WHERE {}", render_pred(p))),
            Op::DropPartition(p) => {
                let part_by = self.c.schema.part_by;
                self.mutation("drop_partition", &|t| if part_by { format!("ALTER TABLE {t} DROP PARTITION {p}") } else { format!("TRUNCATE TABLE {t}") })
            }
            Op::DetachAttach => {
                for t in self.all_tables() {
                    self.must(&format!("DETACH TABLE {t}"))?;
                    self.must(&format!("ATTACH TABLE {t}"))?;
                }
                Ok(false)
            }
            Op::Restart => {
                self.log.push("-- RESTART THE SERVER here (srv.sh restart N)".into());
                if let Some(ch) = self.ch {
                    let st = std::process::Command::new(chdriver::srv_sh()).args(["restart", &ch.n.to_string()]).output();
                    if !matches!(&st, Ok(o) if o.status.success()) {
                        return Err(self.fail("restart_failed", format!("{:?}\n{}", st.map(|o| String::from_utf8_lossy(&o.stdout).to_string()), ch.server_log_tail(30))));
                    }
                    ch.ensure_up();
                }
                Ok(true)
            }
        }
    }

    fn write_failed(&mut self, ti: usize, what: &str, e: &ChErr, under_fp: bool) -> Result<(), Fail> {
        if under_fp {
            bump(&mut self.st.fp_errors, format!("{what}__{}", e.code().unwrap_or(-1)));
            self.live[ti] = false;
            bump(&mut self.st.skipped, "target_diverged_after_failed_write");
            return Ok(());
        }
        if e.code().map(|c| RESOURCE_CODES.contains(&c)).unwrap_or(false) {
            bump(&mut self.st.masked, format!("resource_{what}__{}", e.code().unwrap_or(-1)));
            self.live[ti] = false;
            return Ok(());
        }
        Err(self.fail(format!("target_write_error__{what}"), e.msg().to_string()))
    }

    fn mutation(&mut self, what: &str, sql: &dyn Fn(&str) -> String) -> Result<bool, Fail> {
        if let Err(e) = self.q(&sql(REF))? {
            bump(&mut self.st.discards, format!("ref_{what}__{}", msg_words(e.msg())));
            return Ok(false);
        }
        for ti in 0..self.c.targets.len() {
            if !self.live[ti] {
                continue;
            }
            if let Err(e) = self.q(&sql(&tname(ti)))? {
                self.write_failed(ti, what, &e, false)?;
            }
        }
        Ok(false)
    }

    fn ref_result(&mut self, q: &Query) -> Result<Option<String>, Fail> {
        let sql = render_query(q, REF, self.fin());
        match self.q(&sql)? {
            Ok(s) => Ok(Some(s)),
            Err(e) => {
                bump(&mut self.st.discards, format!("ref_query__{}", msg_words(e.msg())));
                Ok(None)
            }
        }
    }

    /// a read of a cache table without failpoints: the same result as the reference, or an error that
    /// a resource limit or a rejected setting value explains
    fn compare(&mut self, expected: &str, r: Result<String, ChErr>, sig: &str, s: &QSet) -> Result<(), Fail> {
        bump(&mut self.st.checks, sig.split("__").next().unwrap().to_string());
        match r {
            Ok(got) => {
                if got != expected && self.ch.is_some() {
                    return Err(self.fail(sig, diff_msg(expected, &got)));
                }
                Ok(())
            }
            Err(e) => {
                let code = e.code().unwrap_or(-1);
                if RESOURCE_CODES.contains(&code) {
                    bump(&mut self.st.masked, format!("resource__{code}"));
                    return Ok(());
                }
                if s.iter().any(|(k, _)| e.msg().contains(k.as_str())) && [36, 69, 115, 1001].contains(&code) {
                    bump(&mut self.st.masked, format!("setting_rejected__{}", msg_words(e.msg())));
                    return Ok(());
                }
                Err(self.fail(format!("target_read_error__{}", msg_words(e.msg())), e.msg().to_string()))
            }
        }
    }

    fn concurrent(&mut self, qs: &[(u8, Query, QSet)], drop: bool) -> Result<bool, Fail> {
        let fin = self.fin();
        let mut jobs: Vec<(String, String, QSet, &'static str)> = Vec::new(); // (expected, sql, settings, kind)
        for (t, q, s) in qs {
            let ti = self.ti(*t);
            if !self.live[ti] {
                continue;
            }
            let Some(exp) = self.ref_result(q)? else { continue };
            jobs.push((exp, format!("{}{}", render_query(q, &tname(ti), fin), render_settings(s)), s.clone(), q.kind.tag()));
        }
        let caches = self.caches();
        self.log.push("-- the following statements run concurrently".into());
        for (_, sql, _, _) in &jobs {
            self.log.push(sql.clone());
        }
        if drop {
            for c in &caches {
                self.log.push(format!("SYSTEM DROP FILESYSTEM CACHE '{c}'"));
            }
        }
        self.log.push("-- end of concurrent statements".into());
        let Some(ch) = self.ch else { return Ok(drop) };
        let session: Vec<(&str, String)> = self.session.iter().map(|(k, v)| (*k, v.clone())).collect();
        let n = ch.n;
        let seg_sql = self.segment_sql();
        let done = std::sync::atomic::AtomicUsize::new(0);
        let (results, drops, violation, snapshots) = std::thread::scope(|sc| {
            let hs: Vec<_> = jobs
                .iter()
                .map(|(_, sql, _, _)| {
                    let sess = session.clone();
                    let done = &done;
                    sc.spawn(move || {
                        let c = Ch::new(n);
                        let sv: Vec<(&str, &str)> = sess.iter().map(|(k, v)| (*k, v.as_str())).collect();
                        let r = c.q_with(sql, &sv);
                        done.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        r
                    })
                })
                .collect();
            let dh = drop.then(|| {
                let cs = caches.clone();
                sc.spawn(move || {
                    let c = Ch::new(n);
                    let mut out = Vec::new();
                    for _ in 0..3 {
                        for name in &cs {
                            out.push(c.q(&format!("SYSTEM DROP FILESYSTEM CACHE '{name}'")));
                        }
                    }
                    out
                })
            });
            // the per-segment invariants hold at every moment, also while the cache is busy
            let total = jobs.len();
            let done = &done;
            let seg_sql = &seg_sql;
            let mh = sc.spawn(move || {
                let c = Ch::new(n);
                let mut snapshots = 0u64;
                while done.load(std::sync::atomic::Ordering::SeqCst) < total {
                    if let Ok(out) = c.q(seg_sql) {
                        snapshots += 1;
                        if let Some((sig, msg)) = check_segments(&out) {
                            return (Some((sig, msg)), snapshots);
                        }
                    }
                }
                (None, snapshots)
            });
            let rs: Vec<Result<String, ChErr>> = hs.into_iter().map(|h| h.join().unwrap()).collect();
            let ds: Vec<Result<String, ChErr>> = dh.map(|h| h.join().unwrap()).unwrap_or_default();
            let (v, snaps) = mh.join().unwrap();
            (rs, ds, v, snaps)
        });
        for r in results.iter().chain(drops.iter()) {
            if let Err(e) = r {
                self.classify(e)?;
            }
        }
        *self.st.checks.entry("segments_concurrent".into()).or_default() += snapshots;
        if let Some((sig, msg)) = violation {
            return Err(self.fail(sig, format!("while the concurrent queries ran: {msg}")));
        }
        for (i, (exp, _, s, tag)) in jobs.iter().enumerate() {
            self.compare(exp, results[i].clone(), &format!("concurrent__{tag}"), s)?;
        }
        for r in &drops {
            if let Err(e) = r {
                return Err(self.fail(format!("drop_cache_error__{}", msg_words(e.msg())), e.msg().to_string()));
            }
        }
        Ok(drop)
    }

    // ------------------------------------------------------------ cache invariants

    fn cache_list(&self) -> String {
        self.caches().iter().map(|c| format!("'{c}'")).collect::<Vec<_>>().join(", ")
    }

    /// invariants of every file segment that hold at any moment (one snapshot of `system.filesystem_cache`)
    fn segment_sql(&self) -> String {
        format!(
            "SELECT cache_name, key, file_segment_range_begin, file_segment_range_end, size, downloaded_size, state, kind \
             FROM system.filesystem_cache WHERE cache_name IN ({}) ORDER BY cache_name, key, file_segment_range_begin FORMAT TSV",
            self.cache_list()
        )
    }

    fn segment_checks(&mut self) -> Result<(), Fail> {
        if self.ch.is_none() {
            return Ok(());
        }
        let out = self.intro(&self.segment_sql())?;
        bump(&mut self.st.checks, "segments");
        if let Some((sig, msg)) = check_segments(&out) {
            return Err(self.fail(sig, msg));
        }
        Ok(())
    }

    /// wait until no file segment is in use or downloading (background downloads, merges, async loading)
    fn wait_quiescent(&mut self, timeout: Duration) -> Result<bool, Fail> {
        let t0 = Instant::now();
        let sql = format!(
            "SELECT (SELECT count() FROM system.filesystem_cache WHERE cache_name IN ({l}) AND (references > 1 OR state = 'DOWNLOADING')) \
             + (SELECT count() FROM system.filesystem_cache_settings WHERE cache_name IN ({l}) AND NOT is_initialized) \
             + (SELECT count() FROM system.merges WHERE database = '{DB}') FORMAT TSV",
            l = self.cache_list()
        );
        let mut calm = 0;
        while t0.elapsed() < timeout {
            let busy = num(self.intro(&sql)?.trim());
            if busy == 0 {
                calm += 1;
                if calm >= 3 {
                    return Ok(true);
                }
            } else {
                calm = 0;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(false)
    }

    /// invariants of the whole cache that hold when nothing uses it, plus the content of cached segments
    fn quiescent_checks(&mut self, after_drop: bool) -> Result<(), Fail> {
        if self.ch.is_none() {
            return Ok(());
        }
        if !self.wait_quiescent(Duration::from_secs(5))? {
            bump(&mut self.st.skipped, "not_quiescent");
            return Ok(());
        }
        bump(&mut self.st.checks, if after_drop { "accounting_after_drop" } else { "accounting" });
        for c in self.caches() {
            let s = self.intro(&format!(
                "SELECT max_size, max_elements, current_size, current_elements_num, \
                 (SELECT count() FROM system.filesystem_cache WHERE cache_name = '{c}'), \
                 (SELECT sum(downloaded_size) FROM system.filesystem_cache WHERE cache_name = '{c}') \
                 FROM system.filesystem_cache_settings WHERE cache_name = '{c}' FORMAT TSV"
            ))?;
            let f: Vec<u64> = s.trim().split('\t').map(num).collect();
            if f.len() < 6 {
                return Err(self.fail("harness_error", format!("cache {c} not found: {s}")));
            }
            let (max_size, max_el, cur, cur_el, cnt, dl) = (f[0], f[1], f[2], f[3], f[4], f[5]);
            let what = format!("cache {c}: max_size {max_size} max_elements {max_el} current_size {cur} current_elements_num {cur_el} segments {cnt} downloaded {dl}");
            if cur > max_size {
                return Err(self.fail("accounting__current_size_gt_max_size", what));
            }
            if dl > max_size {
                return Err(self.fail("accounting__downloaded_gt_max_size", what));
            }
            if cur_el > max_el || cnt > max_el {
                return Err(self.fail("accounting__elements_gt_max_elements", what));
            }
            if let Some((sig, msg)) = self.queue_limits(c, max_size, max_el)? {
                return Err(self.fail(sig, format!("{what}\n{msg}")));
            }
            if after_drop && (cnt != 0 || cur != 0 || cur_el != 0) {
                let segs = self.intro(&format!("SELECT key, file_segment_range_begin, size, downloaded_size, state, references, kind FROM system.filesystem_cache WHERE cache_name = '{c}' LIMIT 10 FORMAT TSV"))?;
                return Err(self.fail("accounting__not_empty_after_drop", format!("{what}\n{segs}")));
            }
        }
        self.content_check()
    }

    /// The queues of SLRU and of the split cache have their own limits: the protected SLRU queue
    /// `max_size * slru_size_ratio`, the probationary `max_size * (1 - slru_size_ratio)` (storing-data.mdx,
    /// `max_file_segment_size`: "the size of each SLRU queue, max_size * min(slru_size_ratio, 1 -
    /// slru_size_ratio)"); with `use_split_cache` the system segments `split_cache_ratio` of the cache ("Ratio
    /// of system segment to total size of cache") and the data segments the rest. The same for elements.
    fn queue_limits(&mut self, c: &str, max_size: u64, max_el: u64) -> Result<Option<(&'static str, String)>, Fail> {
        let Some(cd) = CACHES.iter().find(|x| x.name == c) else { return Ok(None) };
        let slru = cache_setting(cd, "cache_policy").map(|p| p.eq_ignore_ascii_case("SLRU")).unwrap_or(true);
        let split = cache_setting(cd, "use_split_cache") == Some("1");
        let out = self.intro(&format!(
            "SELECT queue_entry_type, segment_type, count(), sum(downloaded_size) FROM system.filesystem_cache WHERE cache_name = '{c}' GROUP BY ALL FORMAT TSV"
        ))?;
        let rows: Vec<(String, String, u64, u64)> = out
            .lines()
            .filter_map(|l| {
                let f: Vec<&str> = l.split('\t').collect();
                (f.len() >= 4).then(|| (f[0].to_string(), f[1].to_string(), num(f[2]), num(f[3])))
            })
            .collect();
        let frac = |x: u64, r: f64| (x as f64 * r).ceil() as u64 + 1;
        let sum = |pred: &dyn Fn(&(String, String, u64, u64)) -> bool| -> (u64, u64) {
            rows.iter().filter(|r| pred(r)).fold((0, 0), |a, r| (a.0 + r.2, a.1 + r.3))
        };
        // with a split cache each part is SLRU or LRU itself: check the parts, then SLRU queues within the whole
        let parts: Vec<(&str, f64, Box<dyn Fn(&(String, String, u64, u64)) -> bool>)> = if split {
            let r: f64 = cache_setting(cd, "split_cache_ratio").unwrap_or("0.1").parse().unwrap();
            vec![
                ("system", r, Box::new(|x: &(String, String, u64, u64)| x.1 == "System")),
                ("data", 1.0 - r, Box::new(|x: &(String, String, u64, u64)| x.1 != "System")),
            ]
        } else {
            vec![]
        };
        for (name, r, pred) in &parts {
            let (el, bytes) = sum(pred.as_ref());
            if bytes > frac(max_size, *r) || el > frac(max_el, *r) {
                return Ok(Some(("accounting__split_part_over_limit", format!("{name} part: {el} segments, {bytes} bytes; ratio {r}\n{out}"))));
            }
        }
        if slru && !split {
            let r: f64 = cache_setting(cd, "slru_size_ratio").unwrap_or("0.6").parse().unwrap();
            for (q, rq) in [("SLRU_Protected", r), ("SLRU_Probationary", 1.0 - r)] {
                let (el, bytes) = sum(&|x| x.0 == q);
                if bytes > frac(max_size, rq) || el > frac(max_el, rq) {
                    return Ok(Some(("accounting__slru_queue_over_limit", format!("{q}: {el} segments, {bytes} bytes; ratio {rq}\n{out}"))));
                }
            }
        }
        Ok(None)
    }

    /// every DOWNLOADED, unused file segment holds exactly the bytes of the object at its range
    fn content_check(&mut self) -> Result<(), Fail> {
        // `cache_paths` of a disk are the paths in its own cache: ask every cache of the chain
        let map_out = self.intro(&format!(
            "SELECT DISTINCT remote_path, arrayJoin(cache_paths) FROM system.remote_data_paths WHERE disk_name IN ({}) FORMAT TSV",
            self.cache_list()
        ))?;
        let mut dir2obj: HashMap<String, String> = HashMap::new();
        for line in map_out.lines() {
            if let Some((obj, cp)) = line.split_once('\t') {
                if let Some(dir) = std::path::Path::new(cp).parent() {
                    dir2obj.insert(dir.display().to_string(), obj.to_string());
                }
            }
        }
        let segs = self.intro(&format!(
            "SELECT cache_path, file_segment_range_begin, downloaded_size FROM system.filesystem_cache \
             WHERE cache_name IN ({}) AND state = 'DOWNLOADED' AND references = 1 LIMIT 200 FORMAT TSV",
            self.cache_list()
        ))?;
        for line in segs.lines() {
            let f: Vec<&str> = line.split('\t').collect();
            if f.len() < 3 {
                continue;
            }
            let (cp, b, dl) = (f[0], num(f[1]), num(f[2]) as usize);
            let Some(dir) = std::path::Path::new(cp).parent() else { continue };
            let Some(obj) = dir2obj.get(&dir.display().to_string()).cloned() else {
                bump(&mut self.st.skipped, "content_unmapped");
                continue;
            };
            match compare_bytes(cp, &obj, b, dl) {
                CmpRes::Same => bump(&mut self.st.checks, "content"),
                CmpRes::Vanished => bump(&mut self.st.skipped, "content_vanished"),
                bad => {
                    // re-check: still the same unused DOWNLOADED segment, and the bytes still differ
                    std::thread::sleep(Duration::from_millis(200));
                    let again = self.intro(&format!(
                        "SELECT count() FROM system.filesystem_cache WHERE cache_path = '{cp}' AND state = 'DOWNLOADED' AND references = 1 AND downloaded_size = {dl} FORMAT TSV"
                    ))?;
                    if num(again.trim()) == 1 && compare_bytes(cp, &obj, b, dl) == bad {
                        let sig = if bad == CmpRes::Size { "cache_content__file_size" } else { "cache_content__mismatch" };
                        return Err(self.fail(sig, format!("segment {cp} (offset {b}, downloaded_size {dl}) of object {obj}: {bad:?}")));
                    }
                    bump(&mut self.st.skipped, "content_changed_during_check");
                }
            }
        }
        Ok(())
    }

    fn final_checks(&mut self) -> Result<(), Fail> {
        let fin = self.fin();
        let hq = Query { kind: QKind::Hash, prewhere: Pred::True, where_: Pred::True };
        let Some(expected) = self.ref_result(&hq)? else { return Ok(()) };
        let live: Vec<usize> = (0..self.c.targets.len()).filter(|t| self.live[*t]).collect();
        for &ti in &live {
            let r = self.q(&render_query(&hq, &tname(ti), fin))?;
            self.compare(&expected, r, "final_read__hash", &vec![])?;
        }
        if self.ch.is_none() {
            return Ok(());
        }
        // with merges stopped and the cache idle, `SYSTEM DROP FILESYSTEM CACHE` leaves it empty
        for ti in 0..self.c.targets.len() {
            self.must(&format!("SYSTEM STOP MERGES {}", tname(ti)))?;
        }
        if self.wait_quiescent(Duration::from_secs(8))? {
            for c in self.caches() {
                self.must(&format!("SYSTEM DROP FILESYSTEM CACHE '{c}'"))?;
            }
            self.quiescent_checks(true)?;
        } else {
            bump(&mut self.st.skipped, "final_not_quiescent");
        }
        // cold read through the emptied cache, then the content of what it cached
        for &ti in &live {
            let r = self.q(&render_query(&hq, &tname(ti), fin))?;
            self.compare(&expected, r, "cold_read__hash", &vec![])?;
            let q2 = Query { kind: QKind::Rows(50), prewhere: Pred::True, where_: Pred::KMod(3, 1) };
            if let Some(e2) = self.ref_result(&q2)? {
                let r = self.q(&render_query(&q2, &tname(ti), fin))?;
                self.compare(&e2, r, "cold_read__rows", &vec![])?;
            }
        }
        self.quiescent_checks(false)
    }

    // ------------------------------------------------------------ server log

    fn err_log_path(&self) -> Option<std::path::PathBuf> {
        self.ch.map(|ch| ch.server_dir().join("server.err.log"))
    }

    fn err_log_len(&self) -> u64 {
        self.err_log_path().and_then(|p| std::fs::metadata(p).ok()).map(|m| m.len()).unwrap_or(0)
    }

    /// a LOGICAL_ERROR in a background thread (download, merge, cleanup) does not reach a query
    fn scan_err_log(&mut self) -> Result<(), Fail> {
        let Some(p) = self.err_log_path() else { return Ok(()) };
        let Ok(bytes) = std::fs::read(&p) else { return Ok(()) };
        let start = (self.err_log_start as usize).min(bytes.len());
        let text = String::from_utf8_lossy(&bytes[start..]);
        for line in text.lines() {
            if line.contains("(LOGICAL_ERROR)") || line.contains("Logical error") {
                return Err(self.fail(format!("bg_logical_error__{}", msg_words(line)), line.to_string()));
            }
        }
        Ok(())
    }
}

fn num(s: &str) -> u64 {
    s.trim().parse().unwrap_or(0)
}

fn diff_msg(expected: &str, got: &str) -> String {
    let cut = |s: &str| s.chars().take(1200).collect::<String>();
    let el: Vec<&str> = expected.lines().collect();
    let gl: Vec<&str> = got.lines().collect();
    let first = (0..el.len().max(gl.len())).find(|&i| el.get(i) != gl.get(i)).unwrap_or(0);
    format!(
        "result differs from the reference (lines {} vs {}, first difference at line {}):\n--- reference\n{}\n--- cache table\n{}",
        el.len(),
        gl.len(),
        first + 1,
        cut(&el[first.min(el.len())..].join("\n")),
        cut(&gl[first.min(gl.len())..].join("\n"))
    )
}

#[derive(Debug, PartialEq, Clone, Copy)]
enum CmpRes {
    Same,
    Vanished,
    Size,
    Bytes,
}

fn compare_bytes(cache_file: &str, obj: &str, begin: u64, dl: usize) -> CmpRes {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(cached) = std::fs::read(cache_file) else { return CmpRes::Vanished };
    if cached.len() != dl {
        return CmpRes::Size;
    }
    let Ok(mut f) = std::fs::File::open(obj) else { return CmpRes::Vanished };
    if f.seek(SeekFrom::Start(begin)).is_err() {
        return CmpRes::Vanished;
    }
    let mut buf = vec![0u8; dl];
    if f.read_exact(&mut buf).is_err() {
        return CmpRes::Vanished;
    }
    if buf == cached {
        CmpRes::Same
    } else {
        CmpRes::Bytes
    }
}

/// invariants of file segments in one snapshot of `system.filesystem_cache` (ordered by cache, key, offset)
pub fn check_segments(out: &str) -> Option<(&'static str, String)> {
    let mut prev: Option<(String, String, u64)> = None;
    for line in out.lines() {
        let f: Vec<&str> = line.split('\t').collect();
        if f.len() < 8 {
            continue;
        }
        let (cache, key) = (f[0], f[1]);
        let (b, e, size, dl): (u64, u64, u64, u64) = (num(f[2]), num(f[3]), num(f[4]), num(f[5]));
        let state = f[6];
        let cd = CACHES.iter().find(|c| c.name == cache);
        // `file_segment_range_end` is the inclusive end of the range, `size` its logical size
        if e + 1 != b + size {
            return Some(("accounting__range_size", line.to_string()));
        }
        if dl > size {
            return Some(("accounting__downloaded_gt_size", line.to_string()));
        }
        if state == "DOWNLOADED" && dl != size {
            return Some(("accounting__downloaded_state_size", line.to_string()));
        }
        // `max_file_segment_size`: "Maximum size of a single file segment"
        if let Some(m) = cd.and_then(|c| cache_setting(c, "max_file_segment_size")) {
            if size > num(m) {
                return Some(("accounting__segment_gt_max_file_segment_size", format!("max_file_segment_size {m}: {line}")));
            }
        }
        // segments of one key do not overlap
        if let Some((pc, pk, pe)) = &prev {
            if pc == cache && pk == key && *pe >= b {
                return Some(("accounting__overlapping_segments", format!("previous end {pe}: {line}")));
            }
        }
        prev = Some((cache.to_string(), key.to_string(), e));
    }
    None
}

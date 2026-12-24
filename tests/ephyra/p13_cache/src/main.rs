//! p13_cache: property-based tests of the ClickHouse filesystem cache over object storage.
//!
//!   p13_cache search <seed> <secs> <out>   search; findings in <out>/findings/<sig>/<k>/, stats in <out>/stats.json
//!   p13_cache repro <case.sql>             replay a saved case (exit 1 = the same signature reproduces, 0 = not)
//!   p13_cache sample <seed> <n>            print generated cases (dry run, no server)
//!
//! Server number 13 (`CH_SERVER` overrides): HTTP 18113, TCP 19113. The disks are installed with
//! `install_config("p13_disks", ...)` from `disks.rs`: a plain local disk (the reference), a
//! `local_blob_storage` object storage under the server directory, and several `cache` disks over it with
//! different settings (small `max_size`, small `max_file_segment_size`, `boundary_alignment`,
//! `cache_on_write_operations`, `background_download_threads`, `enable_bypass_cache_with_threshold`, LRU and
//! SLRU, `load_metadata_asynchronously`, `use_split_cache`, `keep_free_space_*_ratio`, a cache over a cache).
//! No external service is needed.
//!
//! A case is a table schema, one or two cache disks under test and a sequence of operations (INSERT, reads
//! with random cache/read settings, concurrent reads with `SYSTEM DROP FILESYSTEM CACHE`, `SYSTEM DROP|SYNC
//! FILESYSTEM CACHE`, OPTIMIZE, ALTER UPDATE/DELETE, lightweight DELETE, DROP PARTITION/TRUNCATE,
//! DETACH/ATTACH, server restart), some of them with failpoints enabled (`SYSTEM ENABLE FAILPOINT`).
//! The same statements go to a reference table on the plain local disk.
//!
//! Properties and their sources:
//! 1. Transparency (`transparency__*`, `concurrent__*`, `final_read__*`, `cold_read__*`,
//!    `target_read_error__*`, `target_write_error__*`): a `cache` disk "wraps an object-storage disk and stores
//!    cached data on the local filesystem" (docs/concepts/features/configuration/server-config/storing-data.mdx,
//!    "Using local cache"); the query settings `enable_filesystem_cache`,
//!    `read_from_filesystem_cache_if_exists_otherwise_bypass_cache`, ... only choose whether the cache is used
//!    (same page, "File Cache Query/Profile Settings"). So a deterministic query (total ORDER BY or
//!    aggregation) on a table on a cache disk returns exactly what it returns on a plain local disk, and an
//!    operation that succeeds on the plain disk succeeds on the cache disk (except resource limits).
//! 2. Failpoints (`failpoint_result__<fp>`, `after_failpoint__<fp>`): with a cache/object-storage failpoint
//!    enabled a read either fails with an ordinary exception or returns the correct result (universal rule:
//!    no wrong result); after the failpoint is disabled the same read is correct again (the cache kept no
//!    corrupted segments), and every DOWNLOADED unused segment holds the bytes of its object range
//!    (`cache_content__*`, checked against the blob files directly).
//! 3. Accounting (`accounting__*`), from docs/reference/system-tables/filesystem_cache.mdx and
//!    filesystem_cache_settings.mdx: `file_segment_range_end` is the inclusive end and `size` the logical size of
//!    the range; `downloaded_size <= size`, equal when DOWNLOADED; `size <= max_file_segment_size` ("Maximum
//!    size of a single file segment"); segments of one key do not overlap; when the cache is idle,
//!    `current_size <= max_size`, `sum(downloaded_size) <= max_size`, the number of segments and
//!    `current_elements_num` are at most `max_elements`, the SLRU queues and the split-cache parts stay within
//!    their share of `max_size`/`max_elements`; after `SYSTEM DROP FILESYSTEM CACHE` of an idle cache
//!    ("evict releasable cache entries", storing-data.mdx) it is empty.
//! 4. Always: no LOGICAL_ERROR (from a query, or `bg_logical_error__*` from the server error log), no crash,
//!    no hang.
//!
//! Environment: `EPHYRA_HOME`, `EPHYRA_SRV`, `CLICKHOUSE_BIN` (through chdriver), `CH_SERVER` (default 13).
//! `CLICKHOUSE_PREV_BIN` is not used: the harness has no cross-version property.
mod disks;
mod exec;
mod gen;

use chdriver::Ch;
use ephyra::{Config, GenExt, Run, Source};
use exec::*;
use gen::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

const N: u32 = 13;
const CASE_PREFIX: &str = "-- p13_cache case: ";
const SIG_PREFIX: &str = "-- signature: ";

fn setup_server(ch: &Ch) {
    ch.install_config("p13_disks", &disks::config_xml(&ch.server_dir()));
    ch.ensure_up();
    ch.q(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).expect("create database");
    let names = ch.q("SELECT name FROM system.disks FORMAT TSV").expect("system.disks");
    for c in disks::CACHES {
        assert!(names.lines().any(|l| l == c.name), "disk {} is not configured", c.name);
    }
}

fn run_case(ch: Option<&Ch>, c: &Case, st: &mut Stats) -> Result<String, Fail> {
    let mut ex = Ex::new(ch, c, st);
    ex.run()?;
    Ok(ex.script())
}

fn outcome(ch: &Ch, c: &Case) -> Option<Fail> {
    let mut st = Stats::default();
    run_case(Some(ch), c, &mut st).err()
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen_case(g)).with_shrink(shrink_case)
}

fn write_stats(out: &str, st: &Stats, sigs: &BTreeMap<String, u64>, failures: u64, t0: Instant, cov: Option<serde_json::Value>) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases".into(), st.search_cases.into());
    m.insert("failures".into(), failures.into());
    m.insert("cases_per_s".into(), serde_json::json!(((st.search_cases as f64 / el.max(0.001)) * 100.0).round() / 100.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    if let Some(c) = cov {
        m.insert("feature_coverage".into(), c);
    }
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn save(out: &str, case: &Case, f: &Fail, sig: &str, note: &str) {
    let json = serde_json::to_string(case).unwrap();
    let sql = format!(
        "-- self-contained except for the disks: put the XML of finding.txt into config.d first\n{SIG_PREFIX}{sig}\n{CASE_PREFIX}{json}\n{}",
        f.script
    );
    let ch = Ch::from_env(N);
    let detail = format!(
        "signature: {sig}\n{note}\n\n{}\n\n--- disks (config.d/p13_disks.xml) ---\n{}",
        f.msg,
        disks::config_xml(&ch.server_dir())
    );
    chdriver::save_finding(std::path::Path::new(out), sig, &sql, &detail);
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(N));
    setup_server(&ch);
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    // during shrinking, only the same signature counts as a failure
    let want: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
    // the failure of the last failing case as the search saw it (races may not reproduce)
    let last_fail: Rc<RefCell<Option<Fail>>> = Rc::new(RefCell::new(None));
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut failures = 0u64;
    let mut round = 0u64;
    let mut last = Instant::now();
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(left.min(Duration::from_secs(300))).no_regressions().name("p13_cache");
        config.shrink.timeout_ms = Some(120_000);
        config.shrink.max_steps = 40;
        let (ch2, st2, want2, last2) = (ch.clone(), st.clone(), want.clone(), last_fail.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| {
            let mut s = st2.borrow_mut();
            if let Err(f) = run_case(Some(&ch2), &c, &mut s) {
                let w = want2.borrow();
                if w.as_ref().map(|w| *w == f.sig).unwrap_or(true) {
                    let m = format!("SIG:{}|{}", f.sig, f.msg);
                    *last2.borrow_mut() = Some(f);
                    panic!("{m}");
                }
            }
        });
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            st.borrow_mut().search_cases += 1;
            let tested = run.test(&input);
            if last.elapsed() > Duration::from_secs(5) {
                write_stats(out, &st.borrow(), &sigs, failures, t0, None);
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
        failures += 1;
        let orig = run.failure().cloned().unwrap();
        let seen = last_fail.borrow_mut().take().expect("failure recorded");
        if sigs.get(&seen.sig).copied().unwrap_or(0) >= 5 {
            bump(&mut sigs, &seen.sig);
            continue;
        }
        // reproduce: a few reruns, because cache bugs are often races
        let mut reruns = 0;
        let first = loop {
            reruns += 1;
            match outcome(&ch, &orig) {
                Some(f) if f.sig == seen.sig => break Some(f),
                _ if reruns >= 4 => break None,
                _ => {}
            }
        };
        let Some(first) = first else {
            // a crash, hang or LOGICAL_ERROR is a bug even when it does not reproduce; a difference is
            // recorded as flaky
            let always_bug = seen.sig == "crash" || seen.sig == "hang" || seen.sig.contains("logical_error");
            let sig = if always_bug { seen.sig.clone() } else { format!("flaky_{}", seen.sig.split("__").next().unwrap()) };
            bump(&mut sigs, &sig);
            if sigs[&sig] <= 5 {
                save(out, &orig, &seen, &sig, &format!("seed {seed} round {round}; did NOT reproduce in {reruns} reruns (race); the script is the run that failed"));
            }
            write_stats(out, &st.borrow(), &sigs, failures, t0, None);
            continue;
        };
        // a race that needed reruns does not shrink well: keep the original case
        let quick = reruns > 1 || first.sig == "crash" || first.sig == "hang" || Instant::now() + Duration::from_secs(60) > deadline;
        *want.borrow_mut() = Some(first.sig.clone());
        let shrunk = if quick { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        *want.borrow_mut() = None;
        let (case, f) = match outcome(&ch, &shrunk) {
            Some(f) if f.sig == first.sig => (shrunk, f),
            _ => (orig.clone(), first.clone()),
        };
        // reproduce once more
        let again = outcome(&ch, &case);
        let always_bug = f.sig == "crash" || f.sig == "hang" || f.sig.contains("logical_error");
        let sig = if always_bug || again.as_ref().map(|g| g.sig == f.sig).unwrap_or(false) {
            f.sig.clone()
        } else {
            format!("flaky_{}", f.sig.split("__").next().unwrap())
        };
        bump(&mut sigs, &sig);
        if sigs[&sig] <= 5 {
            save(out, &case, &f, &sig, &format!("seed {seed} round {round}; ops {}", case.ops.len()));
        }
        write_stats(out, &st.borrow(), &sigs, failures, t0, None);
    }
    let cov = ch.feature_coverage();
    write_stats(out, &st.borrow(), &sigs, failures, t0, Some(cov));
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).expect("read case.sql");
    let line = text.lines().find(|l| l.starts_with(CASE_PREFIX)).expect("no case line in case.sql");
    let case: Case = serde_json::from_str(&line[CASE_PREFIX.len()..]).expect("parse case");
    let want = text.lines().find(|l| l.starts_with(SIG_PREFIX)).map(|l| l[SIG_PREFIX.len()..].trim().to_string()).unwrap_or_default();
    let want = want.strip_prefix("flaky_").map(|s| s.to_string()).unwrap_or(want);
    let ch = Ch::from_env(N);
    setup_server(&ch);
    for attempt in 1..=3 {
        match outcome(&ch, &case) {
            Some(f) if f.sig == want || (want.starts_with(&f.sig) || f.sig.starts_with(&want)) => {
                println!("reproduced {} (attempt {attempt}):\n{}", f.sig, f.msg);
                return 1;
            }
            Some(f) => println!("different failure {}: {}", f.sig, f.msg),
            None => println!("passed"),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g);
        let mut st = Stats::default();
        let script = run_case(None, &c, &mut st).unwrap_or_else(|f| f.script);
        let t: Vec<&str> = c.targets.iter().map(|t| disks::CACHES[*t as usize].name).collect();
        println!("-- case {i}: targets {t:?}, {} ops, schema {:?}", c.ops.len(), c.schema);
        println!("{script}");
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
        Some("search") if args.len() >= 5 => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") if args.len() >= 3 => std::process::exit(repro(&args[2])),
        Some("sample") if args.len() >= 4 => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        _ => {
            eprintln!("usage: p13_cache search <seed> <secs> <out> | repro <case.sql> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}

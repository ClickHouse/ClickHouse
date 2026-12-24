//! p11_access: property-based testing of ClickHouse access control (users, roles, grants, revokes).
//!
//!   p11_access search <seed> <seconds> <out>
//!   p11_access repro <case.sql>          (exit 1 = the same failure class reproduces, 0 = it does not)
//!   p11_access sample <seed> <n>         (print the statements and probes of generated cases, dry run)
//!
//! Server number 11 (HTTP 18111, TCP 19111); the previous release, when `CLICKHOUSE_PREV_BIN` is set,
//! runs as server 61. Environment: `CLICKHOUSE_BIN` (binary under test), `CLICKHOUSE_PREV_BIN`
//! (previous release, optional: the cross-version property is skipped without it), `EPHYRA_HOME`,
//! `EPHYRA_SRV`, `CH_SERVER` (override the server number). The harness adds a `config.d` file to its
//! server(s) with a `local_directory` access storage in `<server_dir>/data/access/`.
//!
//! A case creates 2-4 users `p11_u<i>` and 1-3 roles `p11_r<j>`, runs a sequence of GRANT / REVOKE
//! (database, table, column, `*.*`, wildcard `db.t*` and `db*.*`, groups, `ALL`, partial revokes,
//! revokes of what was never granted, `WITH GRANT OPTION`, `REVOKE GRANT OPTION FOR`, `WITH REPLACE
//! OPTION`, `GRANT CURRENT GRANTS`), GRANT/REVOKE role (`WITH ADMIN OPTION`, `ADMIN OPTION FOR`),
//! SET DEFAULT ROLE / ALTER USER DEFAULT ROLE, ALTER USER GRANTEES, DROP/CREATE/RENAME ROLE, and GRANT /
//! REVOKE / GRANT role run as one of the generated users (delegation through the grant and admin options,
//! allowed or ACCESS_DENIED as the model says), then checks probes run as the users over HTTP (sometimes
//! with the `role` HTTP parameter, the session's current role). Signatures: `<property>__<probe kind>__<how>`.
//!
//! Properties and their sources of truth:
//! 1. `access_mismatch__*`: the effective access of every user equals a Rust model (model.rs) of the
//!    privilege hierarchy (`src/Access/Common/AccessType.h`), grants, partial revokes and wildcards
//!    (`docs/reference/statements/grant.mdx`, `revoke.mdx`, `check-grant.mdx`), grant option and admin
//!    option (`grant.mdx`: "Users can grant privileges of the same scope they have and less", "ADMIN
//!    OPTION allows a user to grant their role to another user"), default roles (`set-role.mdx`), and the
//!    implicit SHOW grants (`grant.mdx` SHOW: "A user has the SHOW privilege if it has any other
//!    privilege concerning the specified table, dictionary or database"; the rest from
//!    `ContextAccess::addImplicitAccessRights`). A probe is a real statement (SELECT, INSERT, ALTER
//!    UPDATE/DELETE/ADD/DROP/COMMENT COLUMN, MODIFY COMMENT, DELETE, TRUNCATE, OPTIMIZE, SHOW CREATE
//!    TABLE, EXISTS, CREATE/DROP TABLE, dictGet, GRANT as the user, GRANT role as the user) compared as
//!    ACCESS_DENIED (497) vs allowed, a visibility query on system.tables/columns/databases, or CHECK
//!    GRANT, GRANT/REVOKE to `p11_tgt` as the user, `GRANT CURRENT GRANTS` as the user followed by CHECK
//!    GRANT as `p11_tgt`. `SHOW GRANTS` text is not compared: the docs define no normal form.
//! 2. `roundtrip_*`: the output of `SHOW CREATE USER u` / `SHOW CREATE ROLE r` and `SHOW GRANTS FOR`,
//!    executed for a fresh copy (renamed), gives the same effective access as the original (for a role:
//!    a fresh user that has only the copy of the role).
//! 3. `xver_*` (only with `CLICKHOUSE_PREV_BIN`): every `SHOW GRANTS`/`SHOW CREATE` statement parses with
//!    `clickhouse format` of the previous version, and the stored entity files `data/access/*.sql` (the
//!    serialization replicated access storage also writes to Keeper) load on a server of the previous
//!    version (`SYSTEM RELOAD USERS`), and there mean what the same statements mean: the case is replayed
//!    on the old server under other names and SHOW GRANTS / SHOW CREATE of both are compared. A failure caused by a privilege the
//!    previous version does not know is intended forward incompatibility only when the case named that
//!    privilege explicitly; otherwise (it came from `ALL` or a group plus a revoke) it is a real bug.
//! 4. Always: no LOGICAL_ERROR, no crash, no hang.
mod exec;
mod gen;
mod model;

use chdriver::Ch;
use ephyra::{Config, GenExt, Run, Source};
use exec::*;
use gen::*;
use model::*;
use serde::Serialize;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

const N: u32 = 11;
const NPREV: u32 = 61;

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    /// cases drawn by the search (cases = all executions, including shrinking and reproduction)
    search_cases: u64,
    cases: u64,
    discards: u64,
    statements: u64,
    ops: BTreeMap<String, u64>,
    noops: BTreeMap<String, u64>,
    probes: BTreeMap<String, u64>,
    pub probe_outcomes: BTreeMap<String, u64>,
    checks: BTreeMap<String, u64>,
    features: BTreeMap<String, u64>,
    masked: BTreeMap<String, u64>,
    xver_statements: u64,
    xver_files: u64,
    ms_ops: u64,
    ms_probes: u64,
    hierarchy_check: String,
}

fn access_config(n: u32) -> String {
    let dir = chdriver::home().join(format!("srv/{n}/data/access/"));
    format!(
        "<clickhouse><user_directories><users_xml><path>users.xml</path></users_xml><local_directory><path>{}</path></local_directory></user_directories></clickhouse>\n",
        dir.display()
    )
}

/// `users.d` of a server: `default` also manages named collections, so that it can `GRANT ALL ON *.*`
const USERS_D: &str = "<clickhouse><users><default><named_collection_control>1</named_collection_control><show_named_collections>1</show_named_collections><show_named_collections_secrets>1</show_named_collections_secrets></default></users></clickhouse>\n";

/// write `srv/<n>/users.d/p11_access.xml`; true when it changed (the server must restart)
fn install_users_d(n: u32) -> bool {
    let dir = chdriver::home().join(format!("srv/{n}/users.d"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("p11_access.xml");
    if std::fs::read_to_string(&path).ok().as_deref() == Some(USERS_D) {
        return false;
    }
    std::fs::write(&path, USERS_D).unwrap();
    true
}

fn prev_bin() -> Option<PathBuf> {
    std::env::var("CLICKHOUSE_PREV_BIN").ok().filter(|s| !s.is_empty()).map(PathBuf::from)
}

/// server under test: access storage config, the objects every case uses
fn setup_main() -> Ch {
    let ch = Ch::from_env(N);
    if install_users_d(ch.n) {
        let _ = std::process::Command::new(chdriver::srv_sh()).args(["stop", &ch.n.to_string()]).status();
    }
    ch.install_config("p11_access", &access_config(ch.n));
    ch.ensure_up();
    for s in setup_sql() {
        if let Err(e) = ch.q(&s) {
            eprintln!("setup failed: {s}: {}", e.msg());
            std::process::exit(2);
        }
    }
    ch
}

/// previous release as server 61: same config and objects; its privilege names and aliases
fn setup_prev(ch: &Ch) -> Option<PrevServer> {
    let bin = prev_bin()?;
    let n = if ch.n == N { NPREV } else { ch.n + 50 };
    let p = Ch::new(n);
    let dir = chdriver::home().join(format!("srv/{n}/config.d"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("p11_access.xml");
    let xml = access_config(n);
    if install_users_d(n) || std::fs::read_to_string(&path).ok().as_deref() != Some(xml.as_str()) {
        std::fs::write(&path, xml).unwrap();
        let _ = std::process::Command::new(chdriver::srv_sh()).env("CLICKHOUSE_BIN", &bin).args(["stop", &n.to_string()]).status();
    }
    p.ensure_prev();
    for s in setup_sql() {
        if let Err(e) = p.q(&s) {
            eprintln!("setup of the previous version server failed: {s}: {}", e.msg());
            std::process::exit(2);
        }
    }
    // the access dir must hold no entity of ours from an interrupted run
    if let Ok(rd) = std::fs::read_dir(p.server_dir().join("data/access")) {
        for f in rd.flatten() {
            let path = f.path();
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            if path.extension().map(|x| x == "sql").unwrap_or(false) && (text.starts_with("ATTACH USER p11_") || text.starts_with("ATTACH ROLE p11_")) {
                let _ = std::fs::remove_file(&path);
            }
        }
    }
    let _ = p.q("SYSTEM RELOAD USERS");
    let mut known = BTreeSet::new();
    let names = p.q("SELECT arrayJoin(arrayConcat([privilege], aliases)) FROM system.privileges").unwrap_or_default();
    for l in names.lines() {
        known.insert(l.trim().to_uppercase());
    }
    Some(PrevServer { ch: p, bin, known })
}

/// the hierarchy of the model must match `system.privileges` of the server under test
fn hierarchy_check(ch: &Ch) -> String {
    let rows = ch.q("SELECT privilege, level, parent_group FROM system.privileges").unwrap_or_default();
    let srv: BTreeMap<String, (String, String)> = rows
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (f.len() == 3).then(|| (f[0].to_string(), (f[1].to_string(), f[2].to_string())))
        })
        .collect();
    let mut bad = vec![];
    for (i, p) in PRIVS.iter().enumerate() {
        if p.name == "<other>" || p.name == "ROLE ADMIN" {
            continue;
        }
        let Some((lv, parent)) = srv.get(p.name) else {
            bad.push(format!("{} missing", p.name));
            continue;
        };
        let want_lv = match p.kind {
            Kind::Group => "\\N",
            Kind::DictLeaf => "DICTIONARY",
            Kind::Leaf(Lv::Global) => "GLOBAL",
            Kind::Leaf(Lv::Db) => "DATABASE",
            Kind::Leaf(Lv::Table) => if p.name.contains("VIEW") { "VIEW" } else { "TABLE" },
            Kind::Leaf(Lv::Column) => "COLUMN",
        };
        let want_parent = if parent == "\\N" { "NONE" } else { parent.as_str() };
        if lv != want_lv || (p.parent != want_parent && p.parent.replace('_', " ") != want_parent) {
            bad.push(format!("{}: server {lv}/{want_parent}, model {want_lv}/{}", p.name, p.parent));
        }
        let _ = i;
    }
    // the groups the model expands must not have children it does not know
    for (name, (_, parent)) in &srv {
        if ["ALTER", "ALTER TABLE", "ALTER COLUMN", "ALTER INDEX", "ALTER STATISTICS", "ALTER PROJECTION", "ALTER CONSTRAINT", "ALTER DATABASE", "ALTER VIEW", "CREATE", "DROP", "SHOW"]
            .contains(&parent.as_str())
            && !PRIVS.iter().any(|p| p.name == name)
        {
            bad.push(format!("{name} (in {parent}) not modeled"));
        }
    }
    if bad.is_empty() { "ok".into() } else { bad.join("; ") }
}

fn property(ch: &Ch, prev: Option<&PrevServer>, imp: &Implicit, c: &Case, st: &mut Stats) {
    match run_case(Some(ch), prev, c, imp, st) {
        Ok(_) => {}
        Err(f) if f.class == "masked" => bump(&mut st.masked, &f.sig),
        Err(f) => {
            ephyra::signature(&f.sig);
            panic!("SIG:{}|{}", f.sig, f.msg)
        }
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen_case(g)).with_shrink(shrink_case)
}

/// run a case for triage: the failure when it fails (masked runs count as passing)
fn outcome(ch: &Ch, prev: Option<&PrevServer>, imp: &Implicit, c: &Case) -> Option<Fail> {
    let mut st = Stats::default();
    match run_case(Some(ch), prev, c, imp, &mut st) {
        Err(f) if f.class != "masked" => Some(f),
        _ => None,
    }
}

fn write_stats(out: &str, st: &Stats, sigs: &BTreeMap<String, u64>, failures: u64, t0: Instant, cov: Option<serde_json::Value>) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("seconds".into(), (el as u64).into());
    m.insert("failures".into(), failures.into());
    m.insert("cases_per_s".into(), serde_json::json!(((st.search_cases as f64 / el.max(0.001)) * 100.0).round() / 100.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("cross_version".into(), serde_json::json!(prev_bin().is_some()));
    if let Some(c) = cov {
        m.insert("feature_coverage".into(), c);
    }
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn save(out: &str, f: &Fail, seed: u64, round: u64) {
    let detail = format!("signature: {}\nclass: {}\nseed: {seed} round {round}\nserver config: a writable access storage (local_directory); `default` with access_management and named_collection_control (users.d: {})\n\n{}\n", f.sig, f.class, USERS_D.trim(), f.msg);
    chdriver::save_finding(std::path::Path::new(out), &f.sig, &f.script, &detail);
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(setup_main());
    let prev = Rc::new(setup_prev(&ch));
    let imp = Rc::new(Implicit::new());
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    st.borrow_mut().hierarchy_check = hierarchy_check(&ch);
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut failures = 0u64;
    let mut round = 0u64;
    let mut last = Instant::now();
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let budget = left.min(Duration::from_secs(120));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(budget).no_regressions().name("access");
        config.shrink.timeout_ms = Some(120_000);
        let (ch2, prev2, imp2, st2) = (ch.clone(), prev.clone(), imp.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| property(&ch2, prev2.as_ref().as_ref(), &imp2, &c, &mut st2.borrow_mut()));
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else {
                st.borrow_mut().discards += 1;
                continue;
            };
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
        let pv = prev.as_ref().as_ref();
        let orig = run.failure().cloned().unwrap();
        let Some(first) = outcome(&ch, pv, &imp, &orig) else {
            bump(&mut sigs, "flaky_norepro");
            continue;
        };
        if sigs.get(&first.sig).copied().unwrap_or(0) >= 5 {
            bump(&mut sigs, &first.sig);
            continue;
        }
        let shrunk = if first.class == "hang" || first.class == "crash" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        let (case, f) = match outcome(&ch, pv, &imp, &shrunk) {
            Some(f) if f.sig == first.sig => (shrunk, f),
            _ => (orig.clone(), first.clone()),
        };
        // must reproduce once more
        let again = outcome(&ch, pv, &imp, &case);
        if again.as_ref().map(|g| g.sig.clone()) != Some(f.sig.clone()) {
            let s = format!("flaky__{}", f.sig);
            bump(&mut sigs, &s);
            if sigs[&s] <= 5 {
                save(out, &Fail { sig: s.clone(), ..f.clone() }, seed, round);
            }
            continue;
        }
        bump(&mut sigs, &f.sig);
        if sigs[&f.sig] <= 5 {
            save(out, &f, seed, round);
        }
        let _ = case;
        write_stats(out, &st.borrow(), &sigs, failures, t0, None);
    }
    let cov = ch.feature_coverage();
    write_stats(out, &st.borrow(), &sigs, failures, t0, Some(cov));
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).expect("read case.sql");
    let Some(line) = text.lines().find_map(|l| l.strip_prefix("-- CASE_JSON: ")) else {
        eprintln!("{path}: no CASE_JSON line");
        return 2;
    };
    let case: Case = serde_json::from_str(line).expect("parse CASE_JSON");
    let finding = std::path::Path::new(path).with_file_name("finding.txt");
    let want = std::fs::read_to_string(finding).ok().and_then(|t| t.lines().next().and_then(|l| l.strip_prefix("signature: ")).map(|s| s.to_string()));
    let ch = setup_main();
    let prev = setup_prev(&ch);
    let imp = Implicit::new();
    for attempt in 1..=3 {
        match outcome(&ch, prev.as_ref(), &imp, &case) {
            Some(f) if want.as_deref().map(|w| w.trim_start_matches("flaky__") == f.sig).unwrap_or(true) => {
                println!("reproduced {} (attempt {attempt}):\n{}\n----- script -----\n{}", f.sig, f.msg, f.script);
                return 1;
            }
            Some(f) => println!("different failure {}: {}", f.sig, f.msg),
            None => println!("passed"),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    let imp = Implicit::new();
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g);
        let mut st = Stats::default();
        let log = run_case(None, None, &c, &imp, &mut st).unwrap_or_else(|f| vec![f.script]);
        println!("-- case {i}: {} users, {} roles, {} ops, {} probes, rt {}, xver {}", c.nusers, c.nroles, c.ops.len(), c.probes.len(), c.rt, c.xver);
        for l in log {
            println!("{l};");
        }
        // the probes, rendered against the final model
        let mut ex = Ex::new(None, None, &c, &imp, &mut st);
        for op in &c.ops {
            let _ = ex.apply(op, &c);
        }
        for p in &c.probes {
            if !ex.m.exists(E::U(p.user)) {
                continue;
            }
            let e = ex.m.eff(p.user);
            if let Some(r) = ex.render(p, &e, true) {
                let exp = match r.expect {
                    Expect::Allowed(b) => if b { "allowed".to_string() } else { "denied".to_string() },
                    Expect::Value(v) => v,
                };
                println!("-- probe as {}: {}  => {exp}", ent_name(E::U(p.user)), r.sql);
            }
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
            eprintln!("usage: p11_access search <seed> <secs> <out> | repro <case.sql> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}

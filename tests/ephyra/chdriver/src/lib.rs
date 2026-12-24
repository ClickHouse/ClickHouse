//! Shared driver for the ClickHouse Ephyra harnesses.
//! Each harness owns one ClickHouse server (`srv.sh start N`, HTTP 18100+N, TCP 19100+N),
//! so a crash in one harness does not disturb the others.
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

pub const LOGICAL_ERROR: i32 = 49;

#[derive(Debug, Clone, PartialEq)]
pub enum ChErr {
    /// the server answered with an exception
    Server { code: i32, msg: String },
    /// no answer: connection refused/reset (crash) or client timeout (hang)
    Transport(String),
}

impl ChErr {
    pub fn code(&self) -> Option<i32> {
        match self { ChErr::Server { code, .. } => Some(*code), _ => None }
    }
    pub fn msg(&self) -> &str {
        match self { ChErr::Server { msg, .. } => msg, ChErr::Transport(m) => m }
    }
}

pub struct Ch {
    pub n: u32,
    pub base: String,
    agent: ureq::Agent,
}

/// Working directory of the harnesses: `srv.sh`, the server data dirs `srv/N`.
/// `EPHYRA_HOME` (set by `ci/jobs/ephyra_job.py`), else `~/ephyra-ch`.
pub fn home() -> PathBuf {
    match std::env::var("EPHYRA_HOME") {
        Ok(h) => PathBuf::from(h),
        Err(_) => PathBuf::from(std::env::var("HOME").unwrap()).join("ephyra-ch"),
    }
}

/// `srv.sh` that starts, stops and restarts the numbered servers: `EPHYRA_SRV`, else `<home>/srv.sh`.
pub fn srv_sh() -> PathBuf {
    match std::env::var("EPHYRA_SRV") {
        Ok(p) => PathBuf::from(p),
        Err(_) => home().join("srv.sh"),
    }
}

/// The `clickhouse` binary under test: `CLICKHOUSE_BIN`, else `<home>/bin/clickhouse`.
pub fn clickhouse_bin() -> PathBuf {
    match std::env::var("CLICKHOUSE_BIN") {
        Ok(b) => PathBuf::from(b),
        Err(_) => home().join("bin/clickhouse"),
    }
}

impl Ch {
    pub fn new(n: u32) -> Ch {
        let agent = ureq::AgentBuilder::new().timeout(Duration::from_secs(90)).build();
        Ch { n, base: format!("http://127.0.0.1:{}/", 18100 + n), agent }
    }
    /// server number from `CH_SERVER` (default `default_n`)
    pub fn from_env(default_n: u32) -> Ch {
        Ch::new(std::env::var("CH_SERVER").ok().and_then(|s| s.parse().ok()).unwrap_or(default_n))
    }
    pub fn tcp_port(&self) -> u32 { 19100 + self.n }

    /// run one statement; result in TSV (or whatever FORMAT the query says)
    pub fn q(&self, sql: &str) -> Result<String, ChErr> { self.q_with(sql, &[]) }

    /// run one statement with per-query settings (passed as URL parameters)
    pub fn q_with(&self, sql: &str, settings: &[(&str, &str)]) -> Result<String, ChErr> {
        let mut r = self.agent.post(&self.base);
        for (k, v) in settings { r = r.query(k, v); }
        match r.send_string(sql) {
            Ok(resp) => resp.into_string().map_err(|e| ChErr::Transport(e.to_string())),
            Err(ureq::Error::Status(_, resp)) => {
                let code = resp.header("X-ClickHouse-Exception-Code").and_then(|c| c.parse().ok());
                let body = resp.into_string().unwrap_or_default();
                let code = code.or_else(|| parse_code(&body)).unwrap_or(-1);
                Err(ChErr::Server { code, msg: body.trim().to_string() })
            }
            Err(e) => Err(ChErr::Transport(e.to_string())),
        }
    }

    /// run statements in order, stop at the first error
    pub fn exec_all(&self, stmts: &[String]) -> Result<(), ChErr> {
        for s in stmts { self.q(s)?; }
        Ok(())
    }

    pub fn alive(&self) -> bool {
        self.agent.get(&format!("{}ping", self.base)).timeout(Duration::from_secs(3)).call().is_ok()
    }

    /// start (or restart after a crash) this prototype's server
    pub fn ensure_up(&self) {
        if self.alive() { return; }
        let st = Command::new(srv_sh()).args(["start", &self.n.to_string()]).status();
        assert!(matches!(st, Ok(s) if s.success()), "cannot start server {}", self.n);
    }

    /// Install an extra server config file `srv/N/config.d/<name>.xml` (clusters, disks, backup paths, ...)
    /// and restart the server when the file changed. `srv.sh` rewrites `config.xml` on every start but keeps
    /// `config.d`, so the file survives the restarts after a crash.
    pub fn install_config(&self, name: &str, xml: &str) {
        let dir = home().join(format!("srv/{}/config.d", self.n));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!("{name}.xml"));
        if std::fs::read_to_string(&path).ok().as_deref() == Some(xml) {
            self.ensure_up();
            return;
        }
        std::fs::write(&path, xml).unwrap();
        let st = Command::new(srv_sh()).args(["restart", &self.n.to_string()]).status();
        assert!(matches!(st, Ok(s) if s.success()), "cannot restart server {}", self.n);
    }

    /// The data directory of this server (`srv/N`): its `data/`, `server.err.log`, `config.d/`.
    pub fn server_dir(&self) -> PathBuf {
        home().join(format!("srv/{}", self.n))
    }

    /// crash/logical-error lines from the server error log (most recent last)
    pub fn server_log_tail(&self, lines: usize) -> String {
        let out = Command::new(srv_sh()).args(["log", &self.n.to_string(), &lines.to_string()]).output();
        out.map(|o| String::from_utf8_lossy(&o.stdout).to_string()).unwrap_or_default()
    }

    /// Classify an error as a bug signature, or None when it is an ordinary (expected) exception.
    /// - `crash`: the server stopped answering (it is restarted; the log tail is in the message)
    /// - `hang`: client timeout while the server is still alive
    /// - `logical_error__<words>`: `LOGICAL_ERROR` (code 49), an assertion that is an exception in release builds
    pub fn bug_signature(&self, e: &ChErr) -> Option<String> {
        match e {
            ChErr::Server { code, msg } if *code == LOGICAL_ERROR => Some(format!("logical_error__{}", msg_words(msg))),
            ChErr::Server { .. } => None,
            ChErr::Transport(m) => {
                if self.alive() {
                    if m.contains("timed out") || m.contains("Timeout") { Some("hang".into()) } else { None }
                } else {
                    Some("crash".into())
                }
            }
        }
    }

    /// Proxy "feature coverage" (no instrumented aarch64 build exists): distinct functions, aggregate
    /// functions, combinators, table functions, data types, formats and storages that the server has
    /// executed, from `system.query_log`. Counts only what succeeded.
    pub fn feature_coverage(&self) -> serde_json::Value {
        let _ = self.q("SYSTEM FLUSH LOGS query_log");
        let sql = "SELECT \
            uniqExactArray(used_functions) AS functions, \
            uniqExactArray(used_aggregate_functions) AS aggregate_functions, \
            uniqExactArray(used_aggregate_function_combinators) AS combinators, \
            uniqExactArray(used_table_functions) AS table_functions, \
            uniqExactArray(used_data_type_families) AS data_types, \
            uniqExactArray(used_formats) AS formats, \
            uniqExactArray(used_storages) AS storages, \
            count() AS queries \
            FROM system.query_log WHERE type = 'QueryFinish' FORMAT JSONEachRow";
        match self.q(sql) {
            Ok(s) => serde_json::from_str(s.trim()).unwrap_or(serde_json::Value::Null),
            Err(_) => serde_json::Value::Null,
        }
    }
}

fn parse_code(body: &str) -> Option<i32> {
    let i = body.find("Code: ")?;
    body[i + 6..].split(|c: char| !c.is_ascii_digit()).next()?.parse().ok()
}

/// stable low-cardinality name for an exception message: first words of the text after
/// `DB::Exception: `, quoted values and numbers removed
pub fn msg_words(msg: &str) -> String {
    let m = msg.split("Exception: ").nth(1).unwrap_or(msg);
    let mut plain = String::new();
    let mut quote: Option<char> = None;
    for c in m.chars() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == '\'' || c == '`' => quote = Some(c),
            None => plain.push(c),
        }
    }
    let words: Vec<String> = plain
        .split(|c: char| !c.is_ascii_alphabetic())
        .filter(|w| !w.is_empty())
        .take(6)
        .map(|w| w.to_ascii_lowercase())
        .collect();
    if words.is_empty() { "other".into() } else { words.join("_") }
}

/// Write a finding: `<out>/findings/<sig>/<k>/{case.sql, finding.txt}`. Returns the directory.
/// `case.sql` must be a self-contained script that reproduces with `clickhouse client --multiquery`.
pub fn save_finding(out: &std::path::Path, sig: &str, case_sql: &str, detail: &str) -> PathBuf {
    let base = out.join("findings").join(sig);
    std::fs::create_dir_all(&base).unwrap();
    let k = std::fs::read_dir(&base).map(|d| d.count()).unwrap_or(0);
    let dir = base.join(k.to_string());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("case.sql"), case_sql).unwrap();
    std::fs::write(dir.join("finding.txt"), detail).unwrap();
    dir
}

/// SQL string literal
pub fn lit(s: &str) -> String {
    let mut o = String::from("'");
    for c in s.chars() {
        match c {
            '\'' => o.push_str("\\'"),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\t' => o.push_str("\\t"),
            '\0' => o.push_str("\\0"),
            c => o.push(c),
        }
    }
    o.push('\'');
    o
}

/// sort TSV lines: multiset comparison of results without ORDER BY
pub fn sorted_lines(s: &str) -> Vec<String> {
    let mut v: Vec<String> = s.lines().map(|l| l.to_string()).collect();
    v.sort();
    v
}

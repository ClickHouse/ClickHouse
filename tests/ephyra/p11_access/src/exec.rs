//! Runs a case on the server and on the model: renders the operations (leaving out what does not
//! exist at that point), executes them as `default`, and checks the probes as the generated users.
use crate::gen::*;
use crate::model::*;
use crate::Stats;
use chdriver::{msg_words, Ch, ChErr};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Instant;

pub const PW: &str = "p11pw";
pub const TGT: &str = "p11_tgt";

#[derive(Debug, Clone)]
pub struct Fail {
    pub class: String,
    pub sig: String,
    pub msg: String,
    pub script: String,
}

/// the objects every case uses, created once per server (also the first lines of every case.sql)
pub fn setup_sql() -> Vec<String> {
    let mut v = vec![];
    for d in REAL_DBS {
        let db = DBS[d as usize];
        v.push(format!("CREATE DATABASE IF NOT EXISTS {db}"));
        for t in REAL_TABLES {
            v.push(format!("CREATE TABLE IF NOT EXISTS {db}.{} (a Int64, b Int64) ENGINE = MergeTree ORDER BY tuple()", TABLES[t as usize]));
        }
        v.push(format!("CREATE TABLE IF NOT EXISTS {db}.src (id UInt64, v String) ENGINE = MergeTree ORDER BY id"));
        v.push(format!("INSERT INTO {db}.src SELECT 1, 'x' WHERE (SELECT count() FROM {db}.src) = 0"));
        v.push(format!(
            "CREATE DICTIONARY IF NOT EXISTS {db}.d1 (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src' DB '{db}')) LAYOUT(FLAT()) LIFETIME(0)"
        ));
        v.push(format!("SYSTEM RELOAD DICTIONARY {db}.d1"));
        v.push(format!("DROP TABLE IF EXISTS {db}.tc SYNC"));
    }
    v
}

/// every user and role a case can create (including the round trip copies)
pub fn cleanup_sql() -> Vec<String> {
    let mut users: Vec<String> = (0..NUSERS).map(|i| format!("p11_u{i}")).collect();
    users.extend((0..NUSERS).map(|i| format!("p11_x{i}")));
    users.extend((0..NROLES).map(|i| format!("p11_xp{i}")));
    users.push(TGT.into());
    let mut roles: Vec<String> = (0..NROLES).map(|i| format!("p11_r{i}")).collect();
    roles.extend((0..NROLES).map(|i| format!("p11_xr{i}")));
    roles.extend((0..NROLES).map(|i| format!("p11_r{i}_tmp")));
    vec![format!("DROP USER IF EXISTS {}", users.join(", ")), format!("DROP ROLE IF EXISTS {}", roles.join(", "))]
}

/// replace a whole identifier
pub fn rename(s: &str, from: &str, to: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    let isid = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    while i < s.len() {
        if s[i..].starts_with(from) && (i == 0 || !isid(b[i - 1])) && (i + from.len() == s.len() || !isid(b[i + from.len()])) {
            out.push_str(to);
            i += from.len();
        } else {
            out.push(b[i] as char);
            i += 1;
        }
    }
    out
}

pub enum Expect {
    /// the statement runs (true) or fails with ACCESS_DENIED (false)
    Allowed(bool),
    /// the statement returns this value
    Value(String),
}

pub struct Rendered {
    /// the follow-up that ran as p11_tgt (for the script)
    pub follow: Option<String>,
    /// a known class of difference: when the follow-up returns this value instead, the signature gets this suffix
    pub alt: Option<(String, &'static str)>,
    /// after the statement succeeded: a statement as p11_tgt and its expectation
    pub then: Option<(String, Expect)>,
    pub pre: Vec<String>,
    pub sql: String,
    pub expect: Expect,
    pub post_ok: Vec<String>,
    pub post_always: Vec<String>,
}

pub struct PrevServer {
    pub ch: Ch,
    pub bin: PathBuf,
    /// privilege names and aliases the previous version knows
    pub known: BTreeSet<String>,
}

pub struct Ex<'a> {
    pub ch: Option<&'a Ch>,
    pub prev: Option<&'a PrevServer>,
    pub m: Model,
    pub imp: &'a Implicit,
    pub log: Vec<String>,
    pub st: &'a mut Stats,
    pub step: usize,
    pub last_op: &'static str,
    /// privileges named in the case (for classifying cross-version failures)
    pub named: BTreeSet<usize>,
    pub case_json: String,
    /// length of `log` after the operations (the statements the cross-version check replays)
    pub log_ops: usize,
}

fn ent_list(v: &[E]) -> String {
    let mut v = v.to_vec();
    v.sort();
    v.dedup();
    v.iter().map(|e| ent_name(*e)).collect::<Vec<_>>().join(", ")
}

pub fn bump(m: &mut BTreeMap<String, u64>, k: &str) {
    *m.entry(k.to_string()).or_default() += 1;
}

/// "SELECT(a, b), INSERT ON db.t, ALTER ON db2.*" with consecutive items of the same scope merged
fn items_sql(items: &[PS]) -> String {
    let mut parts: Vec<String> = vec![];
    let mut i = 0;
    while i < items.len() {
        let s = &items[i].scope;
        let mut privs = vec![];
        let mut j = i;
        while j < items.len() && &items[j].scope == s {
            privs.push(format!("{}{}", PRIVS[items[j].p as usize].name, s.cols_sql()));
            j += 1;
        }
        parts.push(format!("{} ON {}", privs.join(", "), s.on_sql()));
        i = j;
    }
    parts.join(", ")
}

impl<'a> Ex<'a> {
    pub fn new(ch: Option<&'a Ch>, prev: Option<&'a PrevServer>, c: &Case, imp: &'a Implicit, st: &'a mut Stats) -> Ex<'a> {
        let mut named = BTreeSet::new();
        for op in &c.ops {
            if let Op::Grant { items, .. } | Op::Revoke { items, .. } | Op::GrantAs { items, .. } | Op::RevokeAs { items, .. } = op {
                for it in items {
                    named.insert(it.p as usize);
                }
            }
        }
        Ex {
            ch,
            prev,
            m: Model::new(c.nusers as usize, c.nroles as usize),
            imp,
            log: vec![],
            st,
            step: 0,
            last_op: "create",
            named,
            case_json: serde_json::to_string(c).unwrap(),
            log_ops: 0,
        }
    }

    pub fn script(&self) -> String {
        let mut s = String::from("-- p11_access case (ClickHouse 27.1 master); run with clickhouse client --multiquery as `default`\n");
        s.push_str("-- needs a writable access storage (local_directory / access_control_path, as in the default config.xml)\n");
        s.push_str(&format!("-- CASE_JSON: {}\n", self.case_json));
        for l in setup_sql() {
            s.push_str(&l);
            s.push_str(";\n");
        }
        for l in &self.log {
            s.push_str(l);
            s.push_str(";\n");
        }
        s
    }

    fn classify(&mut self, ch: &Ch, e: &ChErr, class: &str, sql: &str) -> Fail {
        let script = self.script();
        match ch.bug_signature(e) {
            Some(s) if s == "crash" => {
                let tail = ch.server_log_tail(30);
                if ch.n == 11 {
                    ch.ensure_up();
                }
                Fail { class: "crash".into(), sig: if ch.n == 11 { "crash".into() } else { "xver_crash".into() }, msg: format!("server {} died on: {sql}\n{tail}", ch.n), script }
            }
            Some(s) if s == "hang" => Fail { class: "hang".into(), sig: "hang".into(), msg: format!("no answer: {sql}"), script },
            Some(s) => Fail { class: "logical_error".into(), sig: s, msg: format!("{sql}\n{}", e.msg()), script },
            None => {
                let code = e.code().unwrap_or(-1);
                if [241, 159, 202].contains(&code) {
                    return Fail { class: "masked".into(), sig: format!("masked_code_{code}"), msg: e.msg().to_string(), script };
                }
                Fail { class: class.into(), sig: format!("{class}__{}__{}", self.last_op, msg_words(e.msg())), msg: format!("{sql}\n{}", e.msg()), script }
            }
        }
    }

    /// run a statement as `default`
    pub fn exec(&mut self, sql: String) -> Result<String, Fail> {
        self.log.push(sql.clone());
        self.st.statements += 1;
        let Some(ch) = self.ch else { return Ok(String::new()) };
        let t = Instant::now();
        let r = ch.q(&sql);
        self.st.ms_ops += t.elapsed().as_millis() as u64;
        r.map_err(|e| self.classify(ch, &e, "op_error", &sql))
    }

    /// run a GRANT / REVOKE as a generated user; the model says whether it is allowed
    fn as_user(&mut self, by: u8, sql: &str, ok: bool) -> Result<(), Fail> {
        let login = ent_name(E::U(by));
        bump(&mut self.st.features, if ok { "op_as_user_allowed" } else { "op_as_user_denied" });
        self.st.statements += 1;
        let Some(ch) = self.ch else {
            self.log.push(format!("EXECUTE AS {login} {sql}"));
            return Ok(());
        };
        let r = ch.q_with(sql, &[("user", login.as_str()), ("password", PW)]);
        let line = format!("EXECUTE AS {login} {sql}");
        match (&r, ok) {
            (Ok(_), true) => {
                self.log.push(line);
                Ok(())
            }
            (Err(ChErr::Server { code: 497, .. }), false) => {
                self.log.push(format!("-- denied as expected: {line}"));
                Ok(())
            }
            (Err(e), _) if !matches!(e, ChErr::Server { code: 497, .. }) => {
                self.log.push(line);
                Err(self.classify(ch, e, "op_error", sql))
            }
            _ => {
                let actual = if r.is_ok() { "allowed" } else { "ACCESS_DENIED" };
                let mut script = self.script();
                script.push_str(&format!("-- failing statement after step {} ({}), as user {login} (password {PW}):\n{line};\n-- expected {}, actual {actual}\n", self.step, self.last_op, if ok { "allowed" } else { "ACCESS_DENIED" }));
                Err(Fail {
                    class: "access_mismatch".into(),
                    sig: format!("access_mismatch__{}__{}_unexpectedly", self.last_op, if r.is_ok() { "allowed" } else { "denied" }),
                    msg: format!("as {login}: {sql}\nexpected {}, actual {actual}\n{}", if ok { "allowed" } else { "ACCESS_DENIED" }, r.err().map(|e| e.msg().to_string()).unwrap_or_default()),
                    script,
                })
            }
        }
    }

    /// run without logging (reads for the round trip and cross-version checks)
    fn read(&mut self, ch: &Ch, sql: &str, class: &str) -> Result<String, Fail> {
        self.st.statements += 1;
        ch.q(sql).map_err(|e| self.classify(ch, &e, class, sql))
    }

    pub fn start(&mut self, c: &Case) -> Result<(), Fail> {
        for s in cleanup_sql() {
            self.exec(s)?;
        }
        self.exec(format!("CREATE USER {TGT} IDENTIFIED WITH plaintext_password BY '{PW}'"))?;
        for i in 0..c.nusers {
            self.exec(format!("CREATE USER p11_u{i} IDENTIFIED WITH plaintext_password BY '{PW}'"))?;
        }
        for i in 0..c.nroles {
            self.exec(format!("CREATE ROLE p11_r{i}"))?;
        }
        Ok(())
    }

    pub fn finish(&mut self) {
        if let Some(ch) = self.ch {
            for s in cleanup_sql() {
                let _ = ch.q(&s);
            }
        }
    }

    fn noop(&mut self, k: &str) {
        bump(&mut self.st.noops, k);
    }

    pub fn apply(&mut self, op: &Op, c: &Case) -> Result<(), Fail> {
        match op {
            Op::Check => self.check(c, Target::Main),
            Op::Grant { items, to, go, replace, current_grants } => {
                let to: Vec<E> = to.iter().copied().filter(|e| self.m.exists(*e)).collect();
                if to.is_empty() || items.is_empty() {
                    self.noop("grant");
                    return Ok(());
                }
                let all = items.iter().any(|i| PRIVS[i.p as usize].name == "ALL");
                let one_scope = items.iter().all(|i| i.scope == items[0].scope);
                let plain_scope = !matches!(items[0].scope, Scope::DbPrefix(_) | Scope::TablePrefix(..));
                let cols_scope = matches!(items[0].scope, Scope::Cols(..));
                let body = if *current_grants && one_scope && plain_scope && !(all && cols_scope) {
                    bump(&mut self.st.features, "current_grants");
                    if all {
                        format!("CURRENT GRANTS ON {}", items[0].scope.on_sql())
                    } else {
                        format!("CURRENT GRANTS({})", items_sql(items))
                    }
                } else {
                    items_sql(items)
                };
                let mut sql = format!("GRANT {body} TO {}", ent_list(&to));
                if *go {
                    sql.push_str(" WITH GRANT OPTION");
                }
                if *replace {
                    sql.push_str(" WITH REPLACE OPTION");
                }
                self.exec(sql)?;
                for e in &to {
                    if *replace {
                        self.m.replace_privs(*e);
                    }
                    for it in items {
                        let pts = scope_points(it.p as usize, &it.scope);
                        self.m.grant(*e, &pts, *go);
                    }
                }
                Ok(())
            }
            Op::Revoke { items, from, go_only } => {
                let from: Vec<E> = from.iter().copied().filter(|e| self.m.exists(*e)).collect();
                if from.is_empty() || items.is_empty() {
                    self.noop("revoke");
                    return Ok(());
                }
                let go = if *go_only { "GRANT OPTION FOR " } else { "" };
                self.exec(format!("REVOKE {go}{} FROM {}", items_sql(items), ent_list(&from)))?;
                for e in &from {
                    for it in items {
                        let pts = scope_points(it.p as usize, &it.scope);
                        self.m.revoke(*e, &pts, *go_only);
                    }
                }
                Ok(())
            }
            Op::GrantRole { roles, to, admin, replace } => {
                let mut roles: Vec<u8> = roles.iter().copied().filter(|r| self.m.exists(E::R(*r))).collect();
                roles.sort();
                roles.dedup();
                // a role cannot be granted to itself
                let to: Vec<E> = to.iter().copied().filter(|e| self.m.exists(*e) && !matches!(e, E::R(r) if roles.contains(r))).collect();
                if to.is_empty() || roles.is_empty() {
                    self.noop("grant_role");
                    return Ok(());
                }
                let rl = roles.iter().map(|r| ent_name(E::R(*r))).collect::<Vec<_>>().join(", ");
                let mut sql = format!("GRANT {rl} TO {}", ent_list(&to));
                if *admin {
                    sql.push_str(" WITH ADMIN OPTION");
                }
                if *replace {
                    sql.push_str(" WITH REPLACE OPTION");
                }
                self.exec(sql)?;
                for e in &to {
                    if *replace {
                        let old: Vec<u8> = self.m.get(*e).roles.keys().copied().collect();
                        for r in old {
                            self.m.revoke_role(*e, r, false);
                        }
                    }
                    for r in &roles {
                        self.m.grant_role(*e, *r, *admin);
                    }
                }
                Ok(())
            }
            Op::RevokeRole { roles, from, admin_only } => {
                let roles: Vec<u8> = roles.iter().copied().filter(|r| self.m.exists(E::R(*r))).collect();
                let from: Vec<E> = from.iter().copied().filter(|e| self.m.exists(*e)).collect();
                if from.is_empty() || roles.is_empty() {
                    self.noop("revoke_role");
                    return Ok(());
                }
                let rl = roles.iter().map(|r| ent_name(E::R(*r))).collect::<Vec<_>>().join(", ");
                let a = if *admin_only { "ADMIN OPTION FOR " } else { "" };
                self.exec(format!("REVOKE {a}{rl} FROM {}", ent_list(&from)))?;
                for e in &from {
                    for r in &roles {
                        self.m.revoke_role(*e, *r, *admin_only);
                    }
                }
                Ok(())
            }
            Op::GrantAs { by, items, to, go } | Op::RevokeAs { by, items, from: to, go_only: go } => {
                let grant = matches!(op, Op::GrantAs { .. });
                let by_e = E::U(*by);
                let to: Vec<E> = to.iter().copied().filter(|e| self.m.exists(*e)).collect();
                if !self.m.exists(by_e) || to.is_empty() || items.is_empty() {
                    self.noop(op.kind());
                    return Ok(());
                }
                let eff = self.m.eff(*by);
                let gr = self.m.get(by_e).grantees;
                let pts: Vec<usize> = items.iter().flat_map(|it| scope_points(it.p as usize, &it.scope)).collect();
                let has_go = |i: usize| {
                    let (l, d, t, c) = decode(i);
                    self.imp.holds(&eff.g, l, d, t, c)
                };
                // REVOKE without the grant option is allowed for what none of the grantees has (InterpreterGrantQuery::checkGrantOption)
                // (for REVOKE GRANT OPTION FOR: what none of the grantees has with the grant option)
                let held_by_grantees = |i: usize| to.iter().any(|e| if *go { self.m.get(*e).g[i] } else { self.m.get(*e).p[i] });
                let ok = to.iter().all(|e| gr.allows(Some(*e))) && pts.iter().all(|&i| has_go(i) || (!grant && !held_by_grantees(i)));
                let sql = if grant {
                    format!("GRANT {} TO {}{}", items_sql(items), ent_list(&to), if *go { " WITH GRANT OPTION" } else { "" })
                } else {
                    format!("REVOKE {}{} FROM {}", if *go { "GRANT OPTION FOR " } else { "" }, items_sql(items), ent_list(&to))
                };
                self.as_user(*by, &sql, ok)?;
                if ok {
                    for e in &to {
                        if grant {
                            self.m.grant(*e, &pts, *go);
                        } else {
                            self.m.revoke(*e, &pts, *go);
                        }
                    }
                }
                Ok(())
            }
            Op::GrantRoleAs { by, roles, to, admin } => {
                let by_e = E::U(*by);
                let mut roles: Vec<u8> = roles.iter().copied().filter(|r| self.m.exists(E::R(*r))).collect();
                roles.sort();
                roles.dedup();
                let to: Vec<E> = to.iter().copied().filter(|e| self.m.exists(*e) && !matches!(e, E::R(r) if roles.contains(r))).collect();
                if !self.m.exists(by_e) || to.is_empty() || roles.is_empty() {
                    self.noop(op.kind());
                    return Ok(());
                }
                let eff = self.m.eff(*by);
                let gr = self.m.get(by_e).grantees;
                let role_admin = self.imp.holds(&eff.p, priv_index("ROLE ADMIN"), 0, 0, 0);
                let ok = to.iter().all(|e| gr.allows(Some(*e))) && roles.iter().all(|r| role_admin || eff.admin.contains(r));
                let rl = roles.iter().map(|r| ent_name(E::R(*r))).collect::<Vec<_>>().join(", ");
                let sql = format!("GRANT {rl} TO {}{}", ent_list(&to), if *admin { " WITH ADMIN OPTION" } else { "" });
                self.as_user(*by, &sql, ok)?;
                if ok {
                    for e in &to {
                        for r in &roles {
                            self.m.grant_role(*e, *r, *admin);
                        }
                    }
                }
                Ok(())
            }
            Op::SetGrantees { user, spec } => {
                let u = E::U(*user);
                if !self.m.exists(u) {
                    self.noop("set_grantees");
                    return Ok(());
                }
                // another existing user (not p11_tgt), else the user itself
                let other = (1..NUSERS as u8).map(|k| (*user + k) % NUSERS as u8).find(|k| self.m.exists(E::U(*k))).unwrap_or(*user);
                let on = ent_name(E::U(other));
                let (text, gr) = match spec {
                    GSpec::Any => ("ANY".to_string(), Gr::Any),
                    GSpec::None => ("NONE".to_string(), Gr::None),
                    GSpec::Tgt => (TGT.to_string(), Gr::Only(None)),
                    GSpec::Other => (on, Gr::Only(Some(other))),
                    GSpec::AnyExceptTgt => (format!("ANY EXCEPT {TGT}"), Gr::AnyExcept(None)),
                    GSpec::AnyExceptOther => (format!("ANY EXCEPT {on}"), Gr::AnyExcept(Some(other))),
                };
                bump(&mut self.st.features, "grantees");
                self.exec(format!("ALTER USER {} GRANTEES {text}", ent_name(u)))?;
                self.m.ent(u).grantees = gr;
                Ok(())
            }
            Op::SetDefault { user, spec, via_alter } => {
                let u = E::U(*user);
                if !self.m.exists(u) {
                    self.noop("set_default_role");
                    return Ok(());
                }
                let granted: BTreeSet<u8> = self.m.get(u).roles.keys().copied().filter(|r| self.m.exists(E::R(*r))).collect();
                let names = |s: &BTreeSet<u8>| s.iter().map(|r| ent_name(E::R(*r))).collect::<Vec<_>>().join(", ");
                let (text, d) = match spec {
                    DefSpec::All => ("ALL".to_string(), DefRoles::All),
                    DefSpec::None => ("NONE".to_string(), DefRoles::List(BTreeSet::new())),
                    DefSpec::List(v) => {
                        let s: BTreeSet<u8> = v.iter().copied().filter(|r| granted.contains(r)).collect();
                        if s.is_empty() { ("NONE".to_string(), DefRoles::List(s)) } else { (names(&s), DefRoles::List(s)) }
                    }
                    DefSpec::AllExcept(v) => {
                        let s: BTreeSet<u8> = v.iter().copied().filter(|r| self.m.exists(E::R(*r))).collect();
                        if s.is_empty() { ("ALL".to_string(), DefRoles::All) } else { (format!("ALL EXCEPT {}", names(&s)), DefRoles::AllExcept(s)) }
                    }
                };
                if *via_alter {
                    self.exec(format!("ALTER USER {} DEFAULT ROLE {text}", ent_name(u)))?;
                } else {
                    self.exec(format!("SET DEFAULT ROLE {text} TO {}", ent_name(u)))?;
                }
                self.m.ent(u).default = d;
                Ok(())
            }
            Op::DropRole(r) => {
                if !self.m.exists(E::R(*r)) {
                    self.noop("drop_role");
                    return Ok(());
                }
                self.exec(format!("DROP ROLE {}", ent_name(E::R(*r))))?;
                self.m.drop_role(*r);
                Ok(())
            }
            Op::RenameRole(r) => {
                if !self.m.exists(E::R(*r)) {
                    self.noop("rename_role");
                    return Ok(());
                }
                let n = ent_name(E::R(*r));
                self.exec(format!("ALTER ROLE {n} RENAME TO {n}_tmp"))?;
                self.exec(format!("ALTER ROLE {n}_tmp RENAME TO {n}"))?;
                Ok(())
            }
            Op::CreateRole(r) => {
                if self.m.exists(E::R(*r)) {
                    self.noop("create_role");
                    return Ok(());
                }
                self.exec(format!("CREATE ROLE {}", ent_name(E::R(*r))))?;
                self.m.roles[*r as usize] = Ent::new(true);
                Ok(())
            }
        }
    }

    fn h(&self, e: &Eff, name: &str, d: usize, t: usize, c: usize) -> bool {
        self.imp.holds(&e.p, priv_index(name), d, t, c)
    }
    fn all_cols(&self, e: &Eff, name: &str, d: usize, t: usize) -> bool {
        (0..NC).all(|c| self.h(e, name, d, t, c))
    }

    /// render a probe for a user with this effective access; None when it does not apply
    pub fn render(&self, p: &Probe, e: &Eff, grantees_tgt: bool) -> Option<Rendered> {
        let (d, t) = (p.db as usize, p.t as usize);
        let db = DBS[d];
        let tn = TABLES[t];
        let ft = format!("{db}.{tn}");
        let col = |c: u8| if c == 3 { "q" } else { COLS[c as usize] };
        let mut pre = vec![];
        let mut post_ok = vec![];
        let mut post_always = vec![];
        let mut then = None;
        let mut alt = None;
        let (sql, expect) = match &p.kind {
            PK::Select(cs) => (
                format!("SELECT {} FROM {ft} FORMAT Null", cs.iter().map(|c| col(*c)).collect::<Vec<_>>().join(", ")),
                Expect::Allowed(cs.iter().all(|c| self.h(e, "SELECT", d, t, *c as usize))),
            ),
            // count() needs SELECT on any column the table has (a or b), not on a granted name that is no column
            PK::Count => (format!("SELECT count() FROM {ft} FORMAT Null"), Expect::Allowed((0..2).any(|c| self.h(e, "SELECT", d, t, c)))),
            PK::Insert(cs) => (
                format!("INSERT INTO {ft} ({}) SELECT {} WHERE 0", cs.iter().map(|c| col(*c)).collect::<Vec<_>>().join(", "), cs.iter().map(|_| "1").collect::<Vec<_>>().join(", ")),
                Expect::Allowed(cs.iter().all(|c| self.h(e, "INSERT", d, t, *c as usize))),
            ),
            PK::Update(c) => (format!("ALTER TABLE {ft} UPDATE {} = 1 WHERE 0", col(*c)), Expect::Allowed(self.h(e, "ALTER UPDATE", d, t, *c as usize))),
            PK::AlterDelete => (format!("ALTER TABLE {ft} DELETE WHERE 0"), Expect::Allowed(self.all_cols(e, "ALTER DELETE", d, t))),
            PK::LwDelete => (format!("DELETE FROM {ft} WHERE 0"), Expect::Allowed(self.all_cols(e, "ALTER DELETE", d, t))),
            PK::AddColumn(c) => (format!("ALTER TABLE {ft} ADD COLUMN IF NOT EXISTS {} Int64", col(*c)), Expect::Allowed(self.h(e, "ALTER ADD COLUMN", d, t, *c as usize))),
            PK::DropColumn(c) => (format!("ALTER TABLE {ft} DROP COLUMN IF EXISTS {}", col(*c)), Expect::Allowed(self.h(e, "ALTER DROP COLUMN", d, t, *c as usize))),
            PK::CommentColumn(c) => (format!("ALTER TABLE {ft} COMMENT COLUMN {} 'p11'", col(*c)), Expect::Allowed(self.h(e, "ALTER COMMENT COLUMN", d, t, *c as usize))),
            PK::ModifyComment => (format!("ALTER TABLE {ft} MODIFY COMMENT 'p11'"), Expect::Allowed(self.h(e, "ALTER MODIFY COMMENT", d, t, 0))),
            PK::Truncate => (format!("TRUNCATE TABLE {ft}"), Expect::Allowed(self.h(e, "TRUNCATE", d, t, 0))),
            PK::Optimize => (format!("OPTIMIZE TABLE {ft}"), Expect::Allowed(self.h(e, "OPTIMIZE", d, t, 0))),
            PK::ShowCreate => (format!("SHOW CREATE TABLE {ft} FORMAT Null"), Expect::Allowed(self.all_cols(e, "SHOW COLUMNS", d, t))),
            PK::ExistsTable => (format!("EXISTS TABLE {ft}"), Expect::Allowed(self.h(e, "SHOW TABLES", d, t, 0))),
            PK::CreateTc => {
                pre.push(format!("DROP TABLE IF EXISTS {ft} SYNC"));
                post_always.push(format!("DROP TABLE IF EXISTS {ft} SYNC"));
                (format!("CREATE TABLE {ft} (a Int64) ENGINE = Memory"), Expect::Allowed(self.h(e, "CREATE TABLE", d, t, 0)))
            }
            PK::DropTc => {
                pre.push(format!("CREATE TABLE IF NOT EXISTS {ft} (a Int64) ENGINE = Memory"));
                post_always.push(format!("DROP TABLE IF EXISTS {ft} SYNC"));
                (format!("DROP TABLE {ft} SYNC"), Expect::Allowed(self.h(e, "DROP TABLE", d, t, 0)))
            }
            PK::DictGet => (format!("SELECT dictGet('{ft}', 'v', toUInt64(1)) FORMAT Null"), Expect::Allowed(self.h(e, "dictGet", d, t, 0))),
            PK::VisTable => (
                format!("SELECT count() FROM system.tables WHERE database = '{db}' AND name = '{tn}'"),
                Expect::Value(if self.h(e, "SHOW TABLES", d, t, 0) { "1" } else { "0" }.into()),
            ),
            PK::VisColumn(c) => (
                format!("SELECT count() FROM system.columns WHERE database = '{db}' AND table = '{tn}' AND name = '{}'", col(*c)),
                Expect::Value(if self.h(e, "SHOW COLUMNS", d, t, *c as usize) { "1" } else { "0" }.into()),
            ),
            PK::VisDb => (
                format!("SELECT count() FROM system.databases WHERE name = '{db}'"),
                Expect::Value(if self.h(e, "SHOW DATABASES", d, 0, 0) { "1" } else { "0" }.into()),
            ),
            PK::CheckGrant(ps) => {
                let ok = scope_points(ps.p as usize, &ps.scope).into_iter().all(|i| {
                    let (l, d, t, c) = decode(i);
                    self.imp.holds(&e.p, l, d, t, c)
                });
                (
                    format!("CHECK GRANT {}{} ON {}", PRIVS[ps.p as usize].name, ps.scope.cols_sql(), ps.scope.on_sql()),
                    Expect::Value(if ok { "1" } else { "0" }.into()),
                )
            }
            PK::GrantTo(ps) => {
                let ok = scope_points(ps.p as usize, &ps.scope).into_iter().all(|i| {
                    let (l, d, t, c) = decode(i);
                    self.imp.holds(&e.g, l, d, t, c)
                });
                post_ok.push(format!("REVOKE ALL ON *.* FROM {TGT}"));
                (format!("GRANT {}{} ON {} TO {TGT}", PRIVS[ps.p as usize].name, ps.scope.cols_sql(), ps.scope.on_sql()), Expect::Allowed(ok && grantees_tgt))
            }
            PK::RevokeFrom(ps) => (
                format!("REVOKE {}{} ON {} FROM {TGT}", PRIVS[ps.p as usize].name, ps.scope.cols_sql(), ps.scope.on_sql()),
                Expect::Allowed(grantees_tgt),
            ),
            PK::RevokeRoleFrom(r) => {
                if !self.m.exists(E::R(*r)) {
                    return None;
                }
                (format!("REVOKE {} FROM {TGT}", ent_name(E::R(*r))), Expect::Allowed(grantees_tgt))
            }
            PK::CurrentGrantsTo(ps, ck) => {
                // p11_tgt gets the part of the named privileges the user has with grant option
                let mut tg = vec![false; npoints()];
                for i in scope_points(ps.p as usize, &ps.scope) {
                    let (l, d, t, c) = decode(i);
                    if self.imp.holds(&e.g, l, d, t, c) {
                        tg[i] = true;
                    }
                }
                let ok = scope_points(ck.p as usize, &ck.scope).into_iter().all(|i| {
                    let (l, d, t, c) = decode(i);
                    self.imp.holds(&tg, l, d, t, c)
                });
                // the same with only the explicit grants of the user (`getGrantableRights` has no implicit grants,
                // while the grant option check of a plain GRANT accepts them)
                let mut tx = vec![false; npoints()];
                for i in scope_points(ps.p as usize, &ps.scope) {
                    tx[i] = e.g[i];
                }
                let ok_explicit = scope_points(ck.p as usize, &ck.scope).into_iter().all(|i| {
                    let (l, d, t, c) = decode(i);
                    self.imp.holds(&tx, l, d, t, c)
                });
                if ok != ok_explicit {
                    alt = Some((if ok_explicit { "1" } else { "0" }.to_string(), "implicit_grant_not_copied"));
                }
                then = Some((
                    format!("CHECK GRANT {}{} ON {}", PRIVS[ck.p as usize].name, ck.scope.cols_sql(), ck.scope.on_sql()),
                    Expect::Value(if ok { "1" } else { "0" }.into()),
                ));
                post_always.push(format!("REVOKE ALL ON *.* FROM {TGT}"));
                (format!("GRANT CURRENT GRANTS({}{} ON {}) TO {TGT}", PRIVS[ps.p as usize].name, ps.scope.cols_sql(), ps.scope.on_sql()), Expect::Allowed(grantees_tgt))
            }
            PK::GrantRoleTo(r) => {
                if !self.m.exists(E::R(*r)) {
                    return None;
                }
                let ok = (e.admin.contains(r) || self.h(e, "ROLE ADMIN", 0, 0, 0)) && grantees_tgt;
                post_ok.push(format!("REVOKE {} FROM {TGT}", ent_name(E::R(*r))));
                (format!("GRANT {} TO {TGT}", ent_name(E::R(*r))), Expect::Allowed(ok))
            }
        };
        Some(Rendered { follow: None, alt, then, pre, sql, expect, post_ok, post_always })
    }

    /// run the probes of the case as each user and compare with the model
    pub fn check(&mut self, c: &Case, target: Target) -> Result<(), Fail> {
        let Some(ch0) = self.ch else { return Ok(()) };
        let ch = ch0;
        let class = match target {
            Target::Main => "access_mismatch",
            Target::RoundTrip => "roundtrip_mismatch",
        };
        bump(&mut self.st.checks, class);
        for p in &c.probes {
            // who runs the probe, and whose effective access the model uses
            if !self.m.exists(E::U(p.user)) {
                continue;
            }
            // (login, effective access, GRANTEES allows p11_tgt, role HTTP parameter)
            let mut who: Vec<(String, Eff, bool, Option<String>)> = vec![];
            let ue = self.m.get(E::U(p.user)).clone();
            let role = p.role.filter(|r| self.m.exists(E::R(*r)) && ue.roles.contains_key(r));
            let (eff, role_param) = match role {
                Some(r) => (self.m.eff_with(&ue, Some(&BTreeSet::from([r]))), Some(ent_name(E::R(r)))),
                None => (self.m.eff(p.user), None),
            };
            match target {
                Target::Main => who.push((ent_name(E::U(p.user)), eff, ue.grantees.allows(None), role_param)),
                Target::RoundTrip => {
                    // the copy p11_x<i> of the user, and a user p11_xp<j> that has only the copy of role j
                    who.push((format!("p11_x{}", p.user), eff, ue.grantees.allows(None), role_param));
                    let j = p.user % NROLES as u8;
                    if self.m.exists(E::R(j)) {
                        let mut v = Ent::new(true);
                        v.roles.insert(j, false);
                        who.push((format!("p11_xp{j}"), self.m.eff_of(&v), true, None));
                    }
                }
            }
            for (login, eff, grantees_tgt, role_param) in who {
            let Some(r) = self.render(p, &eff, grantees_tgt) else { continue };
            bump(&mut self.st.probes, p.kind.kind());
            for s in &r.pre {
                self.read(ch, s, "probe_setup_error")?;
            }
            let t0 = Instant::now();
            let mut params: Vec<(&str, &str)> = vec![("user", login.as_str()), ("password", PW)];
            if let Some(rp) = &role_param {
                params.push(("role", rp.as_str()));
                bump(&mut self.st.features, "probe_with_role");
            }
            let res = ch.q_with(&r.sql, &params);
            self.st.ms_probes += t0.elapsed().as_millis() as u64;
            let actual: Result<String, i32> = match &res {
                Ok(s) => Ok(s.trim().to_string()),
                Err(ChErr::Server { code: 497, .. }) => Err(497),
                Err(e) => {
                    let mut f = self.classify(ch, e, "probe_error", &r.sql);
                    f.sig = format!("{class}__probe_error__{}__{}", p.kind.kind(), msg_words(e.msg()));
                    if f.class == "probe_error" {
                        f.class = class.into();
                    }
                    f.script = self.probe_script(&login, &r, &format!("error {}", e.msg()));
                    return Err(f);
                }
            };
            let first_ok = actual.is_ok();
            // the follow-up as p11_tgt
            let mut actual = actual;
            let mut r = r;
            let login = login;
            let mut res = res;
            if let (Ok(_), Some((tsql, texp))) = (&actual, r.then.take()) {
                let rr = ch.q_with(&tsql, &[("user", TGT), ("password", PW)]);
                actual = match &rr {
                    Ok(v) => Ok(v.trim().to_string()),
                    Err(ChErr::Server { code: 497, .. }) => Err(497),
                    Err(e) => return Err(self.classify(ch, e, "probe_error", &tsql)),
                };
                res = rr;
                r.expect = texp;
                r.follow = Some(tsql);
            }
            if first_ok {
                for s in &r.post_ok {
                    self.read(ch, s, "probe_setup_error")?;
                }
            }
            for s in &r.post_always {
                self.read(ch, s, "probe_setup_error")?;
            }
            let outcome = match &actual {
                Ok(v) if matches!(r.expect, Expect::Value(_)) => format!("value_{v}"),
                Ok(_) => "allowed".to_string(),
                Err(_) => "denied".to_string(),
            };
            bump(&mut self.st.probe_outcomes, &outcome);
            let alt_hit = match (&r.alt, &actual) {
                (Some((v, sfx)), Ok(a)) if v == a => Some(*sfx),
                _ => None,
            };
            let mismatch = match (&r.expect, &actual) {
                (Expect::Allowed(true), Err(_)) => Some("denied_unexpectedly".to_string()),
                (Expect::Allowed(false), Ok(_)) => Some("allowed_unexpectedly".to_string()),
                (Expect::Value(v), Ok(a)) if v != a => Some(format!("value_{a}_expected_{v}")),
                (Expect::Value(_), Err(_)) => Some("denied_unexpectedly".to_string()),
                _ => None,
            };
            let mismatch = match (mismatch, alt_hit) {
                (Some(_), Some(sfx)) => Some(sfx.to_string()),
                (m, _) => m,
            };
            if let Some(mm) = mismatch {
                let exp = match &r.expect {
                    Expect::Allowed(b) => if *b { "allowed".to_string() } else { "ACCESS_DENIED".to_string() },
                    Expect::Value(v) => format!("result {v}"),
                };
                let act = match &actual {
                    Ok(s) => format!("ok: {s}"),
                    Err(_) => "ACCESS_DENIED".to_string(),
                };
                let msg = format!(
                    "probe as {login}: {}\nexpected {exp}, actual {act}\nmodel: enabled roles {:?}, admin roles {:?}\n{}",
                    r.sql,
                    eff.enabled,
                    eff.admin,
                    match &res {
                        Err(e) => e.msg().to_string(),
                        Ok(_) => String::new(),
                    }
                );
                return Err(Fail {
                    class: class.into(),
                    sig: format!("{class}__{}__{mm}", p.kind.sig()),
                    msg,
                    script: self.probe_script(&login, &r, &format!("expected {exp}, actual {act}{}", role_param.as_ref().map(|x| format!(" (session role {x}: SET ROLE {x} / HTTP parameter role={x})")).unwrap_or_default())),
                });
            }
            }
        }
        Ok(())
    }

    fn probe_script(&self, login: &str, r: &Rendered, what: &str) -> String {
        let mut s = self.script();
        s.push_str(&format!("-- failing probe after step {} ({}), as user {login} (password {PW}):\n", self.step, self.last_op));
        for p in &r.pre {
            s.push_str(&format!("{p};\n"));
        }
        s.push_str(&format!("EXECUTE AS {login} {};\n", r.sql));
        if let Some(f) = &r.follow {
            s.push_str(&format!("EXECUTE AS {TGT} {f};\n"));
        }
        s.push_str(&format!("-- or: clickhouse client --user {login} --password {PW} -q \"{}\"\n", r.sql));
        s.push_str(&format!("-- {what}\n"));
        s
    }

    /// property 2: SHOW CREATE USER/ROLE + SHOW GRANTS, executed for a fresh copy, give the same access
    pub fn roundtrip(&mut self, c: &Case) -> Result<(), Fail> {
        let Some(ch) = self.ch else { return Ok(()) };
        self.last_op = "roundtrip";
        bump(&mut self.st.features, "roundtrip");
        let mut stmts: Vec<String> = vec![];
        for i in 0..NUSERS as u8 {
            if !self.m.exists(E::U(i)) {
                continue;
            }
            let (from, to) = (format!("p11_u{i}"), format!("p11_x{i}"));
            let create = self.read(ch, &format!("SHOW CREATE USER {from}"), "roundtrip_show")?;
            let create = rename(create.trim(), &from, &to).replace("IDENTIFIED WITH plaintext_password", &format!("IDENTIFIED WITH plaintext_password BY '{PW}'"));
            stmts.push(create);
            for l in self.read(ch, &format!("SHOW GRANTS FOR {from}"), "roundtrip_show")?.lines() {
                stmts.push(rename(l, &from, &to));
            }
        }
        for j in 0..NROLES as u8 {
            if !self.m.exists(E::R(j)) {
                continue;
            }
            let (from, to) = (format!("p11_r{j}"), format!("p11_xr{j}"));
            let create = self.read(ch, &format!("SHOW CREATE ROLE {from}"), "roundtrip_show")?;
            stmts.push(rename(create.trim(), &from, &to));
            for l in self.read(ch, &format!("SHOW GRANTS FOR {from}"), "roundtrip_show")?.lines() {
                stmts.push(rename(l, &from, &to));
            }
            stmts.push(format!("CREATE USER p11_xp{j} IDENTIFIED WITH plaintext_password BY '{PW}'"));
            stmts.push(format!("GRANT {to} TO p11_xp{j}"));
        }
        self.log.push("-- round trip: SHOW CREATE USER/ROLE and SHOW GRANTS of each entity, renamed".into());
        for s in stmts {
            // SHOW output escapes nothing we generate, so the text is executable as is
            let s = s.replace("\\'", "'");
            self.exec(s).map_err(|mut f| {
                if f.class == "op_error" {
                    f.class = "roundtrip_replay".into();
                    f.sig = format!("roundtrip_replay_error__{}", f.sig.rsplit("__").next().unwrap_or("other"));
                }
                f
            })?;
        }
        self.check(c, Target::RoundTrip)
    }

    /// property 3: the stored entities and the SHOW statements parse and load on the previous release
    pub fn crossversion(&mut self, c: &Case) -> Result<(), Fail> {
        let (Some(ch), Some(prev)) = (self.ch, self.prev) else { return Ok(()) };
        self.last_op = "crossversion";
        bump(&mut self.st.features, "crossversion");
        let mut shows: Vec<String> = vec![];
        let mut ents: Vec<E> = vec![];
        for i in 0..NUSERS as u8 {
            if self.m.exists(E::U(i)) {
                ents.push(E::U(i));
            }
        }
        for j in 0..NROLES as u8 {
            if self.m.exists(E::R(j)) {
                ents.push(E::R(j));
            }
        }
        for e in &ents {
            let n = ent_name(*e);
            let kw = if matches!(e, E::U(_)) { "USER" } else { "ROLE" };
            // SHOW CREATE USER hides the password, which makes the statement incomplete: add one back
            let create = self.read(ch, &format!("SHOW CREATE {kw} {n}"), "xver_show")?.trim().to_string();
            shows.push(create.replace("IDENTIFIED WITH plaintext_password", &format!("IDENTIFIED WITH plaintext_password BY '{PW}'")));
            for l in self.read(ch, &format!("SHOW GRANTS FOR {n}"), "xver_show")?.lines() {
                shows.push(l.to_string());
            }
        }
        // b) the stored entities load on a server of the previous version
        let src = ch.server_dir().join("data/access");
        let dst = prev.ch.server_dir().join("data/access");
        let mut copied: Vec<(PathBuf, String)> = vec![];
        for f in std::fs::read_dir(&src).map_err(|e| self.harness_fail(&format!("read {}: {e}", src.display())))? {
            let p = f.unwrap().path();
            if p.extension().map(|x| x != "sql").unwrap_or(true) {
                continue;
            }
            let text = std::fs::read_to_string(&p).unwrap_or_default();
            if text.starts_with("ATTACH USER p11_") || text.starts_with("ATTACH ROLE p11_") {
                let to = dst.join(p.file_name().unwrap());
                std::fs::write(&to, &text).unwrap();
                copied.push((to, text));
            }
        }
        self.st.xver_files += copied.len() as u64;
        let res = self.xver_load(c, prev, &ents, &copied);
        for (p, _) in &copied {
            let _ = std::fs::remove_file(p);
        }
        let _ = prev.ch.q("SYSTEM RELOAD USERS");
        res?;
        // a) the SHOW statements parse with `clickhouse format` of the previous version
        if !format_ok(&prev.bin, &shows.join(";\n")) {
            for s in &shows {
                if !format_ok(&prev.bin, s) {
                    return Err(self.xver_fail("xver_parse_show", s, &format!("`clickhouse format` {} cannot parse a statement of SHOW GRANTS / SHOW CREATE", prev.bin.display())));
                }
            }
        }
        self.st.xver_statements += shows.len() as u64;
        Ok(())
    }

    fn xver_load(&mut self, _c: &Case, prev: &PrevServer, ents: &[E], copied: &[(PathBuf, String)]) -> Result<(), Fail> {
        prev.ch.ensure_prev();
        self.read(&prev.ch, "SYSTEM RELOAD USERS", "xver_reload")?;
        for e in ents {
            let n = ent_name(*e);
            if let Err(err) = prev.ch.q(&format!("SHOW GRANTS FOR {n}")) {
                if prev.ch.bug_signature(&err).is_some() {
                    return Err(self.classify(&prev.ch, &err, "xver", "SHOW GRANTS"));
                }
                let file = copied.iter().find(|(_, t)| t.contains(&format!(" {n} ")) || t.contains(&format!(" {n};"))).map(|(_, t)| t.clone()).unwrap_or_default();
                return Err(self.xver_fail("xver_load", &file, &format!("{n} is missing on the {} server after SYSTEM RELOAD USERS: {}", prev.bin.display(), err.msg())));
            }
        }
        // the loaded entities must mean on the previous version what the same statements mean there:
        // replay the operations on it under other names and compare SHOW GRANTS / SHOW CREATE (canonical forms)
        let replay: Vec<String> = self.log[..self.log_ops].iter().filter(|s| !s.starts_with("--")).map(|s| to_old_names(s)).collect();
        let mut supported = true;
        for s in &replay {
            if let Err(err) = prev.ch.q(s) {
                if prev.ch.bug_signature(&err).is_some() {
                    return Err(self.classify(&prev.ch, &err, "xver", s));
                }
                supported = false;
                break;
            }
        }
        let mut res = Ok(());
        if !supported {
            bump(&mut self.st.masked, "xver_replay_unsupported_by_previous_version");
        } else {
            'ents: for e in ents {
                let n = ent_name(*e);
                let kw = if matches!(e, E::U(_)) { "USER" } else { "ROLE" };
                for what in [format!("SHOW GRANTS FOR "), format!("SHOW CREATE {kw} ")] {
                    let a = prev.ch.q(&format!("{what}{n}")).unwrap_or_else(|e| e.msg().to_string());
                    let b = prev.ch.q(&format!("{what}{}", to_old_names(&n))).unwrap_or_else(|e| e.msg().to_string());
                    let b = from_old_names(&b);
                    if chdriver::sorted_lines(&a) != chdriver::sorted_lines(&b) {
                        let file = copied.iter().find(|(_, t)| t.contains(&format!(" {n} ")) || t.contains(&format!(" {n};"))).map(|(_, t)| t.clone()).unwrap_or_default();
                        let mut f = self.xver_fail("xver_load_mismatch", &file, &format!("{what}{n} on the {} server: loaded from the files of the new version:\n{a}\nthe same statements run on the previous version:\n{b}", prev.bin.display()));
                        if f.class != "masked" {
                            f.sig = format!("xver_load_mismatch__{}", if what.starts_with("SHOW GRANTS") { "grants" } else { "create" });
                        }
                        res = Err(f);
                        break 'ents;
                    }
                }
            }
        }
        let _ = prev.ch.q(&to_old_names(&cleanup_sql()[0]));
        let _ = prev.ch.q(&to_old_names(&cleanup_sql()[1]));
        res
    }

    fn harness_fail(&self, msg: &str) -> Fail {
        Fail { class: "harness".into(), sig: "harness_error".into(), msg: msg.into(), script: self.script() }
    }

    /// privilege names of a GRANT / REVOKE / ATTACH GRANT text that the previous version does not know
    fn unknown_privs(&self, text: &str) -> Vec<String> {
        let known = &self.prev.unwrap().known;
        let mut out = vec![];
        for stmt in text.split(";\n").flat_map(|s| s.lines()) {
            let s = stmt.trim().trim_start_matches("ATTACH ");
            let body = if let Some(r) = s.strip_prefix("GRANT ") {
                r
            } else if let Some(r) = s.strip_prefix("REVOKE ") {
                r.trim_start_matches("GRANT OPTION FOR ")
            } else {
                continue;
            };
            let Some(on) = body.find(" ON ") else { continue };
            for item in body[..on].split(", ") {
                let name = item.split('(').next().unwrap().trim().to_uppercase();
                if !name.is_empty() && !known.contains(&name) && !out.contains(&name) {
                    out.push(name);
                }
            }
        }
        out
    }

    /// classify a cross-version failure: intended forward incompatibility only when a newer privilege was named in the case
    fn xver_fail(&mut self, what: &str, text: &str, detail: &str) -> Fail {
        let unknown = self.unknown_privs(text);
        let named_new: Vec<&str> = self.named.iter().filter(|i| PRIVS[**i].new_in_27).map(|i| PRIVS[*i].name).collect();
        let mut script = self.script();
        script.push_str(&format!("-- then, on a server of the previous version, load the entity file (data/access/<uuid>.sql) or run:\n"));
        for l in text.lines() {
            script.push_str(&format!("--   {l}\n"));
        }
        let msg = format!("{detail}\nunknown privileges for the previous version: {unknown:?}\nprivileges named in the case that are newer: {named_new:?}\ntext:\n{text}");
        if !unknown.is_empty() && unknown.iter().all(|u| named_new.iter().any(|n| n.eq_ignore_ascii_case(u))) {
            return Fail { class: "masked".into(), sig: "xver_intended_newer_privilege_granted".into(), msg, script };
        }
        // the level of the statement that has an unknown privilege: ALL on *.* (with a revoke) or ALL on a database / table
        let global = text.lines().any(|l| !self.unknown_privs(l).is_empty() && l.contains(" ON *.* "));
        let origin = if unknown.is_empty() {
            "parse_error".to_string()
        } else if unknown.iter().all(|u| u.starts_with("ALTER ")) {
            "unknown_alter_privilege".to_string()
        } else if global {
            "unknown_privilege_from_all_global".to_string()
        } else {
            "unknown_privilege_from_all_db_or_table".to_string()
        };
        Fail { class: what.into(), sig: format!("{what}__{origin}"), msg, script }
    }
}

/// p11_u0 -> p11_ou0, p11_r1 -> p11_or1, p11_tgt -> p11_otgt (the names of the replay on the previous version)
pub fn to_old_names(s: &str) -> String {
    let mut out = s.to_string();
    for i in 0..NUSERS {
        out = rename(&out, &format!("p11_u{i}"), &format!("p11_ou{i}"));
    }
    for j in 0..NROLES {
        out = rename(&out, &format!("p11_r{j}"), &format!("p11_or{j}"));
    }
    rename(&out, TGT, "p11_otgt")
}
pub fn from_old_names(s: &str) -> String {
    let mut out = s.to_string();
    for i in 0..NUSERS {
        out = rename(&out, &format!("p11_ou{i}"), &format!("p11_u{i}"));
    }
    for j in 0..NROLES {
        out = rename(&out, &format!("p11_or{j}"), &format!("p11_r{j}"));
    }
    rename(&out, "p11_otgt", TGT)
}

pub enum Target {
    Main,
    RoundTrip,
}

pub fn decode(i: usize) -> (usize, usize, usize, usize) {
    let c = i % NC;
    let t = (i / NC) % NT;
    let d = (i / NC / NT) % NDB;
    let l = i / NC / NT / NDB;
    (l, d, t, c)
}

/// `clickhouse format --multiquery` of a binary accepts the text
pub fn format_ok(bin: &PathBuf, text: &str) -> bool {
    use std::io::Write;
    let mut child = match Command::new(bin).args(["format", "--multiquery"]).stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn() {
        Ok(c) => c,
        Err(_) => return true,
    };
    let _ = child.stdin.take().unwrap().write_all(text.as_bytes());
    child.wait().map(|s| s.success()).unwrap_or(true)
}

pub trait PrevExt {
    fn ensure_prev(&self);
}

impl PrevExt for Ch {
    /// start (or restart) the server of the previous version
    fn ensure_prev(&self) {
        if self.alive() {
            return;
        }
        let bin = std::env::var("CLICKHOUSE_PREV_BIN").unwrap_or_default();
        let st = Command::new(chdriver::srv_sh()).env("CLICKHOUSE_BIN", bin).args(["start", &self.n.to_string()]).status();
        assert!(matches!(st, Ok(s) if s.success()), "cannot start server {}", self.n);
    }
}

pub fn run_case(ch: Option<&Ch>, prev: Option<&PrevServer>, c: &Case, imp: &Implicit, st: &mut Stats) -> Result<Vec<String>, Fail> {
    st.cases += 1;
    let mut ex = Ex::new(ch, prev, c, imp, st);
    let r = (|| {
        ex.start(c)?;
        for (i, op) in c.ops.iter().enumerate() {
            ex.step = i + 1;
            ex.last_op = op.kind();
            bump(&mut ex.st.ops, op.kind());
            ex.apply(op, c)?;
        }
        ex.step += 1;
        ex.log_ops = ex.log.len();
        ex.last_op = "final_check";
        ex.check(c, Target::Main)?;
        if c.rt {
            ex.roundtrip(c)?;
        }
        if c.xver && prev.is_some() {
            ex.crossversion(c)?;
        }
        Ok(())
    })();
    let log = ex.log.clone();
    ex.finish();
    r.map(|_| log)
}

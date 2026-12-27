//! The reference model of ClickHouse access control for a well-chosen subset of privileges.
//!
//! Source of truth: `src/Access/Common/AccessType.h` (the hierarchy and the levels, copied below),
//! `docs/reference/statements/grant.mdx` and `revoke.mdx` (grants, partial revokes, wildcards, grant
//! option, admin option, SHOW implicit grants), and `ContextAccess::addImplicitAccessRights` for the
//! implicit grants the docs only describe in words.
//!
//! The rights of an entity are a set of points `(leaf privilege, database, table, column)` over a
//! finite universe of names. `<other>` stands for every name that is never mentioned in a grant, so
//! a grant on `db.*` covers it and a grant on `db.t1` does not: this makes a table-level check
//! ("all columns of the table") and a database-level check exact for the names the harness uses.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// real names first, then names that only wildcards reach (`p11_dbx`, `t1x`, ...), then `<other>`
pub const DBS: [&str; 5] = ["p11_db1", "p11_db2", "p11_dbx", "p11_db1x", "<other>"];
pub const TABLES: [&str; 8] = ["t1", "t2", "u1", "d1", "tc", "t1x", "ux", "<other>"];
pub const COLS: [&str; 4] = ["a", "b", "z", "<other>"];
pub const NDB: usize = DBS.len();
pub const NT: usize = TABLES.len();
pub const NC: usize = COLS.len();
/// real (existing) databases, tables (MergeTree with columns a, b), dictionary, create/drop probe name
pub const REAL_DBS: [u8; 2] = [0, 1];
pub const REAL_TABLES: [u8; 3] = [0, 1, 2];
pub const DICT: u8 = 3;
pub const TC: u8 = 4;
/// prefixes of wildcard grants `p11_db*.*` / `db.t*`
pub const DB_PREFIXES: [&str; 2] = ["p11_db", "p11_db1"];
pub const TAB_PREFIXES: [&str; 3] = ["t", "t1", "u"];

pub fn db_matches_prefix(d: usize, p: &str) -> bool {
    d < NDB - 1 && DBS[d].starts_with(p)
}
pub fn table_matches_prefix(t: usize, p: &str) -> bool {
    t < NT - 1 && TABLES[t].starts_with(p)
}

/// level of a leaf privilege (VIEW and DICTIONARY are table level)
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Lv {
    Global = 0,
    Db = 1,
    Table = 2,
    Column = 3,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Leaf(Lv),
    /// a table-level leaf whose node type is DICTIONARY (for the SHOW DICTIONARIES implicit grant)
    DictLeaf,
    Group,
}

pub struct Priv {
    /// SQL name
    pub name: &'static str,
    pub kind: Kind,
    pub parent: &'static str,
    /// exists in 26.6 too (all of them except the ones marked new)
    pub new_in_27: bool,
}

const fn leaf(name: &'static str, lv: Lv, parent: &'static str) -> Priv {
    Priv { name, kind: Kind::Leaf(lv), parent, new_in_27: false }
}
const fn newleaf(name: &'static str, lv: Lv, parent: &'static str) -> Priv {
    Priv { name, kind: Kind::Leaf(lv), parent, new_in_27: true }
}
const fn dleaf(name: &'static str, parent: &'static str) -> Priv {
    Priv { name, kind: Kind::DictLeaf, parent, new_in_27: false }
}
const fn group(name: &'static str, parent: &'static str) -> Priv {
    Priv { name, kind: Kind::Group, parent, new_in_27: false }
}

use Lv::*;
/// Copied from `src/Access/Common/AccessType.h` (master 2026-12-17): the subtrees SHOW, ALTER, CREATE,
/// DROP and a few leaves. `<other>` is a pseudo leaf: every privilege of `ALL` that is not modeled.
/// `ROLE_ADMIN` is in `ACCESS_MANAGEMENT`, which the harness never grants by name, so its parent is `ALL` here.
pub static PRIVS: &[Priv] = &[
    leaf("SHOW DATABASES", Db, "SHOW"),
    leaf("SHOW TABLES", Table, "SHOW"),
    leaf("SHOW COLUMNS", Column, "SHOW"),
    dleaf("SHOW DICTIONARIES", "SHOW"),
    group("SHOW", "ALL"),
    leaf("SELECT", Column, "ALL"),
    leaf("INSERT", Column, "ALL"),
    leaf("ALTER UPDATE", Column, "ALTER TABLE"),
    leaf("ALTER DELETE", Column, "ALTER TABLE"),
    leaf("ALTER ADD COLUMN", Column, "ALTER COLUMN"),
    leaf("ALTER MODIFY COLUMN", Column, "ALTER COLUMN"),
    leaf("ALTER DROP COLUMN", Column, "ALTER COLUMN"),
    leaf("ALTER COMMENT COLUMN", Column, "ALTER COLUMN"),
    leaf("ALTER CLEAR COLUMN", Column, "ALTER COLUMN"),
    leaf("ALTER RENAME COLUMN", Column, "ALTER COLUMN"),
    leaf("ALTER MATERIALIZE COLUMN", Column, "ALTER COLUMN"),
    group("ALTER COLUMN", "ALTER TABLE"),
    leaf("ALTER MODIFY COMMENT", Table, "ALTER TABLE"),
    leaf("ALTER MODIFY DATABASE COMMENT", Db, "ALTER DATABASE"),
    leaf("ALTER ORDER BY", Table, "ALTER INDEX"),
    leaf("ALTER SAMPLE BY", Table, "ALTER INDEX"),
    leaf("ALTER ADD INDEX", Table, "ALTER INDEX"),
    leaf("ALTER DROP INDEX", Table, "ALTER INDEX"),
    leaf("ALTER MATERIALIZE INDEX", Table, "ALTER INDEX"),
    leaf("ALTER CLEAR INDEX", Table, "ALTER INDEX"),
    group("ALTER INDEX", "ALTER TABLE"),
    leaf("ALTER ADD STATISTICS", Table, "ALTER STATISTICS"),
    leaf("ALTER DROP STATISTICS", Table, "ALTER STATISTICS"),
    leaf("ALTER MODIFY STATISTICS", Table, "ALTER STATISTICS"),
    leaf("ALTER MATERIALIZE STATISTICS", Table, "ALTER STATISTICS"),
    group("ALTER STATISTICS", "ALTER TABLE"),
    leaf("ALTER ADD PROJECTION", Table, "ALTER PROJECTION"),
    leaf("ALTER DROP PROJECTION", Table, "ALTER PROJECTION"),
    newleaf("ALTER MODIFY PROJECTION", Table, "ALTER PROJECTION"),
    leaf("ALTER MATERIALIZE PROJECTION", Table, "ALTER PROJECTION"),
    leaf("ALTER CLEAR PROJECTION", Table, "ALTER PROJECTION"),
    group("ALTER PROJECTION", "ALTER TABLE"),
    leaf("ALTER ADD CONSTRAINT", Table, "ALTER CONSTRAINT"),
    leaf("ALTER DROP CONSTRAINT", Table, "ALTER CONSTRAINT"),
    newleaf("ALTER MODIFY CONSTRAINT", Table, "ALTER CONSTRAINT"),
    group("ALTER CONSTRAINT", "ALTER TABLE"),
    leaf("ALTER TTL", Table, "ALTER TABLE"),
    leaf("ALTER MATERIALIZE TTL", Table, "ALTER TABLE"),
    leaf("ALTER REWRITE PARTS", Table, "ALTER TABLE"),
    leaf("ALTER SETTINGS", Table, "ALTER TABLE"),
    leaf("ALTER MOVE PARTITION", Table, "ALTER TABLE"),
    leaf("ALTER FETCH PARTITION", Table, "ALTER TABLE"),
    leaf("ALTER FREEZE PARTITION", Table, "ALTER TABLE"),
    leaf("ALTER UNLOCK SNAPSHOT", Table, "ALTER TABLE"),
    leaf("ALTER EXECUTE", Table, "ALTER TABLE"),
    leaf("ALTER DATABASE SETTINGS", Db, "ALTER DATABASE"),
    group("ALTER TABLE", "ALTER"),
    group("ALTER DATABASE", "ALTER"),
    leaf("ALTER VIEW MODIFY QUERY", Table, "ALTER VIEW"),
    leaf("ALTER VIEW MODIFY REFRESH", Table, "ALTER VIEW"),
    leaf("ALTER VIEW MODIFY SQL SECURITY", Table, "ALTER VIEW"),
    group("ALTER VIEW", "ALTER"),
    group("ALTER", "ALL"),
    leaf("CREATE DATABASE", Db, "CREATE"),
    leaf("CREATE TABLE", Table, "CREATE"),
    leaf("CREATE VIEW", Table, "CREATE"),
    dleaf("CREATE DICTIONARY", "CREATE"),
    leaf("CREATE TEMPORARY TABLE", Global, "CREATE ARBITRARY TEMPORARY TABLE"),
    leaf("CREATE ARBITRARY TEMPORARY TABLE", Global, "CREATE"),
    leaf("CREATE TEMPORARY VIEW", Global, "CREATE"),
    leaf("CREATE FUNCTION", Global, "CREATE"),
    group("CREATE", "ALL"),
    leaf("DROP DATABASE", Db, "DROP"),
    leaf("DROP TABLE", Table, "DROP"),
    leaf("DROP VIEW", Table, "DROP"),
    dleaf("DROP DICTIONARY", "DROP"),
    leaf("DROP FUNCTION", Global, "DROP"),
    group("DROP", "ALL"),
    leaf("TRUNCATE", Table, "ALL"),
    leaf("OPTIMIZE", Table, "ALL"),
    dleaf("dictGet", "ALL"),
    leaf("ROLE ADMIN", Global, "ALL"),
    leaf("<other>", Column, "ALL"),
    group("ALL", "NONE"),
];

pub fn priv_index(name: &str) -> usize {
    PRIVS.iter().position(|p| p.name == name).unwrap_or_else(|| panic!("unknown privilege {name}"))
}

pub fn is_leaf(i: usize) -> bool {
    PRIVS[i].kind != Kind::Group
}

pub fn leaf_lv(i: usize) -> Lv {
    match PRIVS[i].kind {
        Kind::Leaf(l) => l,
        Kind::DictLeaf => Table,
        Kind::Group => panic!("group"),
    }
}

/// is `a` equal to or under `g`
pub fn under(mut a: usize, g: usize) -> bool {
    for _ in 0..10 {
        if a == g {
            return true;
        }
        let p = PRIVS[a].parent;
        if p == "NONE" {
            return false;
        }
        a = priv_index(p);
    }
    false
}

/// the leaves of a named privilege (a leaf with children, like `CREATE ARBITRARY TEMPORARY TABLE`, includes them)
pub fn expand(p: usize) -> Vec<usize> {
    (0..PRIVS.len()).filter(|&l| is_leaf(l) && under(l, p)).collect()
}

/// lowest level a named privilege can be granted on (Global = only `*.*`, Column = also on columns)
pub fn max_level(p: usize) -> Lv {
    expand(p).into_iter().map(leaf_lv).max().unwrap_or(Global)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Scope {
    Global,
    Db(u8),
    /// `p11_db*.*`: index into DB_PREFIXES
    DbPrefix(u8),
    Table(u8, u8),
    /// `db.t*`: index into TAB_PREFIXES
    TablePrefix(u8, u8),
    Cols(u8, u8, Vec<u8>),
}

impl Scope {
    pub fn level(&self) -> Lv {
        match self {
            Scope::Global => Global,
            Scope::Db(_) | Scope::DbPrefix(_) => Db,
            Scope::Table(..) | Scope::TablePrefix(..) => Table,
            Scope::Cols(..) => Column,
        }
    }
    pub fn on_sql(&self) -> String {
        match self {
            Scope::Global => "*.*".into(),
            Scope::Db(d) => format!("{}.*", DBS[*d as usize]),
            Scope::DbPrefix(p) => format!("{}*.*", DB_PREFIXES[*p as usize]),
            Scope::Table(d, t) | Scope::Cols(d, t, _) => format!("{}.{}", DBS[*d as usize], TABLES[*t as usize]),
            Scope::TablePrefix(d, p) => format!("{}.{}*", DBS[*d as usize], TAB_PREFIXES[*p as usize]),
        }
    }
    pub fn cols_sql(&self) -> String {
        match self {
            Scope::Cols(_, _, cs) => format!("({})", cs.iter().map(|c| COLS[*c as usize]).collect::<Vec<_>>().join(", ")),
            _ => String::new(),
        }
    }
    /// does the scope cover a point (with dimensions unused by the leaf level set to 0)
    pub fn covers(&self, lv: Lv, d: usize, t: usize, c: usize) -> bool {
        let db_ok = |sd: u8| lv >= Db && d == sd as usize;
        match self {
            Scope::Global => true,
            Scope::Db(sd) => db_ok(*sd),
            Scope::DbPrefix(p) => lv >= Db && db_matches_prefix(d, DB_PREFIXES[*p as usize]),
            Scope::Table(sd, st) => db_ok(*sd) && lv >= Table && t == *st as usize,
            Scope::TablePrefix(sd, p) => db_ok(*sd) && lv >= Table && table_matches_prefix(t, TAB_PREFIXES[*p as usize]),
            Scope::Cols(sd, st, cs) => db_ok(*sd) && lv >= Table && t == *st as usize && lv == Column && cs.contains(&(c as u8)),
        }
    }
    /// names of objects the scope mentions (for focusing probes)
    pub fn objects(&self) -> Vec<(u8, u8)> {
        match self {
            Scope::Global => vec![],
            Scope::Db(d) => REAL_TABLES.iter().map(|t| (*d, *t)).collect(),
            Scope::DbPrefix(_) => vec![],
            Scope::Table(d, t) | Scope::Cols(d, t, _) => vec![(*d, *t)],
            Scope::TablePrefix(d, _) => REAL_TABLES.iter().map(|t| (*d, *t)).collect(),
        }
    }
}

pub fn point(l: usize, d: usize, t: usize, c: usize) -> usize {
    ((l * NDB + d) * NT + t) * NC + c
}
pub fn npoints() -> usize {
    PRIVS.len() * NDB * NT * NC
}

/// all points of a leaf
pub fn leaf_points(l: usize) -> Vec<(usize, usize, usize)> {
    let lv = leaf_lv(l);
    let mut v = vec![];
    let nd = if lv >= Db { NDB } else { 1 };
    let nt = if lv >= Table { NT } else { 1 };
    let nc = if lv >= Column { NC } else { 1 };
    for d in 0..nd {
        for t in 0..nt {
            for c in 0..nc {
                v.push((d, t, c));
            }
        }
    }
    v
}

/// the points a named privilege grants on a scope (leaves that cannot be granted on the scope level are skipped,
/// as the server does for groups; the generator never names a leaf on a level it cannot be granted on)
pub fn scope_points(p: usize, s: &Scope) -> Vec<usize> {
    let mut out = vec![];
    for l in expand(p) {
        let lv = leaf_lv(l);
        if lv < s.level() {
            continue;
        }
        for (d, t, c) in leaf_points(l) {
            if s.covers(lv, d, t, c) {
                out.push(point(l, d, t, c));
            }
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DefRoles {
    All,
    AllExcept(BTreeSet<u8>),
    List(BTreeSet<u8>),
}

impl DefRoles {
    pub fn matches(&self, r: u8) -> bool {
        match self {
            DefRoles::All => true,
            DefRoles::AllExcept(s) => !s.contains(&r),
            DefRoles::List(s) => s.contains(&r),
        }
    }
}

/// a grantee named in GRANTEES: `p11_tgt` (None) or a generated user
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Gr {
    Any,
    None,
    Only(Option<u8>),
    AnyExcept(Option<u8>),
}

impl Gr {
    /// may a user with these GRANTEES grant to `e` (None = p11_tgt)
    pub fn allows(&self, e: Option<E>) -> bool {
        let is = |x: &Option<u8>| match (x, e) {
            (None, None) => true,
            (Some(u), Some(E::U(v))) => *u == v,
            _ => false,
        };
        match self {
            Gr::Any => true,
            Gr::None => false,
            Gr::Only(x) => is(x),
            Gr::AnyExcept(x) => !is(x),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Ent {
    pub exists: bool,
    pub p: Vec<bool>,
    pub g: Vec<bool>,
    /// granted roles -> with admin option
    pub roles: BTreeMap<u8, bool>,
    pub default: DefRoles,
    /// `GRANTEES` of a user
    pub grantees: Gr,
}

impl Ent {
    pub fn new(exists: bool) -> Ent {
        Ent { exists, p: vec![false; npoints()], g: vec![false; npoints()], roles: BTreeMap::new(), default: DefRoles::All, grantees: Gr::Any }
    }
}

pub const NUSERS: usize = 4;
pub const NROLES: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum E {
    U(u8),
    R(u8),
}

pub fn ent_name(e: E) -> String {
    match e {
        E::U(i) => format!("p11_u{i}"),
        E::R(i) => format!("p11_r{i}"),
    }
}

#[derive(Clone, Debug)]
pub struct Model {
    pub users: Vec<Ent>,
    pub roles: Vec<Ent>,
}

/// effective access of a user
pub struct Eff {
    pub p: Vec<bool>,
    pub g: Vec<bool>,
    pub admin: BTreeSet<u8>,
    pub enabled: BTreeSet<u8>,
}

impl Model {
    pub fn new(nusers: usize, nroles: usize) -> Model {
        Model {
            users: (0..NUSERS).map(|i| Ent::new(i < nusers)).collect(),
            roles: (0..NROLES).map(|i| Ent::new(i < nroles)).collect(),
        }
    }
    pub fn ent(&mut self, e: E) -> &mut Ent {
        match e {
            E::U(i) => &mut self.users[i as usize],
            E::R(i) => &mut self.roles[i as usize],
        }
    }
    pub fn get(&self, e: E) -> &Ent {
        match e {
            E::U(i) => &self.users[i as usize],
            E::R(i) => &self.roles[i as usize],
        }
    }
    pub fn exists(&self, e: E) -> bool {
        match e {
            E::U(i) => (i as usize) < NUSERS && self.users[i as usize].exists,
            E::R(i) => (i as usize) < NROLES && self.roles[i as usize].exists,
        }
    }

    pub fn grant(&mut self, e: E, pts: &[usize], go: bool) {
        let x = self.ent(e);
        for &i in pts {
            x.p[i] = true;
            if go {
                x.g[i] = true;
            }
        }
    }
    pub fn revoke(&mut self, e: E, pts: &[usize], go_only: bool) {
        let x = self.ent(e);
        for &i in pts {
            x.g[i] = false;
            if !go_only {
                x.p[i] = false;
            }
        }
    }
    pub fn replace_privs(&mut self, e: E) {
        let x = self.ent(e);
        x.p.iter_mut().for_each(|b| *b = false);
        x.g.iter_mut().for_each(|b| *b = false);
    }
    pub fn grant_role(&mut self, e: E, r: u8, admin: bool) {
        let x = self.ent(e);
        let a = x.roles.entry(r).or_insert(false);
        *a |= admin;
    }
    /// REVOKE role: the server also removes it from the explicit list of default roles (not from ALL EXCEPT)
    pub fn revoke_role(&mut self, e: E, r: u8, admin_only: bool) {
        let x = self.ent(e);
        if admin_only {
            if let Some(a) = x.roles.get_mut(&r) {
                *a = false;
            }
        } else {
            x.roles.remove(&r);
            if let DefRoles::List(s) = &mut x.default {
                s.remove(&r);
            }
        }
    }
    pub fn drop_role(&mut self, r: u8) {
        self.roles[r as usize] = Ent::new(false);
        for x in self.users.iter_mut().chain(self.roles.iter_mut()) {
            x.roles.remove(&r);
            match &mut x.default {
                DefRoles::List(s) | DefRoles::AllExcept(s) => {
                    s.remove(&r);
                }
                DefRoles::All => {}
            }
        }
    }

    /// effective access of a user given its own entity (it may be a virtual one, for the round trip of a role)
    pub fn eff_of(&self, u: &Ent) -> Eff {
        self.eff_with(u, None)
    }
    /// with `current`, the roles of the session are these (`SET ROLE`, the `role` HTTP parameter) instead of the default roles
    pub fn eff_with(&self, u: &Ent, current: Option<&BTreeSet<u8>>) -> Eff {
        let mut p = u.p.clone();
        let mut g = u.g.clone();
        let mut enabled = BTreeSet::new();
        let mut admin = BTreeSet::new();
        // current roles: granted and default; the admin option of a current role counts
        let mut stack: Vec<(u8, bool)> = vec![];
        for (&r, &a) in &u.roles {
            let on = match current {
                Some(c) => c.contains(&r),
                None => u.default.matches(r),
            };
            if self.roles[r as usize].exists && on {
                stack.push((r, a));
            }
        }
        // collectRoles: roles granted to enabled roles are enabled, with their admin option
        while let Some((r, a)) = stack.pop() {
            if a {
                admin.insert(r);
            }
            if !enabled.insert(r) {
                continue;
            }
            let x = &self.roles[r as usize];
            for i in 0..p.len() {
                p[i] |= x.p[i];
                g[i] |= x.g[i];
            }
            for (&r2, &a2) in &x.roles {
                if self.roles[r2 as usize].exists {
                    stack.push((r2, a2));
                }
            }
        }
        Eff { p, g, admin, enabled }
    }
    pub fn eff(&self, u: u8) -> Eff {
        self.eff_of(&self.users[u as usize])
    }
}

/// Holding a point, with the implicit grants of `ContextAccess::addImplicitAccessRights`:
/// - any column privilege => SHOW COLUMNS on the column; any privilege on a table or its columns => SHOW TABLES;
///   any dictionary privilege => SHOW DICTIONARIES; any privilege on a database or below => SHOW DATABASES
///   (docs: "A user has the SHOW privilege if it has any other privilege concerning the specified table,
///   dictionary or database");
/// - CREATE TABLE => CREATE VIEW, DROP TABLE => DROP VIEW, ALTER TABLE (all of it) => ALTER VIEW;
/// - CREATE TABLE anywhere => CREATE [ARBITRARY] TEMPORARY TABLE, CREATE VIEW anywhere => CREATE TEMPORARY VIEW;
/// - ALTER TTL => ALTER MATERIALIZE TTL; ALTER DELETE and SELECT on a table => ALTER MOVE PARTITION.
pub struct Implicit {
    show_databases: usize,
    show_tables: usize,
    show_columns: usize,
    show_dictionaries: usize,
    create_table: usize,
    create_view: usize,
    drop_table: usize,
    drop_view: usize,
    alter_table: usize,
    alter_view: usize,
    create_tmp: usize,
    create_arb_tmp: usize,
    create_tmp_view: usize,
    alter_ttl: usize,
    alter_mat_ttl: usize,
    alter_delete: usize,
    select: usize,
    move_partition: usize,
}

impl Implicit {
    pub fn new() -> Implicit {
        Implicit {
            show_databases: priv_index("SHOW DATABASES"),
            show_tables: priv_index("SHOW TABLES"),
            show_columns: priv_index("SHOW COLUMNS"),
            show_dictionaries: priv_index("SHOW DICTIONARIES"),
            create_table: priv_index("CREATE TABLE"),
            create_view: priv_index("CREATE VIEW"),
            drop_table: priv_index("DROP TABLE"),
            drop_view: priv_index("DROP VIEW"),
            alter_table: priv_index("ALTER TABLE"),
            alter_view: priv_index("ALTER VIEW"),
            create_tmp: priv_index("CREATE TEMPORARY TABLE"),
            create_arb_tmp: priv_index("CREATE ARBITRARY TEMPORARY TABLE"),
            create_tmp_view: priv_index("CREATE TEMPORARY VIEW"),
            alter_ttl: priv_index("ALTER TTL"),
            alter_mat_ttl: priv_index("ALTER MATERIALIZE TTL"),
            alter_delete: priv_index("ALTER DELETE"),
            select: priv_index("SELECT"),
            move_partition: priv_index("ALTER MOVE PARTITION"),
        }
    }

    fn any_leaf(&self, p: &[bool], pred: impl Fn(usize) -> bool, d: Option<usize>, t: Option<usize>, c: Option<usize>) -> bool {
        for l in 0..PRIVS.len() {
            if !is_leaf(l) || !pred(l) {
                continue;
            }
            for (pd, pt, pc) in leaf_points(l) {
                let lv = leaf_lv(l);
                if let Some(d) = d {
                    if lv < Db || pd != d {
                        continue;
                    }
                }
                if let Some(t) = t {
                    if lv < Table || pt != t {
                        continue;
                    }
                }
                if let Some(c) = c {
                    if lv < Column || pc != c {
                        continue;
                    }
                }
                if p[point(l, pd, pt, pc)] {
                    return true;
                }
            }
        }
        false
    }

    /// does `p` (explicit grants) give the point, explicitly or implicitly
    pub fn holds(&self, p: &[bool], l: usize, d: usize, t: usize, c: usize) -> bool {
        if p[point(l, d, t, c)] {
            return true;
        }
        let all_cols = |l2: usize| (0..NC).all(|c2| p[point(l2, d, t, c2)]);
        if l == self.show_columns {
            return self.any_leaf(p, |l2| leaf_lv(l2) == Column, Some(d), Some(t), Some(c));
        }
        if l == self.show_tables {
            // table, view and column flags; not dictionary flags (`AccessFlags::allTableFlags`)
            return self.any_leaf(p, |l2| leaf_lv(l2) >= Table && PRIVS[l2].kind != Kind::DictLeaf, Some(d), Some(t), None);
        }
        if l == self.show_dictionaries {
            return self.any_leaf(p, |l2| PRIVS[l2].kind == Kind::DictLeaf, Some(d), Some(t), None);
        }
        if l == self.show_databases {
            return self.any_leaf(p, |l2| leaf_lv(l2) >= Db, Some(d), None, None);
        }
        if l == self.create_view {
            return p[point(self.create_table, d, t, 0)];
        }
        if l == self.drop_view {
            return p[point(self.drop_table, d, t, 0)];
        }
        if under(l, self.alter_view) {
            return expand(self.alter_table).into_iter().all(|l2| if leaf_lv(l2) == Column { all_cols(l2) } else { p[point(l2, d, t, 0)] });
        }
        if l == self.create_tmp || l == self.create_arb_tmp {
            return self.any_leaf(p, |l2| l2 == self.create_table, None, None, None);
        }
        if l == self.create_tmp_view {
            return self.any_leaf(p, |l2| l2 == self.create_view, None, None, None);
        }
        if l == self.alter_mat_ttl {
            return p[point(self.alter_ttl, d, t, 0)];
        }
        if l == self.move_partition {
            return all_cols(self.alter_delete) && all_cols(self.select);
        }
        false
    }
}

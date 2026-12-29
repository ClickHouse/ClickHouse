//! A case: how many users and roles exist, a sequence of abstract access-control operations, the probes
//! that check the effective access of the users, and which extra properties run (round trip, cross-version).
//! Operations name users and roles by index; when one does not exist at that point (dropped, or removed by
//! the shrinker) the renderer leaves it out, so every subsequence of a case is valid.
use crate::model::*;
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PS {
    /// privilege index into PRIVS
    pub p: u8,
    pub scope: Scope,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DefSpec {
    All,
    None,
    List(Vec<u8>),
    AllExcept(Vec<u8>),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum GSpec {
    Any,
    None,
    /// GRANTEES p11_tgt
    Tgt,
    /// GRANTEES <another user>
    Other,
    AnyExceptTgt,
    AnyExceptOther,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Check,
    /// GRANT p1 ON s1, p2 ON s2 TO ... (one scope when `same_scope`)
    Grant { items: Vec<PS>, to: Vec<E>, go: bool, replace: bool, current_grants: bool },
    Revoke { items: Vec<PS>, from: Vec<E>, go_only: bool },
    GrantRole { roles: Vec<u8>, to: Vec<E>, admin: bool, replace: bool },
    RevokeRole { roles: Vec<u8>, from: Vec<E>, admin_only: bool },
    SetDefault { user: u8, spec: DefSpec, via_alter: bool },
    /// ALTER USER u GRANTEES ...
    SetGrantees { user: u8, spec: GSpec },
    /// GRANT / REVOKE run as a generated user (delegation with the grant option)
    GrantAs { by: u8, items: Vec<PS>, to: Vec<E>, go: bool },
    RevokeAs { by: u8, items: Vec<PS>, from: Vec<E>, go_only: bool },
    /// GRANT role run as a generated user (admin option)
    GrantRoleAs { by: u8, roles: Vec<u8>, to: Vec<E>, admin: bool },
    DropRole(u8),
    CreateRole(u8),
    /// ALTER ROLE r RENAME TO r_tmp, and back: grants refer to roles by id
    RenameRole(u8),
}

impl Op {
    pub fn kind(&self) -> &'static str {
        match self {
            Op::Check => "check",
            Op::Grant { .. } => "grant",
            Op::Revoke { .. } => "revoke",
            Op::GrantRole { .. } => "grant_role",
            Op::RevokeRole { .. } => "revoke_role",
            Op::SetDefault { .. } => "set_default_role",
            Op::SetGrantees { .. } => "set_grantees",
            Op::GrantAs { .. } => "grant_as_user",
            Op::RevokeAs { .. } => "revoke_as_user",
            Op::GrantRoleAs { .. } => "grant_role_as_user",
            Op::DropRole(_) => "drop_role",
            Op::CreateRole(_) => "create_role",
            Op::RenameRole(_) => "rename_role",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum PK {
    /// SELECT a / SELECT a, b / SELECT count()
    Select(Vec<u8>),
    Count,
    Insert(Vec<u8>),
    Update(u8),
    AlterDelete,
    LwDelete,
    AddColumn(u8),
    /// DROP COLUMN IF EXISTS z (2) or q (3 = <other>)
    DropColumn(u8),
    CommentColumn(u8),
    ModifyComment,
    Truncate,
    Optimize,
    ShowCreate,
    ExistsTable,
    CreateTc,
    DropTc,
    DictGet,
    VisTable,
    VisColumn(u8),
    VisDb,
    CheckGrant(PS),
    /// GRANT ... TO p11_tgt as the user (grant option)
    GrantTo(PS),
    /// GRANT role TO p11_tgt as the user (admin option)
    GrantRoleTo(u8),
    /// REVOKE ... FROM p11_tgt as the user: p11_tgt has nothing, so it needs no grant option (only GRANTEES)
    RevokeFrom(PS),
    RevokeRoleFrom(u8),
    /// GRANT CURRENT GRANTS(p ON s) TO p11_tgt as the user, then CHECK GRANT as p11_tgt
    CurrentGrantsTo(PS, PS),
}

fn ps_class(ps: &PS) -> String {
    let p = match PRIVS[ps.p as usize].name {
        "ALL" => "all",
        _ if PRIVS[ps.p as usize].kind == crate::model::Kind::Group => "group",
        _ => "leaf",
    };
    let s = match ps.scope {
        Scope::Global => "global",
        Scope::Db(_) => "db",
        Scope::DbPrefix(_) | Scope::TablePrefix(..) => "wildcard",
        Scope::Table(..) => "table",
        Scope::Cols(..) => "column",
    };
    format!("{p}_{s}")
}

impl PK {
    /// the kind plus, for grant probes, the class of privilege and scope (low cardinality, for signatures)
    pub fn sig(&self) -> String {
        match self {
            PK::CheckGrant(ps) | PK::GrantTo(ps) | PK::RevokeFrom(ps) => format!("{}_{}", self.kind(), ps_class(ps)),
            PK::CurrentGrantsTo(ps, _) => format!("{}_{}", self.kind(), ps_class(ps)),
            _ => self.kind().to_string(),
        }
    }
    pub fn kind(&self) -> &'static str {
        match self {
            PK::Select(c) if c.len() > 1 => "select_cols",
            PK::Select(_) => "select_col",
            PK::Count => "select_count",
            PK::Insert(_) => "insert",
            PK::Update(_) => "alter_update",
            PK::AlterDelete => "alter_delete",
            PK::LwDelete => "lightweight_delete",
            PK::AddColumn(_) => "add_column",
            PK::DropColumn(_) => "drop_column",
            PK::CommentColumn(_) => "comment_column",
            PK::ModifyComment => "modify_comment",
            PK::Truncate => "truncate",
            PK::Optimize => "optimize",
            PK::ShowCreate => "show_create_table",
            PK::ExistsTable => "exists_table",
            PK::CreateTc => "create_table",
            PK::DropTc => "drop_table",
            PK::DictGet => "dictget",
            PK::VisTable => "visible_table",
            PK::VisColumn(_) => "visible_column",
            PK::VisDb => "visible_database",
            PK::CheckGrant(_) => "check_grant",
            PK::GrantTo(_) => "grant_option",
            PK::GrantRoleTo(_) => "admin_option",
            PK::RevokeFrom(_) => "revoke_as_user",
            PK::RevokeRoleFrom(_) => "revoke_role_as_user",
            PK::CurrentGrantsTo(..) => "current_grants_as_user",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Probe {
    pub user: u8,
    /// run with the `role` HTTP parameter (the session's current role) when the role is granted then
    #[serde(default)]
    pub role: Option<u8>,
    pub db: u8,
    pub t: u8,
    pub kind: PK,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub nusers: u8,
    pub nroles: u8,
    pub ops: Vec<Op>,
    pub probes: Vec<Probe>,
    /// round trip of SHOW GRANTS / SHOW CREATE
    pub rt: bool,
    /// cross-version load on the previous release
    pub xver: bool,
}

/// the privileges the generator names most often
const COMMON: &[&str] = &[
    "SELECT", "INSERT", "ALTER UPDATE", "ALTER DELETE", "ALTER ADD COLUMN", "ALTER DROP COLUMN", "ALTER COMMENT COLUMN",
    "ALTER MODIFY COMMENT", "CREATE TABLE", "DROP TABLE", "TRUNCATE", "OPTIMIZE", "SHOW TABLES", "SHOW COLUMNS", "dictGet",
    "ALL", "ALTER", "ALTER TABLE", "ALTER COLUMN", "CREATE", "DROP", "SHOW", "ROLE ADMIN", "CREATE DATABASE", "SHOW DATABASES",
];

fn gen_scope(g: &mut Source) -> Scope {
    let d = *g.pick(&REAL_DBS);
    match *g.weighted(&[(2, 0u8), (4, 1), (1, 2), (6, 3), (2, 4), (4, 5), (1, 6)]) {
        0 => Scope::Global,
        // names that exist only for wildcards: p11_dbx, p11_db1x, t1x, ux
        6 => match g.int(0u8..=2) {
            0 => Scope::Db(g.int(2u8..=3)),
            1 => Scope::Table(d, g.int(5u8..=6)),
            _ => Scope::Table(g.int(2u8..=3), g.int(0u8..=6)),
        },
        1 => Scope::Db(d),
        2 => Scope::DbPrefix(g.int(0u8..=1)),
        3 => Scope::Table(d, g.int(0u8..=4)),
        4 => Scope::TablePrefix(d, g.int(0u8..=2)),
        _ => {
            let t = *g.pick(&REAL_TABLES);
            let mut cs: Vec<u8> = (0..3u8).filter(|_| g.bool_with(0.5)).collect();
            if cs.is_empty() {
                cs.push(g.int(0u8..=2));
            }
            Scope::Cols(d, t, cs)
        }
    }
}

/// a privilege valid on the scope (a leaf must be grantable on its level, a group must contain such a leaf)
fn gen_priv(g: &mut Source, s: &Scope, allow_all: bool) -> Option<u8> {
    let lv = s.level();
    let ok = |i: usize| {
        let name = PRIVS[i].name;
        if name == "<other>" || (name == "ALL" && !allow_all) {
            return false;
        }
        max_level(i) >= lv
    };
    for _ in 0..20 {
        let i = if g.bool_with(0.8) { priv_index(*g.pick(COMMON)) } else { g.index(PRIVS.len()) };
        if ok(i) {
            return Some(i as u8);
        }
    }
    None
}

fn gen_ents(g: &mut Source, users: bool, roles: bool) -> Vec<E> {
    let n = g.int(1usize..=2);
    let mut v = vec![];
    for _ in 0..n {
        let e = if users && (!roles || g.bool_with(0.6)) { E::U(g.int(0u8..=3)) } else { E::R(g.int(0u8..=2)) };
        if !v.contains(&e) {
            v.push(e);
        }
    }
    v
}

fn gen_items(g: &mut Source, allow_all: bool) -> Vec<PS> {
    let n = *g.weighted(&[(6, 1usize), (3, 2), (1, 3)]);
    let same = g.bool_with(0.7);
    let s0 = gen_scope(g);
    let mut items = vec![];
    for _ in 0..n {
        let s = if same { s0.clone() } else { gen_scope(g) };
        if let Some(p) = gen_priv(g, &s, allow_all && n == 1) {
            items.push(PS { p, scope: s });
        }
    }
    items
}

fn gen_op(g: &mut Source) -> Op {
    match *g.weighted(&[(3, 0u8), (10, 1), (6, 2), (4, 3), (2, 4), (2, 5), (1, 6), (1, 7), (1, 8), (4, 9), (2, 10), (2, 11)]) {
        9 => Op::GrantAs { by: g.int(0u8..=3), items: gen_items(g, false), to: gen_ents(g, true, true), go: g.bool_with(0.3) },
        10 => Op::RevokeAs { by: g.int(0u8..=3), items: gen_items(g, false), from: gen_ents(g, true, true), go_only: g.bool_with(0.2) },
        11 => {
            let nr = g.int(1usize..=2);
            Op::GrantRoleAs { by: g.int(0u8..=3), roles: (0..nr).map(|_| g.int(0u8..=2)).collect(), to: gen_ents(g, true, true), admin: g.bool_with(0.3) }
        }
        0 => Op::Check,
        1 => {
            let items = gen_items(g, true);
            Op::Grant { items, to: gen_ents(g, true, true), go: g.bool_with(0.3), replace: g.bool_with(0.05), current_grants: g.bool_with(0.1) }
        }
        2 => Op::Revoke { items: gen_items(g, true), from: gen_ents(g, true, true), go_only: g.bool_with(0.15) },
        3 => {
            let nr = g.int(1usize..=2);
            let roles = (0..nr).map(|_| g.int(0u8..=2)).collect();
            Op::GrantRole { roles, to: gen_ents(g, true, true), admin: g.bool_with(0.3), replace: g.bool_with(0.05) }
        }
        4 => Op::RevokeRole { roles: vec![g.int(0u8..=2)], from: gen_ents(g, true, true), admin_only: g.bool_with(0.3) },
        5 => {
            let spec = match g.int(0u8..=3) {
                0 => DefSpec::All,
                1 => DefSpec::None,
                2 => DefSpec::List((0..g.int(1usize..=2)).map(|_| g.int(0u8..=2)).collect()),
                _ => DefSpec::AllExcept(vec![g.int(0u8..=2)]),
            };
            if g.bool_with(0.15) {
                let spec = *g.pick(&[GSpec::Any, GSpec::None, GSpec::Tgt, GSpec::Other, GSpec::AnyExceptTgt, GSpec::AnyExceptOther]);
                return Op::SetGrantees { user: g.int(0u8..=3), spec };
            }
            Op::SetDefault { user: g.int(0u8..=3), spec, via_alter: g.bool_with(0.3) }
        }
        6 => Op::DropRole(g.int(0u8..=2)),
        7 => Op::CreateRole(g.int(0u8..=2)),
        _ => Op::RenameRole(g.int(0u8..=2)),
    }
}

fn gen_probe(g: &mut Source, focus: &[(u8, u8)], nusers: u8, nroles: u8) -> Probe {
    let user = g.int(0u8..=nusers - 1);
    let (db, t) = if !focus.is_empty() && g.bool_with(0.7) {
        let (d, t) = *g.pick(focus);
        (if REAL_DBS.contains(&d) { d } else { *g.pick(&REAL_DBS) }, if REAL_TABLES.contains(&t) { t } else { *g.pick(&REAL_TABLES) })
    } else {
        (*g.pick(&REAL_DBS), *g.pick(&REAL_TABLES))
    };
    let col = |g: &mut Source| g.int(0u8..=1);
    let kind = match *g.weighted(&[
        (4, 0u8), (2, 1), (2, 2), (3, 3), (2, 4), (1, 5), (1, 6), (2, 7), (2, 8), (1, 9), (1, 10), (1, 11), (1, 12),
        (2, 13), (1, 14), (1, 15), (1, 16), (2, 17), (2, 18), (2, 19), (1, 20), (6, 21), (3, 22), (2, 23),
    ]) {
        0 => PK::Select(vec![col(g)]),
        1 => PK::Select(vec![0, 1]),
        2 => PK::Count,
        3 => PK::Insert(if g.bool() { vec![col(g)] } else { vec![0, 1] }),
        4 => PK::Update(col(g)),
        5 => PK::AlterDelete,
        6 => PK::LwDelete,
        7 => PK::AddColumn(col(g)),
        8 => PK::DropColumn(g.int(2u8..=3)),
        9 => PK::CommentColumn(col(g)),
        10 => PK::ModifyComment,
        11 => PK::Truncate,
        12 => PK::Optimize,
        13 => PK::ShowCreate,
        14 => PK::ExistsTable,
        15 => PK::CreateTc,
        16 => PK::DropTc,
        17 => PK::DictGet,
        18 => PK::VisTable,
        19 => PK::VisColumn(col(g)),
        20 => PK::VisDb,
        21 | 22 => {
            // CHECK GRANT only on existing objects (it answers 0 for a missing table or column),
            // and without columns on a wildcard (a syntax error)
            let s = match g.int(0u8..=4) {
                0 => Scope::Global,
                1 => Scope::Db(db),
                2 => Scope::Table(db, t),
                3 => Scope::TablePrefix(db, g.int(0u8..=2)),
                _ => Scope::Cols(db, t, if g.bool() { vec![col(g)] } else { vec![0, 1] }),
            };
            let p = gen_priv(g, &s, false).unwrap_or(priv_index("SELECT") as u8);
            let mut ps = PS { p, scope: s };
            if max_level(ps.p as usize) < ps.scope.level() {
                ps.p = priv_index("SELECT") as u8;
            }
            match *g.weighted(&[(6, 0u8), (3, 1), (1, 2), (2, 3)]) {
                0 => PK::CheckGrant(ps),
                1 => PK::GrantTo(ps),
                2 => PK::RevokeFrom(ps),
                _ => {
                    // CURRENT GRANTS takes no wildcard; check exactly what it copied, or one of its leaves
                    let ps = if matches!(ps.scope, Scope::TablePrefix(..)) { PS { p: ps.p, scope: Scope::Db(db) } } else { ps };
                    let lv = ps.scope.level();
                    let leaves: Vec<usize> = expand(ps.p as usize).into_iter().filter(|l| leaf_lv(*l) >= lv && PRIVS[*l].name != "<other>").collect();
                    let ck = if g.bool() || leaves.is_empty() { ps.p } else { *g.pick(&leaves) as u8 };
                    PK::CurrentGrantsTo(ps.clone(), PS { p: ck, scope: ps.scope.clone() })
                }
            }
        }
        _ => {
            let r = g.int(0u8..=nroles.max(1) - 1);
            if g.bool_with(0.8) { PK::GrantRoleTo(r) } else { PK::RevokeRoleFrom(r) }
        }
    };
    let t = match kind {
        PK::CreateTc | PK::DropTc => TC,
        PK::DictGet => DICT,
        _ => t,
    };
    Probe { user, role: None, db, t, kind }
}

/// a probe of a privilege named in the case, on an object inside (or next to) the scope it was granted on
fn probe_for_item(g: &mut Source, ps: &PS, user: u8) -> Probe {
    let rd = |g: &mut Source| *g.pick(&REAL_DBS);
    let rt = |g: &mut Source| *g.pick(&REAL_TABLES);
    let (db, t, cols): (u8, u8, Vec<u8>) = match &ps.scope {
        Scope::Global => (rd(g), rt(g), vec![]),
        Scope::Db(d) => (*d, rt(g), vec![]),
        Scope::DbPrefix(_) => (rd(g), rt(g), vec![]),
        Scope::Table(d, t) => (*d, *t, vec![]),
        Scope::TablePrefix(d, p) => {
            let m: Vec<u8> = REAL_TABLES.iter().copied().filter(|t| table_matches_prefix(*t as usize, TAB_PREFIXES[*p as usize])).collect();
            (*d, if m.is_empty() || g.bool_with(0.2) { rt(g) } else { *g.pick(&m) }, vec![])
        }
        Scope::Cols(d, t, cs) => (*d, *t, cs.iter().copied().filter(|c| *c < 2).collect()),
    };
    let col = |g: &mut Source| if !cols.is_empty() && g.bool_with(0.8) { *g.pick(&cols) } else { g.int(0u8..=1) };
    let real = REAL_TABLES.contains(&t);
    let t = if real { t } else { rt(g) };
    let db = if REAL_DBS.contains(&db) { db } else { rd(g) };
    // CHECK GRANT / GRANT ... TO of exactly the named privilege, where CHECK GRANT can answer
    let check_scope = match &ps.scope {
        Scope::Table(d, t2) if REAL_TABLES.contains(t2) && REAL_DBS.contains(d) => Some(Scope::Table(*d, *t2)),
        Scope::Cols(d, t2, cs) if cs.iter().all(|c| *c < 2) => Some(Scope::Cols(*d, *t2, cs.clone())),
        Scope::Cols(..) | Scope::Table(..) => None,
        Scope::Db(d) if !REAL_DBS.contains(d) => None,
        s => Some(s.clone()),
    };
    if g.bool_with(0.3) {
        if let Some(s) = check_scope.clone() {
            return Probe { user, role: None, db, t, kind: PK::CheckGrant(PS { p: ps.p, scope: s }) };
        }
    }
    if g.bool_with(0.15) {
        return Probe { user, role: None, db, t, kind: PK::GrantTo(ps.clone()) };
    }
    // a statement that needs one of the leaves of the privilege
    let lv = ps.scope.level();
    let leaves: Vec<usize> = expand(ps.p as usize).into_iter().filter(|l| leaf_lv(*l) >= lv && PRIVS[*l].name != "<other>").collect();
    if leaves.is_empty() {
        return gen_probe(g, &[(db, t)], user + 1, 1);
    }
    let l = *g.pick(&leaves);
    let name = PRIVS[l].name;
    let kind = match name {
        "SELECT" => match g.int(0u8..=2) {
            0 => PK::Select(vec![col(g)]),
            1 => PK::Select(vec![0, 1]),
            _ => PK::Count,
        },
        "INSERT" => PK::Insert(if g.bool() { vec![col(g)] } else { vec![0, 1] }),
        "ALTER UPDATE" => PK::Update(col(g)),
        "ALTER DELETE" => if g.bool() { PK::AlterDelete } else { PK::LwDelete },
        "ALTER ADD COLUMN" => PK::AddColumn(col(g)),
        "ALTER DROP COLUMN" => PK::DropColumn(g.int(2u8..=3)),
        "ALTER COMMENT COLUMN" => PK::CommentColumn(col(g)),
        "ALTER MODIFY COMMENT" => PK::ModifyComment,
        "TRUNCATE" => PK::Truncate,
        "OPTIMIZE" => PK::Optimize,
        "SHOW COLUMNS" => if g.bool() { PK::ShowCreate } else { PK::VisColumn(col(g)) },
        "SHOW TABLES" => if g.bool() { PK::ExistsTable } else { PK::VisTable },
        "SHOW DATABASES" => PK::VisDb,
        "CREATE TABLE" => PK::CreateTc,
        "DROP TABLE" => PK::DropTc,
        "dictGet" => PK::DictGet,
        "ROLE ADMIN" => PK::GrantRoleTo(g.int(0u8..=2)),
        _ => match check_scope {
            Some(s) => PK::CheckGrant(PS { p: l as u8, scope: s }),
            None => match g.int(0u8..=3) {
                0 => PK::VisTable,
                1 => PK::ShowCreate,
                2 => PK::VisDb,
                _ => PK::ExistsTable,
            },
        },
    };
    let t = match kind {
        PK::CreateTc | PK::DropTc => TC,
        PK::DictGet => DICT,
        _ => t,
    };
    Probe { user, role: None, db, t, kind }
}

pub fn gen_case(g: &mut Source) -> Case {
    let nusers = g.int(2u8..=4);
    let nroles = g.int(1u8..=3);
    let nops = g.int(1usize..=12);
    let mut ops: Vec<Op> = (0..nops).map(|_| gen_op(g)).collect();
    // most role and grantee references should hit existing entities
    for op in ops.iter_mut() {
        let fix = |e: &mut E| match e {
            E::U(i) => *i %= nusers,
            E::R(i) => *i %= nroles,
        };
        match op {
            Op::Grant { to, .. } | Op::Revoke { from: to, .. } => to.iter_mut().for_each(fix),
            Op::GrantAs { by, to, .. } | Op::RevokeAs { by, from: to, .. } => {
                *by %= nusers;
                to.iter_mut().for_each(fix);
            }
            Op::GrantRoleAs { by, roles, to, .. } => {
                *by %= nusers;
                roles.iter_mut().for_each(|r| *r %= nroles);
                to.iter_mut().for_each(fix);
            }
            Op::GrantRole { roles, to, .. } | Op::RevokeRole { roles, from: to, .. } => {
                roles.iter_mut().for_each(|r| *r %= nroles);
                to.iter_mut().for_each(fix);
            }
            Op::SetGrantees { user, .. } => *user %= nusers,
            Op::SetDefault { user, spec, .. } => {
                *user %= nusers;
                if let DefSpec::List(v) | DefSpec::AllExcept(v) = spec {
                    v.iter_mut().for_each(|r| *r %= nroles);
                }
            }
            Op::DropRole(r) | Op::CreateRole(r) | Op::RenameRole(r) => *r %= nroles,
            Op::Check => {}
        }
    }
    let mut focus: Vec<(u8, u8)> = vec![];
    // (privilege on a scope, a user it was granted to, or None for a role), from GRANT and REVOKE
    let mut items: Vec<(PS, Option<u8>)> = vec![];
    for op in &ops {
        if let Op::Grant { items: its, to, .. } | Op::Revoke { items: its, from: to, .. } | Op::GrantAs { items: its, to, .. } | Op::RevokeAs { items: its, from: to, .. } = op {
            for it in its {
                focus.extend(it.scope.objects());
                for e in to {
                    items.push((it.clone(), if let E::U(u) = e { Some(*u) } else { None }));
                }
            }
        }
    }
    let nprobes = g.int(6usize..=30);
    let mut probes = vec![];
    for _ in 0..nprobes {
        let role = if g.bool_with(0.15) { Some(g.int(0u8..=nroles - 1)) } else { None };
        if !items.is_empty() && g.bool_with(0.7) {
            let (ps, u) = g.pick(&items).clone();
            let user = match u {
                Some(u) if g.bool_with(0.8) => u,
                _ => g.int(0u8..=nusers - 1),
            };
            probes.push(Probe { role, ..probe_for_item(g, &ps, user) });
        } else {
            probes.push(Probe { role, ..gen_probe(g, &focus, nusers, nroles) });
        }
    }
    Case { nusers, nroles, ops, probes, rt: g.bool_with(0.3), xver: g.bool_with(0.3) }
}

fn simplify_op(op: &Op) -> Vec<Op> {
    let mut v = vec![];
    match op {
        Op::Grant { items, to, go, replace, current_grants } => {
            if items.len() > 1 {
                for i in 0..items.len() {
                    let mut it = items.clone();
                    it.remove(i);
                    v.push(Op::Grant { items: it, to: to.clone(), go: *go, replace: *replace, current_grants: *current_grants });
                }
            }
            if to.len() > 1 {
                for i in 0..to.len() {
                    let mut t = to.clone();
                    t.remove(i);
                    v.push(Op::Grant { items: items.clone(), to: t, go: *go, replace: *replace, current_grants: *current_grants });
                }
            }
            if *go || *replace || *current_grants {
                v.push(Op::Grant { items: items.clone(), to: to.clone(), go: false, replace: false, current_grants: false });
            }
        }
        Op::Revoke { items, from, go_only } => {
            if items.len() > 1 {
                for i in 0..items.len() {
                    let mut it = items.clone();
                    it.remove(i);
                    v.push(Op::Revoke { items: it, from: from.clone(), go_only: *go_only });
                }
            }
            if from.len() > 1 {
                for i in 0..from.len() {
                    let mut t = from.clone();
                    t.remove(i);
                    v.push(Op::Revoke { items: items.clone(), from: t, go_only: *go_only });
                }
            }
        }
        Op::GrantRole { roles, to, admin, replace } => {
            if roles.len() > 1 {
                v.push(Op::GrantRole { roles: roles[..1].to_vec(), to: to.clone(), admin: *admin, replace: *replace });
            }
            if to.len() > 1 {
                for i in 0..to.len() {
                    let mut t = to.clone();
                    t.remove(i);
                    v.push(Op::GrantRole { roles: roles.clone(), to: t, admin: *admin, replace: *replace });
                }
            }
            if *admin || *replace {
                v.push(Op::GrantRole { roles: roles.clone(), to: to.clone(), admin: false, replace: false });
            }
        }
        Op::RevokeRole { roles, from, admin_only } if from.len() > 1 => {
            for i in 0..from.len() {
                let mut t = from.clone();
                t.remove(i);
                v.push(Op::RevokeRole { roles: roles.clone(), from: t, admin_only: *admin_only });
            }
        }
        _ => {}
    }
    v
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    // fewer probes first: the failing one is usually a single probe
    let np = c.probes.len();
    if np > 1 {
        let mut size = (np / 2).max(1);
        loop {
            let mut i = 0;
            while i + size <= np {
                let mut d = c.clone();
                d.probes.drain(i..i + size);
                if !d.probes.is_empty() {
                    visit(d)?;
                }
                i += size;
            }
            if size == 1 {
                break;
            }
            size /= 2;
        }
    }
    let n = c.ops.len();
    if n > 0 {
        let mut size = (n / 2).max(1);
        loop {
            let mut i = 0;
            while i + size <= n {
                let mut d = c.clone();
                d.ops.drain(i..i + size);
                visit(d)?;
                i += size;
            }
            if size == 1 {
                break;
            }
            size /= 2;
        }
    }
    for i in 0..n {
        for s in simplify_op(&c.ops[i]) {
            let mut d = c.clone();
            d.ops[i] = s;
            visit(d)?;
        }
    }
    for i in 0..np {
        if c.probes[i].role.is_some() {
            let mut d = c.clone();
            d.probes[i].role = None;
            visit(d)?;
        }
    }
    if c.rt {
        let mut d = c.clone();
        d.rt = false;
        visit(d)?;
    }
    if c.xver {
        let mut d = c.clone();
        d.xver = false;
        visit(d)?;
    }
    let used_users = c.probes.iter().map(|p| p.user).max().unwrap_or(0) + 1;
    if c.nusers > used_users.max(1) {
        let mut d = c.clone();
        d.nusers -= 1;
        visit(d)?;
    }
    if c.nroles > 1 {
        let mut d = c.clone();
        d.nroles -= 1;
        visit(d)?;
    }
    ControlFlow::Continue(())
}

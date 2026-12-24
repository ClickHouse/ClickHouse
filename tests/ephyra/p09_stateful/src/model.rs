//! In-memory reference model of one MergeTree-family table: raw rows (as ClickHouse would hold them
//! if nothing was merged), the detached directory, the non-replicated deduplication log, and the
//! column list with defaults. Engine views (FINAL) are computed from the raw rows.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Val {
    I(i64),
    S(String),
    N,
}

impl Val {
    pub fn tsv(&self) -> String {
        match self {
            Val::I(x) => x.to_string(),
            Val::S(s) => s.clone(),
            Val::N => "\\N".into(),
        }
    }
    pub fn int(&self) -> i64 {
        match self {
            Val::I(x) => *x,
            _ => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Ty {
    I64,
    I32,
    Str,
    NI64,
    LcStr,
}

impl Ty {
    pub fn sql(self) -> &'static str {
        match self {
            Ty::I64 => "Int64",
            Ty::I32 => "Int32",
            Ty::Str => "String",
            Ty::NI64 => "Nullable(Int64)",
            Ty::LcStr => "LowCardinality(String)",
        }
    }
    pub fn is_str(self) -> bool {
        matches!(self, Ty::Str | Ty::LcStr)
    }
    pub fn zero(self) -> Val {
        match self {
            Ty::I64 | Ty::I32 => Val::I(0),
            Ty::NI64 => Val::N,
            Ty::Str | Ty::LcStr => Val::S(String::new()),
        }
    }
    /// value converted as by `CAST(v AS self)` (only the conversions the generator produces)
    pub fn conv(self, v: &Val) -> Val {
        match (self, v) {
            (Ty::NI64, Val::N) => Val::N,
            (_, Val::N) => self.zero(),
            (Ty::I64 | Ty::NI64, Val::I(x)) => Val::I(*x),
            (Ty::I32, Val::I(x)) => Val::I(*x as i32 as i64),
            (Ty::Str | Ty::LcStr, Val::I(x)) => Val::S(x.to_string()),
            (Ty::Str | Ty::LcStr, Val::S(s)) => Val::S(s.clone()),
            (_, Val::S(s)) => Val::I(s.parse().unwrap_or(0)),
        }
    }
    /// `MODIFY COLUMN` type changes the generator uses from this type
    pub fn targets(self, summing: bool) -> Vec<Ty> {
        if summing {
            return match self {
                Ty::I32 => vec![Ty::I64],
                _ => vec![],
            };
        }
        match self {
            Ty::I32 => vec![Ty::I64, Ty::Str],
            Ty::I64 => vec![Ty::NI64, Ty::Str],
            Ty::Str => vec![Ty::LcStr],
            Ty::LcStr => vec![Ty::Str],
            Ty::NI64 => vec![],
        }
    }
}

/// a column default; the expression text is fixed at creation, its value is cast to the current type
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Def {
    None,
    Const(Val),
    /// `k * m` (or `toString(k * m)` when `str_form`)
    KMul(i64, bool),
}

impl Def {
    pub fn sql(&self) -> String {
        match self {
            Def::None => String::new(),
            Def::Const(Val::I(c)) => format!(" DEFAULT {c}"),
            Def::Const(Val::S(s)) => format!(" DEFAULT '{s}'"),
            Def::Const(Val::N) => " DEFAULT NULL".into(),
            Def::KMul(m, false) => format!(" DEFAULT k * {m}"),
            Def::KMul(m, true) => format!(" DEFAULT toString(k * {m})"),
        }
    }
    pub fn value(&self, ty: Ty, k: i32) -> Val {
        match self {
            Def::None => ty.zero(),
            Def::Const(v) => ty.conv(v),
            Def::KMul(m, false) => ty.conv(&Val::I(k as i64 * m)),
            Def::KMul(m, true) => ty.conv(&Val::S((k as i64 * m).to_string())),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Col {
    pub name: String,
    pub ty: Ty,
    pub def: Def,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Engine {
    Merge,
    Replacing,
    Summing,
    Collapsing,
}

impl Engine {
    pub fn name(self) -> &'static str {
        match self {
            Engine::Merge => "mt",
            Engine::Replacing => "rmt",
            Engine::Summing => "smt",
            Engine::Collapsing => "cmt",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub k: i32,
    pub p: u8,
    pub v: i64,
    pub ver: u32,
    pub del: u8,
    pub sign: i8,
    /// insertion order across parts (block number order): tie-break of Replacing/Collapsing
    pub seq: u64,
    /// extra columns; None = not stored in the part, computed from the default on read
    pub ex: Vec<Option<Val>>,
}

#[derive(Clone, Debug)]
pub struct Model {
    pub engine: Engine,
    pub cols: Vec<Col>,
    pub next_col: u32,
    pub rows: Vec<Row>,
    pub detached: Vec<Row>,
    /// deduplication log: (block id, partition) -> seqs of the rows that block inserted
    pub dedup: HashMap<(String, u8), Vec<u64>>,
    pub window: bool,
    pub seq: u64,
}

impl Model {
    pub fn new(engine: Engine, window: bool) -> Model {
        Model { engine, cols: vec![], next_col: 1, rows: vec![], detached: vec![], dedup: HashMap::new(), window, seq: 0 }
    }

    pub fn cell(&self, r: &Row, j: usize) -> Val {
        match &r.ex[j] {
            Some(v) => v.clone(),
            None => self.cols[j].def.value(self.cols[j].ty, r.k),
        }
    }

    /// the base column list (engine specific), without extras
    pub fn base_cols(&self) -> &'static [&'static str] {
        match self.engine {
            Engine::Merge | Engine::Summing => &["k", "p", "v"],
            Engine::Replacing => &["k", "p", "v", "ver", "del"],
            Engine::Collapsing => &["k", "p", "v", "sign"],
        }
    }

    pub fn col_list(&self) -> String {
        let mut v: Vec<String> = self.base_cols().iter().map(|s| s.to_string()).collect();
        v.extend(self.cols.iter().map(|c| c.name.clone()));
        v.join(", ")
    }

    pub fn render(&self, r: &Row) -> String {
        let mut f = vec![r.k.to_string(), r.p.to_string(), r.v.to_string()];
        match self.engine {
            Engine::Replacing => {
                f.push(r.ver.to_string());
                f.push(r.del.to_string());
            }
            Engine::Collapsing => f.push(r.sign.to_string()),
            _ => {}
        }
        for j in 0..self.cols.len() {
            f.push(self.cell(r, j).tsv());
        }
        f.join("\t")
    }

    pub fn lines(&self, rows: &[Row]) -> Vec<String> {
        let mut v: Vec<String> = rows.iter().map(|r| self.render(r)).collect();
        v.sort();
        v
    }

    /// merge result of a set of rows (engine algorithm), as `OPTIMIZE FINAL` leaves them
    pub fn collapse(&self, rows: &[Row]) -> Vec<Row> {
        if self.engine == Engine::Merge {
            return rows.to_vec();
        }
        let mut groups: BTreeMap<(u8, i32), Vec<Row>> = BTreeMap::new();
        for r in rows {
            groups.entry((r.p, r.k)).or_default().push(r.clone());
        }
        let mut out = vec![];
        for (_, mut g) in groups {
            g.sort_by_key(|r| r.seq);
            match self.engine {
                Engine::Merge => unreachable!(),
                Engine::Replacing => {
                    let w = g.iter().max_by_key(|r| (r.ver, r.seq)).unwrap().clone();
                    out.push(w);
                }
                Engine::Summing => {
                    let mut w = g[0].clone();
                    w.v = g.iter().fold(0i64, |a, r| a.wrapping_add(r.v));
                    for j in 0..self.cols.len() {
                        let s = g.iter().fold(0i64, |a, r| a.wrapping_add(self.cell(r, j).int()));
                        w.ex[j] = Some(self.cols[j].ty.conv(&Val::I(s)));
                    }
                    w.seq = g.last().unwrap().seq;
                    out.push(w);
                }
                Engine::Collapsing => {
                    let pos = g.iter().filter(|r| r.sign > 0).count();
                    let neg = g.len() - pos;
                    let first_neg = g.iter().find(|r| r.sign < 0).cloned();
                    let last_pos = g.iter().rev().find(|r| r.sign > 0).cloned();
                    if pos == neg && pos > 0 && g.last().unwrap().sign > 0 {
                        out.push(first_neg.unwrap());
                        out.push(last_pos.unwrap());
                    } else if pos > neg {
                        out.push(last_pos.unwrap());
                    } else if neg > pos {
                        out.push(first_neg.unwrap());
                    }
                }
            }
        }
        out
    }

    /// what `SELECT ... FINAL` returns (for Merge: the rows)
    pub fn final_view(&self) -> Vec<Row> {
        let mut v = self.collapse(&self.rows);
        if self.engine == Engine::Replacing {
            v.retain(|r| r.del == 0);
        }
        v
    }

    /// the surviving state row of a key in a CollapsingMergeTree
    pub fn collapsing_state(&self, p: u8, k: i32) -> Option<Row> {
        let rows: Vec<Row> = self.rows.iter().filter(|r| r.p == p && r.k == k).cloned().collect();
        self.collapse(&rows).into_iter().rev().find(|r| r.sign > 0)
    }

    pub fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// add an inserted block: deduplication per partition, then optimize_on_insert collapsing per partition
    pub fn insert(&mut self, mut rows: Vec<Row>, id: Option<String>, collapse_block: bool) -> usize {
        let mut parts: Vec<u8> = rows.iter().map(|r| r.p).collect();
        parts.sort();
        parts.dedup();
        let mut keep_parts = vec![];
        for p in parts {
            if let (true, Some(id)) = (self.window, &id) {
                if self.dedup.contains_key(&(id.clone(), p)) {
                    continue;
                }
            }
            keep_parts.push(p);
        }
        rows.retain(|r| keep_parts.contains(&r.p));
        for r in rows.iter_mut() {
            r.seq = self.next_seq();
        }
        if let (true, Some(id)) = (self.window, &id) {
            for p in &keep_parts {
                let seqs = rows.iter().filter(|r| r.p == *p).map(|r| r.seq).collect();
                self.dedup.insert((id.clone(), *p), seqs);
            }
        }
        let n = rows.len();
        if collapse_block && self.engine != Engine::Merge {
            rows = self.collapse(&rows);
        }
        self.rows.extend(rows);
        n
    }

    pub fn reseq(&mut self, mut rows: Vec<Row>) -> Vec<Row> {
        rows.sort_by_key(|r| r.seq);
        for r in rows.iter_mut() {
            r.seq = self.next_seq();
        }
        rows
    }

    /// A block's deduplication entry lives as long as a part covering it exists. When every row of the
    /// block is gone (deleted, collapsed away), its part may be empty and get removed at an unspecified
    /// time, which drops the entry: such an entry is uncertain.
    pub fn dedup_uncertain(&self, id: &str, p: u8) -> bool {
        let Some(seqs) = self.dedup.get(&(id.to_string(), p)) else { return false };
        let alive: HashSet<u64> = if self.engine == Engine::Collapsing {
            self.collapse(&self.rows).iter().map(|r| r.seq).collect()
        } else {
            self.rows.iter().map(|r| r.seq).collect()
        };
        !seqs.iter().any(|s| alive.contains(s))
    }

    pub fn drop_dedup(&mut self, p: Option<u8>) {
        match p {
            None => self.dedup.clear(),
            Some(p) => self.dedup.retain(|(_, q), _| *q != p),
        }
    }
}

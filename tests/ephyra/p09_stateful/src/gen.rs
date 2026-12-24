//! Case = table configuration + a sequence of abstract operations. Operations refer to columns and
//! previous inserts by index modulo what exists when they run, so every subsequence of a case is
//! valid: that is what the shrinker relies on (drop and shorten operations).
use crate::model::{Engine, Ty};
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Pred {
    True,
    KMod(i32, i32),
    KIn(Vec<i32>),
    KLt(i32),
    PEq(u8),
    VLt(i64),
    VMod(i64, i64),
    /// extra column (index mod count) equals a value of the generated domain
    ExEq(usize, i64),
    ExNull(usize),
    Not(Box<Pred>),
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
}

impl Pred {
    pub fn key_only(&self) -> bool {
        match self {
            Pred::True | Pred::KMod(..) | Pred::KIn(_) | Pred::KLt(_) | Pred::PEq(_) => true,
            Pred::VLt(_) | Pred::VMod(..) | Pred::ExEq(..) | Pred::ExNull(_) => false,
            Pred::Not(a) => a.key_only(),
            Pred::And(a, b) | Pred::Or(a, b) => a.key_only() && b.key_only(),
        }
    }
    fn children(&self) -> Vec<Pred> {
        match self {
            Pred::Not(a) => vec![(**a).clone()],
            Pred::And(a, b) | Pred::Or(a, b) => vec![(**a).clone(), (**b).clone()],
            Pred::KIn(v) if v.len() > 1 => vec![Pred::KIn(v[..v.len() - 1].to_vec())],
            Pred::True => vec![],
            _ => vec![Pred::True],
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum UExpr {
    Const(i64),
    SelfAdd(i64),
    Mul(i64),
    KMul(i64),
    NullConst,
}

/// abstract default: 0 none, 1 const, 2 k-based, 3 NULL (Nullable only), resolved for the type at run time
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct DefSpec {
    pub kind: u8,
    pub c: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RowSpec {
    pub k: i32,
    pub p: u8,
    pub v: i64,
    pub ver: u32,
    pub del: bool,
    pub seed: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Ins {
    pub rows: Vec<RowSpec>,
    pub async_: bool,
    pub token: Option<u8>,
    /// insert only the base columns: extras get their defaults
    pub omit: bool,
    /// optimize_on_insert (default 1)
    pub ooi: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Insert(Ins),
    InsertSelect { n: u32, kmod: i32, a: i64, order_all: bool, token: Option<u8>, small_blocks: bool, ooi: bool },
    /// re-run a previous insert statement verbatim (a retry), index mod the number of inserts so far
    RepeatInsert(usize),
    /// many single-row inserts back to back (no checks between): many parts, background merges
    /// running while the next operations (UPDATE: patch application in join mode) execute
    Burst(Vec<RowSpec>),
    LwDelete { pred: Pred, lw: bool, part: Option<u8> },
    LwUpdate {
        col: usize,
        e: UExpr,
        pred: Pred,
        part: Option<u8>,
        /// a second assignment in the same UPDATE
        #[serde(default)]
        col2: Option<(usize, UExpr)>,
    },
    AlterUpdate { col: usize, e: UExpr, pred: Pred, sync: bool, lw: bool, part: Option<u8> },
    AlterDelete { pred: Pred, sync: bool, part: Option<u8> },
    Optimize { part: Option<u8>, dedup: bool },
    Truncate,
    DetachPartition(u8),
    AttachPartition(u8),
    DropPartition(u8),
    DropDetached(u8),
    /// fill a fresh `t2 AS t` with rows (optionally updated there), then REPLACE (or ATTACH) PARTITION FROM t2
    ReplaceFrom { p: u8, rows: Vec<RowSpec>, attach: bool, upd: Option<UExpr> },
    /// MOVE PARTITION p TO TABLE t2, check t2, move it back
    MoveRoundTrip(u8),
    /// `reuse`: take the name of the most recently dropped or renamed-away column
    AddColumn { ty: Ty, def: DefSpec, reuse: bool },
    RenameColumn(usize),
    DropColumn(usize),
    ModifyType(usize, usize),
    ModifyDefault(usize, DefSpec),
    MaterializeColumn(usize),
    ClearColumn(usize, u8),
    DetachTable,
    StopMerges,
    StartMerges,
    ApplyPatches,
    ApplyDeletedMask,
}

impl Op {
    pub fn kind(&self) -> &'static str {
        match self {
            Op::Insert(i) if i.async_ => "insert_async",
            Op::Insert(i) if i.token.is_some() => "insert_token",
            Op::Insert(_) => "insert",
            Op::InsertSelect { .. } => "insert_select",
            Op::RepeatInsert(_) => "repeat_insert",
            Op::Burst(_) => "burst",
            Op::LwDelete { lw: true, .. } => "lw_delete_patch",
            Op::LwDelete { .. } => "lw_delete",
            Op::LwUpdate { .. } => "lw_update",
            Op::AlterUpdate { sync: false, .. } => "alter_update_async",
            Op::AlterUpdate { lw: true, .. } => "alter_update_lw",
            Op::AlterUpdate { .. } => "alter_update",
            Op::AlterDelete { sync: false, .. } => "alter_delete_async",
            Op::AlterDelete { .. } => "alter_delete",
            Op::Optimize { dedup: true, .. } => "optimize_dedup_or_cleanup",
            Op::Optimize { .. } => "optimize",
            Op::Truncate => "truncate",
            Op::DetachPartition(_) => "detach_partition",
            Op::AttachPartition(_) => "attach_partition",
            Op::DropPartition(_) => "drop_partition",
            Op::DropDetached(_) => "drop_detached",
            Op::ReplaceFrom { attach: true, .. } => "attach_partition_from",
            Op::ReplaceFrom { .. } => "replace_partition",
            Op::MoveRoundTrip(_) => "move_partition",
            Op::AddColumn { reuse: true, .. } => "add_column_reuse",
            Op::AddColumn { .. } => "add_column",
            Op::RenameColumn(_) => "rename_column",
            Op::DropColumn(_) => "drop_column",
            Op::ModifyType(..) => "modify_type",
            Op::ModifyDefault(..) => "modify_default",
            Op::MaterializeColumn(_) => "materialize_column",
            Op::ClearColumn(..) => "clear_column",
            Op::DetachTable => "detach_table",
            Op::StopMerges => "stop_merges",
            Op::StartMerges => "start_merges",
            Op::ApplyPatches => "apply_patches",
            Op::ApplyDeletedMask => "apply_deleted_mask",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Cfg {
    pub engine: Engine,
    pub wide: bool,
    pub gran: u32,
    pub block_cols: bool,
    pub window: bool,
    pub stop_merges: bool,
    /// minmax + set skip indexes on `v`
    #[serde(default)]
    pub skip_index: bool,
    /// ReplacingMergeTree: allow `OPTIMIZE ... FINAL CLEANUP`
    #[serde(default)]
    pub cleanup: bool,
    pub init_extras: Vec<(Ty, DefSpec)>,
    /// predicates of the filtered reads, one per step (cycled)
    pub check_preds: Vec<Pred>,
    /// read variants (indices into main::VARIANTS), one per step (cycled)
    pub variants: Vec<usize>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub cfg: Cfg,
    pub ops: Vec<Op>,
}

pub const NPART: u8 = 3;
pub const NKEY: i32 = 12;

fn gen_pred(g: &mut Source, depth: u32, key_only: bool) -> Pred {
    let leaf = |g: &mut Source| -> Pred {
        let w: &[(u32, u8)] = if key_only { &[(3, 0), (2, 1), (2, 2), (3, 3), (1, 7)] } else { &[(3, 0), (2, 1), (2, 2), (2, 3), (3, 4), (2, 5), (2, 6), (1, 8), (1, 7)] };
        match *g.weighted(w) {
            0 => Pred::KMod(g.int(2i32..=4), g.int(0i32..=3)),
            1 => Pred::KIn((0..g.int(1usize..=4)).map(|_| g.int(0i32..=NKEY)).collect()),
            2 => Pred::KLt(g.int(0i32..=NKEY)),
            3 => Pred::PEq(g.int(0u8..=NPART - 1)),
            4 => Pred::VLt(g.int(-40i64..=40)),
            5 => Pred::VMod(g.int(2i64..=3), g.int(0i64..=1)),
            6 => Pred::ExEq(g.int(0usize..=3), g.int(0i64..=20)),
            8 => Pred::ExNull(g.int(0usize..=3)),
            _ => Pred::True,
        }
    };
    if depth == 0 || g.bool_with(0.6) {
        return leaf(g);
    }
    match g.int(0u8..=2) {
        0 => Pred::Not(Box::new(gen_pred(g, depth - 1, key_only))),
        1 => Pred::And(Box::new(gen_pred(g, depth - 1, key_only)), Box::new(gen_pred(g, depth - 1, key_only))),
        _ => Pred::Or(Box::new(gen_pred(g, depth - 1, key_only)), Box::new(gen_pred(g, depth - 1, key_only))),
    }
}

fn gen_uexpr(g: &mut Source, e: Engine) -> UExpr {
    if e == Engine::Summing {
        return UExpr::Mul(g.int(2i64..=3));
    }
    match *g.weighted(&[(3, 0u8), (3, 1), (1, 2), (2, 3), (1, 4)]) {
        0 => UExpr::Const(g.int(-30i64..=30)),
        1 => UExpr::SelfAdd(g.int(1i64..=9)),
        2 => UExpr::Mul(g.int(2i64..=3)),
        3 => UExpr::KMul(g.int(1i64..=5)),
        _ => UExpr::NullConst,
    }
}

fn gen_row(g: &mut Source, e: Engine) -> RowSpec {
    let v = if e == Engine::Summing { g.int(1i64..=40) } else { g.int(-40i64..=40) };
    RowSpec { k: g.int(0i32..=NKEY), p: g.int(0u8..=NPART - 1), v, ver: g.int(0u32..=3), del: g.bool_with(0.15), seed: g.int(0u32..=10_000) }
}

fn gen_ty(g: &mut Source, e: Engine) -> Ty {
    if e == Engine::Summing {
        return *g.pick(&[Ty::I64, Ty::I32]);
    }
    *g.pick(&[Ty::I64, Ty::I32, Ty::Str, Ty::NI64, Ty::LcStr])
}

fn gen_def(g: &mut Source) -> DefSpec {
    DefSpec { kind: *g.weighted(&[(2, 0u8), (2, 1), (3, 2), (1, 3)]), c: g.int(1i64..=9) }
}

fn opt_part(g: &mut Source) -> Option<u8> {
    if g.bool_with(0.2) { Some(g.int(0u8..=NPART - 1)) } else { None }
}

pub fn gen_op(g: &mut Source, e: Engine) -> Op {
    let key_only_del = e != Engine::Merge;
    let key_only_upd = e == Engine::Summing;
    // weights: inserts dominate (state has to exist for the other operations to matter)
    let w: &[(u32, u8)] = &[
        (14, 0), (3, 1), (2, 2), (5, 3), (5, 4), (3, 5), (2, 6), (4, 7), (1, 8), (2, 9), (2, 10), (1, 11), (1, 12),
        (2, 13), (2, 14), (3, 15), (1, 16), (2, 17), (2, 18), (1, 19), (2, 20), (1, 21), (1, 22), (1, 23), (1, 24), (1, 25), (2, 26), (3, 27),
    ];
    match *g.weighted(w) {
        0 => {
            let n = *g.weighted(&[(6, 1usize), (6, 3), (3, 6), (1, 12)]);
            Op::Insert(Ins {
                rows: (0..n).map(|_| gen_row(g, e)).collect(),
                async_: g.bool_with(0.25),
                token: if g.bool_with(0.2) { Some(g.int(0u8..=3)) } else { None },
                omit: g.bool_with(0.2),
                ooi: !g.bool_with(0.2),
            })
        }
        1 => Op::InsertSelect {
            n: *g.weighted(&[(12, 20u32), (8, 300), (3, 9000), (1, 70000)]),
            kmod: g.int(3i32..=NKEY * 4),
            a: g.int(1i64..=13),
            order_all: g.bool_with(0.4),
            token: if g.bool_with(0.2) { Some(g.int(0u8..=3)) } else { None },
            small_blocks: g.bool_with(0.3),
            ooi: !g.bool_with(0.2),
        },
        2 => Op::RepeatInsert(g.int(0usize..=20)),
        3 => Op::LwDelete { pred: gen_pred(g, 2, key_only_del), lw: g.bool(), part: opt_part(g) },
        4 => Op::LwUpdate {
            col: g.int(0usize..=4),
            e: gen_uexpr(g, e),
            pred: gen_pred(g, 2, key_only_upd),
            part: opt_part(g),
            col2: if g.bool_with(0.3) { Some((g.int(0usize..=4), gen_uexpr(g, e))) } else { None },
        },
        5 => Op::AlterUpdate { col: g.int(0usize..=4), e: gen_uexpr(g, e), pred: gen_pred(g, 2, key_only_upd), sync: !g.bool_with(0.3), lw: g.bool_with(0.3), part: opt_part(g) },
        6 => Op::AlterDelete { pred: gen_pred(g, 2, key_only_del), sync: !g.bool_with(0.3), part: opt_part(g) },
        7 => Op::Optimize { part: opt_part(g), dedup: g.bool_with(0.3) },
        8 => Op::Truncate,
        9 => Op::DetachPartition(g.int(0u8..=NPART - 1)),
        10 => Op::AttachPartition(g.int(0u8..=NPART - 1)),
        11 => Op::DropPartition(g.int(0u8..=NPART - 1)),
        12 => Op::DropDetached(g.int(0u8..=NPART - 1)),
        13 => {
            let n = g.int(1usize..=5);
            Op::ReplaceFrom {
                p: g.int(0u8..=NPART - 1),
                rows: (0..n).map(|_| gen_row(g, e)).collect(),
                attach: e != Engine::Collapsing && g.bool_with(0.3),
                upd: if g.bool_with(0.3) { Some(gen_uexpr(g, e)) } else { None },
            }
        }
        14 => Op::MoveRoundTrip(g.int(0u8..=NPART - 1)),
        15 => Op::AddColumn { ty: gen_ty(g, e), def: gen_def(g), reuse: g.bool_with(0.4) },
        26 => Op::RenameColumn(g.int(0usize..=3)),
        27 => {
            let n = g.int(4usize..=16);
            Op::Burst((0..n).map(|_| gen_row(g, e)).collect())
        }
        16 => Op::DropColumn(g.int(0usize..=3)),
        17 => Op::ModifyType(g.int(0usize..=3), g.int(0usize..=1)),
        18 => Op::ModifyDefault(g.int(0usize..=3), gen_def(g)),
        19 => Op::MaterializeColumn(g.int(0usize..=3)),
        20 => Op::ClearColumn(g.int(0usize..=3), g.int(0u8..=NPART - 1)),
        21 => Op::DetachTable,
        22 => Op::StopMerges,
        23 => Op::StartMerges,
        24 => Op::ApplyPatches,
        _ => Op::ApplyDeletedMask,
    }
}

pub fn gen_case(g: &mut Source, nvariants: usize) -> Case {
    let engine = *g.pick(&[Engine::Merge, Engine::Merge, Engine::Replacing, Engine::Summing, Engine::Collapsing]);
    let next = g.int(0usize..=2);
    let cfg = Cfg {
        engine,
        wide: g.bool(),
        gran: *g.pick(&[2u32, 3, 8192]),
        block_cols: g.bool_with(0.7),
        window: g.bool_with(0.35),
        stop_merges: g.bool_with(0.25),
        skip_index: g.bool_with(0.5),
        cleanup: engine == Engine::Replacing && g.bool_with(0.5),
        init_extras: (0..next).map(|_| (gen_ty(g, engine), gen_def(g))).collect(),
        check_preds: (0..g.int(1usize..=4)).map(|_| gen_pred(g, 2, false)).collect(),
        variants: (0..g.int(1usize..=4)).map(|_| g.int(0usize..=nvariants - 1)).collect(),
    };
    let nops = g.int(4usize..=40);
    let ops = (0..nops).map(|_| gen_op(g, engine)).collect();
    Case { cfg, ops }
}

fn simplify_op(op: &Op) -> Vec<Op> {
    let mut out = vec![];
    match op {
        Op::Insert(i) => {
            if i.rows.len() > 1 {
                for j in 0..i.rows.len() {
                    let mut x = i.clone();
                    x.rows.remove(j);
                    out.push(Op::Insert(x));
                }
            }
            if i.async_ {
                out.push(Op::Insert(Ins { async_: false, ..i.clone() }));
            }
            if i.token.is_some() {
                out.push(Op::Insert(Ins { token: None, ..i.clone() }));
            }
            if i.omit {
                out.push(Op::Insert(Ins { omit: false, ..i.clone() }));
            }
            if !i.ooi {
                out.push(Op::Insert(Ins { ooi: true, ..i.clone() }));
            }
        }
        Op::InsertSelect { n, kmod, a, order_all, token, small_blocks, ooi } => {
            for n2 in [5u32, *n / 10, *n / 2] {
                if n2 >= 1 && n2 < *n {
                    out.push(Op::InsertSelect { n: n2, kmod: *kmod, a: *a, order_all: *order_all, token: *token, small_blocks: *small_blocks, ooi: *ooi });
                }
            }
            if *small_blocks {
                out.push(Op::InsertSelect { n: *n, kmod: *kmod, a: *a, order_all: *order_all, token: *token, small_blocks: false, ooi: *ooi });
            }
            if token.is_some() {
                out.push(Op::InsertSelect { n: *n, kmod: *kmod, a: *a, order_all: *order_all, token: None, small_blocks: *small_blocks, ooi: *ooi });
            }
        }
        Op::LwDelete { pred, lw, part } => {
            for c in pred.children() {
                out.push(Op::LwDelete { pred: c, lw: *lw, part: *part });
            }
            if part.is_some() {
                out.push(Op::LwDelete { pred: pred.clone(), lw: *lw, part: None });
            }
        }
        Op::LwUpdate { col, e, pred, part, col2 } => {
            for c in pred.children() {
                out.push(Op::LwUpdate { col: *col, e: *e, pred: c, part: *part, col2: *col2 });
            }
            if part.is_some() {
                out.push(Op::LwUpdate { col: *col, e: *e, pred: pred.clone(), part: None, col2: *col2 });
            }
            if col2.is_some() {
                out.push(Op::LwUpdate { col: *col, e: *e, pred: pred.clone(), part: *part, col2: None });
            }
        }
        Op::AlterUpdate { col, e, pred, sync, lw, part } => {
            for c in pred.children() {
                out.push(Op::AlterUpdate { col: *col, e: *e, pred: c, sync: *sync, lw: *lw, part: *part });
            }
            if !*sync {
                out.push(Op::AlterUpdate { col: *col, e: *e, pred: pred.clone(), sync: true, lw: *lw, part: *part });
            }
        }
        Op::AlterDelete { pred, sync, part } => {
            for c in pred.children() {
                out.push(Op::AlterDelete { pred: c, sync: *sync, part: *part });
            }
            if !*sync {
                out.push(Op::AlterDelete { pred: pred.clone(), sync: true, part: *part });
            }
        }
        Op::Burst(rows) if rows.len() > 1 => {
            out.push(Op::Burst(rows[..rows.len() / 2].to_vec()));
            out.push(Op::Burst(rows[..rows.len() - 1].to_vec()));
        }
        Op::ReplaceFrom { p, rows, attach, upd } => {
            if rows.len() > 1 {
                out.push(Op::ReplaceFrom { p: *p, rows: rows[..rows.len() - 1].to_vec(), attach: *attach, upd: *upd });
            }
            if upd.is_some() {
                out.push(Op::ReplaceFrom { p: *p, rows: rows.clone(), attach: *attach, upd: None });
            }
        }
        _ => {}
    }
    out
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    let n = c.ops.len();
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
    for i in 0..n {
        for s in simplify_op(&c.ops[i]) {
            let mut d = c.clone();
            d.ops[i] = s;
            visit(d)?;
        }
    }
    if !c.cfg.init_extras.is_empty() {
        let mut d = c.clone();
        d.cfg.init_extras.pop();
        visit(d)?;
    }
    if c.cfg.check_preds.len() > 1 {
        for j in 0..c.cfg.check_preds.len() {
            let mut d = c.clone();
            d.cfg.check_preds.remove(j);
            visit(d)?;
        }
    }
    if c.cfg.variants.len() > 1 {
        for j in 0..c.cfg.variants.len() {
            let mut d = c.clone();
            d.cfg.variants.remove(j);
            visit(d)?;
        }
    }
    if c.cfg.stop_merges {
        let mut d = c.clone();
        d.cfg.stop_merges = false;
        visit(d)?;
    }
    if c.cfg.window {
        let mut d = c.clone();
        d.cfg.window = false;
        visit(d)?;
    }
    if c.cfg.skip_index {
        let mut d = c.clone();
        d.cfg.skip_index = false;
        visit(d)?;
    }
    if c.cfg.gran != 8192 {
        let mut d = c.clone();
        d.cfg.gran = 8192;
        visit(d)?;
    }
    if c.cfg.block_cols {
        let mut d = c.clone();
        d.cfg.block_cols = false;
        visit(d)?;
    }
    ControlFlow::Continue(())
}

//! Reference model: a naive nested-loop JOIN over the generated data, for one JOIN of two tables
//! with ALL (any kind), SEMI/ANTI/ANY LEFT/RIGHT strictness, `ON` built from equalities,
//! `isNotDistinctFrom`, comparisons and single-column filters, `USING` over columns of identical types,
//! and an optional `WHERE`. Returns the sorted TSV lines of the expected result, or None when the case is
//! outside the model.
use crate::gen::*;

fn fx_val(t: &Table, s: &Side, v: &V) -> Option<V> {
    let ty = t.tys[s.col];
    Some(match (s.fx, v) {
        (_, V::Null) => V::Null,
        (Fx::None, v) => v.clone(),
        (Fx::Plus1, V::I(x)) => match ty.base {
            Base::Int64 => V::I((*x as i64).wrapping_add(1) as i128),
            Base::UInt64 => V::I((*x as u64).wrapping_add(1) as i128),
            _ => V::I(x + 1),
        },
        (Fx::Mod3, V::I(x)) => V::I(x % 3),
        (Fx::ToStr, V::I(x)) => V::S(x.to_string().into_bytes()),
        // FixedString -> String drops the trailing zero bytes (`length(toString(toFixedString('a', 2)))` = 1)
        (Fx::ToStr, V::S(b)) if ty.base == Base::Fixed2 => {
            let mut b = b.clone();
            while b.last() == Some(&0) {
                b.pop();
            }
            V::S(b)
        }
        (Fx::ToStr, V::S(b)) => V::S(b.clone()),
        (Fx::Lower, V::S(b)) => V::S(b.to_ascii_lowercase()),
        (Fx::Len, V::S(b)) => V::I(b.len() as i128),
        _ => return None,
    })
}

fn cmp(a: &V, b: &V) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (V::I(x), V::I(y)) => Some(x.cmp(y)),
        (V::S(x), V::S(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// env[t] = the row of table t (output values: defaults for a row without match)
fn side(c: &Case, env: &[Vec<V>], s: &Side) -> V {
    fx_val(&c.tables[s.tab], s, &env[s.tab][s.col]).unwrap_or(V::Null)
}

fn is_fixed(c: &Case, s: &Side) -> bool {
    c.tables[s.tab].tys[s.col].base == Base::Fixed2 && matches!(s.fx, Fx::None | Fx::Lower)
}

/// String vs FixedString compares the String padded with zero bytes to the FixedString length
/// (`SELECT 'a' = toFixedString('a', 2)` is 1, also as a JOIN key)
fn cmp_f(a: &V, af: bool, b: &V, bf: bool) -> Option<std::cmp::Ordering> {
    let pad = |v: &V| match v {
        V::S(x) if x.len() < 2 => {
            let mut y = x.clone();
            y.resize(2, 0);
            V::S(y)
        }
        v => v.clone(),
    };
    match (af, bf) {
        (true, false) => cmp(a, &pad(b)),
        (false, true) => cmp(&pad(a), b),
        _ => cmp(a, b),
    }
}

fn eval(c: &Case, env: &[Vec<V>], a: &Atom) -> bool {
    use std::cmp::Ordering::Equal;
    match a {
        Atom::Eq(l, r) => {
            let (x, y) = (side(c, env, l), side(c, env, r));
            x != V::Null && y != V::Null && cmp_f(&x, is_fixed(c, l), &y, is_fixed(c, r)) == Some(Equal)
        }
        Atom::NotDistinct(l, r, _) => {
            let (x, y) = (side(c, env, l), side(c, env, r));
            (x == V::Null && y == V::Null) || (x != V::Null && y != V::Null && cmp_f(&x, is_fixed(c, l), &y, is_fixed(c, r)) == Some(Equal))
        }
        Atom::Cmp(op, l, r) => {
            let (x, y) = (side(c, env, l), side(c, env, r));
            let Some(o) = cmp_f(&x, is_fixed(c, l), &y, is_fixed(c, r)) else { return false };
            match op {
                CmpOp::Lt => o.is_lt(),
                CmpOp::Le => o.is_le(),
                CmpOp::Gt => o.is_gt(),
                CmpOp::Ge => o.is_ge(),
                CmpOp::Ne => o.is_ne(),
            }
        }
        Atom::Filt(t, col, p) => {
            let v = &env[*t][*col];
            let f = c.tables[*t].tys[*col].base == Base::Fixed2;
            match p {
                Pred::IsNull => *v == V::Null,
                Pred::NotNull => *v != V::Null,
                Pred::EqLit(l) => cmp_f(v, f, l, false) == Some(Equal),
                Pred::NeLit(l) => cmp_f(v, f, l, false).is_some_and(|o| o.is_ne()),
                Pred::GtLit(l) => cmp_f(v, f, l, false).is_some_and(|o| o.is_gt()),
            }
        }
    }
}

fn atom_supported(_c: &Case, _a: &Atom) -> bool {
    true
}

pub fn model(c: &Case) -> Option<Vec<String>> {
    if c.q.joins.len() != 1 || c.limit.is_some() || c.agg == 2 || c.view.is_some() {
        return None;
    }
    let j = &c.q.joins[0];
    let items = projection(c)?;
    match (j.strict, j.kind) {
        (_, Kind::Paste) | (Strict::Asof, _) | (Strict::Any, Kind::Inner) => return None,
        _ => {}
    }
    let (t0, t1) = (&c.tables[0], &c.tables[1]);
    let on: Vec<Vec<Atom>> = match &j.cond {
        Cond::None => vec![vec![]],
        Cond::On(d) => d.clone(),
        Cond::Using(cols) => {
            if cols.iter().any(|&k| t0.tys[k] != t1.tys[k]) {
                return None;
            }
            vec![cols.iter().map(|&k| Atom::Eq(Side { tab: 0, col: k, fx: Fx::None }, Side { tab: 1, col: k, fx: Fx::None })).collect()]
        }
    };
    if !on.iter().flatten().chain(c.q.wh.iter()).all(|a| atom_supported(c, a)) {
        return None;
    }
    let mut l = t0.all_rows();
    if c.dist {
        l.extend(t0.all_rows());
    }
    let r = t1.all_rows();
    if (l.len() as u64) * (r.len() as u64).max(1) > 3_000_000 {
        return None;
    }
    let dflt = |t: &Table| -> Vec<V> { (0..4).map(|i| if c.join_use_nulls { V::Null } else { t.tys[i].default_v() }).collect() };
    let (d0, d1) = (dflt(t0), dflt(t1));
    let matches = |a: &[V; 4], b: &[V; 4]| -> bool {
        let env = vec![a.to_vec(), b.to_vec()];
        on.iter().any(|conj| conj.iter().all(|x| eval(c, &env, x)))
    };
    // (left row, right row) pairs; None = no row on that side
    let mut pairs: Vec<(Option<usize>, Option<usize>)> = vec![];
    let mut rmatched = vec![false; r.len()];
    let mut lmatch: Vec<Vec<usize>> = vec![];
    for a in l.iter() {
        let m: Vec<usize> = r.iter().enumerate().filter(|(_, b)| matches(a, b)).map(|(k, _)| k).collect();
        for &k in &m {
            rmatched[k] = true;
        }
        lmatch.push(m);
    }
    match (j.strict, j.kind) {
        (Strict::All, Kind::Inner | Kind::Left | Kind::Right | Kind::Full | Kind::Cross) => {
            for (i, m) in lmatch.iter().enumerate() {
                for &k in m {
                    pairs.push((Some(i), Some(k)));
                }
                if m.is_empty() && matches!(j.kind, Kind::Left | Kind::Full) {
                    pairs.push((Some(i), None));
                }
            }
            if matches!(j.kind, Kind::Right | Kind::Full) {
                for (k, &m) in rmatched.iter().enumerate() {
                    if !m {
                        pairs.push((None, Some(k)));
                    }
                }
            }
        }
        (Strict::Semi, Kind::Left) => pairs.extend((0..l.len()).filter(|&i| !lmatch[i].is_empty()).map(|i| (Some(i), None))),
        (Strict::Anti, Kind::Left) => pairs.extend((0..l.len()).filter(|&i| lmatch[i].is_empty()).map(|i| (Some(i), None))),
        (Strict::Any, Kind::Left) => pairs.extend((0..l.len()).map(|i| (Some(i), None))),
        (Strict::Semi, Kind::Right) => pairs.extend((0..r.len()).filter(|&k| rmatched[k]).map(|k| (None, Some(k)))),
        (Strict::Anti, Kind::Right) => pairs.extend((0..r.len()).filter(|&k| !rmatched[k]).map(|k| (None, Some(k)))),
        (Strict::Any, Kind::Right) => pairs.extend((0..r.len()).map(|k| (None, Some(k)))),
        _ => return None,
    }
    let mut out = vec![];
    for (i, k) in pairs {
        let lv = i.map_or(d0.clone(), |i| l[i].to_vec());
        let rv = k.map_or(d1.clone(), |k| r[k].to_vec());
        let env = vec![lv, rv];
        if let Some(w) = &c.q.wh {
            if !eval(c, &env, w) {
                continue;
            }
        }
        let cells: Vec<String> = items
            .iter()
            .map(|it| match it {
                Item::Col(t, col) => env[*t][*col].tsv(),
                Item::Merged(col) => if i.is_some() { env[0][*col].tsv() } else { env[1][*col].tsv() },
                Item::Side(s) => side(c, &env, s).tsv(),
            })
            .collect();
        out.push(cells.join("\t"));
    }
    if c.agg == 1 {
        return Some(vec![out.len().to_string()]);
    }
    out.sort();
    Some(out)
}

/// ANY/SEMI validity: for the query with every column of both tables projected, the preserved side's rows
/// (as TSV text of its 4 columns) and, for each, the set of allowed texts of the other side's 4 columns.
/// `ANY`/`SEMI` may pick any matching row, but it must be a matching row (join.mdx: "If the right table has
/// several matching rows, only the first one found is joined").
pub struct AnySpec {
    /// true when the preserved side is the right table
    pub right: bool,
    /// expected multiset of preserved-side texts (sorted); None for ANY INNER (only pair validity is checked)
    pub preserved: Option<Vec<String>>,
    pub allowed: std::collections::HashMap<String, std::collections::HashSet<String>>,
}

pub fn any_spec(c: &Case) -> Option<AnySpec> {
    if c.q.joins.len() != 1 || c.q.wh.is_some() || c.variant.join_engine || c.view.is_some() || c.dist {
        return None;
    }
    let j = &c.q.joins[0];
    let right = match (j.strict, j.kind) {
        (Strict::Any | Strict::Semi, Kind::Left) | (Strict::Any, Kind::Inner) => false,
        (Strict::Any | Strict::Semi, Kind::Right) => true,
        _ => return None,
    };
    let (t0, t1) = (&c.tables[0], &c.tables[1]);
    let on: Vec<Vec<Atom>> = match &j.cond {
        Cond::On(d) => d.clone(),
        Cond::Using(cols) => {
            if cols.iter().any(|&k| t0.tys[k] != t1.tys[k]) {
                return None;
            }
            vec![cols.iter().map(|&k| Atom::Eq(Side { tab: 0, col: k, fx: Fx::None }, Side { tab: 1, col: k, fx: Fx::None })).collect()]
        }
        Cond::None => return None,
    };
    let l = t0.all_rows();
    let r = t1.all_rows();
    if (l.len() as u64) * (r.len() as u64).max(1) > 1_000_000 {
        return None;
    }
    let txt = |row: &[V]| row.iter().map(|v| v.tsv()).collect::<Vec<_>>().join("\t");
    let dflt = |t: &Table| -> Vec<V> { (0..4).map(|i| if c.join_use_nulls { V::Null } else { t.tys[i].default_v() }).collect() };
    let (pres, other, dother) = if right { (&r, &l, dflt(t0)) } else { (&l, &r, dflt(t1)) };
    let mut allowed: std::collections::HashMap<String, std::collections::HashSet<String>> = Default::default();
    let mut preserved = vec![];
    for p in pres.iter() {
        let mut set = std::collections::HashSet::new();
        for o in other.iter() {
            let env = if right { vec![o.to_vec(), p.to_vec()] } else { vec![p.to_vec(), o.to_vec()] };
            if on.iter().any(|conj| conj.iter().all(|x| eval(c, &env, x))) {
                set.insert(txt(o));
            }
        }
        let matched = !set.is_empty();
        if !matched && j.strict == Strict::Any && j.kind != Kind::Inner {
            set.insert(txt(&dother));
        }
        if matched || (j.strict == Strict::Any && j.kind != Kind::Inner) {
            preserved.push(txt(p));
        }
        allowed.entry(txt(p)).or_default().extend(set);
    }
    preserved.sort();
    Some(AnySpec { right, preserved: if j.kind == Kind::Inner { None } else { Some(preserved) }, allowed })
}

/// None when `rows` (TSV lines of the full projection) satisfy the spec, else a description
pub fn any_violation(spec: &AnySpec, rows: &[String]) -> Option<String> {
    let mut pres = vec![];
    for row in rows {
        let f: Vec<&str> = row.split('\t').collect();
        if f.len() != 8 {
            return Some(format!("row with {} fields: {row}", f.len()));
        }
        let (a, b) = (f[..4].join("\t"), f[4..].join("\t"));
        let (p, o) = if spec.right { (b, a) } else { (a, b) };
        match spec.allowed.get(&p) {
            None => return Some(format!("preserved row not in its table: {p:?} (row {row:?})")),
            Some(set) if !set.contains(&o) => return Some(format!("row {row:?}: the other side {o:?} is not a matching row; allowed {set:?}")),
            _ => {}
        }
        pres.push(p);
    }
    pres.sort();
    if let Some(exp) = &spec.preserved {
        if *exp != pres {
            return Some(format!("preserved rows differ: got {} expected {}; got {:?} expected {:?}", pres.len(), exp.len(), &pres[..pres.len().min(10)], &exp[..exp.len().min(10)]));
        }
    }
    None
}

//! Generator of ClickHouse statements as typed template trees.
//!
//! A node is a template (`$0`..`$9` refer to its children) or a list (children joined by a separator).
//! Expression nodes carry their result type, so the shrinker can replace a node by a child of the same
//! type, or by the simplest literal of that type, and keep the query executable.
use ephyra::Source;
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ty {
    I,
    F,
    S,
    B,
    A,
    T,
    D,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Expr(Ty),
    /// optional clause: the shrinker replaces it by nothing
    Opt,
    /// children joined by the separator; the shrinker drops elements
    List(&'static str),
    Node,
}

#[derive(Clone, Debug)]
pub struct E {
    pub t: String,
    pub k: Vec<E>,
    pub kind: Kind,
    pub tag: &'static str,
}

pub fn leaf(t: &str, kind: Kind, tag: &'static str) -> E {
    E { t: t.to_string(), k: vec![], kind, tag }
}
pub fn node(t: &str, k: Vec<E>, kind: Kind, tag: &'static str) -> E {
    E { t: t.to_string(), k, kind, tag }
}
pub fn list(sep: &'static str, k: Vec<E>, tag: &'static str) -> E {
    E { t: String::new(), k, kind: Kind::List(sep), tag }
}
pub fn opt(t: &str, k: Vec<E>, tag: &'static str) -> E {
    E { t: t.to_string(), k, kind: Kind::Opt, tag }
}
fn none() -> E {
    leaf("", Kind::Opt, "none")
}

pub fn render(e: &E) -> String {
    let mut s = String::new();
    render_into(e, &mut s);
    s
}

fn push_child(c: &E, out: &mut String) {
    let pos = out.len();
    render_into(c, out);
    // `-` followed by `-` would start a comment: keep the tokens apart
    if pos > 0 && out.as_bytes()[pos - 1] == b'-' && out.as_bytes().get(pos) == Some(&b'-') {
        out.insert(pos, ' ');
    }
}

fn render_into(e: &E, out: &mut String) {
    if let Kind::List(sep) = e.kind {
        for (i, c) in e.k.iter().enumerate() {
            if i > 0 {
                out.push_str(sep);
            }
            push_child(c, out);
        }
        return;
    }
    if e.k.is_empty() {
        out.push_str(&e.t);
        return;
    }
    let mut it = e.t.chars().peekable();
    while let Some(c) = it.next() {
        if c == '$' {
            if let Some(d) = it.peek().and_then(|d| d.to_digit(10)) {
                it.next();
                push_child(&e.k[d as usize], out);
                continue;
            }
        }
        out.push(c);
    }
}

pub fn tags(e: &E, f: &mut dyn FnMut(&'static str)) {
    f(e.tag);
    for c in &e.k {
        tags(c, f);
    }
}

pub fn simplest(ty: Ty) -> E {
    let t = match ty {
        Ty::I => "1",
        Ty::F => "0.5",
        Ty::S => "'a'",
        Ty::B => "1",
        Ty::A => "[1]",
        Ty::T => "(1, 'a')",
        Ty::D => "toDate('2020-01-01')",
    };
    leaf(t, Kind::Expr(ty), "lit_min")
}

/// Shrinker: replace a node by a child expression (same type first), an expression by the simplest
/// literal, drop optional clauses and list elements, then recurse.
pub fn shrink(e: &E, visit: &mut dyn FnMut(E) -> ControlFlow<()>) -> ControlFlow<()> {
    if let Kind::Expr(ty) = e.kind {
        for c in &e.k {
            if c.kind == Kind::Expr(ty) {
                visit(c.clone())?;
            }
        }
        if !(e.k.is_empty() && e.t.len() <= simplest(ty).t.len()) && e.tag != "lit_min" {
            visit(simplest(ty))?;
        }
        for c in &e.k {
            if let Kind::Expr(t2) = c.kind {
                if t2 != ty {
                    visit(c.clone())?;
                }
            }
        }
    }
    if e.kind == Kind::Opt && !(e.k.is_empty() && e.t.is_empty()) {
        visit(none())?;
    }
    if let Kind::List(_) = e.kind {
        if e.k.len() > 1 {
            for i in 0..e.k.len() {
                let mut e2 = e.clone();
                e2.k.remove(i);
                visit(e2)?;
            }
        }
    }
    for i in 0..e.k.len() {
        shrink(&e.k[i], &mut |c2| {
            let mut e2 = e.clone();
            e2.k[i] = c2;
            visit(e2)
        })?;
    }
    ControlFlow::Continue(())
}

/// Generation context.
#[derive(Clone)]
pub struct Cx {
    pub depth: u32,
    /// executable mode: only constructs that run over the fixed dataset
    pub exec: bool,
    pub agg: bool,
    pub win: bool,
    pub named_window: bool,
    pub lambda: Vec<&'static str>,
    pub has_z: bool,
    pub has_t2: bool,
    pub has_w: bool,
    pub alias_n: u32,
}

impl Cx {
    pub fn new(exec: bool) -> Cx {
        Cx { depth: 4, exec, agg: false, win: false, named_window: false, lambda: vec![], has_z: false, has_t2: false, has_w: false, alias_n: 0 }
    }
}

fn ex_leaf(g: &mut Source, cx: &mut Cx, ty: Ty) -> E {
    let k = Kind::Expr(ty);
    if !cx.lambda.is_empty() && matches!(ty, Ty::I) && g.bool_with(0.5) {
        let v = *g.pick(&cx.lambda);
        return leaf(v, k, "lambda_var");
    }
    let (tag, t): (&'static str, &str) = match ty {
        Ty::I => {
            let mut c: Vec<(u32, (&'static str, &str))> = vec![
                (6, ("col", "a")),
                (4, ("col", "b")),
                (2, ("col_q", "t.a")),
                (1, ("col_q", "`t`.`b`")),
                (1, ("col_q", "`a`")),
                (1, ("col_q", "\"a\"")),
                (1, ("col_q", "default.t.a")),
                (2, ("tuple_acc", "tup.1")),
                (1, ("tuple_acc", "tup.x")),
                (1, ("tuple_acc", "tup.`x`")),
                (1, ("map_acc", "m['k']")),
                (4, ("lit", "1")),
                (3, ("lit", "0")),
                (3, ("lit_neg", "-1")),
                (1, ("lit", "42")),
                (1, ("lit_neg", "-2147483648")),
                (1, ("lit_hex", "0x1F")),
                (1, ("lit_bin", "0b101")),
                (1, ("lit_us", "1_000")),
                (1, ("lit_neg", "-0")),
                (1, ("lit_big", "18446744073709551615")),
                (1, ("lit_big", "-9223372036854775808")),
                (2, ("param", "{p_i:Int32}")),
                (2, ("cast_op_neg", "-1::Int8")),
                (1, ("cast_op_neg", "(-1)::Int8")),
                (1, ("cast_op_neg", "- 1::Int8")),
                (1, ("cast_op", "1::UInt8")),
                (1, ("cast_op", "'7'::Int32")),
                (1, ("cast_kw", "CAST(-1 AS Int8)")),
                (1, ("lit_null", "NULL")),
                (1, ("scalar_sub", "(SELECT max(a) FROM t2)")),
                (1, ("arr_idx", "[1, 2][-1]")),
                (1, ("tuple_acc", "(1, 2).2")),
                (1, ("tuple_acc", "tuple(3, 4).1")),
            ];
            if cx.has_z {
                c.push((4, ("arrjoin_col", "z")));
            }
            if cx.has_t2 {
                c.push((3, ("join_col", "t2.a")));
            }
            if cx.has_w {
                c.push((3, ("with_ref", "w1")));
            }
            if cx.agg {
                c.push((3, ("agg_count", "count()")));
                c.push((1, ("agg_count", "COUNT(*)")));
            }
            if cx.win {
                c.push((2, ("win", "row_number() OVER ()")));
                if cx.named_window {
                    c.push((3, ("win_named", "count() OVER w")));
                    c.push((2, ("win_named", "rank() OVER w")));
                }
            }
            *g.weighted(&c)
        }
        Ty::F => *g.pick(&[
            ("col", "f"),
            ("col", "f"),
            ("lit_f", "1.5"),
            ("lit_f", "5."),
            ("lit_f", "1e3"),
            ("lit_f", "1e-3"),
            ("lit_f", "-0.25"),
            ("lit_inf", "inf"),
            ("lit_inf", "-inf"),
            ("lit_nan", "nan"),
            ("lit_f", "-0."),
            ("lit_f", "0.1"),
        ]),
        Ty::S => {
            let mut c: Vec<(u32, (&'static str, &str))> = vec![
                (8, ("col", "s")),
                (2, ("col_q", "t.s")),
                (1, ("tuple_acc", "tup.2")),
                (1, ("tuple_acc", "tup.y")),
                (3, ("lit_s", "'x'")),
                (2, ("lit_s", "''")),
                (1, ("lit_s_esc", "'a\\'b'")),
                (1, ("lit_s_dq", "'a''b'")),
                (1, ("lit_s_utf8", "'тест'")),
                (1, ("lit_s_esc", "'\\n\\t'")),
                (1, ("lit_s_esc", "'\\x41\\\\'")),
                (1, ("lit_s", "'%a_'")),
                (1, ("heredoc", "$$h'd$$")),
                (1, ("heredoc", "$tag$a$$b$tag$")),
                (2, ("param", "{p_s:String}")),
                (1, ("lit_s_comment", "'/* no */'")),
                (1, ("lit_s_comment", "'-- no'")),
                (1, ("lit_s", "'Ab'")),
            ];
            if cx.has_t2 {
                c.push((3, ("join_col", "t2.c")));
            }
            *g.weighted(&c)
        }
        Ty::B => *g.pick(&[
            ("lit_bool", "true"),
            ("lit_bool", "false"),
            ("cmp", "a > 3"),
            ("isnull", "isNull(b)"),
            ("cmp", "s = ''"),
            ("cmp", "a % 2 = 0"),
            ("exists", "EXISTS (SELECT 1 FROM t2 WHERE t2.a = 4)"),
            ("in_sub", "a IN (SELECT a FROM t2)"),
        ]),
        Ty::A => *g.pick(&[
            ("col", "arr"),
            ("col", "arr"),
            ("lit_arr", "[1, 2, 3]"),
            ("lit_arr", "[]"),
            ("lit_arr", "[-1, 0]"),
            ("fn", "range(3)"),
            ("fn", "array(1, 2)"),
            ("lit_arr", "[a, 1]"),
        ]),
        Ty::T => *g.pick(&[
            ("col", "tup"),
            ("col", "tup"),
            ("lit_tuple", "(1, 'a')"),
            ("fn", "tuple(a, s)"),
            ("lit_tuple", "(a, s)"),
            ("lit_tuple", "(-1, '')"),
        ]),
        Ty::D => *g.pick(&[
            ("col", "d"),
            ("col", "d"),
            ("fn", "toDate('2020-01-01')"),
            ("typed_lit", "DATE '2020-02-03'"),
            ("cast_op", "'2020-01-01'::Date"),
        ]),
    };
    leaf(t, k, tag)
}

/// a child: an expression, in parentheses or not (precedence then decides the parse)
fn sub(g: &mut Source, cx: &mut Cx, ty: Ty) -> E {
    let e = ex(g, cx, ty);
    if g.bool_with(0.3) {
        node("($0)", vec![e], Kind::Expr(ty), "paren")
    } else {
        e
    }
}

type Tpl = (&'static str, &'static str, &'static [Ty]);

const I_T: &[Tpl] = &[
    ("arith", "$0 + $1", &[Ty::I, Ty::I]),
    ("arith", "$0 - $1", &[Ty::I, Ty::I]),
    ("arith", "$0 * $1", &[Ty::I, Ty::I]),
    ("arith_mod", "$0 % $1", &[Ty::I, Ty::I]),
    ("arith_div", "$0 DIV $1", &[Ty::I, Ty::I]),
    ("arith_mod", "$0 MOD $1", &[Ty::I, Ty::I]),
    ("fn", "intDiv($0, $1)", &[Ty::I, Ty::I]),
    ("neg", "-$0", &[Ty::I]),
    ("neg", "- $0", &[Ty::I]),
    ("neg_fn", "negate($0)", &[Ty::I]),
    ("fn", "abs($0)", &[Ty::I]),
    ("fn", "length($0)", &[Ty::S]),
    ("fn", "length($0)", &[Ty::A]),
    ("arr_idx", "$0[$1]", &[Ty::A, Ty::I]),
    ("arr_idx", "$0[1]", &[Ty::A]),
    ("arr_idx", "[$0, $1][2]", &[Ty::I, Ty::I]),
    ("tuple_acc", "$0.1", &[Ty::T]),
    ("tuple_acc_neg", "-$0.1", &[Ty::T]),
    ("fn", "tupleElement($0, 1)", &[Ty::T]),
    ("if", "if($0, $1, $2)", &[Ty::B, Ty::I, Ty::I]),
    ("ternary", "$0 ? $1 : $2", &[Ty::B, Ty::I, Ty::I]),
    ("multiif", "multiIf($0, $1, $2, $3, $4)", &[Ty::B, Ty::I, Ty::B, Ty::I, Ty::I]),
    ("case", "CASE WHEN $0 THEN $1 ELSE $2 END", &[Ty::B, Ty::I, Ty::I]),
    ("case_x", "CASE $0 WHEN 1 THEN $1 WHEN 2 THEN $2 END", &[Ty::I, Ty::I, Ty::I]),
    ("cast_kw", "CAST($0 AS Int64)", &[Ty::I]),
    ("cast_kw", "CAST($0 AS Nullable(Int16))", &[Ty::I]),
    ("cast_op", "$0::Int64", &[Ty::I]),
    ("cast_op", "$0::Int32", &[Ty::F]),
    ("cast_fn", "CAST($0, 'Int16')", &[Ty::I]),
    ("fn", "toInt32OrZero($0)", &[Ty::S]),
    ("extract", "EXTRACT(DAY FROM $0)", &[Ty::D]),
    ("extract", "extract(YEAR FROM $0)", &[Ty::D]),
    ("position_in", "position($0 IN $1)", &[Ty::S, Ty::S]),
    ("position_in", "POSITION($0, $1)", &[Ty::S, Ty::S]),
    ("datediff", "dateDiff('day', $0, $1)", &[Ty::D, Ty::D]),
    ("datediff", "DATE_DIFF(DAY, $0, $1)", &[Ty::D, Ty::D]),
    ("lambda", "arraySum(lx -> $0, $1)", &[Ty::I, Ty::A]),
    ("lambda", "arrayCount((lx) -> $0, $1)", &[Ty::B, Ty::A]),
    ("lambda", "arrayFirst(lx -> $0, $1)", &[Ty::B, Ty::A]),
    ("fn", "bitAnd($0, $1)", &[Ty::I, Ty::I]),
    ("fn", "ifNull($0, 0)", &[Ty::I]),
    ("fn", "coalesce($0, $1)", &[Ty::I, Ty::I]),
    ("fn", "toInt32($0)", &[Ty::B]),
    ("fn", "toYear($0)", &[Ty::D]),
    ("fn", "indexOf($0, $1)", &[Ty::A, Ty::I]),
    ("plus_fn", "plus($0, $1)", &[Ty::I, Ty::I]),
    ("minus_fn", "minus($0, $1)", &[Ty::I, Ty::I]),
];

const I_AGG: &[Tpl] = &[
    ("agg", "sum($0)", &[Ty::I]),
    ("agg", "max($0)", &[Ty::I]),
    ("agg", "min($0)", &[Ty::I]),
    ("agg_if", "countIf($0)", &[Ty::B]),
    ("agg_if", "sumIf($0, $1)", &[Ty::I, Ty::B]),
    ("agg", "uniqExact($0)", &[Ty::I]),
    ("agg", "uniqExact($0)", &[Ty::S]),
    ("agg_distinct", "count(DISTINCT $0)", &[Ty::I]),
    ("agg_distinct", "sum(DISTINCT $0)", &[Ty::I]),
    ("agg_param", "quantileExact(0.5)($0)", &[Ty::I]),
    ("agg", "argMax($0, $1)", &[Ty::I, Ty::S]),
    ("agg", "count($0)", &[Ty::I]),
    ("agg_comb", "sumOrNull($0)", &[Ty::I]),
    ("agg_comb", "maxIf($0, $1)", &[Ty::I, Ty::B]),
    ("agg_nulls", "any($0) RESPECT NULLS", &[Ty::I]),
];

const I_WIN: &[Tpl] = &[
    ("win", "sum($0) OVER (PARTITION BY a % 2 ORDER BY a)", &[Ty::I]),
    ("win_frame", "sum($0) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", &[Ty::I]),
    ("win_frame", "max($0) OVER (ORDER BY a ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING)", &[Ty::I]),
    ("win_frame", "count($0) OVER (PARTITION BY s ORDER BY a RANGE BETWEEN 2 PRECEDING AND CURRENT ROW)", &[Ty::I]),
    ("win", "lagInFrame($0) OVER (ORDER BY a)", &[Ty::I]),
    ("win_nulls", "first_value($0) IGNORE NULLS OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)", &[Ty::I]),
    ("win_nulls", "last_value($0) RESPECT NULLS OVER (PARTITION BY a % 3 ORDER BY a)", &[Ty::I]),
    ("win", "row_number() OVER (PARTITION BY $0 ORDER BY a DESC)", &[Ty::I]),
    ("win", "dense_rank() OVER (ORDER BY $0, a)", &[Ty::I]),
];

const F_T: &[Tpl] = &[
    ("div", "$0 / $1", &[Ty::I, Ty::I]),
    ("arith", "$0 / $1", &[Ty::F, Ty::F]),
    ("arith", "$0 + $1", &[Ty::F, Ty::F]),
    ("arith", "$0 * $1", &[Ty::F, Ty::I]),
    ("neg", "-$0", &[Ty::F]),
    ("fn", "sqrt($0)", &[Ty::F]),
    ("fn", "round($0, 1)", &[Ty::F]),
    ("fn", "toFloat64($0)", &[Ty::I]),
    ("fn", "pow($0, 2)", &[Ty::F]),
    ("if", "if($0, $1, $2)", &[Ty::B, Ty::F, Ty::F]),
    ("cast_op", "$0::Float32", &[Ty::I]),
];
const F_AGG: &[Tpl] = &[("agg", "avg($0)", &[Ty::I]), ("agg", "sum($0)", &[Ty::F]), ("agg_comb", "avgIf($0, $1)", &[Ty::F, Ty::B])];

const S_T: &[Tpl] = &[
    ("fn", "concat($0, $1)", &[Ty::S, Ty::S]),
    ("concat_op", "$0 || $1", &[Ty::S, Ty::S]),
    ("fn", "substring($0, 1, 2)", &[Ty::S]),
    ("substring_from", "substring($0 FROM 2 FOR 1)", &[Ty::S]),
    ("substring_from", "SUBSTRING($0 FROM 2)", &[Ty::S]),
    ("trim", "trim(BOTH 'a' FROM $0)", &[Ty::S]),
    ("trim", "trim(LEADING ' ' FROM $0)", &[Ty::S]),
    ("trim", "TRIM(TRAILING $1 FROM $0)", &[Ty::S, Ty::S]),
    ("fn", "upper($0)", &[Ty::S]),
    ("fn", "toString($0)", &[Ty::I]),
    ("fn", "toString($0)", &[Ty::D]),
    ("fn", "toString($0)", &[Ty::A]),
    ("fn", "toTypeName($0)", &[Ty::T]),
    ("if", "if($0, $1, $2)", &[Ty::B, Ty::S, Ty::S]),
    ("ternary", "$0 ? $1 : $2", &[Ty::B, Ty::S, Ty::S]),
    ("case", "CASE WHEN $0 THEN $1 END", &[Ty::B, Ty::S]),
    ("tuple_acc", "$0.2", &[Ty::T]),
    ("fn", "repeat($0, 2)", &[Ty::S]),
    ("fn", "format('{}-{}', $0, $1)", &[Ty::S, Ty::I]),
    ("fn", "replaceAll($0, 'a', 'b')", &[Ty::S]),
    ("fn", "reverse($0)", &[Ty::S]),
    ("fn", "lower($0)", &[Ty::S]),
    ("cast_kw", "CAST($0 AS String)", &[Ty::I]),
    ("cast_op", "$0::String", &[Ty::F]),
    ("fn", "dateName('month', $0)", &[Ty::D]),
];
const S_AGG: &[Tpl] = &[("agg", "max($0)", &[Ty::S]), ("agg", "argMin($0, $1)", &[Ty::S, Ty::I]), ("agg", "min($0)", &[Ty::S])];

const B_T: &[Tpl] = &[
    ("cmp", "$0 = $1", &[Ty::I, Ty::I]),
    ("cmp", "$0 == $1", &[Ty::I, Ty::I]),
    ("cmp", "$0 != $1", &[Ty::I, Ty::I]),
    ("cmp", "$0 <> $1", &[Ty::I, Ty::I]),
    ("cmp", "$0 < $1", &[Ty::I, Ty::I]),
    ("cmp", "$0 >= $1", &[Ty::I, Ty::I]),
    ("cmp", "$0 = $1", &[Ty::S, Ty::S]),
    ("cmp", "$0 > $1", &[Ty::S, Ty::S]),
    ("cmp", "$0 <= $1", &[Ty::F, Ty::F]),
    ("cmp", "$0 = $1", &[Ty::A, Ty::A]),
    ("cmp", "$0 = $1", &[Ty::T, Ty::T]),
    ("cmp", "$0 < $1", &[Ty::D, Ty::D]),
    ("cmp", "$0 = $1", &[Ty::B, Ty::B]),
    ("not", "NOT $0", &[Ty::B]),
    ("not", "not($0)", &[Ty::B]),
    ("not", "NOT $0 = $1", &[Ty::I, Ty::I]),
    ("and", "$0 AND $1", &[Ty::B, Ty::B]),
    ("or", "$0 OR $1", &[Ty::B, Ty::B]),
    ("and_or", "$0 OR $1 AND $2", &[Ty::B, Ty::B, Ty::B]),
    ("fn", "xor($0, $1)", &[Ty::B, Ty::B]),
    ("between", "$0 BETWEEN $1 AND $2", &[Ty::I, Ty::I, Ty::I]),
    ("between", "$0 NOT BETWEEN $1 AND $2", &[Ty::I, Ty::I, Ty::I]),
    ("between_and", "$0 BETWEEN $1 AND $2 AND $3", &[Ty::I, Ty::I, Ty::I, Ty::B]),
    ("in_list", "$0 IN ($1, $2)", &[Ty::I, Ty::I, Ty::I]),
    ("in_list", "$0 NOT IN (1, 2)", &[Ty::I]),
    ("in_list", "$0 IN (1)", &[Ty::I]),
    ("in_list", "$0 IN ('x', 'ab')", &[Ty::S]),
    ("in_tuple", "($0, $1) IN ((1, 'a'), (2, 'b'))", &[Ty::I, Ty::S]),
    ("in_sub", "$0 IN (SELECT a FROM t2)", &[Ty::I]),
    ("in_sub", "$0 GLOBAL IN (SELECT a FROM t2)", &[Ty::I]),
    ("in_sub", "$0 NOT IN (SELECT a + 1 FROM t2)", &[Ty::I]),
    ("like", "$0 LIKE $1", &[Ty::S, Ty::S]),
    ("like", "$0 NOT LIKE '%a%'", &[Ty::S]),
    ("like", "$0 ILIKE 'A%'", &[Ty::S]),
    ("like", "$0 NOT ILIKE $1", &[Ty::S, Ty::S]),
    ("regexp", "$0 REGEXP 'a'", &[Ty::S]),
    ("fn", "match($0, '^a')", &[Ty::S]),
    ("is_null", "$0 IS NULL", &[Ty::I]),
    ("is_null", "$0 IS NOT NULL", &[Ty::I]),
    ("is_null", "$0 IS NULL", &[Ty::B]),
    ("distinct_from", "$0 IS NOT DISTINCT FROM $1", &[Ty::I, Ty::I]),
    ("distinct_from", "$0 IS DISTINCT FROM $1", &[Ty::I, Ty::I]),
    ("spaceship", "$0 <=> $1", &[Ty::I, Ty::I]),
    ("fn", "has($0, $1)", &[Ty::A, Ty::I]),
    ("fn", "empty($0)", &[Ty::S]),
    ("fn", "notEmpty($0)", &[Ty::A]),
    ("interval_cmp", "$0 < $1 + INTERVAL 1 DAY", &[Ty::D, Ty::D]),
    ("if", "if($0, $1, $2)", &[Ty::B, Ty::B, Ty::B]),
    ("cmp_chain", "$0 = $1 = $2", &[Ty::I, Ty::I, Ty::B]),
    ("lambda", "arrayExists(lx -> $0, $1)", &[Ty::B, Ty::A]),
    ("lambda", "arrayAll((lx, ly) -> $0, $1, $2)", &[Ty::B, Ty::A, Ty::A]),
];
const B_AGG: &[Tpl] = &[("agg", "max($0)", &[Ty::B]), ("agg_cmp", "count() > $0", &[Ty::I])];

const A_T: &[Tpl] = &[
    ("lit_arr", "[$0, $1]", &[Ty::I, Ty::I]),
    ("lambda", "arrayMap(lx -> $0, $1)", &[Ty::I, Ty::A]),
    ("lambda", "arrayFilter(lx -> $0, $1)", &[Ty::B, Ty::A]),
    ("lambda", "arrayMap((lx, ly) -> $0, $1, $2)", &[Ty::I, Ty::A, Ty::A]),
    ("fn", "arrayConcat($0, $1)", &[Ty::A, Ty::A]),
    ("fn", "range(abs($0) % 5)", &[Ty::I]),
    ("fn", "arraySort($0)", &[Ty::A]),
    ("fn", "arrayReverse($0)", &[Ty::A]),
    ("fn", "arraySlice($0, 1, 2)", &[Ty::A]),
    ("if", "if($0, $1, $2)", &[Ty::B, Ty::A, Ty::A]),
    ("cast_op", "$0::Array(Int64)", &[Ty::A]),
    ("cast_kw", "CAST($0 AS Array(Int32))", &[Ty::S]),
];
const A_AGG: &[Tpl] = &[("agg", "groupArray($0)", &[Ty::I]), ("agg", "groupUniqArray($0)", &[Ty::I])];

const T_T: &[Tpl] = &[
    ("lit_tuple", "($0, $1)", &[Ty::I, Ty::S]),
    ("fn", "tuple($0, $1)", &[Ty::I, Ty::S]),
    ("if", "if($0, $1, $2)", &[Ty::B, Ty::T, Ty::T]),
    ("cast_kw", "CAST($0, 'Tuple(Int32, String)')", &[Ty::T]),
];

const D_T: &[Tpl] = &[
    ("interval", "$0 + INTERVAL $1 DAY", &[Ty::D, Ty::I]),
    ("interval", "$0 - INTERVAL 1 MONTH", &[Ty::D]),
    ("interval_str", "$0 + INTERVAL '2 day'", &[Ty::D]),
    ("interval", "$0 + INTERVAL 1 + 1 DAY", &[Ty::D]),
    ("interval", "$0 + INTERVAL (1 + 1) WEEK", &[Ty::D]),
    ("interval_fn", "$0 + toIntervalDay($1)", &[Ty::D, Ty::I]),
    ("fn", "addDays($0, 1)", &[Ty::D]),
    ("fn", "toStartOfMonth($0)", &[Ty::D]),
    ("date_add", "DATE_ADD(DAY, 1, $0)", &[Ty::D]),
    ("date_add", "date_add(($0), INTERVAL 3 DAY)", &[Ty::D]),
    ("date_add", "DATE_SUB(MONTH, $1, $0)", &[Ty::D, Ty::I]),
    ("arith", "$0 + $1", &[Ty::D, Ty::I]),
    ("if", "if($0, $1, $2)", &[Ty::B, Ty::D, Ty::D]),
];
const D_AGG: &[Tpl] = &[("agg", "max($0)", &[Ty::D])];

pub fn ex(g: &mut Source, cx: &mut Cx, ty: Ty) -> E {
    if cx.depth == 0 || g.bool_with(0.28) {
        return ex_leaf(g, cx, ty);
    }
    // aggregates and window functions: their arguments are plain expressions
    let (agg, win): (&[Tpl], &[Tpl]) = match ty {
        Ty::I => (I_AGG, I_WIN),
        Ty::F => (F_AGG, &[]),
        Ty::S => (S_AGG, &[]),
        Ty::B => (B_AGG, &[]),
        Ty::A => (A_AGG, &[]),
        Ty::D => (D_AGG, &[]),
        Ty::T => (&[], &[]),
    };
    if cx.agg && !agg.is_empty() && g.bool_with(0.35) {
        let (tag, t, tys) = *g.pick(agg);
        let mut inner = cx.clone();
        inner.agg = false;
        inner.win = false;
        inner.depth = cx.depth.saturating_sub(1).min(2);
        let k: Vec<E> = tys.iter().map(|ty| sub(g, &mut inner, *ty)).collect();
        cx.alias_n = inner.alias_n;
        return node(t, k, Kind::Expr(ty), tag);
    }
    if cx.win && !win.is_empty() && g.bool_with(0.3) {
        let (tag, t, tys) = *g.pick(win);
        let mut inner = cx.clone();
        inner.win = false;
        inner.depth = cx.depth.saturating_sub(1).min(2);
        let k: Vec<E> = tys.iter().map(|ty| sub(g, &mut inner, *ty)).collect();
        cx.alias_n = inner.alias_n;
        return node(t, k, Kind::Expr(ty), tag);
    }
    // an alias inside an expression
    if g.bool_with(0.04) {
        cx.alias_n += 1;
        let name = format!("ia{}", cx.alias_n);
        cx.depth -= 1;
        let e = sub(g, cx, ty);
        cx.depth += 1;
        let t = if g.bool() { format!("($0 AS {name})") } else { format!("identity($0 AS {name})") };
        return node(&t, vec![e], Kind::Expr(ty), "inner_alias");
    }
    let tpls: &[Tpl] = match ty {
        Ty::I => I_T,
        Ty::F => F_T,
        Ty::S => S_T,
        Ty::B => B_T,
        Ty::A => A_T,
        Ty::T => T_T,
        Ty::D => D_T,
    };
    let (tag, t, tys) = *g.pick(tpls);
    cx.depth -= 1;
    let is_lambda = tag == "lambda";
    let mut k = Vec::new();
    for (i, cty) in tys.iter().enumerate() {
        if is_lambda && i == 0 {
            let saved = cx.lambda.clone();
            cx.lambda = if t.contains("ly") { vec!["lx", "ly"] } else { vec!["lx"] };
            // lambda bodies cannot contain aggregates or window functions
            let (sa, sw) = (cx.agg, cx.win);
            cx.agg = false;
            cx.win = false;
            k.push(sub(g, cx, *cty));
            cx.agg = sa;
            cx.win = sw;
            cx.lambda = saved;
        } else {
            k.push(sub(g, cx, *cty));
        }
    }
    cx.depth += 1;
    node(t, k, Kind::Expr(ty), tag)
}

/// percentage of executable cases that are keyword-alias cases (env P10_KW_RATE)
pub static KW_RATE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(25);

pub fn any_ty(g: &mut Source) -> Ty {
    *g.weighted(&[(6, Ty::I), (2, Ty::F), (4, Ty::S), (3, Ty::B), (2, Ty::A), (1, Ty::T), (2, Ty::D)])
}

// ---------------------------------------------------------------------------------------------
// SELECT

fn alias_item(g: &mut Source, e: E, name: &str) -> E {
    match g.int(0u32..=9) {
        0..=4 => node(&format!("$0 AS {name}"), vec![e], Kind::Node, "item_alias"),
        5 => node(&format!("$0 {name}"), vec![e], Kind::Node, "item_alias_noas"),
        6 => node(&format!("$0 AS `{name}`"), vec![e], Kind::Node, "item_alias_q"),
        _ => e,
    }
}

/// An executable (over t/t2/tb) or syntax-only SELECT. `top` = outermost query (may get FORMAT).
pub fn select(g: &mut Source, cx0: &Cx, top: bool) -> E {
    let mut cx = cx0.clone();
    cx.lambda.clear();
    let mut clauses: Vec<E> = Vec::new();
    // WITH
    if g.bool_with(0.15) {
        let mut items = Vec::new();
        let mut c2 = cx.clone();
        c2.depth = 2;
        let w = sub(g, &mut c2, Ty::I);
        items.push(node("$0 AS w1", vec![w], Kind::Node, "with_expr"));
        if g.bool_with(0.4) {
            items.push(leaf("w2 AS (SELECT a, c FROM t2)", Kind::Node, "with_cte"));
        }
        clauses.push(opt("WITH $0", vec![list(", ", items, "with_list")], "with"));
        cx.has_w = true;
    }
    // FROM decisions first (they define which columns exist)
    let big = cx.exec && g.bool_with(0.08);
    let src = if big {
        leaf("FROM tb", Kind::Node, "from_big")
    } else {
        let c: &[(u32, (&'static str, &str))] = &[
            (10, ("from", "FROM t")),
            (1, ("from_db", "FROM default.t")),
            (1, ("from_alias", "FROM t AS t")),
            (1, ("from_sub", "FROM (SELECT * FROM t) AS t")),
            (1, ("from_final", "FROM t FINAL")),
            (1, ("from_param", "FROM {p_t:Identifier}")),
            (1, ("from_quoted", "FROM `t`")),
        ];
        let (tag, t) = *g.weighted(c);
        leaf(t, Kind::Node, tag)
    };
    let mut joins: Vec<E> = Vec::new();
    if g.bool_with(0.15) {
        cx.has_z = true;
        let (tag, t) = *g.pick(&[
            ("array_join", "ARRAY JOIN arr AS z"),
            ("array_join_left", "LEFT ARRAY JOIN arr AS z"),
            ("array_join", "ARRAY JOIN [1, 2] AS z"),
            ("array_join_map", "ARRAY JOIN arrayMap(x -> x * 2, arr) AS z"),
        ]);
        joins.push(opt(t, vec![leaf("", Kind::Node, "x")], tag).with_t(t));
    }
    if g.bool_with(0.2) {
        cx.has_t2 = true;
        let kind = *g.pick(&[
            "", "INNER ", "LEFT ", "RIGHT ", "FULL ", "LEFT OUTER ", "ANY LEFT ", "ALL INNER ", "LEFT SEMI ", "LEFT ANTI ", "ANY INNER ",
            "GLOBAL LEFT ", "FULL OUTER ",
        ]);
        let (tag, cond) = *g.pick(&[
            ("join_on", "ON t.a = t2.a"),
            ("join_on", "ON t2.a = t.a"),
            ("join_on_or", "ON t.a = t2.a OR t.a = t2.a + 1"),
            ("join_on_and", "ON t.a = t2.a AND t2.c != ''"),
            ("join_using", "USING (a)"),
            ("join_using", "USING a"),
        ]);
        let t = if g.bool_with(0.15) {
            "CROSS JOIN t2".to_string()
        } else if g.bool_with(0.1) {
            "ASOF LEFT JOIN t2 ON t.s = t2.c AND t.a >= t2.a".to_string()
        } else if g.bool_with(0.1) {
            format!("{kind}JOIN (SELECT a, c FROM t2) AS t2 {cond}")
        } else {
            format!("{kind}JOIN t2 {cond}")
        };
        joins.push(leaf(&t, Kind::Opt, tag));
    }
    let agg = g.bool_with(0.3);
    let win = !agg && g.bool_with(0.25);
    let named_window = win && g.bool_with(0.4);
    // SELECT list
    let mut items = Vec::new();
    let mut keys: Vec<(String, E)> = Vec::new();
    let mut ic = cx.clone();
    ic.depth = g.int(1u32..=4);
    if agg {
        let nk = g.int(0usize..=2);
        for i in 0..nk {
            let ty = *g.pick(&[Ty::I, Ty::S, Ty::I, Ty::B]);
            let mut kc = ic.clone();
            kc.depth = 2;
            let e = match ty {
                Ty::I => leaf(*g.pick(&["a % 3", "b", "length(s)", "intDiv(a, 7)", "tup.1"]), Kind::Expr(Ty::I), "gkey"),
                Ty::S => leaf(*g.pick(&["s", "upper(s)", "toString(d)"]), Kind::Expr(Ty::S), "gkey"),
                _ => sub(g, &mut kc, ty),
            };
            let name = format!("k{i}");
            items.push(node(&format!("$0 AS {name}"), vec![e.clone()], Kind::Node, "item_key"));
            keys.push((name, e));
        }
        ic.agg = true;
        let na = g.int(1usize..=3);
        for i in 0..na {
            let ty = any_ty(g);
            let e = ex(g, &mut ic, ty);
            items.push(alias_item(g, e, &format!("c{i}")));
        }
    } else {
        ic.win = win;
        ic.named_window = named_window;
        let n = g.int(1usize..=4);
        for i in 0..n {
            if !cx.has_t2 && !cx.has_z && g.bool_with(0.12) {
                let (tag, t) = *g.pick(&[
                    ("star", "*"),
                    ("star_q", "t.*"),
                    ("star_except", "* EXCEPT (m)"),
                    ("star_except", "* EXCEPT m"),
                    ("star_except", "* EXCEPT (m, tup)"),
                    ("star_replace", "* REPLACE (a + 1 AS a)"),
                    ("star_replace", "* EXCEPT (m) REPLACE (toString(a) AS a)"),
                    ("columns_re", "COLUMNS('^[ab]$')"),
                    ("columns_apply", "COLUMNS('^(s|arr)$') APPLY length"),
                    ("columns_apply", "COLUMNS('^(s|arr)$') APPLY(length)"),
                    ("columns_apply_lambda", "COLUMNS('^[ab]$') APPLY(x -> x + 1)"),
                    ("columns_list", "COLUMNS(a, s)"),
                    ("star_apply", "t.* EXCEPT (m, tup, arr, d) APPLY toString"),
                    ("columns_except", "COLUMNS('^[a-f]$') EXCEPT (b, d)"),
                ]);
                items.push(leaf(t, Kind::Node, tag));
                continue;
            }
            let ty = any_ty(g);
            let e = ex(g, &mut ic, ty);
            items.push(alias_item(g, e, &format!("c{i}")));
        }
    }
    cx.alias_n = ic.alias_n;
    let mut sel = String::from("SELECT ");
    let mut stag = "select";
    match g.int(0u32..=19) {
        0 | 1 => {
            sel.push_str("DISTINCT ");
            stag = "distinct";
        }
        2 if !agg => {
            sel.push_str("DISTINCT ON (a) ");
            stag = "distinct_on";
        }
        3 => {
            sel.push_str("TOP 5 ");
            stag = "top";
        }
        _ => {}
    }
    if items.is_empty() {
        items.push(leaf("count()", Kind::Node, "agg_count"));
    }
    let trailing = false;
    let sel_t = if trailing { format!("{sel}$0,") } else { format!("{sel}$0") };
    clauses.push(node(&sel_t, vec![list(", ", items, "items")], Kind::Node, stag));
    clauses.push(src);
    clauses.extend(joins);
    let mut c3 = cx.clone();
    c3.depth = 3;
    if g.bool_with(0.1) && !cx.has_t2 {
        clauses.push(opt("PREWHERE $0", vec![sub(g, &mut c3, Ty::B)], "prewhere"));
    }
    if g.bool_with(0.4) {
        clauses.push(opt("WHERE $0", vec![sub(g, &mut c3, Ty::B)], "where"));
    }
    if agg && !keys.is_empty() {
        let names: Vec<String> = keys.iter().map(|k| k.0.clone()).collect();
        let (tag, t) = match g.int(0u32..=9) {
            0 if names.len() == 2 => ("grouping_sets", format!("GROUP BY GROUPING SETS (({}), ({}), ())", names[0], names[1])),
            1 => ("grouping_sets", format!("GROUP BY GROUPING SETS ({}, ())", names.join(", "))),
            2 => ("rollup", format!("GROUP BY ROLLUP({})", names.join(", "))),
            3 => ("rollup", format!("GROUP BY {} WITH ROLLUP", names.join(", "))),
            4 => ("cube", format!("GROUP BY CUBE({})", names.join(", "))),
            5 => ("cube", format!("GROUP BY {} WITH CUBE", names.join(", "))),
            6 => ("group_all", "GROUP BY ALL".to_string()),
            7 => ("group_pos", format!("GROUP BY {}", (1..=names.len()).map(|i| i.to_string()).collect::<Vec<_>>().join(", "))),
            _ => ("group_by", format!("GROUP BY {}", names.join(", "))),
        };
        // the key expressions themselves instead of their aliases
        if tag == "group_by" && g.bool_with(0.3) {
            let ks: Vec<E> = keys.iter().map(|k| k.1.clone()).collect();
            clauses.push(node("GROUP BY $0", vec![list(", ", ks, "gkeys")], Kind::Node, "group_by_expr"));
        } else {
            clauses.push(leaf(&t, Kind::Node, tag));
        }
        if g.bool_with(0.2) {
            clauses.push(leaf("WITH TOTALS", Kind::Opt, "totals"));
        }
    }
    if agg && g.bool_with(0.25) {
        let mut hc = c3.clone();
        hc.agg = true;
        clauses.push(opt("HAVING $0", vec![sub(g, &mut hc, Ty::B)], "having"));
    }
    if named_window {
        let w = *g.pick(&[
            "WINDOW w AS (ORDER BY a)",
            "WINDOW w AS (PARTITION BY a % 2 ORDER BY a DESC)",
            "WINDOW w AS (ORDER BY a ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING)",
        ]);
        clauses.push(leaf(w, Kind::Node, "window_named"));
    }
    if win && g.bool_with(0.3) {
        let mut qc = c3.clone();
        qc.win = true;
        qc.named_window = named_window;
        clauses.push(opt("QUALIFY $0", vec![sub(g, &mut qc, Ty::B)], "qualify"));
    }
    let ordered = g.bool_with(0.45);
    if ordered {
        let mut oc = c3.clone();
        oc.depth = 2;
        oc.agg = agg;
        oc.win = win;
        oc.named_window = named_window;
        let n = g.int(1usize..=2);
        let mut els = Vec::new();
        if g.bool_with(0.2) {
            els.push(leaf(*g.pick(&["ALL", "ALL DESC", "1", "1 DESC NULLS FIRST"]), Kind::Node, "order_all"));
        } else {
            for _ in 0..n {
                let ty = *g.pick(&[Ty::I, Ty::S, Ty::F]);
                let e = if !agg && g.bool_with(0.5) {
                    leaf(*g.pick(&["a", "s", "b", "f"]), Kind::Expr(Ty::I), "order_col")
                } else if agg && !keys.is_empty() {
                    leaf(&keys[0].0, Kind::Expr(Ty::I), "order_key")
                } else {
                    sub(g, &mut oc, ty)
                };
                let m = *g.pick(&["", " ASC", " DESC", " DESC NULLS LAST", " NULLS FIRST", " ASC NULLS LAST", " COLLATE 'en'"]);
                els.push(node(&format!("$0{m}"), vec![e], Kind::Node, "order_el"));
            }
        }
        let mut ob = node("ORDER BY $0", vec![list(", ", els, "order_list")], Kind::Opt, "order_by");
        if !agg && g.bool_with(0.08) {
            ob = node("ORDER BY a WITH FILL FROM -2 TO 25 STEP 3", vec![], Kind::Opt, "with_fill");
        }
        clauses.push(ob);
    }
    if g.bool_with(0.1) {
        let mut lc = c3.clone();
        lc.depth = 1;
        let e = if agg && !keys.is_empty() { leaf(&keys[0].0, Kind::Expr(Ty::I), "lb_key") } else { sub(g, &mut lc, Ty::I) };
        let t = *g.pick(&["LIMIT 2 BY $0", "LIMIT 1, 1 BY $0", "LIMIT 1 OFFSET 1 BY $0", "LIMIT 1 BY $0, a"]);
        let t = if agg && t.ends_with(", a") { "LIMIT 2 BY $0" } else { t };
        clauses.push(opt(t, vec![e], "limit_by"));
    }
    if big || g.bool_with(0.3) {
        let mut c: Vec<(u32, (&'static str, &str))> = vec![
            (4, ("limit", "LIMIT 5")),
            (2, ("limit_comma", "LIMIT 2, 3")),
            (2, ("limit_offset", "LIMIT 3 OFFSET 2")),
            (1, ("limit_zero", "LIMIT 0")),
            (1, ("limit_neg", "LIMIT -3")),
            (1, ("limit_frac", "LIMIT 0.5")),
            (1, ("offset_only", "OFFSET 18")),
            (1, ("limit_after", "LIMIT 4 AFTER a >= 3")),
            (1, ("limit_until", "LIMIT UNTIL a > 5")),
            (1, ("limit_after", "LIMIT AFTER a % 5 = 0 ALL UNTIL a % 5 = 2")),
        ];
        if ordered {
            c.push((2, ("with_ties", "LIMIT 3 WITH TIES")));
            c.push((2, ("fetch", "OFFSET 2 ROWS FETCH FIRST 3 ROWS ONLY")));
            c.push((1, ("fetch", "OFFSET 1 ROW FETCH NEXT 2 ROWS WITH TIES")));
        }
        let (tag, t) = *g.weighted(&c);
        let t = if big && (t.contains("AFTER") || t.contains("UNTIL") || t.contains("OFFSET 18") || t.contains("-3") || t.contains("0.5")) { "LIMIT 7" } else { t };
        clauses.push(leaf(t, Kind::Opt, tag));
    }
    if g.bool_with(0.1) {
        let (tag, t) = *g.pick(&[
            ("settings", "SETTINGS max_block_size = 3"),
            ("settings", "SETTINGS max_block_size = 1, max_threads = 1"),
            ("settings", "SETTINGS join_use_nulls = 1"),
            ("settings", "SETTINGS join_algorithm = 'full_sorting_merge'"),
            ("settings", "SETTINGS enable_analyzer = 1"),
        ]);
        clauses.push(leaf(t, Kind::Opt, tag));
    }
    if top && g.bool_with(0.1) {
        let f = *g.pick(&["FORMAT TSVWithNames", "FORMAT CSV", "FORMAT JSONEachRow", "FORMAT Values", "FORMAT PrettyCompactMonoBlock", "FORMAT JSONCompactEachRow", "FORMAT Vertical"]);
        clauses.push(leaf(f, Kind::Opt, "format"));
    }
    list(" ", clauses, "select_q")
}

impl E {
    fn with_t(mut self, t: &str) -> E {
        self.t = t.to_string();
        self.k.clear();
        self
    }
}

/// Top-level executable query: a SELECT, a set operation, or a pipe/FROM-first form.
pub fn exec_query(g: &mut Source) -> E {
    let cx = Cx::new(true);
    if g.bool_with(KW_RATE.load(std::sync::atomic::Ordering::Relaxed) as f64 / 100.0) {
        return kw_query(g);
    }
    match g.int(0u32..=19) {
        0 | 1 => {
            // set operations over single-column selects of the same type
            let ty = *g.pick(&[Ty::I, Ty::S]);
            let mut mk = |g: &mut Source, from: &str| {
                let mut c = Cx::new(true);
                c.depth = 2;
                let e = sub(g, &mut c, ty);
                node(&format!("SELECT $0 AS x {from}"), vec![e], Kind::Node, "setop_arm")
            };
            let l = mk(g, "FROM t");
            let r = mk(g, "FROM t2 WHERE a < 6");
            let op = *g.pick(&["UNION ALL", "UNION DISTINCT", "INTERSECT", "EXCEPT", "INTERSECT DISTINCT", "EXCEPT ALL"]);
            let t = match g.int(0u32..=4) {
                0 => format!("($0) {op} ($1)"),
                1 => format!("SELECT * FROM ($0 {op} $1) ORDER BY ALL"),
                2 => format!("$0 {op} $1 ORDER BY x"),
                3 => {
                    let r2 = mk(g, "FROM t WHERE a > 15");
                    return node(&format!("$0 {op} $1 UNION ALL $2"), vec![l, r, r2], Kind::Node, "setop3");
                }
                _ => format!("$0 {op} $1"),
            };
            node(&t, vec![l, r], Kind::Node, "setop")
        }
        2 | 3 => pipe_query(g, &cx),
        4 => {
            let (tag, t) = *g.pick(&[
                ("recursive_cte", "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r"),
                ("cte", "WITH q AS (SELECT a, s FROM t WHERE a < 5) SELECT q.s, count() FROM q GROUP BY q.s ORDER BY ALL"),
                ("cte_cols", "WITH q(x, y) AS (SELECT a, s FROM t) SELECT x + 1, y FROM q ORDER BY x LIMIT 4"),
                ("from_first", "FROM t SELECT a, s WHERE a < 3"),
                ("from_first", "FROM t WHERE a > 17"),
                ("from_first", "FROM t AS x SELECT x.a ORDER BY x.a DESC LIMIT 2"),
                ("from_first", "FROM t select_alias WHERE select_alias.a = 1"),
                ("subquery_from", "SELECT * FROM (SELECT a, -a AS na FROM t) WHERE na > -3"),
                ("parallel_with", "SELECT 1 PARALLEL WITH SELECT 2"),
            ]);
            let mut e = leaf(t, Kind::Node, tag);
            if tag == "parallel_with" {
                // not a SELECT for execution purposes: keep it syntax-only by tagging
                e.tag = "parallel_with";
            }
            e
        }
        _ => select(g, &cx, true),
    }
}

/// words that are keywords somewhere in the grammar (often only contextually)
pub const KW: &[&str] = &[
    "unbounded", "current", "row", "rows", "preceding", "following", "range", "groups", "all", "after", "until", "ties", "by", "offset", "fetch", "first",
    "next", "only", "step", "from", "to", "interpolate", "staleness", "interval", "day", "second", "year", "week", "null", "true", "false", "inf",
    "nan", "infinity", "distinct", "any", "settings", "format", "final", "sample", "shuffle", "qualify", "window", "except", "intersect", "union",
    "parallel", "asc", "desc", "nulls", "last", "collate", "filter", "over", "respect", "ignore", "between", "and", "or", "not", "is", "in", "like",
    "ilike", "case", "when", "then", "else", "end", "cast", "array", "tuple", "date", "timestamp", "exists", "select", "with", "as", "on", "using",
    "join", "limit", "where", "having", "group", "order", "partition", "both", "leading", "trailing", "for", "position", "substring", "extract",
    "global", "local", "cross", "paste", "asof", "semi", "anti", "left", "right", "full", "inner", "outer", "prewhere", "top", "into", "outfile",
    "apply", "replace", "strict", "columns", "lambda", "map", "e", "pi", "x", "and_", "mod", "div", "regexp", "similar", "escape", "zone", "at",
];

fn kw_ref(g: &mut Source, kw: &str) -> String {
    match g.int(0u32..=5) {
        0 | 1 | 2 => format!("`{kw}`"),
        3 => format!("\"{kw}\""),
        4 => format!("`{}`", kw.to_ascii_uppercase()),
        _ => kw.to_string(),
    }
}

/// `WITH <literal> AS <keyword-named alias>`, the alias used where a bare word is contextual syntax
pub fn kw_query(g: &mut Source) -> E {
    let kw = *g.pick(KW);
    let kw2 = *g.pick(KW);
    let k = kw_ref(g, kw);
    let k2 = kw_ref(g, kw2);
    // (literal of the alias, template using K)
    let c: &[(&str, &str, &str)] = &[
        ("2", "kw_frame", "SELECT a, sum(a) OVER (ORDER BY a ROWS BETWEEN K PRECEDING AND CURRENT ROW) FROM t ORDER BY a"),
        ("2", "kw_frame", "SELECT a, sum(a) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND K FOLLOWING) FROM t ORDER BY a"),
        ("2", "kw_frame", "SELECT a, sum(a) OVER (ORDER BY a ROWS K PRECEDING) FROM t ORDER BY a"),
        ("2", "kw_frame", "SELECT a, count() OVER (ORDER BY a RANGE BETWEEN K PRECEDING AND K FOLLOWING) FROM t ORDER BY a"),
        ("2", "kw_frame", "SELECT a, max(a) OVER w FROM t WINDOW w AS (ORDER BY a ROWS BETWEEN K PRECEDING AND K FOLLOWING) ORDER BY a"),
        ("1", "kw_frame", "SELECT a, groupArray(a) OVER (PARTITION BY a % 3 ORDER BY a ROWS BETWEEN K FOLLOWING AND UNBOUNDED FOLLOWING) FROM t ORDER BY a"),
        ("3", "kw_limit", "SELECT a FROM t ORDER BY a LIMIT K"),
        ("3", "kw_limit", "SELECT a FROM t ORDER BY a LIMIT K OFFSET K"),
        ("3", "kw_limit", "SELECT a FROM t ORDER BY a LIMIT K, K"),
        ("3", "kw_limit", "SELECT a FROM t ORDER BY a OFFSET K"),
        ("1", "kw_limit_by", "SELECT a % 3, a FROM t ORDER BY a LIMIT K BY a % 3"),
        ("1", "kw_limit_by", "SELECT a % 3, a FROM t ORDER BY a LIMIT K OFFSET K BY a % 3"),
        ("3", "kw_fetch", "SELECT a FROM t ORDER BY a OFFSET K ROWS FETCH FIRST K ROWS ONLY"),
        ("3", "kw_fetch", "SELECT a % 4 AS r FROM t ORDER BY r OFFSET K ROW FETCH NEXT K ROWS WITH TIES"),
        ("3", "kw_ties", "SELECT a % 4 AS r FROM t ORDER BY r LIMIT K WITH TIES"),
        ("3", "kw_after", "SELECT a FROM t ORDER BY a LIMIT K AFTER a >= K"),
        ("3", "kw_after", "SELECT a FROM t ORDER BY a LIMIT AFTER a = K UNTIL a > K + 2"),
        ("3", "kw_after", "SELECT a FROM t ORDER BY a LIMIT UNTIL a > K"),
        ("3", "kw_after", "SELECT a FROM t ORDER BY a LIMIT K AFTER a % 5 = 0 ALL"),
        ("3", "kw_fill", "SELECT a FROM t WHERE a % 4 = 0 ORDER BY a WITH FILL FROM K TO 12 STEP K"),
        ("3", "kw_fill", "SELECT a FROM t WHERE a % 4 = 0 ORDER BY a WITH FILL STEP K"),
        ("3", "kw_interval", "SELECT d + INTERVAL K DAY FROM t ORDER BY a LIMIT 3"),
        ("3", "kw_interval", "SELECT toStartOfInterval(d, INTERVAL K DAY) FROM t ORDER BY a LIMIT 3"),
        ("3", "kw_interval", "SELECT d - INTERVAL K MONTH, INTERVAL K YEAR FROM t ORDER BY a LIMIT 3"),
        ("3", "kw_interval", "SELECT date_add(DAY, K, d) FROM t ORDER BY a LIMIT 3"),
        ("3", "kw_interval", "SELECT DATE_SUB(d, INTERVAL K DAY) FROM t ORDER BY a LIMIT 3"),
        ("3", "kw_arr", "SELECT arr[K], tup.1, [1, 2, 3][K] FROM t ORDER BY a"),
        ("3", "kw_expr", "SELECT a BETWEEN K AND K + 3, a IN (K, 5), -K, NOT K, K IS NULL, K::String, CAST(K AS Int8), K ? 1 : 0 FROM t ORDER BY a"),
        ("3", "kw_expr", "SELECT CASE WHEN a > K THEN K ELSE -K END, CASE K WHEN 3 THEN 'x' END, K AND a > 3, K OR a > 3 FROM t ORDER BY a"),
        ("3", "kw_expr", "SELECT K + 1, K - 1, K * K, K % 2, K DIV 2, K = K, K <=> K, K IS NOT DISTINCT FROM 3"),
        ("3", "kw_agg", "SELECT count(K), sum(DISTINCT K), quantile(0.5)(K), max(a) FILTER (WHERE a > K), sum(a) OVER (PARTITION BY K) FROM t"),
        ("0.5", "kw_param", "SELECT quantile(K)(a), quantiles(K, 0.9)(a) FROM t"),
        ("3", "kw_where", "SELECT a FROM t WHERE a = K ORDER BY a"),
        ("3", "kw_where", "SELECT a FROM t PREWHERE a > K WHERE a < K + 5 ORDER BY a"),
        ("3", "kw_group", "SELECT a % K AS r, count() FROM t GROUP BY r HAVING count() > K ORDER BY r"),
        ("3", "kw_group", "SELECT count() FROM t GROUP BY K"),
        ("3", "kw_order", "SELECT a FROM t ORDER BY K, a"),
        ("3", "kw_order", "SELECT a FROM t ORDER BY K DESC, a ASC"),
        ("3", "kw_order", "SELECT a, row_number() OVER (ORDER BY K, a) FROM t ORDER BY a"),
        ("3", "kw_qualify", "SELECT a, row_number() OVER (ORDER BY a) AS rn FROM t QUALIFY rn > K ORDER BY a"),
        ("'ab'", "kw_str", "SELECT substring(K FROM 2 FOR 1), position(K IN 'xab'), trim(BOTH 'a' FROM K), K LIKE 'a%', K || 'z', K ILIKE 'A_'"),
        ("'ab'", "kw_str", "SELECT trim(LEADING K FROM 'abab'), substring('xyz' FROM length(K)), POSITION('b' IN K)"),
        ("toDate('2020-03-04')", "kw_date", "SELECT EXTRACT(DAY FROM K), toYear(K), K + INTERVAL 1 DAY, dateDiff('day', K, toDate('2020-03-10'))"),
        ("(1, 'x')", "kw_tuple", "SELECT K.1, K.2, tupleElement(K, 1), (K).1"),
        ("[1, 2, 3]", "kw_array", "SELECT K[1], arrayMap(x -> x + 1, K), length(K), has(K, 2), K[-1]"),
        ("3", "kw_alias", "SELECT a AS K2 FROM t ORDER BY K2 LIMIT 3"),
        ("3", "kw_alias", "SELECT a + K AS K2, K2 * 2 FROM t ORDER BY a LIMIT 3"),
        ("3", "kw_sub", "SELECT * FROM (SELECT a, K AS K2 FROM t) ORDER BY a LIMIT 3"),
        ("3", "kw_union", "SELECT K AS r UNION ALL SELECT K + 1 ORDER BY r"),
        ("3", "kw_lambda", "SELECT arrayMap(K2 -> K2 + K, arr) FROM t ORDER BY a"),
        ("3", "kw_lambda", "SELECT arrayFilter(x -> x < K, arr) FROM t ORDER BY a"),
    ];
    let (litv, tag, tpl) = *g.pick(c);
    let litv = if litv == "0.5" { "0.5" } else { litv };
    let body = tpl.replace("K2", &k2).replace('K', &k);
    let t = format!("WITH {litv} AS {} {body}", if g.bool() { k.clone() } else { format!("`{kw}`") });
    leaf(&t, Kind::Node, tag)
}

pub const DDL_KW: &[&str] = &[
    "comment", "codec", "ttl", "settings", "primary", "key", "statistics", "collate", "not", "null", "default", "materialized", "alias",
    "ephemeral", "auto_increment", "after", "first", "remove", "modify", "index", "type", "granularity", "projection", "constraint", "check",
    "assume", "engine", "order", "partition", "sample", "by", "delete", "to", "disk", "volume", "recompress", "group", "set", "where", "x", "c_1",
];

/// An executable CREATE TABLE over keyword-named columns whose options reference each other.
pub fn ddl_exec(g: &mut Source) -> E {
    let n = g.int(1usize..=4);
    let mut names: Vec<String> = vec!["pk".into()];
    let mut tys: Vec<&str> = vec!["Int32"];
    let mut cols = vec![leaf("pk Int32", Kind::Node, "ddl_pk")];
    for _ in 0..n {
        let kw = if g.bool_with(0.6) { *g.pick(DDL_KW) } else { *g.pick(KW) };
        if names.iter().any(|x| x.trim_matches(|c| c == '`' || c == '"').eq_ignore_ascii_case(kw)) {
            continue;
        }
        let name = match g.int(0u32..=3) {
            0 => format!("\"{kw}\""),
            1 => format!("`{}`", kw.to_ascii_uppercase()),
            _ => format!("`{kw}`"),
        };
        let ty = *g.pick(&["Int32", "String", "Nullable(Int32)", "Date", "LowCardinality(String)", "Array(Int32)", "Float64"]);
        let mut parts = vec![format!("{name} {ty}")];
        // a default: a literal of the type, or a reference to an earlier column of the same type
        if g.bool_with(0.6) {
            let same: Vec<&String> = names.iter().zip(&tys).filter(|(_, t)| **t == ty).map(|(n, _)| n).collect();
            let e = if !same.is_empty() && g.bool_with(0.7) {
                let r = (*g.pick(&same)).clone();
                match (ty, g.int(0u32..=2)) {
                    ("Int32", 0) => format!("{r} + 1"),
                    ("String", 0) => format!("upper({r})"),
                    (_, 1) => format!("({r})"),
                    _ => r,
                }
            } else {
                match ty {
                    "Int32" | "Nullable(Int32)" | "Float64" => "1".into(),
                    "String" | "LowCardinality(String)" => "'s'".into(),
                    "Date" => "toDate('2020-01-01')".into(),
                    _ => "[1]".into(),
                }
            };
            let kw = *g.pick(&["DEFAULT", "MATERIALIZED", "ALIAS", "EPHEMERAL"]);
            parts.push(format!("{kw} {e}"));
        } else if g.bool_with(0.1) {
            parts.push("EPHEMERAL".into());
        }
        if g.bool_with(0.3) {
            parts.push((*g.pick(&["COMMENT 'c'", "COMMENT 'it''s'"])).into());
        }
        let virt = parts.iter().any(|p| p.starts_with("ALIAS") || p.starts_with("EPHEMERAL"));
        if g.bool_with(0.25) && !virt {
            parts.push((*g.pick(&["CODEC(ZSTD(1))", "CODEC(LZ4)", "CODEC(NONE)"])).into());
        }
        if ty == "Date" && !virt && g.bool_with(0.3) {
            parts.push(format!("TTL {name} + INTERVAL 1 YEAR"));
        }
        names.push(name);
        tys.push(ty);
        cols.push(leaf(&parts.join(" "), Kind::Node, "ddl_col"));
    }
    let pick_col = |g: &mut Source| names[g.index(names.len())].clone();
    if g.bool_with(0.25) {
        let c = pick_col(g);
        cols.push(leaf(&format!("INDEX idx {c} TYPE minmax GRANULARITY 1"), Kind::Node, "ddl_index"));
    }
    if g.bool_with(0.2) {
        let c = pick_col(g);
        cols.push(leaf(&format!("CONSTRAINT `check` CHECK {c} = {c}"), Kind::Node, "ddl_constraint"));
    }
    if g.bool_with(0.3) {
        let c = pick_col(g);
        let c2 = pick_col(g);
        let t = match g.int(0u32..=7) {
            0 => format!("PROJECTION p (SELECT {c} ORDER BY {c})"),
            1 => format!("PROJECTION p (SELECT * ORDER BY {c})"),
            2 => format!("PROJECTION p (SELECT {c}, count() GROUP BY {c})"),
            3 => format!("PROJECTION p (SELECT {c}, max({c2}) GROUP BY {c})"),
            4 => format!("PROJECTION p (SELECT {c} AS k, count() GROUP BY k)"),
            5 => format!("PROJECTION p (SELECT ({c}) AS k, count() GROUP BY ({c}))"),
            6 => format!("PROJECTION `{}` (SELECT {c} ORDER BY ({c}, {c2}))", g.pick(DDL_KW)),
            _ => format!("PROJECTION p (SELECT {c}, {c2} WHERE {c} = {c} ORDER BY {c2})"),
        };
        cols.push(leaf(&t, Kind::Node, "ddl_projection"));
    }
    if g.bool_with(0.15) {
        let c = pick_col(g);
        cols.push(leaf(&format!("INDEX `{}` ({c}) TYPE set(10) GRANULARITY 2", g.pick(DDL_KW)), Kind::Node, "ddl_index"));
    }
    let mut tail = String::from("ENGINE = MergeTree");
    if g.bool() {
        tail.push_str(" ORDER BY tuple()");
    } else {
        tail.push_str(*g.pick(&[" ORDER BY pk", " ORDER BY (pk, pk + 1)", " PRIMARY KEY pk ORDER BY pk"]));
    }
    if g.bool_with(0.2) {
        tail.push_str(" PARTITION BY pk % 2");
    }
    // this test server has a small background pool: the per-table defaults of these checks do not fit it
    tail.push_str(" SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 2, number_of_free_entries_in_pool_to_lower_max_size_of_merge = 2, number_of_free_entries_in_pool_to_execute_optimize_entire_partition = 2");
    if g.bool_with(0.15) {
        tail.push_str(" COMMENT 'tbl'");
    }
    node(&format!("CREATE TABLE ddl_t ($0) {tail}"), vec![list(", ", cols, "ddl_cols")], Kind::Node, "ddl_exec")
}

fn pipe_query(g: &mut Source, cx: &Cx) -> E {
    let start = *g.pick(&["FROM t", "FROM t AS x", "FROM t x", "SELECT * FROM t", "FROM t WHERE a < 15", "SELECT a, s, b FROM t"]);
    let mut ops = vec![leaf(start, Kind::Node, "pipe_start")];
    let n = g.int(1usize..=4);
    let mut c = cx.clone();
    c.depth = 2;
    let mut cols_known = !start.contains("a, s, b");
    for _ in 0..n {
        let (tag, t): (&'static str, String) = match g.int(0u32..=11) {
            0 => {
                let e = sub(g, &mut c, Ty::B);
                ops.push(node("|> WHERE $0", vec![e], Kind::Opt, "pipe_where"));
                continue;
            }
            1 => {
                let e = sub(g, &mut c, Ty::I);
                ops.push(node("|> EXTEND $0 AS e1", vec![e], Kind::Opt, "pipe_extend"));
                continue;
            }
            2 => ("pipe_set", "|> SET a = a + 1".into()),
            3 if cols_known => ("pipe_drop", "|> DROP m, tup".into()),
            4 => {
                cols_known = false;
                ("pipe_agg", (*g.pick(&["|> AGGREGATE count() AS c, sum(a) AS sa GROUP BY s", "|> AGGREGATE max(a) AS mx", "|> AGGREGATE count() GROUP BY a % 3 AS k"])).into())
            }
            5 => ("pipe_order", (*g.pick(&["|> ORDER BY ALL", "|> ORDER BY a DESC", "|> ORDER BY 1"])).into()),
            6 => ("pipe_limit", (*g.pick(&["|> LIMIT 3", "|> LIMIT 2 OFFSET 1", "|> OFFSET 15"])).into()),
            7 => ("pipe_distinct", "|> DISTINCT".into()),
            8 => {
                cols_known = false;
                ("pipe_select", (*g.pick(&["|> SELECT a, s", "|> SELECT DISTINCT a % 4 AS r", "|> SELECT a, s, |> LIMIT 4"])).into())
            }
            9 => ("pipe_join", (*g.pick(&["|> AS p |> JOIN t2 ON p.a = t2.a", "|> LEFT JOIN t2 USING (a)", "|> ARRAY JOIN arr AS z"])).into()),
            10 => ("pipe_union", "|> SELECT a |> UNION ALL (SELECT a FROM t2)".into()),
            _ => ("pipe_as", "|> AS q |> WHERE q.a > 1".into()),
        };
        ops.push(leaf(&t, Kind::Opt, tag));
    }
    list(" ", ops, "pipe")
}

// ---------------------------------------------------------------------------------------------
// Syntax-only statements: DDL, ALTER, INSERT, SYSTEM, GRANT, ...

const IDENTS: &[&str] = &["x", "c_1", "`my col`", "\"quoted\"", "`a.b`", "`select`", "`1abc`", "`тест`", "`back``tick`", "`from`", "`ALL`", "`null`", "`order`", "`key`", "`a-b`", "`b\\`q`"];

fn ident(g: &mut Source) -> &'static str {
    if g.bool_with(0.5) {
        g.pick(&["x", "y", "c_1", "col"])
    } else {
        g.pick(IDENTS)
    }
}

pub fn data_type(g: &mut Source, depth: u32) -> String {
    let simple = [
        "Int8", "UInt8", "Int64", "UInt256", "Int128", "Float32", "Float64", "BFloat16", "Decimal(9, 2)", "Decimal256(3)", "String", "FixedString(3)", "Date",
        "Date32", "DateTime", "DateTime('UTC')", "DateTime64(3, 'Europe/Moscow')", "UUID", "IPv4", "IPv6", "Bool", "Time", "Time64(3)",
        "Enum8('a' = 1, 'b' = -2)", "Enum('x', 'y')", "LowCardinality(String)", "INT", "BIGINT UNSIGNED", "VARCHAR(10)", "DOUBLE PRECISION",
        "CHARACTER VARYING", "TINYINT SIGNED", "Nothing", "JSON", "Dynamic", "Dynamic(max_types = 3)", "JSON(max_dynamic_paths = 10, a.b UInt32, SKIP c, SKIP REGEXP 'x.*')",
        "Object('json')", "IntervalDay", "Point", "Ring", "AggregateFunction(sum, UInt64)", "AggregateFunction(quantiles(0.5, 0.9), Float64)",
        "SimpleAggregateFunction(max, UInt8)", "Interval", "QBit(Float32, 8)", "Nullable(Nothing)", "Enum16('a b' = 1000)",
    ];
    if depth == 0 || g.bool_with(0.6) {
        return g.pick(&simple).to_string();
    }
    match g.int(0u32..=7) {
        0 => format!("Nullable({})", g.pick(&["Int32", "String", "Float64", "Date"])),
        1 => format!("Array({})", data_type(g, depth - 1)),
        2 => format!("Tuple({}, {})", data_type(g, depth - 1), data_type(g, depth - 1)),
        3 => format!("Tuple(a {}, `b c` {})", data_type(g, depth - 1), data_type(g, depth - 1)),
        4 => format!("Map(String, {})", data_type(g, depth - 1)),
        5 => format!("Variant({}, {})", g.pick(&["Int8", "String"]), g.pick(&["Array(UInt8)", "Float32"])),
        6 => format!("Nested(a {}, b String)", g.pick(&["Int8", "Array(UInt8)"])),
        _ => format!("LowCardinality(Nullable({}))", g.pick(&["String", "UInt64"])),
    }
}

fn codec(g: &mut Source) -> &'static str {
    g.pick(&[
        "CODEC(ZSTD(3))", "CODEC(Delta, LZ4)", "CODEC(DoubleDelta, ZSTD)", "CODEC(T64, LZ4HC(9))", "CODEC(NONE)", "CODEC(Gorilla)", "CODEC(FPC(12, 4))",
        "CODEC(Delta(4), ZSTD(1))", "CODEC(LZ4)", "CODEC(GCD, LZ4)",
    ])
}

/// an expression for syntax-only statements (non-executable surface added)
pub fn sx(g: &mut Source, depth: u32) -> E {
    let mut cx = Cx::new(false);
    cx.depth = depth;
    if g.bool_with(0.2) {
        let (tag, t) = *g.pick(&[
            ("json_sub", "j.a.b"),
            ("json_typed_sub", "j.a.:Int64"),
            ("json_typed_sub", "j.:`Array(String)`"),
            ("json_sub_obj", "j.^a"),
            ("json_sub_obj", "j.^`a b`.c"),
            ("nested_tuple_acc", "x.1.2"),
            ("tuple_acc", "tuple().1"),
            ("arr_idx", "[1, 2][a].1"),
            ("neg_cast", "-x::String"),
            ("tuple_cast", "x.1::Int8"),
            ("not_cast", "NOT x::Bool"),
            ("typed_lit", "TIMESTAMP '2020-01-01 00:00:00'"),
            ("param", "{p:Array(String)}"),
            ("param", "{p:Map(String, Tuple(a Int8))}"),
            ("interval", "INTERVAL '1' YEAR"),
            ("interval", "INTERVAL 1 YEAR + INTERVAL 2 HOUR"),
            ("agg_param", "quantiles(0.1, 0.9)(x)"),
            ("agg_count", "count(DISTINCT a, b)"),
            ("agg_state", "sumState(x)"),
            ("agg_nulls", "argMax(x, y) IGNORE NULLS"),
            ("win", "sumIf(x, y > 0) OVER (PARTITION BY z ORDER BY w RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW)"),
            ("lambda_nested", "arrayMap(x -> arrayMap(y -> x + y, [1]), [2])"),
            ("lambda_tuple", "arrayMap((x, y) -> (x, y), a, b)"),
            ("lambda_fn", "arrayMap(lambda(tuple(x), x + 1), [1])"),
            ("exists_fn", "exists((SELECT 1))"),
            ("curried", "f(1)(2)"),
            ("mysql_var", "@@version"),
            ("is_null_chain", "x IS NULL IS NULL"),
            ("not_not", "NOT NOT x"),
            ("neg_neg", "-(-1)"),
            ("neg_neg", "- -x"),
            ("neg_tuple", "-(1, 2)"),
            ("neg_arr", "-[1, 2][1]"),
            ("unary_plus", "+1"),
            ("plus_neg", "1 + -1"),
            ("minus_neg", "1 - -1"),
            ("minus_neg_fn", "minus(1, -1)"),
            ("neg_lit_fn", "negate(-1)"),
            ("map_lit", "map('a', 1)['a']"),
            ("dyn_sub", "d.String"),
            ("dyn_sub", "d.`Array(Int8)`"),
            ("tuple_named", "CAST((1, 'a'), 'Tuple(a Int8, b String)').b"),
            ("lit_big", "0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"),
            ("lit_f", "1e+308 * 10"),
            ("lit_f", "-.5e-3"),
            ("lit_s", "'a\\0b'"),
            ("lit_s", "e'\\x00'"),
            ("nested_comment_lit", "'/* */ -- '"),
            ("qualified_star_fn", "count(t.*)"),
            ("columns_fn", "sum(COLUMNS('a'))"),
            ("in_empty", "x IN ()"),
            ("in_scalar", "x IN 1"),
            ("in_tuple", "x IN tuple()"),
            ("global_not_in", "x GLOBAL NOT IN (1, 2)"),
            ("between_neg", "-x BETWEEN -1 AND -x"),
            ("like_escape", "s LIKE 'a\\\\_%'"),
            ("array_join_fn", "arrayJoin([1, 2])"),
            ("case_null", "CASE WHEN NULL THEN 1 END"),
            ("ternary_chain", "x ? 1 : y ? 2 : 3"),
            ("ternary_nested", "(x ? y : z) ? 1 : 2"),
            ("lambda_alias", "(x -> x + 1) AS f"),
            ("alias_alias", "((1 AS a) AS b)"),
            ("alias_in_fn", "plus(1 AS one, one)"),
            ("cast_nested", "CAST(CAST(1 AS String) AS Int8)"),
            ("cast_op_chain", "1::String::Int8"),
            ("tuple_elem_neg", "tupleElement(x, -1)"),
            ("subquery_alias", "(SELECT 1) AS sq"),
            ("date_lit", "DATE '2020-01-01' + 1"),
            ("interval_neg", "INTERVAL -1 DAY"),
            ("interval_expr", "INTERVAL x + 1 SECOND"),
            ("extract_from", "EXTRACT(MINUTE FROM now())"),
            ("trim_both", "TRIM(BOTH FROM '  x ')"),
            ("substring_for", "substring('abc' FOR 2)"),
            ("position_in", "POSITION('a' IN 'cat')"),
            ("overlay", "overlay('abc' PLACING 'x' FROM 2 FOR 1)"),
            ("timestamp_sub", "TIMESTAMP_SUB(DAY, 1, now())"),
        ]);
        return leaf(t, Kind::Expr(Ty::I), tag);
    }
    let ty = any_ty(g);
    ex(g, &mut cx, ty)
}

fn col_def(g: &mut Source, name: &str) -> E {
    let ty = data_type(g, 2);
    let mut parts = vec![leaf(&format!("{name} {ty}"), Kind::Node, "coldef")];
    if g.bool_with(0.1) {
        parts.push(leaf(g.pick(&["NULL", "NOT NULL"]), Kind::Opt, "col_null"));
    }
    if g.bool_with(0.35) {
        let e = sx(g, 2);
        let kw = *g.pick(&["DEFAULT $0", "MATERIALIZED $0", "ALIAS $0", "EPHEMERAL $0", "EPHEMERAL"]);
        parts.push(opt(kw, if kw.contains('$') { vec![e] } else { vec![] }, "col_default").fix_leaf(kw));
    }
    if g.bool_with(0.2) {
        parts.push(leaf(g.pick(&["COMMENT 'c'", "COMMENT 'it''s'", "COMMENT ''"]), Kind::Opt, "col_comment"));
    }
    if g.bool_with(0.25) {
        parts.push(leaf(codec(g), Kind::Opt, "col_codec"));
    }
    if g.bool_with(0.08) {
        parts.push(leaf(g.pick(&["STATISTICS(tdigest)", "STATISTICS(tdigest, uniq, countmin)"]), Kind::Opt, "col_stats"));
    }
    if g.bool_with(0.1) {
        let e = sx(g, 1);
        parts.push(opt("TTL $0 + INTERVAL 1 DAY", vec![e], "col_ttl"));
    }
    if g.bool_with(0.05) {
        parts.push(leaf("SETTINGS (max_compress_block_size = 1, min_compress_block_size = 2)", Kind::Opt, "col_settings"));
    }
    if g.bool_with(0.04) {
        parts.push(leaf("PRIMARY KEY", Kind::Opt, "col_pk"));
    }
    list(" ", parts, "coldef_full")
}

impl E {
    fn fix_leaf(mut self, t: &str) -> E {
        if self.k.is_empty() {
            self.t = t.to_string();
        }
        self
    }
}

fn create_table(g: &mut Source) -> E {
    let n = g.int(1usize..=4);
    let mut els = Vec::new();
    let names = ["a", "b", "`c d`", "d", "`select`"];
    for i in 0..n {
        els.push(col_def(g, names[i]));
    }
    if g.bool_with(0.3) {
        let e = sx(g, 2);
        let t = *g.pick(&[
            "INDEX i1 $0 TYPE minmax GRANULARITY 2",
            "INDEX i1 $0 TYPE bloom_filter(0.01)",
            "INDEX i1 $0 TYPE set(10) GRANULARITY 1",
            "INDEX i1 ($0) TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 4",
            "INDEX i1 $0 TYPE text(tokenizer = 'splitByNonAlpha')",
            "INDEX i1 $0 TYPE vector_similarity('hnsw', 'L2Distance', 3)",
        ]);
        els.push(opt(t, vec![e], "index_decl"));
    }
    if g.bool_with(0.2) {
        let mut cx = Cx::new(false);
        cx.depth = 2;
        let e = sub(g, &mut cx, Ty::I);
        let t = *g.pick(&[
            "PROJECTION p (SELECT $0, count() GROUP BY $0)",
            "PROJECTION p (SELECT * ORDER BY $0)",
            "PROJECTION p (SELECT a, b ORDER BY b) WITH SETTINGS (index_granularity = 4)",
            "PROJECTION p INDEX $0 TYPE basic",
        ]);
        els.push(opt(t, vec![e], "projection_decl"));
    }
    if g.bool_with(0.2) {
        let e = sx(g, 2);
        let t = *g.pick(&["CONSTRAINT c1 CHECK $0", "CONSTRAINT `c 2` ASSUME $0"]);
        els.push(opt(t, vec![e], "constraint"));
    }
    if g.bool_with(0.05) {
        els.push(leaf("PRIMARY KEY (a)", Kind::Opt, "pk_inline"));
    }
    let head = *g.pick(&[
        "CREATE TABLE db.x",
        "CREATE TABLE IF NOT EXISTS x",
        "CREATE TEMPORARY TABLE x",
        "CREATE OR REPLACE TABLE x",
        "CREATE TABLE x ON CLUSTER c",
        "CREATE TABLE `x y`",
        "ATTACH TABLE x UUID '123e4567-e89b-12d3-a456-426614174000'",
        "CREATE TABLE {p_db:Identifier}.x",
    ]);
    let engine = *g.pick(&[
        "ENGINE = MergeTree",
        "ENGINE = MergeTree()",
        "ENGINE = ReplicatedMergeTree('/clickhouse/{shard}/x', '{replica}')",
        "ENGINE = ReplacingMergeTree(ver, is_deleted)",
        "ENGINE = SummingMergeTree((a, b))",
        "ENGINE = Memory",
        "ENGINE = Distributed(c, db, t, rand())",
        "ENGINE = Log",
        "ENGINE = Null",
        "ENGINE = Buffer(db, t, 1, 10, 100, 10000, 1000000, 10000000, 100000000)",
        "ENGINE = Merge(currentDatabase(), '^t')",
        "ENGINE = File(CSV)",
        "ENGINE = S3('http://x/y.csv', 'CSV') SETTINGS s3_truncate_on_insert = 1",
        "ENGINE = Join(ANY, LEFT, a)",
        "ENGINE = Set",
    ]);
    let mut tail = vec![leaf(engine, Kind::Node, "engine")];
    if engine.contains("MergeTree") {
        let e = sx(g, 1);
        let ob = *g.pick(&["ORDER BY $0", "ORDER BY ($0, b)", "ORDER BY tuple()", "PRIMARY KEY a ORDER BY (a, $0)", "ORDER BY $0 DESC"]);
        tail.push(opt(ob, if ob.contains('$') { vec![e] } else { vec![] }, "order_key").fix_leaf(ob));
        if g.bool_with(0.3) {
            let e = sx(g, 1);
            tail.push(opt(*g.pick(&["PARTITION BY $0", "PARTITION BY toYYYYMM($0)", "PARTITION BY ($0, 1)"]), vec![e], "partition_by"));
        }
        if g.bool_with(0.1) {
            tail.push(leaf("SAMPLE BY intHash32(a)", Kind::Opt, "sample_by"));
        }
        if g.bool_with(0.25) {
            let e = sx(g, 1);
            let t = *g.pick(&[
                "TTL d + INTERVAL 1 MONTH",
                "TTL d + INTERVAL 1 MONTH DELETE WHERE $0",
                "TTL d + INTERVAL 1 DAY TO VOLUME 'v', d + INTERVAL 2 DAY TO DISK 'x'",
                "TTL d + INTERVAL 1 DAY GROUP BY a SET b = max($0)",
                "TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(9))",
                "TTL toDate(d) + toIntervalDay($0)",
            ]);
            tail.push(opt(t, if t.contains('$') { vec![e] } else { vec![] }, "table_ttl").fix_leaf(t));
        }
        if g.bool_with(0.3) {
            tail.push(leaf(
                g.pick(&[
                    "SETTINGS index_granularity = 8192",
                    "SETTINGS index_granularity = 8192, storage_policy = 'default'",
                    "SETTINGS min_bytes_for_wide_part = 0, enable_block_number_column = true",
                    "SETTINGS disk = disk(type = 'local', path = '/tmp/x/')",
                ]),
                Kind::Opt,
                "table_settings",
            ));
        }
    }
    if g.bool_with(0.1) {
        tail.push(leaf(g.pick(&["COMMENT 'tbl'", "COMMENT 'a\\'b'"]), Kind::Opt, "table_comment"));
    }
    if g.bool_with(0.1) {
        let mut cx = Cx::new(false);
        cx.depth = 2;
        let q = select(g, &cx, false);
        tail.push(opt("AS $0", vec![q], "create_as_select"));
    }
    let body = node("$0 ($1) $2", vec![leaf(head, Kind::Node, "ct_head"), list(", ", els, "ct_cols"), list(" ", tail, "ct_tail")], Kind::Node, "create_table");
    if g.bool_with(0.08) {
        return leaf(*g.pick(&["CREATE TABLE x AS t", "CREATE TABLE x AS t ENGINE = Memory", "CREATE TABLE x ENGINE = Memory EMPTY AS SELECT 1 AS c", "CREATE TABLE x AS numbers(10)"]), Kind::Node, "create_as");
    }
    body
}

fn partition(g: &mut Source) -> &'static str {
    g.pick(&["PARTITION 1", "PARTITION ID '1'", "PARTITION tuple()", "PARTITION ALL", "PARTITION (1, 'a')", "PARTITION '2020-01-01'"])
}

fn alter_cmd(g: &mut Source) -> E {
    let e = sx(g, 2);
    let ty = data_type(g, 1);
    let p = partition(g);
    let c = ident(g);
    let t: String = match g.int(0u32..=27) {
        0 => format!("ADD COLUMN {c} {ty}"),
        1 => format!("ADD COLUMN IF NOT EXISTS {c} {ty} DEFAULT $0 AFTER a"),
        2 => format!("ADD COLUMN {c} {ty} FIRST"),
        3 => format!("DROP COLUMN IF EXISTS {c}"),
        4 => format!("MODIFY COLUMN {c} {ty} {}", codec(g)),
        5 => format!("MODIFY COLUMN {c} REMOVE TTL"),
        6 => format!("RENAME COLUMN {c} TO `new name`"),
        7 => format!("COMMENT COLUMN {c} 'text'"),
        8 => format!("CLEAR COLUMN {c} IN {p}"),
        9 => "ADD INDEX IF NOT EXISTS i2 $0 TYPE minmax GRANULARITY 1".into(),
        10 => format!("MATERIALIZE INDEX i2 IN {p}"),
        11 => "ADD PROJECTION p2 (SELECT a ORDER BY $0)".into(),
        12 => "ADD CONSTRAINT c3 CHECK $0".into(),
        13 => "MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE $0".into(),
        14 => "MODIFY SETTING max_parts_in_total = 100, parts_to_throw_insert = 3".into(),
        15 => "RESET SETTING max_parts_in_total".into(),
        16 => "UPDATE a = $0 WHERE 1".into(),
        17 => "DELETE WHERE $0".into(),
        18 => format!("UPDATE a = a + 1 IN {p} WHERE $0"),
        19 => format!("DETACH {p}"),
        20 => format!("DROP {p}"),
        21 => format!("MOVE {p} TO TABLE db.y"),
        22 => format!("REPLACE {p} FROM db.y"),
        23 => format!("FREEZE {p} WITH NAME 'bk'"),
        24 => "MODIFY ORDER BY ($0, a)".into(),
        25 => "MODIFY QUERY SELECT a FROM t WHERE $0".into(),
        26 => "MODIFY COMMENT 'new'".into(),
        _ => format!("MODIFY COLUMN {c} MODIFY SETTING max_compress_block_size = 1"),
    };
    let has = t.contains("$0");
    node(&t, if has { vec![e] } else { vec![] }, Kind::Node, "alter_cmd").fix_leaf(&t)
}

fn insert(g: &mut Source) -> E {
    let target = *g.pick(&["INSERT INTO t", "INSERT INTO TABLE db.t", "INSERT INTO t (a, s)", "INSERT INTO t (* EXCEPT (b))", "INSERT INTO FUNCTION file('x.csv', 'CSV', 'a Int32')", "INSERT INTO t (a) SETTINGS async_insert = 1", "INSERT INTO `t t` (`a b`)"]);
    match g.int(0u32..=5) {
        0 | 1 => {
            let n = g.int(1usize..=3);
            let rows: Vec<E> = (0..n)
                .map(|_| {
                    let e = sx(g, 2);
                    node("($0, 'x')", vec![e], Kind::Node, "values_row")
                })
                .collect();
            node(&format!("{target} VALUES $0"), vec![list(", ", rows, "values")], Kind::Node, "insert_values")
        }
        2 | 3 => {
            let mut cx = Cx::new(false);
            cx.depth = 2;
            let q = select(g, &cx, false);
            node(&format!("{target} $0"), vec![q], Kind::Node, "insert_select")
        }
        4 => leaf(&format!("{target} FORMAT JSONEachRow"), Kind::Node, "insert_format"),
        _ => leaf(&format!("{target} SETTINGS max_threads = 1 VALUES (1, 'a')"), Kind::Node, "insert_settings_values"),
    }
}

const SYSTEM: &[&str] = &[
    "SYSTEM FLUSH LOGS", "SYSTEM FLUSH LOGS query_log, part_log", "SYSTEM DROP DNS CACHE", "SYSTEM STOP MERGES db.t", "SYSTEM START MERGES ON VOLUME 'p.v'",
    "SYSTEM SYNC REPLICA db.t STRICT", "SYSTEM SYNC REPLICA t LIGHTWEIGHT FROM 'r1', 'r2'", "SYSTEM SYNC REPLICA t PULL", "SYSTEM RELOAD DICTIONARY db.d",
    "SYSTEM DROP MARK CACHE", "SYSTEM STOP TTL MERGES ON CLUSTER c", "SYSTEM WAIT LOADING PARTS t", "SYSTEM ENABLE FAILPOINT fp", "SYSTEM DROP FILESYSTEM CACHE 'c' KEY k",
    "SYSTEM STOP FETCHES", "SYSTEM RESTART REPLICA db.t", "SYSTEM DROP REPLICA 'r' FROM TABLE db.t", "SYSTEM DROP REPLICA 'r' FROM ZKPATH '/a/b'", "SYSTEM RELOAD CONFIG",
    "SYSTEM SHUTDOWN", "SYSTEM STOP DISTRIBUTED SENDS db.t", "SYSTEM FLUSH DISTRIBUTED t SETTINGS max_threads = 1", "SYSTEM DROP QUERY CACHE TAG 'x'",
    "SYSTEM UNFREEZE WITH NAME 'bk'", "SYSTEM REFRESH VIEW db.v", "SYSTEM WAIT VIEW v", "SYSTEM STOP LISTEN TCP", "SYSTEM START LISTEN QUERIES CUSTOM",
    "SYSTEM DROP SCHEMA CACHE FOR S3", "SYSTEM LOAD PRIMARY KEY db.t", "SYSTEM UNLOAD PRIMARY KEY", "SYSTEM SYNC DATABASE REPLICA db", "SYSTEM DISABLE FAILPOINT fp",
    "SYSTEM WAIT FAILPOINT fp PAUSE", "SYSTEM STOP REPLICATED DDL QUERIES", "SYSTEM DROP CONNECTIONS CACHE", "SYSTEM RECONNECT ZOOKEEPER",
    "SYSTEM CLEAR QUERY CONDITION CACHE", "SYSTEM DROP TEXT INDEX CACHES", "SYSTEM INSTRUMENT ADD `QueryMetricLog::startQuery` LOG ENTRY 'x'",
];

const GRANTS: &[&str] = &[
    "GRANT SELECT(a, b), INSERT ON db.t TO u WITH GRANT OPTION",
    "GRANT ALL ON *.* TO u",
    "REVOKE SELECT ON db.* FROM u, r",
    "GRANT r1, r2 TO u WITH ADMIN OPTION",
    "GRANT CURRENT GRANTS ON *.* TO u",
    "GRANT CURRENT GRANTS(SELECT ON db.*) TO u",
    "GRANT SHOW ON * TO u",
    "GRANT S3 ON *.* TO u",
    "GRANT READ ON S3('http://x/.*') TO u",
    "GRANT TABLE ENGINE ON MergeTree TO u",
    "GRANT SELECT ON db.t* TO u",
    "GRANT SELECT ON db*.* TO u",
    "REVOKE GRANT OPTION FOR ALTER UPDATE ON db.t FROM ALL EXCEPT u",
    "GRANT ON CLUSTER c dictGet ON db.d TO u",
    "GRANT SELECT ON `my db`.`my table` TO `my user`",
    "GRANT ALTER ADD COLUMN, ALTER DELETE ON t TO u",
    "GRANT SYSTEM FLUSH LOGS ON *.* TO CURRENT_USER",
    "REVOKE ALL PRIVILEGES ON *.* FROM u",
    "GRANT SET DEFINER ON u2 TO u",
    "GRANT NAMED COLLECTION ON nc TO u",
    "GRANT SELECT ON db.t TO u WITH REPLACE OPTION",
    "CREATE USER u IDENTIFIED WITH sha256_password BY 'x' HOST IP '1.2.3.4' DEFAULT ROLE r SETTINGS max_memory_usage = 1 READONLY",
    "CREATE USER IF NOT EXISTS u2 IDENTIFIED BY 'p' VALID UNTIL '2030-01-01', BY 'q' DEFAULT DATABASE db",
    "CREATE ROLE r SETTINGS max_threads = 1 CONST",
    "CREATE ROW POLICY p ON db.t USING a > 1 AS RESTRICTIVE TO ALL EXCEPT u",
    "CREATE QUOTA q FOR INTERVAL 1 hour MAX queries = 10, errors = 5 TO u",
    "CREATE SETTINGS PROFILE sp SETTINGS max_threads = 1 MIN 1 MAX 8 WRITABLE TO r",
    "ALTER USER u RENAME TO u3 HOST LIKE '%.example.com'",
    "SET DEFAULT ROLE ALL EXCEPT r TO u",
    "SET ROLE NONE",
    "SHOW GRANTS FOR u, r FINAL",
    "DROP USER IF EXISTS u, u2 ON CLUSTER c",
    "CREATE MASKING POLICY mp ON db.t UPDATE s = '***' WHERE a > 1 TO ALL",
];

const MISC: &[&str] = &[
    "SHOW CREATE TABLE db.t", "SHOW TABLES FROM db LIKE '%a%' LIMIT 3", "DESCRIBE TABLE t", "DESC (SELECT 1 AS x)", "SHOW DATABASES NOT ILIKE 'x'",
    "OPTIMIZE TABLE t PARTITION 1 FINAL DEDUPLICATE BY a, b", "OPTIMIZE TABLE t DEDUPLICATE BY * EXCEPT (c)", "OPTIMIZE TABLE t FINAL CLEANUP",
    "SET a = 1, b = 'x', c = [1, 2]", "SET param_x = 'y'", "USE db", "USE `my db`", "KILL QUERY WHERE query_id = 'x' SYNC", "KILL MUTATION ON CLUSTER c WHERE 1 TEST",
    "RENAME TABLE a TO b, c TO d", "EXCHANGE TABLES a AND b", "DROP TABLE IF EXISTS x SYNC", "DROP TABLE a, b", "TRUNCATE TABLE IF EXISTS x", "TRUNCATE ALL TABLES FROM db",
    "BACKUP TABLE t TO Disk('b', 'x') SETTINGS async = 1", "RESTORE TABLE t AS t2 FROM Disk('b', 'x')", "BACKUP DATABASE db EXCEPT TABLES db.t TO File('x')",
    "CHECK TABLE t PARTITION 1", "CHECK TABLE t PART 'all_1_1_0'", "DETACH TABLE t PERMANENTLY", "UNDROP TABLE db.t UUID 'x'",
    "CREATE DATABASE db ENGINE = Replicated('/p', '{shard}', '{replica}') COMMENT 'c'", "CREATE FUNCTION f AS (x, y) -> x + y", "CREATE OR REPLACE FUNCTION g AS x -> x * 2",
    "CREATE DICTIONARY d (k UInt64, v String DEFAULT 'x' EXPRESSION upper(v) HIERARCHICAL) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't' QUERY 'SELECT 1')) LIFETIME(MIN 0 MAX 10) LAYOUT(HASHED()) RANGE(MIN a MAX b) SETTINGS(x = 1)",
    "CREATE VIEW v AS SELECT 1", "CREATE MATERIALIZED VIEW mv TO t AS SELECT a FROM src", "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR OFFSET 10 MINUTE APPEND TO t AS SELECT 1",
    "CREATE VIEW v DEFINER = u SQL SECURITY DEFINER AS SELECT 1", "CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY a POPULATE AS SELECT a FROM t",
    "CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 SECOND DEPENDS ON db.a, db.b SETTINGS refresh_retries = 2 ENGINE = Memory AS SELECT 1",
    "CREATE WINDOW VIEW wv AS SELECT count() FROM t GROUP BY tumble(ts, INTERVAL '1' SECOND)", "CREATE NAMED COLLECTION nc AS a = 1 NOT OVERRIDABLE, b = 'x'",
    "DELETE FROM t WHERE a = 1", "DELETE FROM t IN PARTITION 1 WHERE 1", "UPDATE t SET a = 1, s = 'x' WHERE a > 0", "EXPLAIN SELECT 1", "EXPLAIN AST SELECT 1",
    "EXPLAIN SYNTAX SELECT 1 + 2", "EXPLAIN PLAN actions = 1, header = 1 SELECT 1", "EXPLAIN PIPELINE graph = 1 SELECT 1", "EXPLAIN QUERY TREE passes = -1 SELECT 1",
    "EXPLAIN ESTIMATE SELECT 1", "EXPLAIN TABLE OVERRIDE mysql('a', 'b', 'c', 'd', 'e') PARTITION BY a", "SHOW PROCESSLIST", "SHOW SETTINGS LIKE 'max%'",
    "SHOW CHANGED SETTINGS ILIKE '%x%'", "SHOW INDEXES FROM t IN db WHERE 1", "SHOW EXTENDED FULL COLUMNS FROM t", "SHOW FUNCTIONS LIKE 'a%'", "SHOW ENGINES",
    "SELECT 1 INTO OUTFILE 'x.csv' AND STDOUT COMPRESSION 'gzip' LEVEL 3 FORMAT CSV", "SELECT 1 INTO OUTFILE 'x' TRUNCATE", "BEGIN TRANSACTION", "COMMIT", "ROLLBACK",
    "SELECT 1 PARALLEL WITH SELECT 2", "DROP TABLE a PARALLEL WITH DROP TABLE b", "WITH RECURSIVE r USING KEY (n) AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r) SELECT * FROM r",
    "SELECT * FROM t SHUFFLE LIMIT 3", "SELECT * FROM t SHUFFLE", "FROM t |> AGGREGATE count() |> WHERE 1", "FROM t SAMPLE 1/10 OFFSET 5 WHERE x > 0",
    "FROM t SAMPLE 1/10 SELECT * OFFSET 5", "SELECT * FROM t SAMPLE 0.1 OFFSET 1/2", "SELECT 1 FROM t AS shuffle", "SELECT * FROM t WHERE (from IN ('a'))",
    "SELECT * FROM t LIMIT 2 BY a LIMIT 3 AFTER a > 1", "SELECT 1 SETTINGS max_threads = 1 FORMAT Null", "SELECT * FROM numbers(3) WHERE number GLOBAL IN (SELECT 1)",
    "SELECT * FROM t1 PASTE JOIN t2", "SELECT * FROM t1 ASOF JOIN t2 USING (a, ts)", "SELECT * FROM generateSeries(1, 3) AS g(x)", "SELECT * FROM t1 NATURAL JOIN t2",
    "SELECT * FROM url('http://x/{a,b}.csv', CSV) WHERE _file = 'a'", "SELECT x FROM t ORDER BY x WITH FILL FROM 1 TO 10 STEP INTERVAL 1 DAY INTERPOLATE (y AS y + 1)",
    "SELECT x FROM t ORDER BY x WITH FILL STALENESS 3", "SELECT * FROM t1 LEFT JOIN t2 ON t1.a = t2.a SETTINGS join_use_nulls = 1",
    "SELECT * FROM (SELECT 1) AS a CROSS JOIN (SELECT 2) AS b", "SELECT * EXCEPT STRICT (a) FROM t", "SELECT * REPLACE STRICT (1 AS a) FROM t", "SELECT 1 AS `select`, `select` + 1",
    "SELECT 1 FROM system.one WHERE dummy = 0 PREWHERE 1", "SELECT count() FILTER (WHERE x > 1) FROM t", "SELECT x FROM t GROUP BY x WITH ROLLUP WITH TOTALS",
    "SELECT sum(x) OVER w1, max(x) OVER (w1 ROWS UNBOUNDED PRECEDING) FROM t WINDOW w1 AS (PARTITION BY y)", "SELECT {a:Identifier}.{b:Identifier} FROM {t:Identifier}",
    "SELECT * FROM t WHERE x = ANY (SELECT 1)", "SELECT * FROM t WHERE x > ALL (SELECT 1)", "SELECT * FROM t WHERE x IN [1, 2]", "SELECT 1 UNION SELECT 2 SETTINGS union_default_mode = 'ALL'",
    "(SELECT 1) UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1) ORDER BY 1", "SELECT 1 EXCEPT SELECT 2 INTERSECT SELECT 3", "SELECT * FROM t AS t1, t AS t2 WHERE t1.a = t2.a",
    "SELECT * FROM t FINAL SAMPLE 1/2 ARRAY JOIN arr", "SELECT 1 WHERE 1 QUALIFY 1", "SELECT * FROM t LIMIT 1 OFFSET 2 BY x", "MOVE USER u TO local_directory",
    "ALTER TABLE t (DELETE WHERE 1), (UPDATE a = 1 WHERE 1)", "ALTER TABLE t APPLY DELETED MASK IN PARTITION 1", "ALTER TABLE t FETCH PARTITION 1 FROM '/zk/path'",
    "ALTER TABLE t ATTACH PART 'all_1_1_0'", "ALTER TABLE t MATERIALIZE STATISTICS ALL", "ALTER TABLE t MODIFY STATISTICS a TYPE tdigest", "ALTER TABLE t UNFREEZE PARTITION 1 WITH NAME 'x'",
    "ALTER TABLE t MODIFY REFRESH EVERY 1 DAY", "ALTER DATABASE db MODIFY SETTING x = 1", "ALTER TABLE t REWRITE PARTS", "ALTER TABLE t EXECUTE expire_snapshots('2024-01-01')",
    "SELECT x.:Int64, x.a.:`Array(String)`, x.^a FROM t", "SELECT tupleElement(x, 'a b') FROM t", "COPY t FROM 'x.csv'", "SHOW CREATE MASKING POLICY mp ON t",
];

/// A syntax-only statement (not executed; properties 1, 2 and 4).
pub fn syntax_stmt(g: &mut Source) -> E {
    match g.int(0u32..=19) {
        0..=3 => {
            let mut cx = Cx::new(false);
            cx.depth = 4;
            let mut q = select(g, &cx, true);
            // syntax-only extras over a select
            if g.bool_with(0.3) {
                let e = sx(g, 3);
                q = node("SELECT $0 AS v, $1 FROM t WHERE $2", vec![e, sx(g, 2), sx(g, 2)], Kind::Node, "sx_select");
            }
            q
        }
        4 | 5 => create_table(g),
        6 | 7 => {
            let n = g.int(1usize..=3);
            let mut cmds: Vec<E> = (0..n).map(|_| alter_cmd(g)).collect();
            // `MODIFY SETTING a = 1, b = 2` and `TTL ... , ...` swallow the following commas: at most one, last
            let greedy = |e: &E| e.t.contains("SETTING ") || e.t.contains("MODIFY TTL");
            let mut tail: Vec<E> = cmds.iter().filter(|e| greedy(e)).take(1).cloned().collect();
            cmds.retain(|e| !greedy(e));
            cmds.append(&mut tail);
            let head = *g.pick(&["ALTER TABLE db.t", "ALTER TABLE t ON CLUSTER c", "ALTER TABLE `t t`", "ALTER TEMPORARY TABLE t"]);
            node(&format!("{head} $0"), vec![list(", ", cmds, "alter_cmds")], Kind::Node, "alter")
        }
        8 | 9 => insert(g),
        10 => leaf(g.pick(SYSTEM), Kind::Node, "system"),
        11 => leaf(g.pick(GRANTS), Kind::Node, "access"),
        12..=14 => leaf(g.pick(MISC), Kind::Node, "misc"),
        15 => {
            let mut cx = Cx::new(false);
            cx.depth = 3;
            pipe_query(g, &cx)
        }
        16 => {
            let e = sx(g, 3);
            let t = *g.pick(&[
                "SELECT $0",
                "SELECT $0 FROM t",
                "SELECT ($0)",
                "SELECT -($0)",
                "SELECT NOT ($0)",
                "SELECT [$0]",
                "SELECT ($0, 1)",
                "SELECT ($0).1",
                "SELECT ($0)[1]",
                "SELECT ($0)::String",
                "SELECT f($0)",
                "SELECT x -> $0",
                "SELECT $0 AS y ORDER BY y",
                "SELECT * FROM t WHERE $0",
                "SELECT 1 FROM t GROUP BY $0",
                "SELECT ($0) IS NULL",
                "SELECT ($0) BETWEEN 1 AND 2",
                "SELECT CAST($0 AS String)",
                "SELECT -$0",
                "SELECT NOT $0",
                "SELECT $0 IS NOT NULL",
                "SELECT ($0 AS z) + z",
                "SELECT INTERVAL $0 DAY",
                "SELECT 1 + $0",
                "SELECT $0 - 1",
            ]);
            node(t, vec![e], Kind::Node, "sx_expr")
        }
        _ => {
            let mut cx = Cx::new(false);
            cx.depth = 5;
            let ty = any_ty(g);
            let e = ex(g, &mut cx, ty);
            node("SELECT $0", vec![e], Kind::Node, "sx_deep")
        }
    }
}

/// comment decoration: insert comments at some whitespace positions outside quotes
/// (queries with heredocs are left alone)
pub fn decorate(q: &str, seed: u64) -> String {
    if q.contains('$') {
        return q.to_string();
    }
    let mut out = String::new();
    let mut quote: Option<char> = None;
    let mut x = seed | 1;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let chars: Vec<char> = q.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        out.push(c);
        match quote {
            Some(qc) => {
                if c == '\\' && i + 1 < chars.len() {
                    out.push(chars[i + 1]);
                    i += 1;
                } else if c == qc {
                    quote = None;
                }
            }
            None => {
                if c == '\'' || c == '`' || c == '"' {
                    quote = Some(c);
                } else if c == ' ' && next() % 4 == 0 {
                    let cm = match next() % 7 {
                        0 => "/* c */ ",
                        1 => "/* /* nested */ */ ",
                        2 => "/**/",
                        3 => "-- line\n",
                        4 => "/* it's */ ",
                        5 => "\n\t ",
                        _ => "# hash\n",
                    };
                    out.push_str(cm);
                }
            }
        }
        i += 1;
    }
    out
}

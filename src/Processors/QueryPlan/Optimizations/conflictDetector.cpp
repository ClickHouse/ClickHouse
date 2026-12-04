#include <Processors/QueryPlan/Optimizations/conflictDetector.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace
{

enum class Category : size_t
{
    Join = 0,  /// inner / cross / comma
    LeftOuter, /// left/right outer join
    FullOuter, /// full outer join
    Semi,      /// left/right semi join
    Anti,      /// left/right anti join
    Count
};

constexpr size_t NUM_CATEGORIES = static_cast<size_t>(Category::Count);
constexpr size_t idx(Category c) { return static_cast<size_t>(c); }

/// One operator in left-canonical form: `left` is the preserved side for outer/semi/anti.
struct NormOp
{
    Category category = Category::Join;
    UInt32 left = 0;
    UInt32 right = 0;
    /// Relations the ON predicate rejects nulls on (swap-invariant: a set of relation ids, unaffected
    /// by left/right normalisation). Resolves the conditional, null-rejection-dependent matrix entries.
    UInt32 nr_rels = 0;
    JoinKind kind = JoinKind::Inner;
    JoinStrictness strictness = JoinStrictness::All;
};

NormOp normalize(const ConflictOpMask & op)
{
    const UInt32 nr = op.nr_rels;
    if (op.strictness == JoinStrictness::Semi)
    {
        if (isRight(op.kind))
            return {Category::Semi, op.right, op.left, nr, JoinKind::Left, JoinStrictness::Semi};
        return {Category::Semi, op.left, op.right, nr, JoinKind::Left, JoinStrictness::Semi};
    }
    if (op.strictness == JoinStrictness::Anti)
    {
        if (isRight(op.kind))
            return {Category::Anti, op.right, op.left, nr, JoinKind::Left, JoinStrictness::Anti};
        return {Category::Anti, op.left, op.right, nr, JoinKind::Left, JoinStrictness::Anti};
    }
    switch (op.kind)
    {
        case JoinKind::Left:
            return {Category::LeftOuter, op.left, op.right, nr, JoinKind::Left, JoinStrictness::All};
        case JoinKind::Right:
            return {Category::LeftOuter, op.right, op.left, nr, JoinKind::Left, JoinStrictness::All};
        case JoinKind::Full:
            return {Category::FullOuter, op.left, op.right, nr, JoinKind::Full, JoinStrictness::All};
        default: /// Inner / Cross / Comma
            return {Category::Join, op.left, op.right, nr, op.kind, JoinStrictness::All};
    }
}

/// The reorderability property matrices, indexed by `Category` in the order
/// {Join, LeftOuter, FullOuter, Semi, Anti}.
using PropRow = UInt8[NUM_CATEGORIES];

/// comm(op): is the operator commutative? Only inner/cross and full outer are.
constexpr UInt8 COMM[NUM_CATEGORIES] =
{
    /* Join */ 1, /* LeftOuter */ 0, /* FullOuter */ 1, /* Semi */ 0, /* Anti */ 0,
};

/// assoc(op_a, op_b): does `(e1 op_a e2) op_b e3` equal `e1 op_a (e2 op_b e3)`? Not symmetric --
/// op_a selects the row, op_b the column.
constexpr PropRow ASSOC[NUM_CATEGORIES] =
{
    /*                  Join LeftOuter FullOuter Semi Anti */
    /* Join      */ {    1,      1,        0,      1,   1 },
    /* LeftOuter */ {    0,      0,        0,      0,   0 },
    /* FullOuter */ {    0,      0,        0,      0,   0 },
    /* Semi      */ {    0,      0,        0,      0,   0 },
    /* Anti      */ {    0,      0,        0,      0,   0 },
};

/// l-asscom(op_a, op_b): does `(e1 op_a e2) op_b e3` equal `(e1 op_b e3) op_a e2`? Symmetric.
constexpr PropRow L_ASSCOM[NUM_CATEGORIES] =
{
    /*                  Join LeftOuter FullOuter Semi Anti */
    /* Join      */ {    1,      1,        0,      1,   1 },
    /* LeftOuter */ {    1,      1,        0,      1,   1 },
    /* FullOuter */ {    0,      0,        0,      0,   0 },
    /* Semi      */ {    1,      1,        0,      1,   1 },
    /* Anti      */ {    1,      1,        0,      1,   1 },
};

/// r-asscom(op_a, op_b): does `e1 op_a (e2 op_b e3)` equal `e2 op_b (e1 op_a e3)`? Symmetric.
constexpr PropRow R_ASSCOM[NUM_CATEGORIES] =
{
    /*                  Join LeftOuter FullOuter Semi Anti */
    /* Join      */ {    1,      0,        0,      0,   0 },
    /* LeftOuter */ {    0,      0,        0,      0,   0 },
    /* FullOuter */ {    0,      0,        0,      0,   0 },
    /* Semi      */ {    0,      0,        0,      0,   0 },
    /* Anti      */ {    0,      0,        0,      0,   0 },
};

bool comm(Category a) { return COMM[idx(a)] != 0; }
bool assoc(Category a, Category b) { return ASSOC[idx(a)][idx(b)] != 0; }
bool lAsscom(Category a, Category b) { return L_ASSCOM[idx(a)][idx(b)] != 0; }
bool rAsscom(Category a, Category b) { return R_ASSCOM[idx(a)][idx(b)] != 0; }

bool isFreelyReorderable(Category c)
{
    return comm(c) && assoc(c, c) && lAsscom(c, c) && rAsscom(c, c);
}

/// Null-rejection-aware variants of assoc / l-asscom / r-asscom. When the plain matrix entry is a
/// conflict, some entries still hold if one or both operators reject nulls on a specific shared
/// operand. The caller passes that operand mask, since which operand is shared depends on the nesting.

/// assoc(row, col) with `shared` = the operand common to both operators. Conditional entries:
/// (LeftOuter|FullOuter, LeftOuter) holds if col rejects nulls on `shared`; (FullOuter, FullOuter)
/// holds if both do.
bool assocHolds(const NormOp & row, const NormOp & col, UInt32 shared)
{
    if (assoc(row.category, col.category))
        return true;
    const bool col_nr = (col.nr_rels & shared) != 0;
    const bool row_nr = (row.nr_rels & shared) != 0;
    if ((row.category == Category::LeftOuter || row.category == Category::FullOuter) && col.category == Category::LeftOuter)
        return col_nr;
    if (row.category == Category::FullOuter && col.category == Category::FullOuter)
        return row_nr && col_nr;
    return false;
}

/// l-asscom(row, col); `e1` is row's left (shared) operand.
/// Conditional entries: (LeftOuter, FullOuter) needs row null-rejecting on `e1`; (FullOuter,
/// LeftOuter) needs col on `e1`, as `(e1 FULL e2) LEFT e3` pads `e1` with nulls before col reads it;
/// (FullOuter, FullOuter) needs both on `e1`.
bool lAsscomHolds(const NormOp & row, const NormOp & col, UInt32 e1)
{
    if (lAsscom(row.category, col.category))
        return true;
    if (row.category == Category::LeftOuter && col.category == Category::FullOuter)
        return (row.nr_rels & e1) != 0;
    if (row.category == Category::FullOuter && col.category == Category::LeftOuter)
        return (col.nr_rels & e1) != 0;
    if (row.category == Category::FullOuter && col.category == Category::FullOuter)
        return (row.nr_rels & e1) != 0 && (col.nr_rels & e1) != 0;
    return false;
}

/// r-asscom(row, col); `e3` is col's right (shared) operand. The only conditional entry,
/// (FullOuter, FullOuter), needs both predicates null-rejecting on `e3`.
bool rAsscomHolds(const NormOp & row, const NormOp & col, UInt32 e3)
{
    if (rAsscom(row.category, col.category))
        return true;
    if (row.category == Category::FullOuter && col.category == Category::FullOuter)
        return (row.nr_rels & e3) != 0 && (col.nr_rels & e3) != 0;
    return false;
}

}

VectorWithMemoryTracking<ConflictOperator>
computeConflictOperators(const VectorWithMemoryTracking<ConflictOpMask> & ops, ConflictDetector detector, LoggerPtr log)
{
    const size_t n = ops.size();
    const bool cdc = detector == ConflictDetector::CDC;

    VectorWithMemoryTracking<NormOp> norm;
    norm.reserve(n);
    for (const auto & op : ops)
        norm.push_back(normalize(op));

    VectorWithMemoryTracking<ConflictOperator> result;
    result.reserve(n);

    /// For each operator b we walk every operator a in b's subtrees and consult the reorderability
    /// matrices. CD-A and CD-C differ only in how a detected conflict is recorded:
    ///   - CD-A: widen b's required set by the offending relations (unconditioned) -- coarse but simple.
    ///   - CD-C: keep b's required set minimal and emit a conflict rule T1 -> T2 (conditioned),
    ///     narrowed to the predicate-referenced tables, keeping valid reorderings CD-A would forbid.
    /// Both read only static subtree relation sets and the matrices, so operators go in any order.
    for (size_t j = 0; j < n; ++j)
    {
        const NormOp & b = norm[j];
        const UInt32 b_left = b.left;
        const UInt32 b_right = b.right;
        const UInt32 b_rel = b_left | b_right;
        const UInt32 nel = ops[j].nel;

        /// Base required set: the ON-clause relations restricted to this operator's own relations.
        const UInt32 ses = nel & b_rel;
        UInt32 tes = ses;                  /// CD-A widens this; CD-C leaves it
        VectorWithMemoryTracking<ConflictRule> rules;   /// CD-C fills this; CD-A leaves it empty

        for (size_t i = 0; i < n; ++i)
        {
            if (i == j)
                continue;
            const NormOp & a = norm[i];
            const UInt32 a_rel = a.left | a.right;
            const UInt32 fta = ops[i].nel;  /// tables referenced by a's predicate

            /// a lies entirely in b's left subtree iff all its relations are in b_left, and in the
            /// right subtree iff in b_right. The two subtrees are disjoint, so at most one holds;
            /// ancestors and disjoint operators satisfy neither.
            if ((a_rel & ~b_left) == 0)
            {
                /// a nested in b's left subtree. For assoc the shared operand is a's right; for
                /// l-asscom the shared operand is a's left and b brings in b's right.
                if (!assocHolds(a, b, a.right))
                {
                    if (cdc) rules.push_back({a.right, (a.left & fta) ? (a.left & fta) : a.left});
                    else     tes |= a.left;
                }
                if (!lAsscomHolds(a, b, a.left))
                {
                    if (cdc) rules.push_back({a.left, (a.right & fta) ? (a.right & fta) : a.right});
                    else     tes |= a.right;
                }
            }
            else if ((a_rel & ~b_right) == 0)
            {
                /// a nested in b's right subtree. For assoc(b, a) the shared operand is a's left;
                /// for r-asscom(b, a) it is a's right.
                if (!assocHolds(b, a, a.left))
                {
                    if (cdc) rules.push_back({a.left, (a.right & fta) ? (a.right & fta) : a.right});
                    else     tes |= a.right;
                }
                if (!rAsscomHolds(b, a, a.right))
                {
                    if (cdc) rules.push_back({a.right, (a.left & fta) ? (a.left & fta) : a.left});
                    else     tes |= a.left;
                }
            }
        }

        /// Split the required set over the operator's (left-canonical) input sides -- what the
        /// validity test compares against S1 and S2.
        const UInt32 required = cdc ? ses : tes;
        ConflictOperator desc;
        desc.relations = b_rel;
        desc.left_relations = b_left;
        desc.required_left = required & b_left;
        desc.required_right = required & b_right;
        desc.nel = nel;
        desc.kind = b.kind;
        desc.strictness = b.strictness;
        /// The predicate references at most one input side (a one-sided predicate, or none at all
        /// for a cross product), so the required sets alone cannot orient the operator.
        desc.degenerate = ((nel & b_left) == 0) || ((nel & b_right) == 0);
        desc.freely_reorderable = isFreelyReorderable(b.category);
        desc.rules = std::move(rules);

        /// An inner join's ON clause is split into parts placed independently, so demanding all of
        /// it here would only lock the join where it sat in the original query. CD-A keeps the
        /// demand (its conflicts live here), as do outer and semi/anti joins (they need the sides).
        if (cdc && desc.freely_reorderable && !desc.degenerate)
        {
            desc.required_left = 0;
            desc.required_right = 0;
        }

        LOG_TEST(log, "{} op: relations {} nel {} nrRels {} reqL {} reqR {} rules {} kind {} strictness {} free {}",
                 cdc ? "CD-C" : "CD-A", b_rel, nel, b.nr_rels, desc.required_left, desc.required_right,
                 desc.rules.size(), static_cast<int>(desc.kind), static_cast<int>(desc.strictness),
                 desc.freely_reorderable);

        result.push_back(std::move(desc));
    }

    return result;
}

}

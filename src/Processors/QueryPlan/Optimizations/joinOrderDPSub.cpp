#include <Processors/QueryPlan/Optimizations/joinOrderAlgorithms.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/joinOrderCommon.h>
#include <Processors/QueryPlan/Optimizations/joinEnum.h>
#include <Processors/QueryPlan/Optimizations/dpTable.h>
#include <Processors/QueryPlan/Optimizations/enumeratorChecker.h>
#include <Processors/QueryPlan/Optimizations/conflictDetector.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <Interpreters/JoinOperator.h>
#include <Common/Exception.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <map>
#include <optional>
#include <unordered_map>
#include <vector>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Pack a `BitSet` (boost::dynamic_bitset) of relation ids into a native 32-bit mask.
/// Used by the DPsub hot path, where the relation count is guaranteed below 32 so every
/// set bit fits, allowing the per-CCP work to run on native integers instead of allocating
/// a `dynamic_bitset` for every plan it considers.
UInt32 toMask(const BitSet & bits)
{
    UInt32 mask = 0;
    for (auto bit : bits)
    {
        chassert(bit < std::numeric_limits<UInt32>::digits);
        mask |= (static_cast<UInt32>(1) << bit);
    }
    return mask;
}

/// Whether a join on columns of two types keeps their order: it converts each to the common type (see `JoinStepLogical`)
/// by a cast that is monotonic and increasing on the whole type, as `UInt32` to `UInt64`, unlike `Date` to `DateTime`.
bool castsKeepOrder(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    const auto common_type = tryGetLeastSupertype(DataTypes{lhs, rhs});
    if (!common_type)
        return false;
    for (const auto & type : {lhs, rhs})
    {
        if (type->equals(*common_type))
            continue;
        const auto cast = createInternalCast(ColumnWithTypeAndName{type, ""}, common_type, CastType::nonAccurate, {}, nullptr);
        if (!cast->hasInformationAboutMonotonicity())
            return false;
        const auto monotonicity = cast->getMonotonicityForRange(*type, {}, {});
        if (!monotonicity.is_monotonic || !monotonicity.is_positive)
            return false;
    }
    return true;
}

/// Whether the DP entries of a graph carry the real strictness of their joins. They do for an `ALL`
/// graph. Otherwise the strictness is stamped on the joins later and the entries read `All`, except
/// in a semi/anti graph flattened for the conflict detector, where each semi/anti join is an
/// operator of its own and its entry carries its strictness.
bool entriesCarryStrictness(const QueryGraph & query_graph)
{
    if (query_graph.join_strictness == JoinStrictness::All)
        return true;
    const bool is_semi_or_anti = query_graph.join_strictness == JoinStrictness::Semi
        || query_graph.join_strictness == JoinStrictness::Anti;
    return query_graph.semi_anti_flattened && is_semi_or_anti;
}

/// A numeric statistics value as a double, for estimating the share of a key range.
std::optional<double> toNumber(const std::optional<Field> & value)
{
    if (!value)
        return std::nullopt;
    switch (value->getType())
    {
        case Field::Types::UInt64: return static_cast<double>(value->safeGet<UInt64>());
        case Field::Types::Int64: return static_cast<double>(value->safeGet<Int64>());
        case Field::Types::Float64: return value->safeGet<Float64>();
        default: return std::nullopt;
    }
}

/// Whether a join may have its inputs swapped. Inner and cross joins commute, and an `ALL`
/// outer join is mirrored through `reverseJoinKind` (`Left` <-> `Right`), the same equivalence the
/// enumeration uses. Semi/anti joins keep their sides, and so do `ANY` joins: `ANY LEFT` keeps one
/// match per left row, `ANY RIGHT` one per right row.
bool canSwap(JoinKind kind, JoinStrictness strictness)
{
    if (isInner(kind) || isCrossOrComma(kind))
        return true;
    return strictness == JoinStrictness::All && (isLeft(kind) || isRight(kind) || isFull(kind));
}

class DPSubJoinOrderOptimizer
{
public:
    explicit DPSubJoinOrderOptimizer(QueryGraph & query_graph_)
        : query_graph(query_graph_)
    {
    }

    DPJoinEntryPtr solve();

private:
    /// `plan_index` selects a plan of `S` from `ordered`, -1 is its cheapest plan.
    template <typename DPTable, std::unsigned_integral TUInt>
    DPJoinEntryPtr buildPhysicalPlan(const DPTable & dptable, const TUInt & S, Int32 plan_index = -1) const;

    template <class TDPTable, class TOptimizer>
    friend class DB::EnumeratorCheckerWithCosts;

    [[nodiscard]] std::optional<UInt64> estimateCardinality(
        std::optional<UInt64> left_rows, std::optional<UInt64> right_rows, const SelectivityEstimate & selectivity, JoinKind join_kind,
        JoinStrictness strictness = JoinStrictness::All) const;

    /// Native-mask counterparts used exclusively by the DPsub acceptor.
    void initDPsubScratch();
    [[nodiscard]] std::optional<JoinKind> isValidJoinOrderMask(UInt32 left_mask, UInt32 right_mask) const;

    /// Conflict-detector (CD) variant: decide validity and the resulting (kind, strictness) using the
    /// per-operator descriptors in `dpsub_data.conflict_operators` (CD-A or CD-C), which support
    /// outer and semi/anti reordering. Returns nullopt to reject the split.
    [[nodiscard]] std::optional<std::pair<JoinKind, JoinStrictness>> isValidJoinOrderMaskConflict(UInt32 left_mask, UInt32 right_mask) const;

    /// Dispatch used by the DPsub acceptor: routes to the per-operator conflict-detector check when
    /// a conflict detector (CD-A or CD-C) is enabled, otherwise to the per-relation
    /// `isValidJoinOrderMask` (with strictness fixed to All, its only supported case).
    [[nodiscard]] std::optional<std::pair<JoinKind, JoinStrictness>> resolveJoinMask(UInt32 left_mask, UInt32 right_mask) const;

    /// True when an inner-join condition joins the two sides here: all its tables are present and it
    /// mentions both sides. Skips pinned conditions as those belong to an outer or semi/anti join's
    [[nodiscard]] bool hasInnerEdgeAcross(UInt32 left_mask, UInt32 right_mask) const;

    /// The join kind as the query wrote it (`Left` or `Right`) of the semi/anti join step applied where
    /// `left_mask` and `right_mask` are joined, if there is one.
    [[nodiscard]] std::optional<JoinKind> writtenSemiAntiKind(UInt32 left_mask, UInt32 right_mask, JoinStrictness strictness) const;

    /// True when a column equivalence ties the two sides together: some equivalence class has a
    /// member on each side. The mask counterpart of `QueryGraph::areTransitivelyConnected`.
    [[nodiscard]] bool areTransitivelyConnectedMask(UInt32 left_mask, UInt32 right_mask) const;

    /// Equivalence classes (a bit mask) on which an inner equi-join of the two sides may run as `full_sorting_merge`.
    [[nodiscard]] UInt64 mergeKeyClasses(
        const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask, JoinKind kind, JoinStrictness strictness) const;
    /// The classes of the left and the right key on which an outer join of the two sides on one key may run as `full_sorting_merge`.
    [[nodiscard]] std::optional<std::pair<Int32, Int32>> outerMergeKey(
        const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask, JoinKind kind, JoinStrictness strictness) const;
    [[nodiscard]] bool isReadInOrder(UInt32 relation_mask, Int32 order_class) const;

    /// The classes of all keys a merge join of the two sides joins on: those of `spanningClasses`, and those of the
    /// predicates `edges` admitted by `mergeKeyClasses`, which can be of columns of different types.
    [[nodiscard]] UInt64 joinKeyClasses(
        const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask) const;
    /// Cost model of a sort-merge join of two input plans on the equivalence class and the other keys `key_classes`
    /// (see `joinKeyClasses`), see `computeMergeJoinCost`.
    [[nodiscard]] double mergeJoinCost(
        MergeJoinInput left, UInt32 left_mask, MergeJoinInput right, UInt32 right_mask, Int32 order_class, UInt64 key_classes,
        JoinKind kind, const SelectivityEstimate & selectivity) const;
    /// The least `mergeJoinCost` of the two inputs for any keys and kind if the join returns `joined_rows`.
    [[nodiscard]] double minMergeJoinCost(
        const MergeJoinInput & left, UInt32 left_mask, const MergeJoinInput & right, UInt32 right_mask, double joined_rows) const;
    /// The share of the larger input that a sharded merge reads, see `probeReadFraction`.
    [[nodiscard]] double mergeProbeFraction(
        const MergeJoinInput & left, UInt32 left_mask, const MergeJoinInput & right, UInt32 right_mask) const;
    /// Whether a merge of the two inputs on the keys runs sharded by primary key ranges, as `optimizeJoinByShards` does.
    [[nodiscard]] bool isShardedMerge(
        const MergeJoinInput & left, UInt32 left_mask, const MergeJoinInput & right, UInt32 right_mask, UInt64 key_classes) const;
    /// Whether the statistics show that a table splits into one key range for a merge on the classes: each leading primary
    /// key column it is joined on has a single distinct value.
    [[nodiscard]] bool hasConstantShardKey(UInt32 relation_mask, UInt64 key_classes) const;
    /// Whether a single relation read in order by the class can feed a sharded merge on it.
    [[nodiscard]] bool isShardableLeaf(UInt32 relation_mask, Int32 order_class) const
    {
        return isReadInOrder(relation_mask, order_class) && (relation_mask & dpsub_data.shardable_relations);
    }
    /// The equivalence classes with columns on both sides: one key of the join each. Only classes of a single type, as
    /// equality of columns of different types is not transitive (`Date` vs `DateTime` in two time zones).
    [[nodiscard]] UInt64 spanningClasses(UInt32 left_mask, UInt32 right_mask) const;
    /// The classes of all keys of a join, in the order a single relation can be read in, starting with the merge key;
    /// empty if it cannot be read in an order that covers them.
    [[nodiscard]] VectorWithMemoryTracking<Int32> keyOrder(UInt32 relation_mask, UInt64 key_classes, Int32 order_class) const;
    /// The number of distinct values of the class's columns in a set of relations, at most `rows`; 1 when unknown.
    [[nodiscard]] double distinctValues(UInt32 relations, Int32 order_class, UInt64 rows) const;
    /// The work of a hash join of the two sides, see `computeHashJoinWork`. 0 without interesting orders, where costs
    /// count output rows only.
    [[nodiscard]] double hashJoinWork(UInt32 left_mask, std::optional<UInt64> left_rows, UInt32 right_mask, std::optional<UInt64> right_rows) const;
    /// The overlap of the key range of the build side with the key range of a probe table sorted by a key of the join: what
    /// a hash join's runtime filter lets it read, and what a sharded merge reads. 1 when unknown.
    [[nodiscard]] double probeReadFraction(UInt32 probe_mask, UInt32 build_mask) const;
    /// Whether a later join may still use a result sorted by the equivalence class.
    [[nodiscard]] bool isInterestingOrder(Int32 order_class, UInt32 relations) const;
    /// The column of the class that the result of a plan is sorted by, as `applyOrder` sees it: a merge join on the class
    /// other than `FULL` is sorted by the key of its left input. For any other plan, the first column of the class in its relations.
    template <typename DPTable, std::unsigned_integral TUInt>
    [[nodiscard]] const JoinActionRef & orderColumn(const DPTable & dptable, TUInt S, Int32 plan_index, Int32 order_class) const;

    [[nodiscard]] bool useInterestingOrders() const { return dpsub_data.interesting_orders; }

    [[nodiscard]] bool useConflictDetector() const
    {
        return query_graph.conflict_detector != JoinOrderConflictDetector::NONE;
    }
    [[nodiscard]] ConflictDetector conflictDetectorKind() const
    {
        return query_graph.conflict_detector == JoinOrderConflictDetector::CD_C ? ConflictDetector::CDC : ConflictDetector::CDA;
    }

    const VectorWithMemoryTracking<JoinActionRef *> & collectJoinEdgesMask(UInt32 left_mask, UInt32 right_mask);
    SelectivityEstimate computeSelectivityMask(const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask);
    /// Accounts for the equality of the columns of an equivalence class within the relations.
    void applyEquivalenceClass(SelectivityEstimate & estimate, size_t class_idx, UInt32 relations) const;
    /// The fewest rows `estimateJoinedRows` may give for a join of two sides with these row estimates that make up `relations`.
    double minJoinedRows(UInt32 relations, std::optional<UInt64> left_rows, std::optional<UInt64> right_rows);
    /// Computes `selectivity_bound`, once per set of relations, while `minJoinedRows` runs for every split.
    NO_INLINE void updateSelectivityBound(UInt32 relations);

    QueryGraph & query_graph;
    SelectivityCache expression_selectivity;
    PlanMemo dp_table;

    /** Precomputed native-mask view of the query graph for the DPsub hot path. Populated once per
    * `solve` run by `initDPsubScratch`. Each `BitSet` is packed into a `UInt` type, the outer-join
    * restrictions are indexed by relation, and each column-equivalence class has a mask of its relations.
    * The trailing fields are reusable scratch (no per-CCP allocation)
    */
    template <std::unsigned_integral TUInt>
    struct DPsubMaskData
    {
        VectorWithMemoryTracking<TUInt> edge_source_mask;   /// per edge: source relations
        VectorWithMemoryTracking<TUInt> edge_pin_mask;      /// per edge: relations that must all be present (if pinned)
        VectorWithMemoryTracking<char> edge_pinned;         /// per edge: whether a pin applies

        struct Restriction
        {
            TUInt required = 0;
            JoinKind kind = JoinKind::Inner;
            bool present = false;
        };
        VectorWithMemoryTracking<Restriction> restriction_by_rel; /// indexed by relation id

        /// A member of an equivalence class, resolved once: its relation and the distinct values of
        /// its column, which do not change during the search.
        struct EquivMember
        {
            TUInt relation_bit = 0;
            std::optional<UInt64> ndv;
            UInt64 ndv_upper_bound = 0;
        };
        VectorWithMemoryTracking<VectorWithMemoryTracking<EquivMember>> equiv_classes; /// members of each distinct equivalence class
        VectorWithMemoryTracking<TUInt> class_relations;             /// per equivalence class: relations of its members

        VectorWithMemoryTracking<JoinActionRef *> applicable_scratch; /// reused output of collectJoinEdgesMask

        /// The strongest selectivity of a join that makes up `bounded_relations`, see `minJoinedRows`.
        TUInt bounded_relations = 0;
        SelectivityEstimate selectivity_bound;
        /// Whether some equality within `bounded_relations` has no NDV, so that a join on it may be estimated by its larger side.
        bool bound_assumes_unique_key = false;

        /// Whether the relations fall apart once cross products are set aside, computed in
        /// `initDPsubScratch` from the masks below. DPsub builds the full set out of connected
        /// pieces, so such a graph is one it cannot plan.
        bool disconnected_graph = false;

        /// Per-operator conflict descriptors (CD-A or CD-C), populated in `initDPsubScratch` only
        /// when a conflict detector is enabled. When non-empty, `isValidJoinOrderMaskConflict` uses
        /// these (per-operator required-set + conflict rules) instead of the per-relation
        /// `restriction_by_rel`, which lets non-commutative outer and semi/anti joins be reordered.
        VectorWithMemoryTracking<ConflictOperator> conflict_operators;

        /// Per edge, with a conflict detector: the index in `conflict_operators` of the join step
        /// whose ON clause it comes from, and, for an inner join's conjunct, its outstanding relations:
        /// the relations besides its own that must be present before it may be placed. See
        /// `initDPsubScratch`.
        VectorWithMemoryTracking<size_t> edge_operator;
        VectorWithMemoryTracking<TUInt> edge_outstanding_mask;

        /// The columns of each equivalence class.
        VectorWithMemoryTracking<VectorWithMemoryTracking<JoinActionRef>> class_members;

        /// Only with `use_interesting_orders`, which needs the classes to fit into a 64-bit mask.
        bool interesting_orders = false;
        VectorWithMemoryTracking<UInt64> set_classes;        /// per set of relations: the classes with columns in it
        UInt64 single_type_classes = 0;                      /// the classes of one type up to `Nullable` and `LowCardinality`
        /// The classes a merge join on keeps the order of its inputs: of one type, or whose equalities in the query convert
        /// both columns monotonically (see `castsKeepOrder`).
        UInt64 ordered_classes = 0;
        VectorWithMemoryTracking<VectorWithMemoryTracking<Int32>> rel_prefix_classes; /// per relation: the classes it can be read in order of, in order
        VectorWithMemoryTracking<Int32> edge_class;          /// per edge: the class of an equality of two columns, or -1
        /// An equality of the two inputs of an outer join: the classes of its columns and their relations.
        struct OuterKey
        {
            size_t edge = 0;
            Int32 lhs_class = -1;
            TUInt lhs_relation = 0;
            Int32 rhs_class = -1;
            TUInt rhs_relation = 0;
            /// The class a merge join on the key sorts its result by: that of the preserved side, none for a `FULL` join.
            Int32 result_class = -1;

            /// The classes of the left and the right key of a join of the two sides, if the equality is between them.
            [[nodiscard]] std::optional<std::pair<Int32, Int32>> between(TUInt left_mask, TUInt right_mask) const
            {
                if ((lhs_relation & left_mask) && (rhs_relation & right_mask))
                    return std::make_pair(lhs_class, rhs_class);
                if ((rhs_relation & left_mask) && (lhs_relation & right_mask))
                    return std::make_pair(rhs_class, lhs_class);
                return std::nullopt;
            }
        };
        VectorWithMemoryTracking<OuterKey> outer_keys;
        /// Per class: the relations whose columns outer joins equate with a column of the class.
        VectorWithMemoryTracking<TUInt> class_outer_relations;
        TUInt prepared_storage_mask = 0;
        /// Relations a sharded merge can split by primary key ranges on the class they are read in order of.
        TUInt shardable_relations = 0;
        /// Per relation: how many leading classes of its read order are its leading primary key columns.
        VectorWithMemoryTracking<UInt8> rel_primary_key_prefix;
        /// Relations that are sort-merge joins planned in a group of their own, sorted by their merge key.
        TUInt join_result_relations = 0;

        /// Per relation and class (`relation * num_classes + class`): the value range of its column of the class, if known.
        struct KeyRange
        {
            double min = 0;
            double max = 0;
            bool known = false;
        };
        VectorWithMemoryTracking<KeyRange> key_ranges;
    };
    DPsubMaskData<UInt32> dpsub_data;

    LoggerPtr log = DB::getJoinOrderOptimizerLogger();
};

std::optional<UInt64> DPSubJoinOrderOptimizer::estimateCardinality(
    std::optional<UInt64> left_rows, std::optional<UInt64> right_rows, const SelectivityEstimate & selectivity, JoinKind join_kind,
    JoinStrictness strictness) const
{
    return estimateJoinCardinality(left_rows, right_rows, selectivity, join_kind, strictness);
}

void DPSubJoinOrderOptimizer::initDPsubScratch()
{
    using EquivClass = EquivalenceClasses<JoinActionRef>::Class;

    const size_t num_relations = query_graph.relation_stats.size();
    const auto & edges = query_graph.edges;

    /// Edges: precompute the source-relation mask and any pin mask once per edge
    auto n = edges.size();
    dpsub_data.edge_source_mask.assign(n, 0);
    dpsub_data.edge_pin_mask.assign(n, 0);
    dpsub_data.edge_pinned.assign(n, 0);
    for (size_t i = 0; i < n; ++i)
    {
        const auto & edge = edges[i];
        if (!edge)
            continue;
        dpsub_data.edge_source_mask[i] = toMask(edge.getSourceRelations());
        /// ON-clause predicates of an outer join are pinned to its null-supplying side; the pin
        /// becomes applicable exactly when that whole side is joined.
        if (auto pin_it = query_graph.outer_join_conditions.find(edge); pin_it != query_graph.outer_join_conditions.end())
        {
            dpsub_data.edge_pinned[i] = 1;
            dpsub_data.edge_pin_mask[i] = toMask(pin_it->second);
        }
    }

    /// Outer-join reordering constraints. Two mutually exclusive representations:
    ///  - default: per-relation ON-clause restrictions from `query_graph.join_kinds`, consumed by
    ///    `isValidJoinOrderMask`. Handles inner + outer joins only.
    ///  - conflict detector enabled: per-operator descriptors from CD-A or CD-C, consumed by
    ///    `isValidJoinOrderMaskConflict`. Handles inner/outer *and* semi/anti joins, with orientation.
    dpsub_data.restriction_by_rel.assign(num_relations, {});
    dpsub_data.conflict_operators.clear();
    dpsub_data.edge_operator.assign(n, 0);
    dpsub_data.edge_outstanding_mask.assign(n, 0);
    if (useConflictDetector())
    {
        VectorWithMemoryTracking<ConflictOpMask> ops;
        ops.reserve(query_graph.conflict_ops.size());
        for (const auto & op : query_graph.conflict_ops)
            ops.push_back(ConflictOpMask{toMask(op.left), toMask(op.right), toMask(op.nel), toMask(op.nr_rels), op.kind, op.strictness});

        dpsub_data.conflict_operators = computeConflictOperators(ops, conflictDetectorKind(), log);

        /// An inner join step does not fix the order of its inputs, and its ON clause is split into
        /// conjuncts, filters placed each at the lowest join where it can be evaluated. Neither may
        /// get ahead of a join nested under the step whose padded side it reads: below an outer,
        /// semi or anti join, a filter may only go onto the preserved side, or it would remove rows
        /// before that join pads or matches them. So such a nested join must have been applied first:
        /// the relations locating it are outstanding relations of the step, and of each of its
        /// conjuncts, which may only be applied once they are present.
        ///
        /// Exactly those, and not all relations of the nested join, keep a conjunct that reads two
        /// relations spanning the join it is placed at: the last of its relations and its outstanding
        /// relations to be joined is either one of its own, or one locating the nested join, which is
        /// then applied at that same join and takes the conjunct as a filter after it. More outstanding
        /// relations would place it higher, with both of its relations on one input, as a one-sided
        /// condition of an inner join that some join algorithms (`full_sorting_merge`) cannot execute.
        auto & operators = dpsub_data.conflict_operators;
        auto outstanding_relations = [&](UInt32 reads, size_t step) -> UInt32
        {
            const UInt32 step_relations = operators[step].relations;
            UInt32 outstanding = 0;
            for (const auto & nested : operators)
            {
                const bool is_nested = (nested.relations & ~step_relations) == 0 && nested.relations != step_relations;
                if (is_nested && (reads & nested.nullSupplying()))
                    outstanding |= nested.locatedBy();
            }
            return outstanding;
        };

        /// The inner steps first, from the ON clauses as written: `nel` is where `isAppliedAt` puts them.
        VectorWithMemoryTracking<UInt32> step_outstanding(operators.size(), 0);
        for (size_t step = 0; step < operators.size(); ++step)
            if (operators[step].freely_reorderable && !operators[step].degenerate)
                step_outstanding[step] = outstanding_relations(operators[step].nel, step);
        for (size_t step = 0; step < operators.size(); ++step)
            operators[step].nel |= step_outstanding[step];

        /// Where each condition is placed follows from the join step it comes from, see
        /// `collectJoinEdgesMask`: an outer, semi or anti join's condition goes where that join is
        /// applied, an inner join's conjunct as low as its relations and its outstanding relations allow.
        if (query_graph.edge_conflict_ops.size() != edges.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Join graph has {} conditions, but join steps are recorded for {} of them",
                edges.size(), query_graph.edge_conflict_ops.size());

        for (size_t i = 0; i < edges.size(); ++i)
        {
            if (!edges[i])
                continue;
            const size_t op_index = query_graph.edge_conflict_ops[i];
            if (op_index >= operators.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Join condition {} refers to join step {}, but there are only {}",
                    i, op_index, operators.size());
            dpsub_data.edge_operator[i] = op_index;
            if (dpsub_data.edge_pinned[i])
                continue;
            /// A constant conjunct reads no relation, but it filters the result of its own step: all
            /// relations of the step are outstanding for it, so it is neither applied below a join
            /// nested under the step nor to relations outside of it.
            const UInt32 sources = dpsub_data.edge_source_mask[i];
            dpsub_data.edge_outstanding_mask[i] = sources ? outstanding_relations(sources, op_index) : operators[op_index].relations;
        }
        LOG_TRACE(log, "DPsub: using {} conflict detector over {} captured join operators",
                  toString(query_graph.conflict_detector), dpsub_data.conflict_operators.size());
    }
    else
    {
        for (const auto & [rel, restriction] : query_graph.join_kinds)
        {
            if (rel >= num_relations)
                continue;
            auto & native = dpsub_data.restriction_by_rel[rel];
            native.required = toMask(restriction.first);
            native.kind = restriction.second;
            native.present = true;
        }
    }

    /// Column-equivalence classes: build a per-relation incidence list so selectivity only
    /// visits the classes touching the left side instead of rescanning the whole member map
    dpsub_data.equiv_classes.clear();
    dpsub_data.class_relations.clear();
    dpsub_data.class_members.clear();
    UnorderedMapWithMemoryTracking<const EquivClass *, UInt32> class_index;
    for (const auto & [member, class_ptr] : query_graph.column_equivalences.getMembersInOrder())
    {
        if (!class_ptr)
            continue;
        auto rel = member.getSourceRelations().getSingleBit();
        if (!rel || *rel >= num_relations)
            continue;

        if (class_index.try_emplace(class_ptr.get(), static_cast<UInt32>(dpsub_data.equiv_classes.size())).second)
        {
            auto & members = dpsub_data.equiv_classes.emplace_back();
            auto & relations = dpsub_data.class_relations.emplace_back(0);
            auto & columns = dpsub_data.class_members.emplace_back();
            for (const auto & equiv_member : *class_ptr)
            {
                const auto & sources = equiv_member.getSourceRelations();
                auto relation = sources.getSingleBit();
                if (!relation || *relation >= num_relations)
                    continue;
                auto ndv = getColumnStats(query_graph, dp_table, sources, equiv_member.getColumnName());
                members.push_back({static_cast<UInt32>(1) << *relation, ndv.ndv, ndv.upper_bound});
                relations |= members.back().relation_bit;
                columns.push_back(equiv_member);
            }
        }
    }

    /// An outer join's equality holds only on the rows it matches, so its two columns are not equivalent: each column keeps
    /// its class, or gets a class of its own, which equates nothing.
    dpsub_data.outer_keys.clear();
    if (query_graph.use_interesting_orders)
    {
        MapWithMemoryTracking<std::pair<size_t, String>, Int32> own_classes;
        auto key_class = [&](const JoinActionRef & column, size_t relation) -> Int32
        {
            if (auto equivalence = query_graph.column_equivalences.getClass(column))
                if (auto it = class_index.find(equivalence.get()); it != class_index.end())
                    return static_cast<Int32>(it->second);
            auto [it, inserted] = own_classes.try_emplace({relation, column.getColumnName()}, static_cast<Int32>(dpsub_data.class_members.size()));
            if (inserted)
            {
                const UInt32 relation_bit = static_cast<UInt32>(1) << relation;
                auto ndv = getColumnStats(query_graph, dp_table, column.getSourceRelations(), column.getColumnName());
                dpsub_data.equiv_classes.emplace_back().push_back({relation_bit, ndv.ndv, ndv.upper_bound});
                dpsub_data.class_relations.push_back(relation_bit);
                dpsub_data.class_members.emplace_back().push_back(column);
            }
            return it->second;
        };
        for (size_t i = 0; i < n && i < query_graph.edge_conflict_ops.size(); ++i)
        {
            if (!edges[i] || query_graph.edge_conflict_ops[i] >= query_graph.conflict_ops.size())
                continue;
            const auto & step = query_graph.conflict_ops[query_graph.edge_conflict_ops[i]];
            if (!(isLeft(step.kind) || isRight(step.kind) || isFull(step.kind))
                || (step.strictness != JoinStrictness::All && step.strictness != JoinStrictness::Any))
                continue;
            auto [op, lhs_ref, rhs_ref] = edges[i].asBinaryPredicate();
            if (op != JoinConditionOperator::Equals)
                continue;
            const auto lhs = lhs_ref.resolveAliases();
            const auto rhs = rhs_ref.resolveAliases();
            if (lhs.getNode()->type != ActionsDAG::ActionType::INPUT || rhs.getNode()->type != ActionsDAG::ActionType::INPUT)
                continue;
            const auto lhs_relation = lhs.getSourceRelations().getSingleBit();
            const auto rhs_relation = rhs.getSourceRelations().getSingleBit();
            if (!lhs_relation || !rhs_relation || *lhs_relation >= num_relations || *rhs_relation >= num_relations)
                continue;
            const bool across = (step.left.test(*lhs_relation) && step.right.test(*rhs_relation))
                || (step.right.test(*lhs_relation) && step.left.test(*rhs_relation));
            if (!across || !removeLowCardinalityAndNullable(lhs.getType())->equals(*removeLowCardinalityAndNullable(rhs.getType())))
                continue;
            /// Interesting orders need every class in a 64-bit mask: the keys of outer joins that do not fit keep hash joins.
            if (dpsub_data.class_members.size() + 2 > std::numeric_limits<UInt64>::digits)
                break;
            const Int32 lhs_class = key_class(lhs, *lhs_relation);
            const Int32 rhs_class = key_class(rhs, *rhs_relation);
            Int32 result_class = -1;
            if (!isFull(step.kind))
                result_class = (isLeft(step.kind) ? step.left : step.right).test(*lhs_relation) ? lhs_class : rhs_class;
            dpsub_data.outer_keys.push_back(
                {i, lhs_class, static_cast<UInt32>(1) << *lhs_relation, rhs_class, static_cast<UInt32>(1) << *rhs_relation, result_class});
        }
    }
    dpsub_data.class_outer_relations.assign(dpsub_data.class_members.size(), 0);
    for (const auto & key : dpsub_data.outer_keys)
    {
        dpsub_data.class_outer_relations[key.lhs_class] |= key.rhs_relation;
        dpsub_data.class_outer_relations[key.rhs_class] |= key.lhs_relation;
    }
    dpsub_data.bounded_relations = 0;

    const size_t num_classes = dpsub_data.class_members.size();
    dpsub_data.interesting_orders = query_graph.use_interesting_orders && num_classes <= std::numeric_limits<UInt64>::digits;
    dpsub_data.set_classes.clear();
    dpsub_data.single_type_classes = 0;
    dpsub_data.ordered_classes = 0;
    dpsub_data.rel_prefix_classes.assign(num_relations, {});
    dpsub_data.edge_class.assign(n, -1);
    dpsub_data.prepared_storage_mask = toMask(query_graph.prepared_storage_relations);
    dpsub_data.shardable_relations = 0;
    dpsub_data.rel_primary_key_prefix.assign(num_relations, 0);
    dpsub_data.join_result_relations = 0;
    dpsub_data.key_ranges.assign(dpsub_data.interesting_orders ? num_relations * num_classes : 0, {});
    if (dpsub_data.interesting_orders)
    {
        /// The columns of each relation that can be merge keys; a relation with two columns in a class is not sorted by the
        /// class until they are equated.
        VectorWithMemoryTracking<NameSet> candidates(num_relations);
        MapWithMemoryTracking<std::pair<size_t, String>, Int32> column_class;
        for (size_t c = 0; c < num_classes; ++c)
        {
            const auto & columns = dpsub_data.class_members[c];
            auto type = removeLowCardinalityAndNullable(columns.front().getType());
            const bool single_type = std::ranges::all_of(columns, [&](const JoinActionRef & column)
            {
                return removeLowCardinalityAndNullable(column.getType())->equals(*type);
            });
            if (single_type)
                dpsub_data.single_type_classes |= static_cast<UInt64>(1) << c;

            UnorderedMapWithMemoryTracking<size_t, size_t> columns_per_relation;
            for (const auto & column : columns)
                ++columns_per_relation[*column.getSourceRelations().getSingleBit()];
            for (const auto & column : columns)
            {
                const size_t relation = *column.getSourceRelations().getSingleBit();
                if (columns_per_relation[relation] != 1)
                    continue;
                candidates[relation].insert(column.getColumnName());
                column_class.emplace(std::make_pair(relation, column.getColumnName()), static_cast<Int32>(c));

                const auto & column_stats = query_graph.relation_stats[relation].column_stats;
                if (auto it = column_stats.find(column.getColumnName()); it != column_stats.end())
                {
                    auto min = toNumber(it->second.min_value);
                    auto max = toNumber(it->second.max_value);
                    if (min && max && *min <= *max)
                        dpsub_data.key_ranges[relation * num_classes + c] = {*min, *max, true};
                }
            }
        }

        /// Probing the storage order is not free, so it waits until DPsub plans this graph with interesting orders.
        if (query_graph.find_read_in_order_prefixes)
        {
            const auto prefixes = query_graph.find_read_in_order_prefixes(candidates);
            for (size_t relation = 0; relation < num_relations && relation < prefixes.size(); ++relation)
            {
                if (prefixes[relation].from_join)
                {
                    if (!query_graph.reuse_join_output_order)
                        continue;
                    dpsub_data.join_result_relations |= static_cast<UInt32>(1) << relation;
                }
                for (const auto & name : prefixes[relation].prefix)
                    dpsub_data.rel_prefix_classes[relation].push_back(column_class.at({relation, name}));
                const size_t primary_key_prefix = std::min(prefixes[relation].primary_key_prefix, prefixes[relation].prefix.size());
                dpsub_data.rel_primary_key_prefix[relation] = static_cast<UInt8>(primary_key_prefix);
                if (primary_key_prefix > 0)
                    dpsub_data.shardable_relations |= static_cast<UInt32>(1) << relation;
            }
        }

        UInt64 ordered_mixed = 0;
        UInt64 unordered_mixed = 0;
        for (size_t i = 0; i < n; ++i)
        {
            if (!edges[i])
                continue;
            auto [op, lhs, rhs] = edges[i].asBinaryPredicate();
            if (op != JoinConditionOperator::Equals)
                continue;
            auto lhs_class = query_graph.column_equivalences.getClass(lhs.resolveAliases());
            auto rhs_class = query_graph.column_equivalences.getClass(rhs.resolveAliases());
            if (!lhs_class || lhs_class != rhs_class)
                continue;
            if (auto it = class_index.find(lhs_class.get()); it != class_index.end())
            {
                const auto c = static_cast<Int32>(it->second);
                dpsub_data.edge_class[i] = c;
                if (!((dpsub_data.single_type_classes >> c) & 1))
                    (castsKeepOrder(lhs.getType(), rhs.getType()) ? ordered_mixed : unordered_mixed) |= static_cast<UInt64>(1) << c;
            }
        }
        dpsub_data.ordered_classes = dpsub_data.single_type_classes | (ordered_mixed & ~unordered_mixed);

        /// Without an input sorted by a join key no merge join beats a hash join, so costs stay as they are.
        dpsub_data.interesting_orders = std::ranges::any_of(dpsub_data.rel_prefix_classes, [](const auto & prefix) { return !prefix.empty(); });
    }
    if (dpsub_data.interesting_orders)
    {
        auto & set_classes = dpsub_data.set_classes;
        set_classes.assign(static_cast<size_t>(1) << num_relations, 0);
        for (size_t c = 0; c < num_classes; ++c)
            for (size_t relation = 0; relation < num_relations; ++relation)
                if ((dpsub_data.class_relations[c] >> relation) & 1)
                    set_classes[static_cast<size_t>(1) << relation] |= static_cast<UInt64>(1) << c;
        for (UInt32 set = 1; set < set_classes.size(); ++set)
            set_classes[set] = set_classes[set & (set - 1)] | set_classes[set & (~set + 1)];
    }

    /// Connectivity: every predicate over two or more relations, every cross product (it links its two
    /// sides, see `QueryGraph::cross_product_links`), plus, with a conflict detector, one link per
    /// operator whose predicate does not span its two sides. What is still disconnected after that
    /// cannot be stitched together by DPsub.
    VectorWithMemoryTracking<size_t> component(num_relations);
    for (size_t i = 0; i < num_relations; ++i)
        component[i] = i;

    auto find = [&component](size_t x)
    {
        while (component[x] != x)
        {
            component[x] = component[component[x]];
            x = component[x];
        }
        return x;
    };
    auto unite = [&](UInt32 a_mask, UInt32 b_mask)
    {
        if (!a_mask || !b_mask)
            return;
        const size_t ra = find(static_cast<size_t>(std::countr_zero(a_mask)));
        const size_t rb = find(static_cast<size_t>(std::countr_zero(b_mask)));
        if (ra != rb)
            component[rb] = ra;
    };

    /// A condition over three or more tables (`a.x + b.x = c.x`) ties all of them together, just as a
    /// two-table one ties its pair.
    for (const UInt32 sources : dpsub_data.edge_source_mask)
    {
        if (std::popcount(sources) < 2)
            continue;
        const UInt32 lowest = sources & (~sources + 1);
        for (UInt32 rest = sources & ~lowest; rest; rest &= rest - 1)
            unite(lowest, rest & (~rest + 1));
    }

    /// An operator counts here only when degenerate - its predicate does not span its two sides. A
    /// spanning predicate is already linked by its edge above, and uniting the operator's whole
    /// subtrees instead would attach a relation that only a nested cross product holds on (`t1` in
    /// `t1 CROSS JOIN t2 JOIN t3 ON t2.k = t3.k`); that one is linked by its cross product below.
    for (const auto & op : dpsub_data.conflict_operators)
    {
        if (isCrossOrComma(op.kind) || !op.degenerate)
            continue;
        unite(op.left_relations, op.relations & ~op.left_relations);
    }

    for (const auto & [left, right] : query_graph.cross_product_links)
        unite(toMask(left), toMask(right));

    dpsub_data.disconnected_graph = false;
    for (size_t i = 1; i < num_relations; ++i)
    {
        if (find(i) != find(0))
        {
            dpsub_data.disconnected_graph = true;
            break;
        }
    }
}

std::optional<JoinKind> DPSubJoinOrderOptimizer::isValidJoinOrderMask(UInt32 left_mask, UInt32 right_mask) const
{
    auto check = [&](UInt32 lhs, UInt32 rhs) -> std::optional<JoinKind>
    {
        if (std::popcount(lhs) == 1)
        {
            const auto & restriction = dpsub_data.restriction_by_rel[std::countr_zero(lhs)];
            if (restriction.present)
            {
                /// If there are any bits set in `restriction.required`
                /// that are not set in `rhs`, the bitwise AND (&) results in a non-zero value
                if (restriction.required & ~rhs)
                    return {};
                return restriction.kind;
            }
        }
        return JoinKind::Inner;
    };

    JoinKind left_join_type = JoinKind::Inner;
    JoinKind right_join_type = JoinKind::Inner;

    if (auto res = check(left_mask, right_mask))
        left_join_type = isLeftOrFull(res.value()) ? reverseJoinKind(res.value()) : res.value();
    else
        return {};

    if (auto res = check(right_mask, left_mask))
        right_join_type = isRightOrFull(res.value()) ? reverseJoinKind(res.value()) : res.value();
    else
        return {};

    if (left_join_type == JoinKind::Inner)
        return right_join_type;
    if (right_join_type == JoinKind::Inner)
        return left_join_type;
    if (left_join_type == JoinKind::Full && right_join_type == JoinKind::Full)
        return JoinKind::Full;

    /// Conflicting outer-join constraints, the order is not possible
    return {};
}

std::optional<std::pair<JoinKind, JoinStrictness>>
DPSubJoinOrderOptimizer::isValidJoinOrderMaskConflict(UInt32 left_mask, UInt32 right_mask) const
{
    /// Decide whether this (left_mask, right_mask) split is a legal join and what kind/strictness it
    /// produces. Every operator applied across the split must pass: its required-left relations must
    /// sit in S1 and required-right in S2 (or mirrored), and each conflict rule T1 -> T2 must hold
    /// (if any table of T1 is joined, all of T2 must be too). Inner operators are checked too, since
    /// a nested operator's conflict with its parent is recorded on the parent, which may be inner.
    /// The single non-inner operator that crosses fixes the kind; two cannot share one node.
    const UInt32 combined = left_mask | right_mask;
    auto subset_of = [](const UInt32 a, const UInt32 b) { return (a & ~b) == 0; };

    JoinKind kind = JoinKind::Inner;
    JoinStrictness strictness = JoinStrictness::All;
    bool have_non_inner = false;
    bool any_involved = false;
    /// Whether anything applied here actually ties the two sides together, as opposed to a cross
    /// product, which is applied across the split while joining the sides on nothing.
    bool have_connecting_op = false;

    for (const auto & op : dpsub_data.conflict_operators)
    {
        /// The same notion places the operator's ON condition, see `collectJoinEdgesMask`.
        if (!op.isAppliedAt(left_mask, right_mask))
            continue;
        any_involved = true;

        /// Conflict rules (CD-C; empty for CD-A). A rule T1 -> T2 is disobeyed when some table of T1
        /// is already in the joined set S but not all of T2 is -- that ordering would apply this
        /// operator before a conflicting operand is in place.
        for (const auto & rule : op.rules)
            if ((rule.t1 & combined) && (rule.t2 & ~combined))
                return std::nullopt;

        /// Required-set containment. `forward` keeps the operator's (left, right) inputs aligned
        /// with (left_mask, right_mask); `mirrored` swaps them: a valid equivalence for any of our
        /// operators via `reverseJoinKind` (Left<->Right, Full/Inner unchanged; for semi/anti it
        /// flips the preserved side). The two required sides are disjoint and, for a non-degenerate
        /// predicate, both non-empty, so at most one orientation can hold.
        bool forward = subset_of(op.required_left, left_mask) && subset_of(op.required_right, right_mask);
        bool mirrored = subset_of(op.required_left, right_mask) && subset_of(op.required_right, left_mask);

        /// A one-sided/cross-product operator has an empty required side, so the containment above
        /// cannot orient it. Require each whole input subtree on its own side instead: this orients
        /// it and rejects a fragmented split that pulls part of a subtree across the outer-join
        /// boundary (an invalid plan). This is a very rare condition.
        if (op.degenerate)
        {
            const UInt32 right_relations = op.relations & ~op.left_relations;
            forward = forward && subset_of(op.left_relations, left_mask) && subset_of(right_relations, right_mask);
            mirrored = mirrored && subset_of(op.left_relations, right_mask) && subset_of(right_relations, left_mask);
        }

        if (!forward && !mirrored)
            return std::nullopt;

        /// Inner joins impose no join kind and are commutative; only their gate matters. A cross
        /// product is equally reorderable, but unlike an inner join its kind is worth keeping, so
        /// note it and read it off below. It must not go through the kind-fixing path underneath:
        /// that rejects a second such operator at one node, and two cross products there are legal.
        if (op.freely_reorderable)
        {
            if (!isCrossOrComma(op.kind))
                have_connecting_op = true;
            continue;
        }

        /// A non-inner operator fixes the kind. Two of them at one node -> impossible order.
        if (have_non_inner)
            return std::nullopt;
        have_non_inner = true;

        /// A non-inner operator whose orientation is still ambiguous (both sides admissible) would
        /// have its preserved side guessed; fail closed instead (see `reverseJoinKind`, which flips
        /// Left<->Right / the semi/anti preserved side while `buildPhysicalPlan` keeps the child order).
        if (forward && mirrored)
            return std::nullopt;

        kind = forward ? op.kind : reverseJoinKind(op.kind);
        strictness = op.strictness;
    }

    /// No operator is applied across this split. A real predicate always maps to an operator, so the
    /// only legitimate no-operator split is a transitive inner join (two sides tied by a column
    /// equivalence, no direct predicate). Anything else reaching here is the synthetic cross-product
    /// connectivity with no operator spanning it, thus reject rather than invent an inner join.
    if (!any_involved
        && !hasInnerEdgeAcross(left_mask, right_mask)
        && !areTransitivelyConnectedMask(left_mask, right_mask))
        return std::nullopt;

    /// Only cross products were applied, and no operator fixed a kind, so the two sides are joined
    /// on nothing. Report that rather than the `Inner` this started as: an unconditioned join is a
    /// cross product, and `applyParallelReplicas` and `EXPLAIN` both go by the kind.
    if (kind == JoinKind::Inner && any_involved && !have_non_inner && !have_connecting_op
        && !hasInnerEdgeAcross(left_mask, right_mask)
        && !areTransitivelyConnectedMask(left_mask, right_mask))
        kind = JoinKind::Cross;

    return std::make_pair(kind, strictness);
}

bool DPSubJoinOrderOptimizer::hasInnerEdgeAcross(UInt32 left_mask, UInt32 right_mask) const
{
    const UInt32 combined = left_mask | right_mask;
    for (size_t i = 0; i < dpsub_data.edge_source_mask.size(); ++i)
    {
        if (dpsub_data.edge_pinned[i])
            continue;
        const UInt32 sources = dpsub_data.edge_source_mask[i];
        if ((sources | dpsub_data.edge_outstanding_mask[i]) & ~combined)
            continue;
        if (!(sources & left_mask) || !(sources & right_mask))
            continue;
        /// A conjunct joining the two sides applies part of its join step here, so the step's conflict
        /// rules must hold for the joined relations, or the conjunct does not join them.
        bool rule_violated = false;
        for (const auto & rule : dpsub_data.conflict_operators[dpsub_data.edge_operator[i]].rules)
            if ((rule.t1 & combined) && (rule.t2 & ~combined))
                rule_violated = true;
        if (!rule_violated)
            return true;
    }
    return false;
}

std::optional<JoinKind> DPSubJoinOrderOptimizer::writtenSemiAntiKind(UInt32 left_mask, UInt32 right_mask, JoinStrictness strictness) const
{
    const auto & operators = dpsub_data.conflict_operators;
    for (size_t i = 0; i < operators.size(); ++i)
    {
        if (operators[i].strictness == strictness && operators[i].isAppliedAt(left_mask, right_mask))
            return query_graph.conflict_ops[i].kind;
    }
    return std::nullopt;
}

bool DPSubJoinOrderOptimizer::areTransitivelyConnectedMask(UInt32 left_mask, UInt32 right_mask) const
{
    for (const UInt32 relations : dpsub_data.class_relations)
    {
        if ((relations & left_mask) && (relations & right_mask))
            return true;
    }
    return false;
}

UInt64 DPSubJoinOrderOptimizer::mergeKeyClasses(
    const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask, JoinKind kind, JoinStrictness strictness) const
{
    if (!dpsub_data.interesting_orders || kind != JoinKind::Inner || strictness != JoinStrictness::All
        || query_graph.join_strictness != JoinStrictness::All)
        return 0;

    /// `full_sorting_merge` reads neither from a prepared join storage nor evaluates other conditions.
    for (const UInt32 side : {left_mask, right_mask})
        if (std::popcount(side) == 1 && (side & dpsub_data.prepared_storage_mask))
            return 0;
    for (const auto * edge : edges)
        if (dpsub_data.edge_class[edge - query_graph.edges.data()] < 0)
            return 0;

    return spanningClasses(left_mask, right_mask);
}

std::optional<std::pair<Int32, Int32>> DPSubJoinOrderOptimizer::outerMergeKey(
    const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask, JoinKind kind, JoinStrictness strictness) const
{
    if (!dpsub_data.interesting_orders || !(isLeft(kind) || isRight(kind) || isFull(kind)))
        return std::nullopt;

    /// `full_sorting_merge` has no `ANY FULL` join, and an `ANY` join takes the first matching row.
    const auto join_strictness = entriesCarryStrictness(query_graph) ? strictness : query_graph.join_strictness;
    const bool supported_any = join_strictness == JoinStrictness::Any && !isFull(kind) && !query_graph.any_take_last_row;
    if (join_strictness != JoinStrictness::All && !supported_any)
        return std::nullopt;

    for (const UInt32 side : {left_mask, right_mask})
        if (std::popcount(side) == 1 && (side & dpsub_data.prepared_storage_mask))
            return std::nullopt;
    if (edges.size() != 1)
        return std::nullopt;

    const auto edge = static_cast<size_t>(edges.front() - query_graph.edges.data());
    const auto key = std::ranges::find(dpsub_data.outer_keys, edge, &DPsubMaskData<UInt32>::OuterKey::edge);
    if (key == dpsub_data.outer_keys.end())
        return std::nullopt;
    const auto classes = key->between(left_mask, right_mask);
    if (!classes)
        return std::nullopt;

    const UInt64 key_classes = (static_cast<UInt64>(1) << classes->first) | (static_cast<UInt64>(1) << classes->second);
    if (key_classes & ~dpsub_data.single_type_classes)
        return std::nullopt;
    return classes;
}

bool DPSubJoinOrderOptimizer::isReadInOrder(UInt32 relation_mask, Int32 order_class) const
{
    const auto & prefix = dpsub_data.rel_prefix_classes[std::countr_zero(relation_mask)];
    return !prefix.empty() && prefix.front() == order_class;
}

UInt64 DPSubJoinOrderOptimizer::joinKeyClasses(
    const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask) const
{
    UInt64 classes = spanningClasses(left_mask, right_mask);
    for (const auto * edge : edges)
        classes |= static_cast<UInt64>(1) << dpsub_data.edge_class[edge - query_graph.edges.data()];
    return classes;
}

double DPSubJoinOrderOptimizer::mergeJoinCost(
    MergeJoinInput left, UInt32 left_mask, MergeJoinInput right, UInt32 right_mask, Int32 order_class, UInt64 key_classes,
    JoinKind kind, const SelectivityEstimate & selectivity) const
{
    /// On several keys an input sorted by the merge key only is still sorted by the other keys within its groups.
    /// The keys follow the order of the left input if it covers them (see `buildPhysicalPlan`), else of the right one.
    /// A key of columns of different types is on cast columns, which keep the input order only if the casts are monotonic.
    /// An outer join is on one key, whose two columns have classes of their own.
    if (isInner(kind) && std::popcount(key_classes) > 1)
    {
        VectorWithMemoryTracking<Int32> left_order;
        VectorWithMemoryTracking<Int32> right_order;
        if (!(key_classes & ~dpsub_data.ordered_classes))
        {
            if (left.sorted)
                left_order = keyOrder(left_mask, key_classes, order_class);
            if (right.sorted)
                right_order = keyOrder(right_mask, key_classes, order_class);
        }
        const auto & emitted_order = left_order.empty() ? right_order : left_order;
        if (left.sorted && (left_order.empty() || left_order != emitted_order))
            left.sort_groups = distinctValues(left_mask, order_class, left.rows);
        if (right.sorted && (right_order.empty() || right_order != emitted_order))
            right.sort_groups = distinctValues(right_mask, order_class, right.rows);
    }
    const bool sharded = isShardedMerge(left, left_mask, right, right_mask, key_classes);
    /// An outer join reads its preserved side whole.
    const double probe_fraction = sharded && isInner(kind) ? mergeProbeFraction(left, left_mask, right, right_mask) : 1.0;
    return computeMergeJoinCost(left, right, estimateJoinedRows(selectivity, left.rows, right.rows), sharded, probe_fraction);
}

double DPSubJoinOrderOptimizer::minMergeJoinCost(
    const MergeJoinInput & left, UInt32 left_mask, const MergeJoinInput & right, UInt32 right_mask, double joined_rows) const
{
    /// The keys may add a sort within groups or keep the merge from being sharded, and an outer join reads its preserved
    /// side whole; each of these only adds to the cost.
    const bool sharded = query_graph.shard_merge_by_pk_ranges && left.shardable && right.shardable;
    const double probe_fraction = sharded ? mergeProbeFraction(left, left_mask, right, right_mask) : 1.0;
    return computeMergeJoinCost(left, right, joined_rows, sharded, probe_fraction);
}

double DPSubJoinOrderOptimizer::mergeProbeFraction(
    const MergeJoinInput & left, UInt32 left_mask, const MergeJoinInput & right, UInt32 right_mask) const
{
    return left.rows >= right.rows ? probeReadFraction(left_mask, right_mask) : probeReadFraction(right_mask, left_mask);
}

bool DPSubJoinOrderOptimizer::isShardedMerge(
    const MergeJoinInput & left, UInt32 left_mask, const MergeJoinInput & right, UInt32 right_mask, UInt64 key_classes) const
{
    if (!query_graph.shard_merge_by_pk_ranges || !left.shardable || !right.shardable)
        return false;
    /// One key range is one shard, whatever the other side holds.
    for (const UInt32 side : {left_mask, right_mask})
        if (std::popcount(side) == 1 && hasConstantShardKey(side, key_classes))
            return false;
    return true;
}

bool DPSubJoinOrderOptimizer::hasConstantShardKey(UInt32 relation_mask, UInt64 key_classes) const
{
    const size_t relation = std::countr_zero(relation_mask);
    const auto & prefix = dpsub_data.rel_prefix_classes[relation];
    size_t used = 0;
    for (; used < dpsub_data.rel_primary_key_prefix[relation] && ((key_classes >> prefix[used]) & 1); ++used)
    {
        const auto & members = dpsub_data.equiv_classes[prefix[used]];
        const bool constant = std::ranges::any_of(members, [&](const auto & member)
        {
            return (member.relation_bit & relation_mask) && member.ndv && *member.ndv <= 1;
        });
        if (!constant)
            return false;
    }
    return used > 0;
}

UInt64 DPSubJoinOrderOptimizer::spanningClasses(UInt32 left_mask, UInt32 right_mask) const
{
    return dpsub_data.set_classes[left_mask] & dpsub_data.set_classes[right_mask] & dpsub_data.single_type_classes;
}

VectorWithMemoryTracking<Int32> DPSubJoinOrderOptimizer::keyOrder(UInt32 relation_mask, UInt64 key_classes, Int32 order_class) const
{
    if (std::popcount(relation_mask) != 1)
        return {};
    const auto & prefix = dpsub_data.rel_prefix_classes[std::countr_zero(relation_mask)];
    const auto num_keys = static_cast<size_t>(std::popcount(key_classes));
    if (prefix.size() < num_keys || prefix.front() != order_class)
        return {};
    UInt64 covered = 0;
    for (size_t i = 0; i < num_keys; ++i)
        covered |= static_cast<UInt64>(1) << prefix[i];
    if (covered != key_classes)
        return {};
    return {prefix.begin(), prefix.begin() + num_keys};
}

double DPSubJoinOrderOptimizer::distinctValues(UInt32 relations, Int32 order_class, UInt64 rows) const
{
    UInt64 ndv = 0;
    for (const auto & member : dpsub_data.equiv_classes[order_class])
        if ((member.relation_bit & relations) && member.ndv)
            ndv = std::max(ndv, *member.ndv);
    return static_cast<double>(std::clamp<UInt64>(ndv, 1, std::max<UInt64>(rows, 1)));
}

double DPSubJoinOrderOptimizer::hashJoinWork(
    UInt32 left_mask, std::optional<UInt64> left_rows, UInt32 right_mask, std::optional<UInt64> right_rows) const
{
    if (!dpsub_data.interesting_orders)
        return 0;
    const UInt64 left = left_rows.value_or(0);
    const UInt64 right = right_rows.value_or(0);
    double probe_fraction = 1.0;
    if (query_graph.runtime_filter_prunes_probe)
        probe_fraction = left < right ? probeReadFraction(right_mask, left_mask) : probeReadFraction(left_mask, right_mask);
    return computeHashJoinWork(left, right, probe_fraction);
}

double DPSubJoinOrderOptimizer::probeReadFraction(UInt32 probe_mask, UInt32 build_mask) const
{
    if (std::popcount(probe_mask) != 1 || (probe_mask & dpsub_data.join_result_relations))
        return 1.0;
    const auto & prefix = dpsub_data.rel_prefix_classes[std::countr_zero(probe_mask)];
    if (prefix.empty() || !(dpsub_data.class_relations[prefix.front()] & build_mask))
        return 1.0;
    const Int32 order_class = prefix.front();
    /// Ranges of columns of different types are in different units, such as days of a `Date` and seconds of a `DateTime`.
    if (!((dpsub_data.single_type_classes >> order_class) & 1))
        return 1.0;

    const size_t num_classes = dpsub_data.class_members.size();
    const auto & probe = dpsub_data.key_ranges[std::countr_zero(probe_mask) * num_classes + order_class];
    if (!probe.known || probe.max <= probe.min)
        return 1.0;

    /// The keys of the build side lie in the range of each of its columns of the class.
    double min = -std::numeric_limits<double>::infinity();
    double max = std::numeric_limits<double>::infinity();
    bool known = false;
    for (UInt32 remaining = build_mask; remaining; remaining &= remaining - 1)
    {
        const auto & range = dpsub_data.key_ranges[std::countr_zero(remaining) * num_classes + order_class];
        if (!range.known)
            continue;
        min = std::max(min, range.min);
        max = std::min(max, range.max);
        known = true;
    }
    if (!known)
        return 1.0;
    const double overlap = std::max(0.0, std::min(max, probe.max) - std::max(min, probe.min));
    return std::clamp(overlap / (probe.max - probe.min), 0.0, 1.0);
}

bool DPSubJoinOrderOptimizer::isInterestingOrder(Int32 order_class, UInt32 relations) const
{
    const UInt32 joined_with = dpsub_data.class_relations[order_class] | dpsub_data.class_outer_relations[order_class];
    return query_graph.reuse_join_output_order && (joined_with & ~relations);
}

template <typename DPTable, std::unsigned_integral TUInt>
const JoinActionRef & DPSubJoinOrderOptimizer::orderColumn(const DPTable & dptable, TUInt S, Int32 plan_index, Int32 order_class) const
{
    const auto & table_entry = dptable[S];
    const auto & plan = plan_index < 0 ? table_entry : table_entry.ordered.at(plan_index);
    if (plan.method == JoinMethod::Merge && plan.merge_class == order_class && !isFull(plan.kind))
        return orderColumn(dptable, plan.left, plan.left_plan, order_class);

    for (const auto & column : dpsub_data.class_members[order_class])
        if ((static_cast<UInt32>(1) << *column.getSourceRelations().getSingleBit()) & S)
            return column;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Equivalence class {} has no column in relations {}", order_class, toBinaryString(S));
}

std::optional<std::pair<JoinKind, JoinStrictness>>
DPSubJoinOrderOptimizer::resolveJoinMask(UInt32 left_mask, UInt32 right_mask) const
{
    if (useConflictDetector())
        return isValidJoinOrderMaskConflict(left_mask, right_mask);

    if (auto kind = isValidJoinOrderMask(left_mask, right_mask))
        return std::make_pair(*kind, JoinStrictness::All);
    return std::nullopt;
}

const VectorWithMemoryTracking<JoinActionRef *> & DPSubJoinOrderOptimizer::collectJoinEdgesMask(UInt32 left_mask, UInt32 right_mask)
{
    auto & out = dpsub_data.applicable_scratch;
    out.clear();

    const UInt32 joined = left_mask | right_mask;
    const bool two_relations = std::popcount(joined) == 2;
    const bool by_operator = useConflictDetector();
    auto & edges = query_graph.edges;

    for (size_t i = 0; i < edges.size(); ++i)
    {
        auto & edge = edges[i];
        if (!edge)
            continue;

        /// With a conflict detector, the ON condition of an outer, semi or anti join is placed exactly
        /// where that join is applied, the join whose kind it fixes (see `isValidJoinOrderMaskConflict`),
        /// and so it stays in that join's ON clause, whatever the search does around it.
        if (by_operator && dpsub_data.edge_pinned[i])
        {
            if (dpsub_data.conflict_operators[dpsub_data.edge_operator[i]].isAppliedAt(left_mask, right_mask))
                out.push_back(&edge);
            continue;
        }

        const UInt32 sources = dpsub_data.edge_source_mask[i];
        if (sources & ~joined) /// edge sources not proper subset of joined relations
            continue;
        if (dpsub_data.edge_pinned[i] && (dpsub_data.edge_pin_mask[i] & ~joined))
            continue;

        /// For an outer join the `pin` mask encodes relations that must be present for the predicate
        /// to be applicable; for an inner join it is just the predicate's source relations (pin empty).
        /// For a single-table conjunct of an outer join's ON
        /// clause (e.g. `t2.value = 'x'` in `... LEFT JOIN t3 ON t2.id = t3.id AND t2.value = 'x'`),
        /// `sources` is only `{t2}` but the pin is `{t3}`: the predicate belongs to the ON condition of
        /// the join that brings in `t3`, not to `t2` as a base-table filter. Placing it by `sources`
        /// alone would push it below (or drop it from) that join, silently changing outer-join
        /// semantics, since `t2` may already have been NULL-extended (or default-filled) by an
        /// earlier join. Without a conflict detector, a null-supplying side is a single relation, which
        /// makes this placement exact. With one, the pin is unused, but an inner join's conjunct with
        /// outstanding relations is placed the same way (see `initDPsubScratch`).
        const UInt32 pin = dpsub_data.edge_pinned[i] ? dpsub_data.edge_pin_mask[i] : dpsub_data.edge_outstanding_mask[i];
        if (pin & ~joined)
            continue;
        const UInt32 applicable = sources | pin;

        if (std::popcount(applicable) <= 1)
        {
            /// Base-relation filter or constant predicate (the edge references at most one relation).
            const bool relation_introduced = applicable != 0 && (left_mask == applicable || right_mask == applicable);
            const bool constant_at_earliest_join = applicable == 0 && two_relations;
            if (relation_introduced || constant_at_earliest_join)
                out.push_back(&edge);
        }
        else if ((applicable & ~left_mask) && (applicable & ~right_mask))
        {
            /// The predicate spans the split (a connecting equi-predicate, or a single-table ON-clause
            /// conjunct pinned to the opposite side): neither side alone contains all the relations it
            /// needs. This join is the lowest one that makes it applicable, so attach it here — into the
            /// correct join's ON condition.
            out.push_back(&edge);
        }
    }
    return out;
}

SelectivityEstimate DPSubJoinOrderOptimizer::computeSelectivityMask(
    const VectorWithMemoryTracking<JoinActionRef *> & edges, UInt32 left_mask, UInt32 right_mask)
{
    auto estimate = DB::computeSelectivity(query_graph, dp_table, expression_selectivity, edges);

    /// Account for transitively-equivalent columns spanning both sides.
    for (size_t c = 0; c < dpsub_data.class_relations.size(); ++c)
        if ((dpsub_data.class_relations[c] & left_mask) && (dpsub_data.class_relations[c] & right_mask))
            applyEquivalenceClass(estimate, c, left_mask | right_mask);

    return estimate;
}

void DPSubJoinOrderOptimizer::applyEquivalenceClass(SelectivityEstimate & estimate, size_t class_idx, UInt32 relations) const
{
    UInt64 max_ndv = 0;
    UInt64 max_ndv_upper_bound = 0;
    for (const auto & member : dpsub_data.equiv_classes[class_idx])
    {
        if (!(member.relation_bit & relations))
            continue;
        max_ndv = std::max(max_ndv, member.ndv.value_or(0));
        max_ndv_upper_bound = std::max(max_ndv_upper_bound, member.ndv_upper_bound);
    }
    applyEquiKeyDistinctValues(estimate, max_ndv, max_ndv_upper_bound);
}

void DPSubJoinOrderOptimizer::updateSelectivityBound(UInt32 relations)
{
    /// Each split of a set of relations applies a part of the conditions and equivalences within the set, so the
    /// selectivity of all of them bounds every split.
    SelectivityEstimate bound;
    bool assumes_unique_key = false;
    auto add = [&](const SelectivityEstimate & estimate)
    {
        bound.add(estimate);
        assumes_unique_key |= estimate.assumesUniqueKey();
    };
    for (size_t i = 0; i < query_graph.edges.size(); ++i)
        if (query_graph.edges[i] && !(dpsub_data.edge_source_mask[i] & ~relations))
            add(DB::computeSelectivity(query_graph, dp_table, expression_selectivity, query_graph.edges[i]));
    for (size_t c = 0; c < dpsub_data.class_relations.size(); ++c)
    {
        if (std::popcount(dpsub_data.class_relations[c] & relations) < 2)
            continue;
        SelectivityEstimate estimate;
        applyEquivalenceClass(estimate, c, relations);
        add(estimate);
    }
    dpsub_data.bounded_relations = relations;
    dpsub_data.selectivity_bound = bound;
    dpsub_data.bound_assumes_unique_key = assumes_unique_key;
}

double DPSubJoinOrderOptimizer::minJoinedRows(UInt32 relations, std::optional<UInt64> left_rows, std::optional<UInt64> right_rows)
{
    /// All splits of a set of relations are enumerated in a row.
    if (dpsub_data.bounded_relations != relations)
        updateSelectivityBound(relations);

    const auto & bound = dpsub_data.selectivity_bound;
    const auto left = static_cast<double>(left_rows.value_or(1));
    const auto right = static_cast<double>(right_rows.value_or(1));
    if (!left_rows || !right_rows)
        return bound.reported_value * left * right;
    if (!dpsub_data.bound_assumes_unique_key)
        return bound.value * left * right;
    const double without_ndv = std::min(std::max(left, right), left * right);
    return bound.reliable ? std::min(without_ndv, bound.value * left * right) : without_ndv;
}

template <typename DPTable, std::unsigned_integral TUInt>
std::shared_ptr<DPJoinEntry> DPSubJoinOrderOptimizer::buildPhysicalPlan(const DPTable & dptable, const TUInt & S, Int32 plan_index) const
{
    const auto & table_entry = dptable[S];
    const auto & entry = plan_index < 0 ? table_entry : table_entry.ordered.at(plan_index);
    if (!entry.left && !entry.right)
        return std::make_shared<DPJoinEntry>(std::countr_zero(S), table_entry.estimated_rows, table_entry.column_stats);

    /// `entry.strictness` is All for every DP entry except semi/anti joins admitted by the
    /// conflict detector (CD-A/CD-C), which must keep their strictness in the reordered tree.
    JoinOperator join_operator(entry.kind, entry.strictness, JoinLocality::Unspecified);
    /// A filter predicate applied at an outer join step must not go to the ON clause, where it
    /// would affect matching instead of filtering and let non-matching rows of the preserved side
    /// survive NULL-extended. Apply it after the join instead (see `solveGreedy`).
    /// Semi/anti joins keep their ON predicates in the ON clause (they are in
    /// `outer_join_conditions`), so this only diverts genuine post-join filters.
    bool is_inner_step = isInner(entry.kind) || isCrossOrComma(entry.kind);

    /// The merge key goes first, on the columns the inputs are sorted by; `cleanupJoinPredicates` drops the conditions it makes redundant.
    VectorWithMemoryTracking<char> placed_edges(entry.edges.size(), 0);
    if (entry.method == JoinMethod::Merge)
    {
        auto add_key = [&](Int32 left_class, Int32 right_class)
        {
            const auto & left_column = orderColumn(dptable, entry.left, entry.left_plan, left_class);
            const auto & right_column = orderColumn(dptable, entry.right, entry.right_plan, right_class);
            join_operator.expression.push_back(
                JoinActionRef::transform({left_column, right_column}, JoinActionRef::AddFunction(JoinConditionOperator::Equals)));
        };
        add_key(entry.merge_class, entry.merge_right_class);

        /// An outer join is on its only condition, which the key replaces: each column of the key equals the written one on
        /// every row of its input.
        UInt64 key_classes = 0;
        if (!isInner(entry.kind))
            placed_edges.assign(placed_edges.size(), 1);
        else
            key_classes = joinKeyClasses(entry.edges, entry.left, entry.right);

        /// On several keys, the others follow in the order an input is sorted by, as `mergeJoinCost` assumed. A key of columns
        /// of different types is not implied by the others, so it takes the query's own equalities instead of a synthesized one.
        if (key_classes & ~dpsub_data.ordered_classes)
            key_classes = spanningClasses(entry.left, entry.right);
        if (std::popcount(key_classes) > 1)
        {
            auto key_order = keyOrder(entry.left, key_classes, entry.merge_class);
            if (key_order.empty())
                key_order = keyOrder(entry.right, key_classes, entry.merge_class);
            for (size_t i = 1; i < key_order.size(); ++i)
            {
                if ((dpsub_data.single_type_classes >> key_order[i]) & 1)
                {
                    add_key(key_order[i], key_order[i]);
                    continue;
                }
                for (size_t j = 0; j < entry.edges.size(); ++j)
                {
                    if (dpsub_data.edge_class[entry.edges[j] - query_graph.edges.data()] == key_order[i])
                    {
                        join_operator.expression.push_back(*entry.edges[j]);
                        placed_edges[j] = 1;
                    }
                }
            }
        }
    }

    for (size_t j = 0; j < entry.edges.size(); ++j)
    {
        if (placed_edges[j])
            continue;
        const auto * e = entry.edges[j];
        if (is_inner_step || query_graph.outer_join_conditions.contains(*e))
            join_operator.expression.push_back(*e);
        else
            join_operator.residual_filter.push_back(*e);
    }

    auto left = buildPhysicalPlan(dptable, entry.left, entry.left_plan);
    auto right = buildPhysicalPlan(dptable, entry.right, entry.right_plan);

    /// A semi/anti join leaves the search in whichever orientation the enumeration reached first:
    /// mirroring it changes neither its cost nor its result. Emit it the way the query wrote it, so the
    /// join algorithms that execute the query as written also execute the reordered plan (partial merge
    /// join runs `LEFT SEMI` but not `RIGHT SEMI`). Which reorderings are valid is decided by the conflict
    /// detector alone; the orientation is a physical detail that must not make a query fail.
    if (entry.strictness == JoinStrictness::Semi || entry.strictness == JoinStrictness::Anti)
    {
        if (auto written_kind = writtenSemiAntiKind(entry.left, entry.right, entry.strictness);
            written_kind && *written_kind != join_operator.kind)
        {
            left.swap(right);
            join_operator.kind = reverseJoinKind(join_operator.kind);
        }
    }

    /// The search costs a join the same whichever way round its inputs go, so `entry.right` is just
    /// the side the enumeration reached first. The right side builds the hash table, so give that
    /// role to the smaller estimate.
    ///
    /// Leave the sides alone when the query or `chooseJoinOrder` pins `query_plan_join_swap_table`, and in a graph whose
    /// entries do not carry the real strictness: the swap in `optimizeJoin` decides those later.
    /// A merge join keeps its sides: its result is sorted by the key of the left input, which `orderColumn` relies on.
    const bool can_swap = entriesCarryStrictness(query_graph) && canSwap(entry.kind, entry.strictness) && entry.method != JoinMethod::Merge;
    if (!query_graph.join_swap_table && can_swap)
    {
        const auto & left_rows = left->estimated_rows;
        const auto & right_rows = right->estimated_rows;
        /// On equal estimates, or when an input has none (e.g. a `UNION ALL` subquery), put the input
        /// with more relations on the left: the enumeration reaches a lone relation against the rest
        /// first, and would otherwise build the hash table from a whole subtree. Two single
        /// relations without an estimate keep their sides.
        const bool fewer_relations_left = std::popcount(entry.left) < std::popcount(entry.right);
        const bool swap_sides = (left_rows && right_rows)
            ? (*left_rows < *right_rows || (*left_rows == *right_rows && fewer_relations_left))
            : fewer_relations_left;

        if (swap_sides)
        {
            left.swap(right);
            join_operator.kind = reverseJoinKind(join_operator.kind);
        }
    }

    auto result = std::make_shared<DPJoinEntry>(
        left, right, entry.rows_cost, entry.sel, entry.estimated_rows, std::move(join_operator), entry.method);
    result->selectivity_assumes_unique_key = entry.assumes_unique_key;
    if (entry.method == JoinMethod::Merge)
    {
        if (mergeResultClass(entry.kind, entry.merge_class) >= 0)
            result->merge_order_column = orderColumn(dptable, S, plan_index, entry.merge_class).getColumnName();
        result->sharded = entry.sharded;
    }
    return result;
}

std::shared_ptr<DPJoinEntry> DPSubJoinOrderOptimizer::solve()
{
    /// DPsub uses the generic memo only for composite-expression statistics. Clear any
    /// partial state left by an earlier algorithm in the fallback chain so this attempt
    /// has the same cost model as a standalone DPsub run.
    dp_table.clear();
    expression_selectivity.clear();

    const size_t n = query_graph.relation_stats.size();
    using Bitvector = UInt32; // choose UInt64 or even UInt128 for larger sets

    /// Check the table count up front rather than stopping midway through: a half-finished search
    /// throws away the time it already spent and still ends up handing the query to greedy.
    static_assert(DPSUB_MAX_RELATIONS < std::numeric_limits<Bitvector>::digits);

    if (n > DPSUB_MAX_RELATIONS)
    {
        LOG_TRACE(log,
            "Number of relations {} exceeds the DPsub threshold {}, skipping DPsub optimization and falling back to the next algorithm",
            n, DPSUB_MAX_RELATIONS);
        return nullptr;
    }

    struct DPPlan
    {
        Bitvector left{0};
        Bitvector right{0};
        std::optional<UInt64> estimated_rows = {};
        double cost{.0};
        /// What `EXPLAIN` reports: the output rows of its joins, as `EXPLAIN ANALYZE` measures them. `cost` adds the work
        /// of the join methods when merge joins compete.
        double rows_cost{.0};
        double sel{.0};
        bool assumes_unique_key{false};
        JoinKind kind{JoinKind::Inner};
        JoinStrictness strictness{JoinStrictness::All};
        JoinMethod method{JoinMethod::Hash};
        bool sharded{false};   /// a merge join sharded by primary key ranges
        Int8 merge_class{-1};  /// equivalence class of the merge key
        Int8 merge_right_class{-1};  /// the class of the key of the right input, another one only for an outer join
        Int8 order_class{-1};  /// equivalence class the result is sorted by, if a later join may use it
        Int8 left_plan{-1};    /// plan of `left` in its `ordered`, -1 for its cheapest plan
        Int8 right_plan{-1};
        VectorWithMemoryTracking<JoinActionRef*> edges; // needed for physical plan generation
    };
    struct DPEntry : DPPlan
    {
        using Plan = DPPlan;
        Bitvector neighbor{0};
        UnorderedMapWithMemoryTracking<String, ColumnStats> column_stats = {};
        /// The cheapest plan per interesting sort order, kept even when the cheapest plan overall is another one.
        VectorWithMemoryTracking<DPPlan> ordered;
    };
    using DPTable = DPTable<DPEntry, Bitvector>;
    using Checker = EnumeratorCheckerWithCosts<DPTable, DPSubJoinOrderOptimizer>;
    using Enumerator = EnumCcpSub<Checker, DPTable, QueryGraph>;

    /// Precompute the native-mask view of the query graph so the acceptor's per-CCP work
    /// (validity, edge collection, selectivity) runs without allocating a `BitSet` each time
    /// That is, we don't have to convert Bitvector -> BitSet -> Bitvector for every subset S
    /// and its subcomponents S1, S2
    initDPsubScratch();

    /// Turn down a disconnected graph before enumerating anything: DPsub cannot stitch its
    /// components, so the next algorithm in the chain plans the query instead. Cross products do not
    /// disconnect a graph: each one links its two sides (see `QueryGraph::cross_product_links`),
    /// whatever the conflict detector, and the acceptor reports such a join as `Cross`. What is left
    /// is a join whose condition does not span its sides without a conflict detector to link it.
    /// A graph only DPsub may plan is never turned down.
    if (dpsub_data.disconnected_graph && !query_graph.requires_conflict_detector)
    {
        LOG_TRACE(log, "Join graph is disconnected apart from cross products, leaving it to the next algorithm");
        return nullptr;
    }

    Checker checker(n, *this);
    /// An equivalence class connects all of its relations, also those without a condition between them.
    for (const Bitvector relations : dpsub_data.class_relations)
        for (size_t i = 0; i < n; ++i)
            if (const Bitvector relation = static_cast<Bitvector>(1) << i; relations & relation)
                checker.getDPTable()[relation].neighbor |= relations & ~relation;

    Enumerator enumerator(n, log);
    enumerator.enumerate(checker, query_graph);

    const Bitvector full_set = (static_cast<Bitvector>(1) << n) - 1;
    const auto & dptable = checker.getDPTable();

    /// The full set is assembled only if the join graph is connected. When it is not e.g.
    /// cross products, or predicates that reference a single relation or a constant and thus
    /// create no binary edge (`... LEFT JOIN t ON t.x = 5`): DPsub cannot stitch the
    /// disconnected components, so the full-set entry is missing (or was never given a join)
    const bool full_built = dptable.isConnected(full_set)
                            && (dptable[full_set].left != 0 || dptable[full_set].right != 0);
    if (!full_built)
    {
        LOG_TRACE(log, "DPsub: join graph is disconnected");
        return nullptr;
    }

    return buildPhysicalPlan(dptable, full_set);
}

}

DPJoinEntryPtr solveDPSubJoinOrder(QueryGraph & query_graph)
{
    return DPSubJoinOrderOptimizer(query_graph).solve();
}

}

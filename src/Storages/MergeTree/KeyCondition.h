#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <optional>

#include <Core/SortDescription.h>
#include <Core/Range.h>


#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ActionsDAGStructuralClasses.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/Set.h>

#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/BoolMask.h>
#include <Storages/MergeTree/KeyOrder.h>
#include <Storages/MergeTree/RPNBuilder.h>


namespace DB
{

class ASTFunction;
class ConstantValue;
class Context;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;
class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;
struct ActionDAGNodes;
class MergeTreeSetIndex;
struct KeyDescription;


/// Canonize the predicate
/// * push down NOT to leaf nodes
/// * remove aliases and re-generate function names
/// * remove unneeded functions (e.g. materialize)
struct ActionsDAGWithInversionPushDown
{
    std::optional<ActionsDAG> dag;
    const ActionsDAG::Node * predicate = nullptr;

    /// `boolean_context`: Pass true only when the caller uses `predicate_` as a filter: it tests each row for truthiness
    /// and discards the value (index analysis of a WHERE/PREWHERE). Then `cloneDAGWithInversionPushDown` may apply
    /// truthiness-preserving but value-changing rewrites (`tryRewriteCoalesceCondition`, `tryRewriteCoalesceComparison`),
    /// which can differ from the original (e.g. `NULL` vs `false`) on NULL rows but agree on truthiness.
    /// There is no correctness cost to passing false, but it may miss some optimization opportunities.
    explicit ActionsDAGWithInversionPushDown(const ActionsDAG::Node * predicate_, const ContextPtr & context, bool boolean_context);
};

/// Clone the DAG of the given output nodes with the same canonicalization `cloneDAGWithInversionPushDown`
/// applies to filter expressions before index analysis (no inversions, no truthiness rewrites): in
/// particular, constants are renamed from the analyzer's typed names (`1_UInt8`) to their literal names,
/// so the cloned nodes' names match the names index analysis computes for the query filter expressions.
ActionsDAG cloneDAGForIndexAnalysisNames(const ActionsDAG::NodeRawConstPtrs & outputs, const ContextPtr & context);


struct DeterministicKeyTransformDag
{
    ExpressionActionsPtr actions;
    String output_name;
    DataTypePtr input_type;
    String input_name;
};

/// An alternative form of a key: the same key expressions under different names, e.g. the names
/// the expressions get after the query analyzer's rewrite passes (see MergeTreeIndexAnalyzerNames.h).
/// `column_names` is parallel to the key column names and holds the alternative index-analysis
/// names of the key columns. `expression` computes the same key columns as the original key
/// expression, with all (sub)expressions in the alternative form, so the paths that match key
/// subexpressions against filter expressions by name can search it in addition to the original.
/// `computed_names` holds every name of a computed (non-input) node of the alternative form under
/// which a filter expression can be matched with it: `column_names`, the names of the nodes of
/// `expression`, and the names index analysis reconstructs for those nodes (they differ e.g. for
/// lambdas, whose bodies are reconstructed from the captured DAG).
struct AlternativeKeyExpression
{
    Names column_names;
    ExpressionActionsPtr expression;
    NameSet computed_names;
};

using AlternativeKeyExpressionPtr = std::shared_ptr<const AlternativeKeyExpression>;

/** Condition on the index.
  *
  * Consists of the conditions for the key belonging to all possible ranges or sets,
  *  as well as logical operators AND/OR/NOT above these conditions.
  *
  * Constructs a reverse polish notation from these conditions
  *  and can calculate (interpret) its satisfiability over key ranges.
  */
class KeyCondition
{
private:
    struct ThisIsPrivate {};

public:
    /// Construct key condition from ActionsDAG nodes.
    /// This overload takes the key column names and expression without any direction information,
    /// so the condition treats the key as ascending in every column. Use it only for keys that
    /// cannot be reverse-sorted (e.g. skip index expressions, virtual row-offset columns).
    /// `alternative_key` optionally carries the same key expressions under the names they get
    /// after the query analyzer's rewrite passes (see MergeTreeIndexAnalyzerNames.h); the key
    /// columns and their subexpressions are additionally matched by those names.
    KeyCondition(
        const ActionsDAGWithInversionPushDown & filter_dag,
        ContextPtr context,
        const Names & key_column_names,
        const ExpressionActionsPtr & key_expr,
        bool single_point_ = false,
        bool skip_analysis_ = false, /// Toggled by `use_primary_key` and `use_partition_key`; useful for testing.
        bool require_ready_sets_ = false, /// Analyse only already-built `IN` sets; never execute a subquery.
        bool require_ready_sets_for_not_in_ = false, /// The same, for `NOT IN` atoms only.
        bool preserve_direct_comparisons_ = false,
        const AlternativeKeyExpressionPtr & alternative_key = nullptr);

    /// Same as above, but takes the key's KeyDescription. The condition honors the key's per-column
    /// sort directions (reverse flags; an empty vector means all-ascending, e.g. a partition key).
    /// Any condition over a key that can be reverse-sorted (a MergeTree primary key) must be
    /// constructed this way, otherwise a reverse key would be analyzed as ascending. The key's
    /// types let the condition relax range atoms that granule bounds cannot answer exactly, over
    /// a `Tuple` key column that can hold a NaN (see `isRelaxed`).
    KeyCondition(
        const ActionsDAGWithInversionPushDown & filter_dag,
        ContextPtr context,
        const KeyDescription & key_description,
        bool single_point_ = false,
        bool skip_analysis_ = false,
        const AlternativeKeyExpressionPtr & alternative_key = nullptr);

    struct BloomFilterData
    {
        using Hashes = std::shared_ptr<const VectorWithMemoryTracking<uint64_t>>;
        using HashesForColumns = std::vector<Hashes>;
        HashesForColumns hashes_per_column;
        /// Subset of RPNElement::key_columns.
        std::vector<std::size_t> key_columns;

        /// Sorts and deduplicates `hashes` (an `IN` set can repeat a hash), as `BloomFilter::findAnyHash` receives them.
        static Hashes makeHashes(VectorWithMemoryTracking<uint64_t> hashes);
    };

    struct BloomFilter
    {
        virtual ~BloomFilter() = default;

        /// `hashes` are the hashes of the query constants of one atom for one column. They are sorted
        /// and deduplicated (see `BloomFilterData::makeHashes`), which lets an implementation with a sorted
        /// value set intersect the two sequences in one pass instead of searching for each hash
        /// separately. Returns true if any of them may be present.
        virtual bool findAnyHash(const VectorWithMemoryTracking<uint64_t> & hashes) = 0;
    };

    using ColumnIndexToBloomFilter = std::unordered_map<std::size_t, std::unique_ptr<BloomFilter>>;

    /// Ref : https://github.com/ClickHouse/ClickHouse/pull/87781
    /// ClickHouse always supported pruning for conditions with conjunctions/ANDs :
    ///    A = 5 AND B > 10 AND C < 1000
    /// The code was oriented towards each skip index application immediately 'throwing out'
    /// ranges that do not pass the condition and moving on to evaluating the next skip index
    /// on a reduced set of ranges.
    ///
    /// But a condition with ORs is fundamentally different : A = 5 OR B = 5. If a range does
    /// not match the condition (A = 5) using skip index on A, we cannot throw out or prune away
    /// that range. We need to 'wait' for skip index B application and see the result of B = 5
    /// on that range.
    ///
    /// Range pruning for mixed AND/OR predicates uses below callback to record each atom's
    /// evaluation result got by applying corresponding skip index (true or false). This is
    /// done in MergeTreeDataSelectExecutor::filterMarksUsingIndex(). Each *IndexCondition
    /// invokes this callback as it is evaluating the predicate. The final result for each
    /// granule is computed in MergeTreeDataSelectExecutor::mergePartialResultsForDisjunctions()
    using UpdatePartialDisjunctionResultFn = std::function<void (size_t position, bool result, bool is_unknown)>;

    /// Whether the condition and its negation are feasible in the direct product of single column ranges specified by `hyperrectangle`.
    /// `bounds_may_hide_nan`, indexed by key column position, marks columns whose bounds were computed from
    /// non-NaN values only, so containing those bounds does not mean containing every row. A shorter or null
    /// mask leaves the remaining columns unmarked.
    [[nodiscard]] BoolMask checkInHyperrectangle(
        const Hyperrectangle & hyperrectangle,
        const DataTypes & data_types,
        const ColumnIndexToBloomFilter & column_index_to_column_bf = {},
        const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn = nullptr,
        const VectorWithMemoryTracking<UInt8> * bounds_may_hide_nan = nullptr) const;

    /// Optimized overload. Instead of all/prefix of key columns, any subsequence of key column information (in order) can be given.
    /// `key_col_to_sparse_pos` maps key index to position in `sparse_hyperrectangle`, or -1 if not tracked.
    /// If some key column >= `key_col_to_sparse_pos`.size(), it is considered as not tracked.
    /// See the optimized overload of checkInRange for explanation of relevant parameters.
    [[nodiscard]] BoolMask checkInHyperrectangle(
        const std::vector<int> & key_col_to_sparse_pos,
        const Hyperrectangle & sparse_hyperrectangle,
        const DataTypes & sparse_data_types,
        const DataTypes & key_types) const;

    /// Whether the condition and its negation are (independently) feasible in the key range.
    /// left_key and right_key must contain all fields in the sort_descr in the appropriate order.
    /// data_types - the types of the key columns.
    /// Argument initial_mask is used for early exiting the implementation when we do not care about
    /// one of the resulting mask components (see BoolMask::consider_only_can_be_XXX).
    /// key_bounds - optional per-column bounds the key values are known to lie within (e.g. the part's
    /// partition minmax). A key without a bound defaults to (-inf, +inf).
    BoolMask checkInRange(
        size_t key_size,
        const FieldRef * left_keys,
        const FieldRef * right_keys,
        const DataTypes & data_types,
        BoolMask initial_mask = BoolMask(false, false),
        const Hyperrectangle * key_bounds = nullptr) const;

    /// Optimized overload. Instead of all/prefix of key columns, any subsequence of key column information (in order) can be given.
    /// However, `equal_boundaries_mask` must have the information about all/prefix keys. `equal_boundaries_mask` specifies whether ith key's
    /// left and right boundaries are equal or not.
    /// For example, suppose, a table has 6 columns in primary key : (0, 1, 2, 3, 4, 5)
    /// The caller wants to use only columns (1, 3, 4) for range check.
    /// Then, `sparse_key_indices` = {1, 3, 4}
    /// `equal_boundaries_mask` = {false, true, false, true, true, false}
    ///      Information about the entire prefix covered by `equal_boundaries_mask` must be specified.
    /// `sparse_left_keys` and `sparse_right_keys` contain only 3 fields each, corresponding to columns (1, 3, 4).
    /// `sparse_data_types` contain only 3 data types each, corresponding to columns (1, 3, 4).
    /// `key_types` are the types of all key columns, indexed by key column position.
    /// key_bounds - optional per-column bounds the key values are known to lie within (e.g. the part's
    /// partition minmax), indexed by full key column position. A key without a bound defaults to (-inf, +inf).
    /// `sparse_key_indices` may also contain indices >= `equal_boundaries_mask.size()` (e.g. key columns not
    /// present in the in-memory index but bounded by the part's partition minmax). Such columns are constant
    /// coordinates: their range is `(*key_bounds)[key_index]` for the whole call, they do not participate in
    /// the hyperrectangle enumeration, and their entries in `sparse_left_keys`/`sparse_right_keys` are ignored.
    BoolMask checkInRange(
        const std::vector<size_t> & sparse_key_indices,
        const FieldRef * sparse_left_keys,
        const FieldRef * sparse_right_keys,
        const DataTypes & sparse_data_types,
        const DataTypes & key_types,
        const std::vector<UInt8> & equal_boundaries_mask,
        BoolMask initial_mask,
        const Hyperrectangle * key_bounds = nullptr) const;

    [[nodiscard]] const KeyOrder & getKeyOrder() const { return key_order; }

    /// Same as checkInRange, but calculate only may_be_true component of a result.
    /// This is more efficient than checkInRange(...).can_be_true.
    bool mayBeTrueInRange(
        size_t used_key_size,
        const FieldRef * left_keys,
        const FieldRef * right_keys,
        const DataTypes & data_types) const;

    /// Checks that the index can not be used
    /// FUNCTION_UNKNOWN will be AND'ed (if any).
    [[nodiscard]] bool alwaysUnknownOrTrue() const;

    /// Checks that the index can not be used
    /// Does not allow any FUNCTION_UNKNOWN (will instantly return true).
    [[nodiscard]] bool anyUnknownOrAlwaysTrue() const;

    [[nodiscard]] bool alwaysFalse() const;

    [[nodiscard]] bool hasMonotonicFunctionsChain() const;

    /// Impose an additional condition: the value in the column `column` must be in the range `range`.
    /// Returns whether there is such a column in the key.
    bool addCondition(const String & column, const Range & range);

    /// Checks if the condition has unknown atoms.
    [[nodiscard]] bool hasUnknownAtoms() const;

    /// A copy where every atom that cannot be evaluated is replaced with the constant that maximizes the condition.
    /// It has the same `can_be_true` on every range, but `can_be_false` is not exact, so it must not be used for exact ranges.
    [[nodiscard]] KeyCondition createWithUnknownAtomsAssumedTrue() const;

    [[nodiscard]] String toString() const;

    [[nodiscard]] size_t getNumKeyColumns() const { return num_key_columns; }

    /// Returns the size of the minimal prefix of key columns that contains all columns used in the RPN.
    /// Suppose there are 5 keys columns: 0, 1, 2, 3, 4. If any RPNElement uses key columns 0, 3.
    /// Then, it returns 4 (last used key column index + 1).
    [[nodiscard]] size_t getUsedKeyPrefixSize() const;

    /// Condition description for EXPLAIN query.
    struct Description
    {
        /// Which columns from PK were used, in PK order.
        std::vector<std::string> used_keys;
        /// Condition which was applied, mostly human-readable.
        std::string condition;
    };

    [[nodiscard]] Description getDescription() const;

    /** A chain of possibly monotone functions.
      * If the key column is wrapped in functions that can be monotonous in some value ranges
      * (for example: -toFloat64(toDayOfWeek(date))), then here the functions will be located: toDayOfWeek, toFloat64, negate.
      */
    using MonotonicFunctionsChain = std::vector<FunctionBasePtr>;

    /** Calculate expressions, that depend only on constants.
      * For index to work when something like "WHERE Date = toDate(now())" is written.
      */
    static Block getBlockWithConstants(
        const ASTPtr & query,
        const TreeRewriterResultPtr & syntax_analyzer_result,
        ContextPtr context);

    /// Whether a real NULL is nested somewhere in `field`. A `Tuple`, `Array` or `Map` key value holds its
    /// NULLs inside, where `Field::isNull` does not see them - and where it would answer true for the
    /// `-inf`/`+inf` stand-ins of a nullable key range, which are not NULLs.
    static bool fieldHasNullInside(const Field & field);

    static std::optional<Range> applyMonotonicFunctionsChainToRange(
        Range key_range,
        const MonotonicFunctionsChain & functions,
        size_t first_function_number,
        const DataTypePtr & key_type,
        bool single_point = false);

    /// How many times `applyMonotonicFunctionsChainToRange` answered "unknown" on the current thread because the chain
    /// could not be evaluated on a range (rather than because it is not monotonic there). Such an answer is an
    /// over-approximation, so it supports no exactness claim derived from `matchesExactContinuousRange`, and it
    /// contradicts none either. The caller takes a snapshot before a check and compares after it: the analysis of a
    /// part runs on one thread, and the counter is the only channel that reaches through every path applying a chain,
    /// including `MergeTreeSetIndex`.
    static size_t getNumUnevaluableChainApplications();

    [[nodiscard]] bool matchesExactContinuousRange() const;

    /// Extract plain ranges of the condition.
    /// Note that only support one column key condition.
    ///
    /// Now some cases are parsed to unknown function:
    ///     1. where 1=1
    ///     2. where true
    ///     3. no where
    /// TODO handle the cases when generate RPN.
    bool extractPlainRanges(Ranges & ranges) const;

    /// Extract a conservative union of ranges implied by this condition for the only key column.
    ///
    /// This method tries to extract plain ranges from each top-level conjunct (AND component) independently
    /// and intersects all successfully extracted conjunct ranges, ignoring the rest.
    ///
    /// Return value semantics:
    ///  - empty vector means the condition is always false;
    ///  - a single universe range `(-Inf, +Inf)` means no bounds could be inferred;
    ///  - otherwise, the result may contain 1+ (possibly disjoint) ranges.
    ///
    /// If the key condition is not 1-dimensional (key_columns.size() != 1), the result is always `(-Inf, +Inf)`.
    ///
    /// Examples (single key column `x`):
    ///  - `x % 2 = 0 AND x < 100`                    -> { "(-Inf, 99]" }  (the `%` conjunct is ignored)
    ///  - `x > 10 AND x < 20 AND x % 2 = 0`          -> { "[11, 19]" }
    ///  - `(x BETWEEN 0 AND 3) OR (x BETWEEN 10 AND 13)` -> { "[0, 3]", "[10, 13]" }
    ///  - `x IN (8, 0, 6)`                           -> { "[0, 0]", "[6, 6]", "[8, 8]" }
    ///  - `x NOT IN (2, 4)`                          -> { "(-Inf, 1]", "[3, 3]", "[5, +Inf)" }
    ///  - `NOT (x BETWEEN 2 AND 6) AND x < 10`       -> { "(-Inf, 1]", "[7, 9]" }
    ///  - `isNull(x)`                                -> {}               (for non-nullable keys)
    ///  - `x < 5 AND x > 10`                         -> {}               (always false / contradictory)
    ///  - `x % 2 = 0`                                -> { "(-Inf, +Inf)" } (no bounds inferred)
    ///
    /// Non-examples (currently NOT extracted; result is `{ "(-Inf, +Inf)" }` unless another conjunct provides bounds):
    ///  - `x + 1 < 100`                               -> { "(-Inf, +Inf)" } (simple arithmetic on the key is not inverted to avoid potential overflow)
    ///  - `intDiv(x, 3) < 10`                         -> { "(-Inf, +Inf)" } (functions on the key are not analyzed here)
    ///  - `(x < 10 AND x % 2 = 0) OR (x < 20 AND x % 3 = 0)` -> { "(-Inf, +Inf)" } (no partial extraction across OR branches)
    [[nodiscard]] Ranges extractBounds() const;

    /// The expression is stored as Reverse Polish Notation.
    struct RPNElement
    {
        struct Polygon;

        enum Function
        {
            /// Atoms of a Boolean expression.
            FUNCTION_IN_RANGE,
            FUNCTION_NOT_IN_RANGE,
            FUNCTION_IN_SET,
            FUNCTION_NOT_IN_SET,
            FUNCTION_IS_NULL,
            FUNCTION_IS_NOT_NULL,
            /// Special for space-filling curves.
            /// For example, if key is mortonEncode(x, y),
            /// and the condition contains its arguments, e.g.:
            ///   x >= 10 AND x <= 20 AND y >= 20 AND y <= 30,
            /// this expression will be analyzed and then represented by following:
            ///   args in hyperrectangle [10, 20] × [20, 30].
            FUNCTION_ARGS_IN_HYPERRECTANGLE,
            /// Special for pointInPolygon to utilize primary key and minmax indices.
            /// For example: pointInPolygon((x, y), [(0, 0), (0, 2), (2, 2), (2, 0)])
            /// where x, y are key columns, or pointInPolygon(coord, [...])
            /// where coord is a key column of type Point (Tuple of two coordinates).
            FUNCTION_POINT_IN_POLYGON,
            /// The atoms of one predicate leaf that constrains several key columns (see `group_atoms`).
            /// For example, with the key `(toDate(ts), ts)`, the leaf `ts = '2026-01-10 00:00:00'`
            /// becomes the group of `toDate(ts) = '2026-01-10'` and `ts = '2026-01-10 00:00:00'`.
            FUNCTION_ATOM_GROUP,
            /// Can take any value.
            FUNCTION_UNKNOWN,
            /// Operators of the logical expression.
            FUNCTION_NOT,
            FUNCTION_AND,
            FUNCTION_OR,
            /// Constants
            ALWAYS_FALSE,
            ALWAYS_TRUE,
        };

        RPNElement();
        explicit RPNElement(Function function_);
        RPNElement(Function function_, std::vector<size_t> key_columns_);
        RPNElement(Function function_, std::vector<size_t> key_columns_, const Range & range_);

        /// If `key_names` is empty, prints column numbers instead.
        [[nodiscard]] String toString(const std::vector<String> & key_names = {}) const;

        [[nodiscard]] size_t getKeyColumn() const { chassert(key_columns.size() == 1); return key_columns.at(0); }

        Function function = FUNCTION_UNKNOWN;

        /// Whether to relax the key condition (e.g., for LIKE queries without a perfect prefix).
        bool relaxed = false;

        /// Whether the atom is under an odd number of FUNCTION_NOT. Assigned when the condition is built.
        bool under_not = false;

        /// Set for a set-membership atom that compares a NULL as an ordinary element (`nullIn`,
        /// `notNullIn`, their `global` forms, `has`, `notHas`), so it answers true or false for a
        /// NULL key value rather than NULL.
        bool null_is_ordinary_value = false;

        /// For FUNCTION_IN_RANGE and FUNCTION_NOT_IN_RANGE.
        Range range = Range::createWholeUniverse();

        /// The exact typed comparison from which this atom was built; absent for synthesized ranges.
        struct DirectComparison
        {
            enum class Operator
            {
                Equals,
                NotEquals,
                Less,
                LessOrEquals,
                Greater,
                GreaterOrEquals,
            };

            Operator op;
            std::shared_ptr<const ConstantValue> constant;
        };
        std::optional<DirectComparison> direct_comparison;

        /// Which columns are involved. E.g.:
        ///  * if FUNCTION[_NOT]_IN_RANGE: exactly one element,
        ///  * if FUNCTION[_NOT]_IN_SET: one or more elements in nondecreasing order, same as
        ///    set_index->getIndexesMapping()[..].key_index,
        ///  * if FUNCTION_POINT_IN_POLYGON: two elements (x, y) describing the point,
        ///    as in pointInPolygon((x, y), ...), or one element if the point is a whole
        ///    key column of type Tuple of two coordinates, as in pointInPolygon(coord, ...),
        ///  * if FUNCTION_ATOM_GROUP: none, each atom of the group has its own.
        std::vector<size_t> key_columns;

        /// If a key column is a space filling curve, e.g. mortonEncode(x, y),
        /// we will analyze expressions of its arguments (x and y) similarly how we do for normal
        /// key columns. This field designates the argument number (0 for x, 1 for y), while
        /// key_columns[0] points to the encoded column like mortonEncode(x, y).
        /// Normally this field is only used during KeyCondition construction; by the end of
        /// construction, such RPNElements get converted to FUNCTION_ARGS_IN_HYPERRECTANGLE operating
        /// on the key column directly (see findHyperrectanglesForArgumentsOfSpaceFillingCurves).
        std::optional<size_t> argument_num_of_space_filling_curve;

        /// Position of this element in the RPN built from the filter. An element that
        /// `findHyperrectanglesForArgumentsOfSpaceFillingCurves` collapses takes the position of its first atom.
        /// Atoms of a `FUNCTION_ATOM_GROUP` have none; the group carries the position of its predicate leaf.
        std::optional<size_t> position_in_filter_rpn;

        /// For FUNCTION_IN_SET, FUNCTION_NOT_IN_SET
        using MergeTreeSetIndexPtr = std::shared_ptr<const MergeTreeSetIndex>;
        MergeTreeSetIndexPtr set_index;

        /// For FUNCTION_ARGS_IN_HYPERRECTANGLE
        Hyperrectangle space_filling_curve_args_hyperrectangle;

        /// For FUNCTION_POINT_IN_POLYGON.
        /// `key_columns` has two elements for the point coordinates (x, y),
        /// or one element if the point is a whole key column of Tuple type.
        std::shared_ptr<Polygon> polygon;

        /// For FUNCTION_ATOM_GROUP: two or more atoms of one predicate leaf, each constraining its own key
        /// columns. The group stands for the leaf as a single element, so the RPN keeps one element per leaf,
        /// as the skip-index disjunction machinery expects (see `mergePartialResultsForDisjunctions`).
        ///
        /// Each atom's mask bounds the mask of the whole leaf: a component that an atom cannot decide is
        /// reported as `true`, as for an atom that stands alone (for example, `can_be_false` of a relaxed
        /// atom). So the leaf can be true, or false, only where all its atoms allow it, and the group's mask
        /// is the intersection of the atoms' masks (see `BoolMask::intersect`). One exact atom keeps the
        /// group exact, and an additional atom can only narrow the group's mask.
        std::vector<RPNElement> group_atoms;

        /// What functions are applied to the key column before doing the range/set/etc check.
        /// E.g. toDate(key) > '2025-09-12'.
        /// Applicable only for some FUNCTION_* types and only if key_columns.size() == 1.
        MonotonicFunctionsChain monotonic_functions_chain;

        /// The number of the first function of `monotonic_functions_chain`, or of the chains of `set_index` in mapping
        /// order. Assigned when the condition is built, it names the cached results of the functions (see `applyFunction`).
        size_t first_function_number = 0;

        std::optional<BloomFilterData> bloom_filter_data;
    };

    using RPN = std::vector<RPNElement>;
    using ColumnIndices = std::map<String, size_t>;

    using AtomMap = std::unordered_map<std::string, bool(*)(RPNElement & out, const Field & value)>;
    static const AtomMap atom_map;

    [[nodiscard]] const RPN & getRPN() const { return rpn; }
    [[nodiscard]] const ColumnIndices & getKeyColumns() const { return key_columns; }

    /// Whether this key condition is relaxed (computed from the RPN atoms). When a key
    /// condition is relaxed, it is considered weakened. This is because keys may not
    /// always align perfectly with the condition specified in the query, and the aim is
    /// to enhance the usefulness of different types of key expressions across various
    /// scenarios.
    ///
    /// For instance, in a scenario with one granule of key column toDate(a), where
    /// the hyperrectangle is toDate(a) ∊ [x, y], the result of a ∊ [u, v] can be
    /// deduced as toDate(a) ∊ [toDate(u), toDate(v)] due to the monotonic
    /// non-decreasing nature of the toDate function. Similarly, for a ∊ (u, v), the
    /// transformed outcome remains toDate(a) ∊ [toDate(u), toDate(v)] as toDate
    /// does not strictly follow a monotonically increasing transformation. This is
    /// one of the main use case about key condition relaxation.
    ///
    /// During the KeyCondition::checkInRange process, relaxing the key condition
    /// can lead to a loosened result. For example, when transitioning from (u, v)
    /// to [u, v], if a key is within the range [u, u], BoolMask::can_be_true will
    /// be true instead of false, causing us to not skip this granule. This behavior
    /// is acceptable as we can still filter it later on. Conversely, if the key is
    /// within the range [u, v], BoolMask::can_be_false will be false instead of
    /// true, indicating a stricter condition where all elements of the granule
    /// satisfy the key condition. Hence, when the key condition is relaxed, we
    /// cannot rely on BoolMask::can_be_false. One significant use case of
    /// BoolMask::can_be_false is in trivial count optimization.
    ///
    /// Now let's review all the cases of key condition relaxation across different
    /// atom types.
    ///
    /// 1. Not applicable: ALWAYS_FALSE, ALWAYS_TRUE, FUNCTION_NOT,
    /// FUNCTION_AND, FUNCTION_OR.
    ///
    /// These atoms are either never relaxed or are relaxed by their children.
    ///
    /// 2. Constant transformed: FUNCTION_IN_RANGE, FUNCTION_NOT_IN_RANGE,
    /// FUNCTION_IS_NULL. FUNCTION_IS_NOT_NULL, FUNCTION_IN_SET (1 element),
    /// FUNCTION_NOT_IN_SET (1 element)
    ///
    /// These atoms are relaxed when the associated constants undergo
    /// transformation by monotonic functions, as illustrated in the example
    /// mentioned earlier. Two NaN rules relax them as well, each for the bound
    /// its condition is evaluated against: a right-unbounded FUNCTION_IN_RANGE
    /// atom over a key column that can hold a NaN inside a Tuple (for a
    /// condition built over a KeyDescription), and, for a condition built
    /// over a getExtremes-derived hyperrectangle, a range or single-element set
    /// atom over any key column that can hide a NaN (see
    /// relaxAtomsOverNaNHidingColumns).
    ///
    /// 3. Always relaxed: FUNCTION_UNKNOWN, FUNCTION_IN_SET (>1 elements),
    /// FUNCTION_NOT_IN_SET (>1 elements), FUNCTION_ARGS_IN_HYPERRECTANGLE
    ///
    /// These atoms are always considered relaxed for the sake of implementation
    /// simplicity, as there may be "gaps" within the atom's hyperrectangle that the
    /// granule's hyperrectangle may or may not intersect.
    ///
    /// 4. Relaxed only if all its atoms are: FUNCTION_ATOM_GROUP
    ///
    /// One exact atom represents the whole predicate leaf of the group (see
    /// `RPNElement::group_atoms`).
    ///
    /// NOTE: we also need to examine special functions that generate atoms. For
    /// example, the `match` function can produce a FUNCTION_IN_RANGE atom based
    /// on a given regular expression. Such an atom is relaxed unless the regular
    /// expression has a perfect or an exact prefix, e.g. "^abc.*" or "^abc$".
    [[nodiscard]] bool isRelaxed() const;

    /// Whether a value of this type can be a NaN that an aggregated `getExtremes` bound does not show, and
    /// whose ordering comparisons are therefore all false rather than complementary. `Tuple` qualifies, per
    /// element. An `Array`/`Map` bound hides a NaN too (opposite `nan_direction_hint` per bound in
    /// `ColumnArray::getExtremes`), but their comparison orders it, so it can also make a predicate true.
    static bool typeMayHideNaN(const DataTypePtr & type);

    /// Weaken the atoms over a `typeMayHideNaN` key column. Only for a condition evaluated against a
    /// `getExtremes`-derived hyperrectangle, and only before `alwaysUnknownOrTrue()`. A hidden NaN satisfies
    /// no ordering comparison, so it makes an atom true only through an enclosing negation: `can_be_true`
    /// without `can_be_false`, i.e. `relaxed`. Making one true directly needs `FUNCTION_UNKNOWN` instead.
    void relaxAtomsOverNaNHidingColumns(const DataTypes & key_types);

    /// Whether an atom can claim a key value that carries a nested `NULL` or `NaN` as matching, see
    /// `mayReadNullKeyValue`. Such a value can sit anywhere inside a range, so the analysis never answers
    /// `can_be_false = false` for it, whatever the range is, and no range of marks can be exact.
    [[nodiscard]] bool mayClaimNestedNullOrNaN(const DataTypes & key_types) const;

    [[nodiscard]] bool isSinglePoint() const { return single_point; }

    /// Does the filter condition have any ORs?
    [[nodiscard]] bool hasOnlyConjunctions() const;

    /// Whether every atom owned by this condition (one that may evaluate to `false` on a granule) is reached
    /// from the root of the RPN through `AND` only, i.e. lies below neither an `OR` nor a `NOT`.
    [[nodiscard]] bool everyOwnedLeafIsUnderConjunctionsOnly() const;

    /// Report `false` for every atom owned by this condition into the partial-disjunction bitset. Used for a mark
    /// that this condition rejected without evaluating the atoms one by one. Under the conditions of
    /// `everyOwnedLeafIsUnderConjunctionsOnly`, this makes `mergePartialResultsForDisjunctions` exclude the mark.
    void reportOwnedLeavesAsFalse(const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const;

    void prepareBloomFilterData(std::function<std::optional<uint64_t>(size_t column_idx, const Field &)> hash_one,
                                std::function<BloomFilterData::Hashes(size_t column_idx, const ColumnPtr &)> hash_many);

    /// Split the KeyCondition into single-column conditions AND-ed together, plus a remaining
    /// multi-column KeyCondition.
    /// E.g. `x AND (y OR z) AND w` is split into out_column_conditions = {`x`, `w`}, out_complex_condition = {`y OR z`}.
    ///
    /// All returned KeyCondition-s use the same column numbering and have the same getNumKeyColumns()
    /// as the original KeyCondition. E.g. when calling checkInHyperrectangle on the single-column
    /// KeyCondition-s, the passed hyperrectangle must have as many elements as the original key size,
    /// not just one element.
    void extractSingleColumnConditions(VectorWithMemoryTracking<std::pair</*column_idx*/ size_t, std::shared_ptr<KeyCondition>>> & out_column_conditions, std::shared_ptr<KeyCondition> * out_complex_condition) const;

    /// List key columns that are actually used in the condition. E.g. condition `x AND y` doesn't use column `z`.
    [[nodiscard]] std::unordered_set<size_t> getUsedColumns() const;

    [[nodiscard]] std::vector<size_t> getUsedColumnsInOrder() const;

    /// Private constructor.
    KeyCondition(
        ThisIsPrivate,
        ColumnIndices key_columns_,
        size_t num_key_columns_,
        bool single_point_,
        bool date_time_overflow_behavior_ignore_);

private:
    /// Whether any atom reads a `Nullable` key column whose analysed range may hold a NULL value.
    /// A NULL satisfies neither a comparison nor its negation, which the two-valued range algebra of
    /// `checkInHyperrectangle` cannot express, so it costs the analysis its `can_be_false` claim.
    [[nodiscard]] bool mayReadNullKeyValue(const Hyperrectangle & hyperrectangle, const DataTypes & key_types) const;
    [[nodiscard]] bool mayReadNullKeyValue(
        const std::vector<int> & key_col_to_sparse_pos,
        const Hyperrectangle & sparse_hyperrectangle,
        const DataTypes & key_types) const;

    /// The atoms extracted from one predicate leaf, which become one element of the RPN: none makes
    /// `FUNCTION_UNKNOWN`, one is the element itself, and several make a `FUNCTION_ATOM_GROUP` (see
    /// `extractAtomFromTree`).
    struct AtomGroup
    {
        RPN atoms;
    };

    /// The classes of the nodes of the key and of the filter when they match by structure (`analyze_index_match_key_by_structure`).
    struct KeyStructure
    {
        /// The key nodes are added when the condition is built, the filter nodes when they are looked up.
        std::unique_ptr<ActionsDAGStructuralClasses> classes;
        /// The key nodes of each class.
        std::unordered_map<size_t, std::vector<const ActionsDAG::Node *>> key_nodes_by_class;
        /// The key column of each class of a key output.
        std::unordered_map<size_t, String> key_column_by_class;
    };

    /// A subexpression of the key that a node of the filter computes.
    struct KeySubexpression
    {
        /// The name of one of the key nodes.
        String name;
        /// The key nodes with the same structure as the filter node. Empty if the nodes match by name: then all the key nodes
        /// named `name`.
        std::vector<const ActionsDAG::Node *> nodes;

        [[nodiscard]] bool contains(const ActionsDAG::Node & key_node) const
        {
            return nodes.empty() ? key_node.result_name == name : std::ranges::find(nodes, &key_node) != nodes.end();
        }
    };

    /// Information used when building a KeyCondition out of ActionsDAG.
    struct BuildInfo
    {
        /// Expression which is used for key condition.
        const ExpressionActionsPtr key_expr;
        /// The same key expressions under the alternative names (the names the query analyzer's
        /// rewrite passes give them), or nullptr. The paths that match key subexpressions against
        /// filter expressions by name search it in addition to `key_expr`.
        const ExpressionActionsPtr alternative_key_expr;
        /// The nodes of `key_expr` (and of `alternative_key_expr`) by their names for index analysis (see `getKeyNodeNameForIndexAnalysis`). A predicate node
        /// with the same name (`RPNBuilderTreeNode::getColumnName`) computes the same value. The DAG names a node otherwise,
        /// e.g. `plus(x, 1_UInt8)`, and the key columns have the names from the AST, so the rest of the analysis uses the name
        /// of the node in the DAG, see `findKeyName`.
        /// Empty if `key_structure` is set or if there is no filter.
        const std::unordered_map<String, const ActionsDAG::Node *> key_nodes_by_index_name;
        /// Set if the filter matches the key by structure, not by names.
        const std::shared_ptr<KeyStructure> key_structure;
        /// Filter columns named like a node the key computes (not like a column it reads).
        /// An atom reading one of them is not analyzed against this key.
        const NameSet columns_named_like_key_expressions;
        /// If true, an `IN` atom whose set is not built yet is declined instead of building it.
        /// Analysis passes that are not allowed to execute a user subquery set this.
        const bool require_ready_sets = false;
        /// The same, for `NOT IN` atoms only.
        const bool require_ready_sets_for_not_in = false;
    };

    /** Atom extraction maps predicates onto key columns in two opposite directions,
      * and the naming below follows that split.
      *
      * The predicate-side functions (`tryMatch...`, `analyzePredicate...`) walk the
      * predicate expression and ask whether it is a key column, possibly wrapped in a
      * chain of functions. The discovered chain is a check-time chain: it is stored in
      * the atom (`RPNElement::monotonic_functions_chain`) and is applied to granule key
      * ranges during evaluation.
      *
      * The key-side functions (`collectKeyWrapping...`) walk the table's key expression
      * and ask which key columns can be computed from a given predicate column, and
      * how. The discovered chains and DAGs are build-time recipes: they are applied to
      * the predicate's constant (or to the set elements) once, during construction, and
      * they are never stored in atoms. The `transformConstantBy...KeyFunctions` pair is
      * the predicate-side consumer of these recipes.
      */

    /// A key-side recipe that describes how the key column `key_column_num` computes
    /// from a predicate column, as a chain of (possibly curried, see
    /// `FunctionWithOptionalConstArg`) single-argument functions. The chain is applied
    /// to the predicate's constant at build time and is never stored in atoms.
    struct KeyWrappingChain
    {
        size_t key_column_num = 0;
        DataTypePtr key_column_type;
        MonotonicFunctionsChain functions_chain;
        /// Cumulative monotonicity direction of `functions_chain`: false when applying the
        /// chain reverses comparison order (an odd number of non-increasing functions).
        bool chain_is_positive = true;
    };

    /// The result of pushing the predicate's constant through a key-side recipe.
    /// The transformed `value` and `type` live in the key space of `key_column_num`
    /// and compare against that column directly. An exact atom requires an injective
    /// transform, a normalization of the constant that loses nothing, no NaN in the transform
    /// input, and no `NULL` that the key value hides; otherwise the atom must be relaxed.
    struct TransformedConstant
    {
        size_t key_column_num = 0;
        DataTypePtr key_column_type;
        Field value;
        DataTypePtr type;
        /// Whether the value is a `FixedString`, including an active `Variant` or `Dynamic` member.
        bool is_fixed_string = false;
        /// True when this transformation requires a relaxed atom. Otherwise, subsequent type
        /// conversion and atom construction still determine whether the atom is exact.
        bool requires_relaxed_atom = true;
        /// True when the key-side chain that produced this constant reverses comparison
        /// order; the consumer must reverse the comparison operator accordingly.
        bool reverse_comparison = false;
    };

    /// A comparison candidate identifies a matched key expression and a constant to compare with it.
    struct ComparisonAtomCandidate
    {
        size_t key_column_num = 0;
        /// This is the type of the matched key expression after `monotonic_functions_chain` is applied;
        /// the comparison happens in this type.
        DataTypePtr key_expr_type;
        /// The check-time chain is stored in the atom and is applied to granule key
        /// ranges during evaluation.
        MonotonicFunctionsChain monotonic_functions_chain;
        std::optional<size_t> argument_num_of_space_filling_curve;
        Field const_value;
        DataTypePtr const_type;
        /// Whether the constant is a `FixedString`, including an active `Variant` or `Dynamic` member.
        /// This describes the candidate's value after any transform, not the predicate's original value.
        bool const_is_fixed_string = false;
        /// This flag is true when the transformed constant already describes a superset of matching values.
        /// `tryBuildComparisonAtom` can further relax the constraint during type conversion; exact
        /// conversions preserve this initial precision.
        bool is_relaxed = false;
        /// This flag is true when the key-side chain that produced the constant reverses comparison
        /// order (see `TransformedConstant::reverse_comparison`); the comparison operator
        /// must then be reversed as well.
        bool reverse_comparison = false;
    };

    /// The callback of `RPNBuilder`: builds the element of one predicate leaf from its atoms. Returns false
    /// when the leaf has none.
    bool extractAtomFromTree(const RPNBuilderTreeNode & node, const BuildInfo & info, RPNElement & out);

    /// The `extractAtoms*` family fills `group` with the atoms of one predicate leaf.
    /// A comparison like `ts >= X` may produce atoms for `toYYYYMM(ts)`, `toDate(ts)` and `ts`
    /// at once; a set atom may itself constrain several key columns. An empty group means
    /// that the leaf could not be analyzed; such a leaf becomes `FUNCTION_UNKNOWN`.
    void extractAtomsFromTree(const RPNBuilderTreeNode & node, const BuildInfo & info, AtomGroup & group);
    void extractAtomsFromFunction(const RPNBuilderTreeNode & node, const BuildInfo & info, AtomGroup & group);
    void extractAtomsFromConstant(const RPNBuilderTreeNode & node, AtomGroup & group);
    /// A bare numeric column used directly as a boolean condition (`WHERE flag`) is analyzed as
    /// the comparison `flag != 0`, which may produce several atoms, including for derived keys.
    void extractBareColumnAtoms(const RPNBuilderTreeNode & node, const BuildInfo & info, AtomGroup & group);

    /// The name in the key DAG of the key node with the name `index_name` for index analysis, or an empty string if there is none.
    static String findKeyName(const BuildInfo & info, const String & index_name);
    /// The same for `node`, also by its `moduloLegacy` spelling.
    void extractPointInPolygonAtom(const RPNBuilderFunctionTreeNode & func, const BuildInfo & info, AtomGroup & group);
    /// `rewritten_constant` overrides the typed constant operand of the comparison, for a
    /// predicate whose constant is not one of the function arguments as written (`LIKE
    /// pattern ESCAPE 'c'`, where the escape character is folded into the pattern). The key
    /// expression is then the first argument.
    void extractBinaryComparisonAtoms(
        const RPNBuilderFunctionTreeNode & func,
        const BuildInfo & info,
        const std::string & func_name,
        bool allow_relaxed_pruning,
        AtomGroup & group,
        const ColumnWithTypeAndName * rewritten_constant = nullptr);
    /// `key <=> NULL` is "key IS NULL", so it produces the `isNull` atom, but only for a
    /// bare key column: that atom ignores the monotonic-functions chain, which would be
    /// unsound for a wrapped key.
    void extractIsNullAtomForNotDistinctFrom(
        const RPNBuilderTreeNode & key_arg,
        const BuildInfo & info,
        AtomGroup & group);
    /// The shared core of comparison-atom extraction; the comparison is already in
    /// `key_expr <op> const` form. `constant` holds a `ColumnConst` whose value is neither NULL nor NaN.
    void extractComparisonAtomsForKeyArgument(
        const RPNBuilderTreeNode & key_arg,
        const BuildInfo & info,
        const std::string & func_name,
        const ColumnWithTypeAndName & constant,
        bool allow_relaxed_pruning,
        AtomGroup & group);

    /// Collects direct candidates, then candidates from monotonic and deterministic constant transforms.
    std::vector<ComparisonAtomCandidate> collectComparisonAtomCandidates(
        const RPNBuilderTreeNode & key_arg,
        const BuildInfo & info,
        const std::string & func_name,
        const ColumnWithTypeAndName & constant,
        bool allow_relaxed_pruning);

    /// Builds a complete comparison atom, including type conversion, relaxation and the final range.
    /// Returns `std::nullopt` when the candidate cannot supply a sound constraint.
    [[nodiscard]] std::optional<RPNElement> tryBuildComparisonAtom(
        const ComparisonAtomCandidate & candidate, std::string func_name, const ContextPtr & context) const;

    /// Is node the key column, or an argument of a space-filling curve that is a key column,
    ///  or expression in which that column is wrapped by a chain of functions,
    ///  that can be monotonic on certain ranges?
    /// If these conditions are true, then returns number of column in key,
    ///  optionally the argument position of a space-filling curve,
    ///  type of resulting expression
    ///  and fills chain of possibly-monotonic functions.
    /// If @assume_function_monotonicity = true, assume all deterministic
    /// functions as monotonic, which is useful for partition pruning.
    bool tryMatchKeyColumnThroughMonotonicChain(
        const RPNBuilderTreeNode & node,
        const BuildInfo & info,
        size_t & out_key_column_num,
        std::optional<size_t> & out_argument_num_of_space_filling_curve,
        DataTypePtr & out_key_res_column_type,
        MonotonicFunctionsChain & out_functions_chain,
        bool assume_function_monotonicity = false);

    bool tryMatchKeyColumnThroughMonotonicChainImpl(
        const RPNBuilderTreeNode & node,
        const BuildInfo & info,
        size_t & out_key_column_num,
        std::optional<size_t> & out_argument_num_of_space_filling_curve,
        DataTypePtr & out_key_column_type,
        std::vector<RPNBuilderFunctionTreeNode> & out_functions_chain);

    /// The classes of the key nodes for the matching by structure.
    static std::shared_ptr<KeyStructure> makeKeyStructure(
        const ExpressionActions & key_expr, const ExpressionActions * alternative_key_expr, const ColumnIndices & key_columns);

    /// The key subexpression that `node` computes, or nothing. With `allow_modulo_legacy`, a `modulo` in `node` also matches
    /// a `moduloLegacy` of a partition key.
    [[nodiscard]] static std::optional<KeySubexpression>
    findKeySubexpression(const RPNBuilderTreeNode & node, const BuildInfo & info, bool allow_modulo_legacy);

    /// The name of the key column that `node` computes, or an empty string.
    [[nodiscard]] String findKeyColumnName(const RPNBuilderTreeNode & node, const BuildInfo & info) const;

    /// The returned vector contains, for every key column, the chains of
    /// `allow_key_function`-approved functions through which that key column computes
    /// from the key subexpression `key_subexpression`. Each chain records whether it preserves
    /// or reverses comparison order (see `KeyWrappingChain::chain_is_positive`).
    /// When `first_match_only` is set, the search stops at the first collected chain.
    std::vector<KeyWrappingChain> collectKeyWrappingChains(
        ContextPtr context,
        const KeySubexpression & key_subexpression,
        const BuildInfo & info,
        bool first_match_only,
        std::function<bool(const IFunctionBase &, const IDataType &)> allow_key_function) const;

    /// The same as `collectKeyWrappingChains`, but over the given key expression (the original
    /// or the alternative one).
    std::vector<KeyWrappingChain> collectKeyWrappingChainsFromKeyExpr(
        ContextPtr context,
        const ExpressionActions & key_expr,
        bool is_alternative_key_expr,
        const KeySubexpression & key_subexpression,
        bool first_match_only,
        const std::function<bool(const IFunctionBase &, const IDataType &)> & allow_key_function) const;

    /// For every key column that is computed from the predicate expression `node` by a
    /// chain of `allow_key_function`-approved monotonic functions, this function
    /// applies that chain to the constant once and returns the transformed constant.
    /// The resulting atoms compare against the key columns directly, but they are
    /// always relaxed, because monotonicity preserves order rather than exact
    /// membership. With `multiple_key_columns_per_condition` disabled, only the first
    /// such key column is considered.
    /// `func_name` is the comparison `node <func_name> constant`. Where the predicate
    /// expression has consecutive integer values, a strict bound goes through the chain
    /// as the inclusive bound next to it, so that the non-strict relaxed atom leaves out
    /// a key bucket that the constant starts or ends.
    std::vector<TransformedConstant> transformConstantByMonotonicKeyFunctions(
        const RPNBuilderTreeNode & node,
        const BuildInfo & info,
        const std::string & func_name,
        const ColumnWithTypeAndName & constant,
        std::function<bool(const IFunctionBase &, const IDataType &)> allow_key_function) const;

    /// This is the same transformation (including the single-key-column behavior of
    /// `multiple_key_columns_per_condition`), but through arbitrary deterministic
    /// key-expression DAGs. It is only valid for equality predicates (see the caller),
    /// because `x = c` implies `f(x) = f(c)` for any deterministic `f`, while order
    /// comparisons are not preserved. A float zero equals the zero of the other sign, so a scalar
    /// zero produces a candidate only when `f` maps both signs equally. A constant holding a nested
    /// float zero produces no candidate, because the transform can distinguish combinations of signs.
    /// `nested_null_is_ordinary_value` is set for a null-safe comparison. There a `NULL` nested in a
    /// `Tuple` is an ordinary value that matches only a `NULL` at the same position, so a transform that
    /// hides it does not relax the atom.
    [[nodiscard]] std::vector<TransformedConstant> transformConstantByDeterministicKeyFunctions(
        const RPNBuilderTreeNode & node,
        const BuildInfo & info,
        const ColumnWithTypeAndName & constant,
        bool nested_null_is_ordinary_value) const;

    /// This is a key-side recipe like `KeyWrappingChain`, except that the computation
    /// is an arbitrary deterministic sub-DAG instead of a chain of single-argument
    /// functions.
    struct DeterministicKeyDag
    {
        size_t key_column_num = 0;
        DataTypePtr key_column_type;
        DeterministicKeyTransformDag dag;
    };

    /// The returned vector contains a deterministic sub-DAG for every key column that
    /// can be computed from `key_subexpression`. When `first_match_only` is set, the search
    /// stops at the first collected sub-DAG.
    [[nodiscard]] std::vector<DeterministicKeyDag> collectKeyWrappingDags(
        const KeySubexpression & key_subexpression,
        const BuildInfo & info,
        bool first_match_only) const;

    /// The same as `collectKeyWrappingDags`, but over the given key expression (the original
    /// or the alternative one).
    [[nodiscard]] std::vector<DeterministicKeyDag> collectKeyWrappingDagsFromKeyExpr(
        const ExpressionActions & key_expr,
        bool is_alternative_key_expr,
        const KeySubexpression & key_subexpression,
        bool first_match_only) const;

    /// Finds the first key column computable from `node` through deterministic functions. The set
    /// analysis uses the returned recipe to transform set elements into key column values.
    [[nodiscard]] std::optional<DeterministicKeyDag> tryGetDeterministicKeyTransform(
        const RPNBuilderTreeNode & node, const BuildInfo & info) const;

    /// Appends prepared set-membership atoms for this predicate to `group`. Each atom may constrain
    /// several key columns. The caller finalizes their function kinds. An empty group means the
    /// predicate could not be analyzed.
    void prepareSetAtomsForIn(
        const RPNBuilderFunctionTreeNode & func,
        const BuildInfo & info,
        AtomGroup & group,
        bool allow_relaxed_pruning);
    void prepareSetAtomsForHas(
        const RPNBuilderFunctionTreeNode & func,
        const BuildInfo & info,
        AtomGroup & group,
        bool allow_relaxed_pruning);

    /// One predicate component mapped to a key column, together with its comparison type and the
    /// optional transformation of set values into that column's key space.
    /// A set transform compares against the key column directly, so `index_mapping.functions` is empty.
    /// `key_expr_type` is the range-function chain's result type, or the key column type when a set
    /// transform is present. It is the type compared with the prepared set.
    struct SetColumnMapping
    {
        MergeTreeSetIndex::KeyTuplePositionMapping index_mapping;
        std::optional<DeterministicKeyTransformDag> set_transform;
        DataTypePtr key_expr_type;
    };

    /// The inputs for one set atom, keeping each matched predicate component with its key mapping.
    struct SetAtomCandidate
    {
        std::vector<SetColumnMapping> column_mappings;
        /// The number of tuple components of the predicate expression (1 for a scalar or packed tuple).
        size_t args_count = 1;
        /// A non-injective transform makes the set check a superset of the matching values.
        bool is_relaxed = false;
    };

    /// A predicate expression from which deterministic key transforms derive set atoms, together with those
    /// transforms. The source is a tuple component, a scalar expression, or a tuple expression as a whole.
    struct SetTransformSource
    {
        /// The position in the predicate tuple, or 0 for a scalar or whole tuple.
        size_t component = 0;
        /// Whole-tuple sources consume a single packed set column.
        bool is_whole_tuple = false;
        /// A sub-DAG for every key column computable from the expression; never empty.
        std::vector<DeterministicKeyDag> key_dags;
    };

    /// Collects the predicate components and the whole tuple from which deterministic functions compute key
    /// columns. For a scalar predicate expression, only the expression itself is considered.
    [[nodiscard]] std::vector<SetTransformSource> collectSetTransformSources(
        const RPNBuilderTreeNode & key_arg,
        const BuildInfo & info,
        size_t args_count) const;

    struct SetIndexAnalysisResult
    {
        SetAtomCandidate componentwise_candidate;
        /// A tuple expression mapped onto one `Tuple`-typed key column needs a packed set column.
        std::optional<SetAtomCandidate> packed_tuple_candidate;
        /// Predicate components and whole-tuple expressions whose deterministic key transforms supply
        /// additional atoms.
        std::vector<SetTransformSource> transform_sources;
    };

    /// Unpacks the set layout and converts its columns using each mapping's comparison type and
    /// optional key transform. `set_types` records the unpacked source types, before conversion.
    /// Returns false when the layout or value transformation cannot be used for set-index analysis.
    /// `membership_compares_carriers` is set for `IN`, whose `Set` compares the type that a value
    /// carries before the value itself; `has` compares by value. `out_is_exact` reports whether the
    /// converted set names exactly the key points of the original elements; otherwise the atom must
    /// be relaxed.
    static bool tryPrepareSetColumnsForIndex(
        Columns & set_columns,
        DataTypes & set_types,
        const SetAtomCandidate & candidate,
        bool membership_compares_carriers,
        bool & out_is_exact);

    /// Checks that conversion preserves the raw element comparison used by `has`. A relaxed candidate
    /// needs only a sound positive membership condition; an exact candidate also needs its complement.
    static bool areSetAndKeyTypesCompatibleForHas(DataTypes set_types, const SetAtomCandidate & candidate);

    /// Checks for NaNs that range-based set analysis cannot represent in the candidate's key space.
    static bool setElementsContainNaN(const Columns & set_columns, const SetAtomCandidate & candidate);

    /// Converts a candidate's set columns into key space and builds its `MergeTreeSetIndex`.
    /// The caller finalizes the prepared atom's function kind for the membership predicate.
    static std::optional<RPNElement> tryPrepareSetAtom(
        const Columns & set_columns,
        const DataTypes & set_types,
        SetAtomCandidate candidate,
        const DataTypePtr & has_element_type,
        const Set * source_set);

    /// Maps the predicate expression whose values are tested for set membership (the left-hand side
    /// of `IN`, or the element argument of `has`) onto key columns. Each matched tuple component has
    /// one `KeyTuplePositionMapping`, reaching a key column through a monotonic chain or a deterministic
    /// set-transforming DAG. When multiple-key-column analysis is enabled, the result also carries the
    /// deterministic key transforms of additional wrapped-set atoms.
    /// Returns no result when there are neither candidate mappings nor such transforms, so that the caller
    /// does not materialize a set that no atom can use. The set is not materialized here.
    std::optional<SetIndexAnalysisResult> tryAnalyzePredicateExpressionForSetIndex(
        const RPNBuilderTreeNode & arg, const BuildInfo & info);

    /// Appends to `group` the set atoms for its `IN` or `has` predicate using the materialized set
    /// and its analysis. Initial component and packed-tuple atoms take priority over additional
    /// deterministic transforms for the remaining key columns. Coverage is local to the group.
    /// `has_element_type` supplies the occupied element type of a `has` array, so every atom checks
    /// that conversion preserves its comparison semantics.
    void appendSetAtoms(
        const Columns & set_columns,
        const DataTypes & set_types,
        SetIndexAnalysisResult analysis,
        bool allow_relaxed_pruning,
        AtomGroup & group,
        const DataTypePtr & has_element_type = nullptr,
        const Set * source_set = nullptr) const;

    /// Checks that the index can not be used.
    ///
    /// If unknown_any is false (used by alwaysUnknownOrTrue()), then FUNCTION_UNKNOWN can be AND'ed,
    /// otherwise (anyUnknownOrAlwaysTrue()) first FUNCTION_UNKNOWN will return true (index cannot be used).
    ///
    /// Consider the following example:
    ///
    ///     CREATE TABLE test(p DateTime, k int) ENGINE MergeTree PARTITION BY toDate(p) ORDER BY k;
    ///     INSERT INTO test VALUES ('2020-09-01 00:01:02', 1), ('2020-09-01 20:01:03', 2), ('2020-09-02 00:01:03', 3);
    ///
    /// - SELECT count() FROM test WHERE toDate(p) >= '2020-09-01' AND p <= '2020-09-01 00:00:00'
    ///   In this case rpn will be (FUNCTION_IN_RANGE, FUNCTION_UNKNOWN (due to strict), FUNCTION_AND)
    ///   and for optimize_trivial_count_query we cannot use index if there is at least one FUNCTION_UNKNOWN.
    ///   since there is no post processing and return count() based on only the first predicate is wrong.
    ///
    /// - SELECT * FROM test WHERE toDate(p) >= '2020-09-01' AND p <= '2020-09-01 00:00:00'
    ///   In this case will be (FUNCTION_IN_RANGE, FUNCTION_IN_RANGE (due to non-strict), FUNCTION_AND)
    ///   so it will prune everything out and nothing will be read.
    ///
    /// - SELECT * FROM test WHERE toDate(p) >= '2020-09-01' AND toUnixTimestamp(p)%5==0
    ///   In this case will be (FUNCTION_IN_RANGE, FUNCTION_UNKNOWN, FUNCTION_AND)
    ///   and all, two, partitions will be scanned, but due to filtering later none of rows will be matched.
    [[nodiscard]] bool unknownOrAlwaysTrue(bool unknown_any) const;

    /** Iterates over RPN and collapses FUNCTION_IN_RANGE over the arguments of space-filling curve function
      * into atom of type FUNCTION_ARGS_IN_HYPERRECTANGLE. The hyperrectangles of the leaves of a conjunction
      * are intersected, including those that stay atoms of a group.
      */
    void findHyperrectanglesForArgumentsOfSpaceFillingCurves();

    void getAllSpaceFillingCurves(const BuildInfo & info);

    /// Determines if a function maintains monotonicity.
    /// Currently only does special checks for toDateTime monotonicity.
    [[nodiscard]] bool isFunctionReallyMonotonic(const IFunctionBase & func, const IDataType & arg_type) const;

    /// Returns the ranges in `rpn` corresponding to subconditions that are AND-ed together.
    /// E.g. consider condition `x AND (y OR z) AND w`. The `rpn` is [x, y, z, OR, AND, w, AND].
    /// This function will return [(0, 1), (1, 4), (5, 6)], corresponding to: [x], [y, z, OR], [w].
    /// The returned vector is not necessarily sorted.
    [[nodiscard]] std::vector<std::pair</*start*/ size_t, /*end*/ size_t>> topLevelConjunction() const;

    RPN rpn;

    /// If query has no filter, rpn will has one element with unknown function.
    /// This flag identify whether there are filters.
    bool has_filter;

    ColumnIndices key_columns;
    /// `key_columns` may contain all columns of the key tuple or only the columns used in the
    /// KeyCondition. Either way, num_key_columns is the length of the whole key tuple.
    size_t num_key_columns = 0;

    /// For key columns registered in `key_columns` under an alternative name (the name the key
    /// expression gets after the query analyzer's rewrite passes), maps that name to the original
    /// key column name, under which the column is present in the key expression sample block.
    std::unordered_map<String, String> alternative_to_original_key_column_name;

    /// The name a name found in `key_columns` has in the original key expression's sample block:
    /// an alternative name maps to the original key column name, any other name is returned unchanged.
    [[nodiscard]] const String & originalKeyColumnName(const String & name) const;

    /// The position of the key column the node of the given key expression (the original one or the
    /// alternative one) computes, or nullptr if the node does not compute a key column.
    [[nodiscard]] const size_t * findKeyColumnComputedByNode(
        const ExpressionActions & key_expr, bool is_alternative_key_expr, const ActionsDAG::Node & node) const;

    /// Space-filling curves in the key
    enum class SpaceFillingCurveType
    {
        Unknown = 0,
        Morton,
        Hilbert
    };
    static const std::unordered_map<String, SpaceFillingCurveType> space_filling_curve_name_to_type;

    struct SpaceFillingCurveArgument
    {
        String name;
        DataTypePtr type;
        /// The class of the input node of the key expression, if the key matches by structure.
        std::optional<size_t> structural_class;
    };

    struct SpaceFillingCurveDescription
    {
        size_t key_column_pos{};
        String function_name;
        std::vector<SpaceFillingCurveArgument> arguments;
        SpaceFillingCurveType type{};
    };
    using SpaceFillingCurveDescriptions = std::vector<SpaceFillingCurveDescription>;
    SpaceFillingCurveDescriptions key_space_filling_curves;

    /// If true, this key condition is used only to validate single value
    /// ranges. It permits key_expr and constant of FunctionEquals to be
    /// transformed by any deterministic functions. It is used by
    /// PartitionPruner.
    bool single_point;
    bool preserve_direct_comparisons = false;

    /// Holds the result of (setting.date_time_overflow_behavior == DateTimeOverflowBehavior::Ignore)
    /// Used to check toDateTime monotonicity.
    bool date_time_overflow_behavior_ignore;
    /// Consulted only while extracting atoms, so the private copying constructor leaves it unset.
    bool validate_enum_literals_in_operators = true;

    /// Holds the value of the `analyze_index_with_multiple_key_columns_per_condition` setting.
    /// When false, atom extraction keeps at most one atom per predicate leaf: the candidate
    /// sources of `extractComparisonAtomsForKeyArgument` are consulted in priority order until one
    /// of them matches, and set analysis keeps one set atom, whose mapping may include deterministic
    /// transforms. Multi-atom groups then never form, but a single tuple-set atom can still constrain
    /// several key columns.
    bool multiple_key_columns_per_condition = true;

    /// Holds whether the key columns are sorted in reverse (ORDER BY ... DESC) or not.
    KeyOrder key_order;
};

/// Whether a float among the values of `column` can equal a value of `key_expression_input_type` other than its
/// cast to that type, when the two are compared in `comparison_type`. See the definition.
bool floatValuesMissKeyValues(
    ColumnPtr column, DataTypePtr type, const DataTypePtr & key_expression_input_type, const DataTypePtr & comparison_type);

/// Errors that must still fail the query when an index evaluates an expression on values the query did not ask about.
bool isQueryOuterGuardError(int code);

}

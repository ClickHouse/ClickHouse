#include <Storages/Statistics/ConditionSelectivityEstimator.h>

#include <stack>
#include <cmath>

#include <Columns/ColumnConst.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/likePatternToRegexp.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypesNumber.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/misc.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Storages/Statistics/StatisticsPartPruner.h>
#include <Formats/ParseError.h>
#include <Functions/IFunction.h>


namespace ProfileEvents
{
    extern const Event SelectivityEstimatorInSetNotBuilt;
    extern const Event SelectivityEstimatorInSetEstimatedFromSize;
    extern const Event SelectivityEstimatorMergedStatistics;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int TYPE_MISMATCH;
}

namespace Setting
{
    extern const SettingsUInt64 statistics_max_set_size_for_exact_selectivity_estimation;
}

RelationProfile ConditionSelectivityEstimator::estimateRelationProfile(const StorageMetadataPtr & metadata, const ActionsDAG::Node * filter, const ActionsDAG::Node * prewhere) const
{
    if (filter == nullptr && prewhere == nullptr)
    {
        return estimateRelationProfile(metadata);
    }
    else if (filter == nullptr)
    {
        return estimateRelationProfile(metadata, prewhere);
    }
    else if (prewhere == nullptr)
    {
        return estimateRelationProfile(metadata, filter);
    }
    std::vector<RPNElement> rpn = RPNBuilder<RPNElement>(filter, getContext(), [&](const RPNBuilderTreeNode & node_, RPNElement & out)
    {
        return extractAtomFromTree(metadata, node_, out);
    }).extractRPN();
    std::vector<RPNElement> prewhere_rpn = RPNBuilder<RPNElement>(prewhere, getContext(), [&](const RPNBuilderTreeNode & node_, RPNElement & out)
    {
        return extractAtomFromTree(metadata, node_, out);
    }).extractRPN();
    rpn.insert(rpn.end(), prewhere_rpn.begin(), prewhere_rpn.end());
    RPNElement last_rpn;
    last_rpn.function = RPNElement::FUNCTION_AND;
    rpn.push_back(last_rpn);
    return estimateRelationProfileImpl(rpn, metadata);
}

RelationProfile ConditionSelectivityEstimator::estimateRelationProfile(const StorageMetadataPtr & metadata, const RPNBuilderTreeNode & node) const
{
    std::vector<RPNElement> rpn = RPNBuilder<RPNElement>(node, [&](const RPNBuilderTreeNode & node_, RPNElement & out)
    {
        return extractAtomFromTree(metadata, node_, out);
    }).extractRPN();
    return estimateRelationProfileImpl(rpn, metadata);
}

RelationProfile ConditionSelectivityEstimator::estimateRelationProfile(
    const StorageMetadataPtr & metadata,
    const std::vector<RPNBuilderTreeNode> & nodes) const
{
    if (nodes.empty())
        return estimateRelationProfile(metadata);

    /// Build a combined RPN sequence by concatenating per-node RPNs and inserting an
    /// FUNCTION_AND token after every node past the first (standard postfix AND for
    /// left-associative evaluation):
    ///   1 node  → rpn_0
    ///   2 nodes → rpn_0 | rpn_1 | AND
    ///   3 nodes → rpn_0 | rpn_1 | AND | rpn_2 | AND  = (r0 ∧ r1) ∧ r2
    std::vector<RPNElement> combined_rpn;
    for (size_t i = 0; i < nodes.size(); ++i)
    {
        auto rpn = RPNBuilder<RPNElement>(nodes[i], [&](const RPNBuilderTreeNode & node_, RPNElement & out)
        {
            return extractAtomFromTree(metadata, node_, out);
        }).extractRPN();
        combined_rpn.insert(combined_rpn.end(), rpn.begin(), rpn.end());
        if (i > 0)
        {
            RPNElement and_elem;
            and_elem.function = RPNElement::FUNCTION_AND;
            combined_rpn.push_back(and_elem);
        }
    }
    return estimateRelationProfileImpl(combined_rpn, metadata);
}

static bool isCompatibleStatistics(const StorageMetadataPtr & metadata, const ColumnStatisticsPtr & stats, const String & column_name)
{
    if (!metadata)
        return true;

    const auto * column = metadata->getColumns().tryGet(column_name);
    if (!column)
        return false;

    /// Skip if the column statistics has outdated data type.
    /// It can happen after ALTER MODIFY COLUMN until mutations is not materialized in the data part.
    return column->type->equals(*stats->getDataType());
}

/// Without a NULL count, the statistics of a column that can hold NULL take none of its rows as NULL.
static bool assumesNoNulls(const ColumnStatistics & stats)
{
    return canContainNull(*stats.getDataType()) && !stats.hasNullCount();
}

/// NDV is clamped by the caller to the estimated row count; the value range and NULL fraction
/// describe the selected parts regardless of the filter. `described_rows` are the rows the statistics
/// have to count to cover the relation, deleted rows included.
static ColumnStats makeColumnStats(UInt64 num_distinct_values, const ColumnStatisticsPtr & stats, UInt64 described_rows)
{
    ColumnStats result;
    result.num_distinct_values = num_distinct_values;
    if (!stats)
        return result;

    result.ndv_provenance.origin = stats->hasCardinality() ? ColumnStatsOrigin::MeasuredStatistics : ColumnStatsOrigin::SyntheticFallback;
    auto estimate = stats->getEstimate();
    result.min_value = std::move(estimate.estimated_min);
    result.max_value = std::move(estimate.estimated_max);
    if (result.min_value && result.max_value)
        result.range_provenance.origin = ColumnStatsOrigin::MeasuredStatistics;
    /// A NULL count merged with a summary that has none (e.g. of a data lake file with bounds alone) misses the NULLs of
    /// its rows, so the NULL fraction is unknown, while the bounds still cover the values.
    if (estimate.estimated_null_count && estimate.null_count_covers_all_rows && estimate.rows_count)
        result.null_fraction = std::min(1.0, static_cast<Float64>(*estimate.estimated_null_count) / static_cast<Float64>(estimate.rows_count));
    if (auto avg_string_bytes = stats->getAvgStringBytes())
        result.avg_bytes = *avg_string_bytes;

    /// Bounds merged with a summary that has none (e.g. of a data lake file) miss the values of its rows. The distinct
    /// count of such statistics is set from data lake metadata, possibly from the bounds (see `ManifestColumnStatistics`),
    /// so it is marked as well.
    if (!estimate.min_max_covers_all_values)
        result.addTransformation(PartialStatisticsCoverage);

    /// Compared with the rows before deletes: the statistics still count the deleted rows, so the live rows can be
    /// as few as the counted ones although a part or file has no statistic.
    if (stats->getNumRows() < described_rows)
        result.addTransformation(PartialStatisticsCoverage);
    return result;
}

/// A filter on the key limits the number of distinct keys independently of how many rows pass.
/// For example, every row with a `UInt32` key below 2000 can match a set of just 2000 keys.
static void limitDistinctValuesByRange(ColumnStats & stats, const PlainRanges & ranges)
{
    if (ranges.ranges.size() != 1)
        return;
    const auto bounds = stats.valueRange(ValueRangeGuarantee::Superset);
    if (!bounds)
        return;

    /// The literal and the column can have different signedness. Widen before intersecting and subtracting.
    auto integer = [](const Field & field) -> std::optional<Int128>
    {
        if (field.getType() == Field::Types::UInt64)
            return field.safeGet<UInt64>();
        if (field.getType() == Field::Types::Int64)
            return field.safeGet<Int64>();
        return {};
    };
    const auto min = integer(bounds->min);
    const auto max = integer(bounds->max);
    if (!min || !max)
        return;

    const auto & range = ranges.ranges.front();
    const auto left = range.left.isNegativeInfinity() ? min : integer(range.left);
    const auto right = range.right.isPositiveInfinity() ? max : integer(range.right);
    if (!left || !right)
        return;

    /// `Range` already converts open integer bounds to inclusive ones where possible.
    const Int128 width = std::min(*right, *max) - std::max(*left, *min) + 1;
    if (width > 0 && width < stats.num_distinct_values)
        stats.num_distinct_values = static_cast<UInt64>(width);
}

RelationProfile ConditionSelectivityEstimator::estimateRelationProfileImpl(std::vector<RPNElement> & rpn, const StorageMetadataPtr & metadata) const
{
    /// walk through the tree and calculate selectivity for every rpn node.
    std::stack<RPNElement *> rpn_stack;
    for (auto & element : rpn)
    {
        switch (element.function)
        {
            /// for a AND b / a OR b, we check:
            /// 1. if a / b is always true or false
            /// 2. if a / b is AND / OR clause
            /// 2.a if a AND b and a/b is OR clause containing different columns, we don't merge the ranges
            /// 2.b if a OR b and a/b is AND clause containing different columns, we don't merge the ranges
            /// 2.c in other cases, we intersect or union the ranges
            /// 3. if we cannot merge the expressions, we mark the expression as 'finalized' and materialize the selectivity.
            /// 4. we don't merge ranges for finalized expression.
            case RPNElement::FUNCTION_AND:
            case RPNElement::FUNCTION_OR:
            {
                auto* right_element = rpn_stack.top();
                rpn_stack.pop();
                auto* left_element = rpn_stack.top();
                rpn_stack.pop();
                if (right_element->function == RPNElement::ALWAYS_TRUE || left_element->function == RPNElement::ALWAYS_FALSE)
                    rpn_stack.push(element.function == RPNElement::FUNCTION_AND ? left_element : right_element);
                else if (right_element->function == RPNElement::ALWAYS_FALSE || left_element->function == RPNElement::ALWAYS_TRUE)
                    rpn_stack.push(element.function == RPNElement::FUNCTION_AND ? right_element : left_element);
                else if (element.tryToMergeClauses(*left_element, *right_element))
                    rpn_stack.push(&element);
                else
                {
                    left_element->finalize(column_estimators, metadata);
                    right_element->finalize(column_estimators, metadata);
                    /// P(c1 and c2) = P(c1) * P(c2), with the unknown conjuncts of both sides counted once.
                    if (element.function == RPNElement::FUNCTION_AND)
                    {
                        element.selectivity = left_element->selectivity.applyAnd(right_element->selectivity);
                        element.has_unknown_conjunct = left_element->has_unknown_conjunct || right_element->has_unknown_conjunct;
                    }
                    /// P(c1 or c2) = 1 - (1 - P(c1)) * (1 - P(c2))
                    else
                        element.selectivity = left_element->foldedSelectivity().applyOr(right_element->foldedSelectivity());
                    element.finalized = true;
                    rpn_stack.push(&element);
                }
                break;
            }
            case RPNElement::FUNCTION_NOT:
            {
                auto* last_element = rpn_stack.top();
                /// Negating by flipping ranges only works for an element whose ranges say what it
                /// matches. Two do not qualify: a clause holding an absorbed factor is a conjunction
                /// times that factor, and `NOT (a AND u)` is `NOT a OR NOT u`, not the flipped ranges
                /// times the same factor; and an element with no ranges at all - an unknown atom, say -
                /// has nothing to flip, so the switch below would leave it unchanged and it would go on
                /// to report the selectivity of the un-negated predicate. Finalize both first, so the
                /// negation applies to a plain selectivity. Column factors count as an absorbed factor, but
                /// one column's factor alone flips to `1 - f`: it applies to the non-NULL rows, where `NOT`
                /// only swaps TRUE and FALSE.
                if (last_element->isSingleColumnFactor())
                {
                    Float64 & factor = last_element->column_factors.begin()->second;
                    factor = 1.0 - factor;
                    break;
                }
                if (!last_element->finalized
                    && (last_element->hasAbsorbed() || !last_element->column_factors.empty() || last_element->isConstantFactor()))
                    last_element->finalize(column_estimators, metadata);
                if (last_element->finalized)
                {
                    /// The negation of a conjunction is not a conjunction, so the factor of its unknown conjuncts is applied first.
                    last_element->selectivity = last_element->foldedSelectivity().applyNot();
                    last_element->has_unknown_conjunct = false;
                }
                else
                {
                    std::swap(last_element->column_ranges, last_element->column_not_ranges);
                    std::swap(last_element->null_check_columns, last_element->not_null_check_columns);
                    switch (last_element->function)
                    {
                        case RPNElement::FUNCTION_AND:        last_element->function = RPNElement::FUNCTION_OR;       break;
                        case RPNElement::FUNCTION_OR:         last_element->function = RPNElement::FUNCTION_AND;      break;
                        case RPNElement::FUNCTION_IS_NULL:    last_element->function = RPNElement::FUNCTION_IS_NOT_NULL; break;
                        case RPNElement::FUNCTION_IS_NOT_NULL:last_element->function = RPNElement::FUNCTION_IS_NULL;  break;
                        case RPNElement::ALWAYS_FALSE:        last_element->function = RPNElement::ALWAYS_TRUE;       break;
                        case RPNElement::ALWAYS_TRUE:         last_element->function = RPNElement::ALWAYS_FALSE;      break;
                        default: break;
                    }
                }
                break;
            }
            default:
                rpn_stack.push(&element);
        }
    }
    auto * final_element = rpn_stack.top();
    /// A disjunction can admit values outside a column's range. An already finalized clause may
    /// have had its selectivity negated without flipping its ranges.
    const bool ranges_constrain_rows = !final_element->finalized
        && (final_element->function == RPNElement::FUNCTION_IN_RANGE || final_element->function == RPNElement::FUNCTION_AND);
    final_element->finalize(column_estimators, metadata);
    RelationProfile result;
    result.selectivity_uses_default = final_element->foldedSelectivity().uses_default;
    Float64 final_rows = final_element->foldedSelectivity().true_sel * static_cast<Float64>(total_rows);
    /// Clamp to [0, total_rows] and handle NaN/Inf to avoid undefined behavior
    /// in the float-to-UInt64 cast below (UBSAN float-cast-overflow).
    if (!std::isfinite(final_rows) || final_rows < 0)
        final_rows = 0;
    else if (final_rows > static_cast<Float64>(total_rows))
        final_rows = static_cast<Float64>(total_rows);
    /// Round instead of truncating, and keep at least one row while the selectivity is positive: an equality
    /// on a column with as many distinct values as rows gives `rows * (1 / rows)`, a hair below 1 in floating
    /// point, and an estimate of 0 rows tells the join order optimizer that the relation is empty. Every join
    /// with it then looks free, and the order of the rest of the joins is decided by ties.
    if (final_rows > 0)
        final_rows = std::max(1.0, std::round(final_rows));
    result.rows = static_cast<UInt64>(final_rows);
    for (const auto & [column_name, estimator] : column_estimators)
    {
        if (!isCompatibleStatistics(metadata, estimator.stats, column_name))
            continue;

        const UInt64 estimated_cardinality = estimator.estimateCardinality();
        UInt64 cardinality = std::min(result.rows, estimated_cardinality);
        auto column_stats = makeColumnStats(cardinality, estimator.stats, described_rows);
        column_stats.addTransformation(RowSubset);
        if (result.rows < estimated_cardinality)
            column_stats.ndv_provenance.add(EstimatedRowCountClamp);
        if (ranges_constrain_rows)
        {
            if (auto it = final_element->column_ranges.find(column_name); it != final_element->column_ranges.end())
                limitDistinctValuesByRange(column_stats, it->second);
        }
        result.column_stats.emplace(column_name, std::move(column_stats));
    }
    return result;
}

RelationProfile ConditionSelectivityEstimator::estimateRelationProfile(const StorageMetadataPtr & metadata) const
{
    RelationProfile result;
    result.rows = total_rows;
    for (const auto & [column_name, estimator] : column_estimators)
    {
        if (!isCompatibleStatistics(metadata, estimator.stats, column_name))
            continue;
        result.column_stats.emplace(column_name, makeColumnStats(estimator.estimateCardinality(), estimator.stats, described_rows));
    }
    return result;
}

RelationProfile ConditionSelectivityEstimator::estimateRelationProfile(const StorageMetadataPtr & metadata, const ActionsDAG::Node * node) const
{
    return estimateRelationProfile(metadata, RPNBuilderTreeNode(node, getContext()));
}

/// `<col>.null` names the stored NULL map of a Nullable `<col>`. Returns `<col>` when the name has
/// that shape and the parent column is Nullable in storage.
static std::optional<String> tryGetNullMapParentColumn(const String & column_name, const StorageInMemoryMetadata & metadata)
{
    auto dot_pos = column_name.rfind('.');
    if (dot_pos == std::string::npos || column_name.compare(dot_pos + 1, std::string::npos, "null") != 0)
        return {};

    String parent_name = column_name.substr(0, dot_pos);
    const ColumnDescription * parent_col = metadata.getColumns().tryGet(parent_name);
    if (!parent_col || !isNullableOrLowCardinalityNullable(parent_col->type))
        return {};

    return parent_name;
}

bool isAlwaysTrueEquality(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.function_base->getName() != "equals"
        || node.children.size() != 2 || node.children[0] != node.children[1])
        return false;

    WhichDataType which(removeLowCardinality(node.children[0]->result_type));
    return which.isInteger() || which.isDecimal() || which.isEnum() || which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64()
        || which.isStringOrFixedString() || which.isUUID() || which.isIPv4() || which.isIPv6();
}

namespace
{

/// `LIKE` and the `startsWith`/`endsWith` family, which `LIKE 'p%'`/`'%s'` are rewritten to.
struct StringPatternFunction
{
    bool negated = false;
    bool case_insensitive = false;
    bool affix = false;
};

const std::unordered_map<std::string_view, StringPatternFunction> string_pattern_functions{
    {"like", {}},
    {"notLike", {.negated = true}},
    {"ilike", {.case_insensitive = true}},
    {"notILike", {.negated = true, .case_insensitive = true}},
    {"startsWith", {.affix = true}},
    {"startsWithUTF8", {.affix = true}},
    {"startsWithCaseInsensitive", {.affix = true}},
    {"startsWithCaseInsensitiveUTF8", {.affix = true}},
    {"endsWith", {.affix = true}},
    {"endsWithUTF8", {.affix = true}},
    {"endsWithCaseInsensitive", {.affix = true}},
    {"endsWithCaseInsensitiveUTF8", {.affix = true}},
};

/// The constant pattern or needle, with the `ESCAPE` character of `LIKE` folded in as `KeyCondition` does.
std::optional<String> tryGetStringPattern(const RPNBuilderFunctionTreeNode & func, const StringPatternFunction & fn)
{
    const size_t num_args = func.getArgumentsSize();
    const bool has_escape = !fn.affix && num_args == 3;
    Field pattern;
    DataTypePtr pattern_type;
    if ((num_args != 2 && !has_escape) || !func.getArgumentAt(1).tryGetConstant(pattern, pattern_type) || !isString(pattern_type))
        return {};
    if (!has_escape)
        return pattern.safeGet<String>();

    Field escape;
    DataTypePtr escape_type;
    if (!func.getArgumentAt(2).tryGetConstant(escape, escape_type) || !isString(escape_type))
        return {};
    const String & escape_str = escape.safeGet<String>();
    if (escape_str.size() != 1 || static_cast<unsigned char>(escape_str[0]) > 0x7F)
        return {};
    return likePatternWithCustomEscapeToLikePattern(pattern.safeGet<String>(), escape_str[0]);
}

/// The values the pattern matches, when they form a range: `s LIKE 'abc'` is `s = 'abc'`, and `s LIKE '%'` or
/// `startsWith(s, '')` holds for every non-NULL `s`.
std::optional<Range> getStringPatternRange(const StringPatternFunction & fn, const String & pattern, const DataTypePtr & haystack_type)
{
    if (fn.affix)
        return pattern.empty() ? std::optional<Range>(Range::createWholeUniverseWithoutNull()) : std::nullopt;

    const auto fixed_prefix = extractFixedPrefixFromLikePattern(pattern, /*requires_perfect_prefix*/ true);
    const bool matches_every_string = fixed_prefix.is_perfect && fixed_prefix.prefix.empty();
    if (matches_every_string)
        return Range::createWholeUniverseWithoutNull();

    /// `ILIKE` is `=` only for ''. `=` pads a `FixedString` and `LIKE` does not, so they agree only at its full length.
    if (!fixed_prefix.is_exact || (fn.case_insensitive && !fixed_prefix.prefix.empty()))
        return {};
    if (isString(haystack_type)
        || (isFixedString(haystack_type) && fixed_prefix.prefix.size() == assert_cast<const DataTypeFixedString &>(*haystack_type).getN()))
        return Range(fixed_prefix.prefix);
    return {};
}

/// `LIKE` compares every byte of a `FixedString(N)`, padding included, so an exact pattern of another length matches none.
/// Case folding can change the length of a non-empty pattern.
bool matchesNoFixedString(const StringPatternFunction & fn, const String & pattern, const DataTypePtr & haystack_type)
{
    if (fn.affix || !isFixedString(haystack_type))
        return false;
    const auto fixed_prefix = extractFixedPrefixFromLikePattern(pattern, /*requires_perfect_prefix*/ true);
    return fixed_prefix.is_exact && (!fn.case_insensitive || fixed_prefix.prefix.empty())
        && fixed_prefix.prefix.size() != assert_cast<const DataTypeFixedString &>(*haystack_type).getN();
}

}

bool ConditionSelectivityEstimator::extractAtomFromTree(const StorageMetadataPtr & metadata, const RPNBuilderTreeNode & node, RPNElement & out) const
{
    const auto * node_dag = node.getDAGNode();
    if (node_dag && node_dag->result_type->equals(DataTypeNullable(make_intrusive<DataTypeNothing>())))
    {
        /// If the inferred result type is Nullable(Nothing) at the query analysis stage,
        /// we don't analyze this node further as its condition will always be false.
        out.function = RPNElement::ALWAYS_FALSE;
        return true;
    }
    Field const_value;
    DataTypePtr const_type;
    String column_name;
    /// Set when the right-hand side of IN / NOT IN is a prepared set whose ranges we can share.
    /// The ranges themselves are pulled only at the point of use: the checks below can still reject
    /// the atom (e.g. the left side is an expression rather than a column), and deriving them for an
    /// atom we then discard is exactly the work this reuse is meant to avoid.
    SetPtr set_for_ranges;
    DataTypePtr column_type;

    /// A constant conjunct, e.g. `x IS NOT NULL` folded to `1` for a non-`Nullable` column, passes every row or none.
    /// Left as an unknown condition, it would scale the estimate by `default_unknown_cond_factor`. NULL stays undecided,
    /// as below.
    if (!node.isFunction() && node.tryGetConstant(const_value, const_type) && const_type->canBeUsedInBooleanContext())
    {
        std::optional<bool> value;
        switch (const_value.getType())
        {
            case Field::Types::UInt64: value = const_value.safeGet<UInt64>() != 0; break;
            case Field::Types::Int64: value = const_value.safeGet<Int64>() != 0; break;
            case Field::Types::Float64: value = const_value.safeGet<Float64>() != 0.0; break;
            case Field::Types::Bool: value = const_value.safeGet<bool>(); break;
            default: break;
        }
        if (value)
        {
            out.function = *value ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
            return true;
        }
        return false;
    }

    if (node.isFunction())
    {
        auto func = node.toFunctionNode();
        size_t num_args = func.getArgumentsSize();

        String func_name = func.getFunctionName();
        auto atom_it = atom_map.find(func_name);
        if (atom_it == atom_map.end())
        {
            if (const auto pattern_fn = string_pattern_functions.find(func_name); pattern_fn != string_pattern_functions.end())
            {
                const StringPatternFunction & fn = pattern_fn->second;
                const auto haystack = func.getArgumentAt(0);
                const DataTypePtr haystack_type = removeLowCardinalityAndNullable(haystack.getDAGNode()->result_type);
                /// `startsWith` and `endsWith` have an overload for arrays.
                if (fn.affix && !isStringOrFixedString(haystack_type))
                    return false;

                column_name = haystack.getColumnName();
                Float64 factor = default_like_factor;
                if (const auto pattern = tryGetStringPattern(func, fn))
                {
                    if (!metadata || metadata->getColumns().tryGet(column_name))
                    {
                        if (auto range = getStringPatternRange(fn, *pattern, haystack_type))
                        {
                            out.function = RPNElement::FUNCTION_IN_RANGE;
                            (fn.negated ? out.column_not_ranges : out.column_ranges).emplace(column_name, *range);
                            return true;
                        }
                    }
                    if (matchesNoFixedString(fn, *pattern, haystack_type))
                        factor = 0;
                }

                /// Other patterns keep `default_like_factor` of the column's non-NULL rows.
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.column_factors.emplace(column_name, fn.negated ? 1.0 - factor : factor);
                return true;
            }

            if (func_name == "__applyFilter")
            {
                /// Runtime join filter. Selectivity 1.0 keeps it last in prewhere ordering
                /// (after cheaper column predicates) and neutral for join reorder estimates.
                out.selectivity.true_sel = 1.0;
            }
            else
                return false;

            out.finalized = true;
            return false;
        }

        /// NULL stays undecided: `ALWAYS_FALSE` would become `ALWAYS_TRUE` under `NOT`.
        if (auto folded = ActionsDAG::tryFoldPredicateThroughMaterialize(func.getDAGNode()); folded && !folded->isNullAt(0))
        {
            out.function = folded->getBool(0) ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
            return true;
        }

        if (num_args == 1)
        {
            /// `isNull(col)` / `isNotNull(col)` — populate the corresponding null-check set.
            column_name = func.getArgumentAt(0).getColumnName();
            if (metadata && !metadata->getColumns().tryGet(column_name))
                return false;
            atom_it->second(out, column_name, Field{});
            return true;
        }

        if (num_args == 2)
        {
            if (isAlwaysTrueEquality(*func.getDAGNode()))
            {
                out.function = RPNElement::ALWAYS_TRUE;
                return true;
            }

            const bool is_in_operator = functionIsInOperator(func_name);

            /// The right-hand side of IN is a `Set` column: read the elements out of the set. Every other
            /// comparison takes the branches below, which read the constant of the other argument directly.
            if (is_in_operator)
            {
                const auto & rhs = func.getArgumentAt(1);
                if (!rhs.isConstant())
                    return false;

                auto future_set = rhs.tryGetPreparedSet();
                if (!future_set)
                    return false;

                /// Deliberately not `buildOrderedSetInplace`: this estimator is advisory - it only ranks
                /// PREWHERE candidates - so it must not run a subquery to fill a set. A set that is not
                /// built yet simply cannot be analysed, and the condition falls back to the default
                /// selectivity, as it did for every subquery set before `ActionsDAG::Node::column`
                /// became a `ColumnConst` and made these sets visible here.
                auto prepared_set = future_set->getOrderedSetIfAlreadyBuilt(rhs.getContext());
                if (!prepared_set || !prepared_set->hasExplicitSetElements())
                {
                    ProfileEvents::increment(ProfileEvents::SelectivityEstimatorInSetNotBuilt);
                    return false;
                }

                Columns columns = prepared_set->getSetElements();
                if (columns.size() != 1)
                    return false;

                /// Turning the set into ranges below costs a `Field` per element, a sort, and one
                /// statistics probe per element. Above the limit, estimate from the size of the set
                /// and its bounds instead: still one pass over the set, for the bounds, but without the
                /// sort or the per-element probes. The atom is finalized rather than turned into ranges:
                /// a scalar selectivity cannot intersect with other predicates on the same column, only
                /// multiply.
                const auto max_set_size = node.getContext()->getSettingsRef()
                    [Setting::statistics_max_set_size_for_exact_selectivity_estimation];
                if (max_set_size && columns[0]->size() > max_set_size)
                {
                    chassert(is_in_operator);
                    const bool negative = func_name != "in";
                    const auto lhs_name = func.getArgumentAt(0).getColumnName();
                    const DataTypePtr & set_type = prepared_set->getElementsTypes().front();

                    /// An expression rather than a column (`lower(col) IN (...)`) has no statistics to
                    /// consult, and below the limit it is given a flat default by the "not a real column"
                    /// branch further down. Use that same default here, so that crossing the limit cannot
                    /// change the estimate for such an atom - and skip the size-based path, which would
                    /// otherwise read `set_size / <no cardinality>` as "matches everything".
                    if (metadata && !metadata->getColumns().tryGet(lhs_name))
                    {
                        const Float64 equal_factor = getEqualFactor(set_type, columns[0]->size());
                        out.selectivity = Selectivity::fromDefaultFactor(negative ? 1.0 - equal_factor : equal_factor);
                    }
                    else
                        out.selectivity = estimateSelectivityFromSetSize(metadata, lhs_name, *columns[0], set_type, negative);

                    out.finalized = true;
                    return false;
                }

                /// Take the set's shared range view instead of copying every element into a `Tuple`
                /// only to turn it back into ranges below: for a large set that dominates planning,
                /// and each consumer of the same set derives an identical result.
                set_for_ranges = prepared_set;
                column_name = func.getArgumentAt(0).getColumnName();
            }
            else if (func.getArgumentAt(1).tryGetConstant(const_value, const_type))
            {
                if (const_value.isNull())
                {
                    out.function = RPNElement::ALWAYS_FALSE;
                    return true;
                }
                column_name = func.getArgumentAt(0).getColumnName();
            }
            else if (func.getArgumentAt(0).tryGetConstant(const_value, const_type))
            {
                if (const_value.isNull())
                {
                    out.function = RPNElement::ALWAYS_FALSE;
                    return true;
                }

                column_name = func.getArgumentAt(1).getColumnName();
                if (func_name == "less")
                    func_name = "greater";
                else if (func_name == "greater")
                    func_name = "less";
                else if (func_name == "greaterOrEquals")
                    func_name = "lessOrEquals";
                else if (func_name == "lessOrEquals")
                    func_name = "greaterOrEquals";
            }
            else
                return false;

            /// Not for a set: `KeyCondition` would copy and sort all its elements.
            if (!set_for_ranges && decideByColumnBounds(metadata, node, column_name, out))
                return true;

            /// `<col>.null != 0` is a truthiness test of the stored NULL map, so it selects exactly
            /// the rows `IS NULL` does, and `= 0` the rows `IS NOT NULL` does. Recognising them keeps
            /// the parent column's NULL count available instead of falling through to the flat default
            /// below, which the subcolumn name would otherwise get for want of statistics of its own.
            /// Only 0 qualifies: a NULL map byte only has to be non-zero to mean NULL, so `= 1` does
            /// not select every NULL row.
            const bool const_is_zero
                = (const_value.getType() == Field::Types::UInt64 && const_value.safeGet<UInt64>() == 0)
                || (const_value.getType() == Field::Types::Int64 && const_value.safeGet<Int64>() == 0);

            if (metadata && const_is_zero && (func_name == "equals" || func_name == "notEquals"))
            {
                if (auto parent_name = tryGetNullMapParentColumn(column_name, *metadata))
                {
                    if (func_name == "notEquals")
                    {
                        out.function = RPNElement::FUNCTION_IS_NULL;
                        out.null_check_columns.insert(*parent_name);
                    }
                    else
                    {
                        out.function = RPNElement::FUNCTION_IS_NOT_NULL;
                        out.not_null_check_columns.insert(*parent_name);
                    }
                    return true;
                }
            }

            if (metadata)
            {
                const ColumnDescription * column_desc = metadata->getColumns().tryGet(column_name);
                if (column_desc)
                    column_type = removeLowCardinalityAndNullable(column_desc->type);
                else
                {
                    /// Not a real column (e.g. a function expression like lower(col) or toDecimal64(col, 3)).
                    /// Skip range analysis to avoid bad cast when merging ranges of incompatible Field types.
                    /// Pre-set selectivity based on the function type so prewhere ordering is still reasonable.
                    /// Compared with a `Bool` literal or set, the expression is assumed to be boolean.
                    const Float64 equal_factor = set_for_ranges
                        ? getEqualFactor(set_for_ranges->getElementsTypes().front(), set_for_ranges->getTotalRowCount())
                        : getEqualFactor(const_type);
                    if (func_name == "equals" || func_name == "in")
                        out.selectivity.true_sel = equal_factor;
                    else if (func_name == "notEquals" || func_name == "notIn")
                        out.selectivity.true_sel = 1.0 - equal_factor;
                    else /// less, greater, lessOrEquals, greaterOrEquals
                        out.selectivity.true_sel = default_cond_range_factor;
                    out.selectivity.uses_default = true;
                    out.finalized = true;
                    return false;
                }
            }
            /// In some cases we need to cast the type of const
            bool cast_not_needed = !column_type || !const_type ||
                ((isNativeInteger(column_type) || isDateTime(column_type))
                && (isNativeInteger(const_type) || isDateTime(const_type)));

            if (!cast_not_needed && !column_type->equals(*const_type))
            {
                if (const_value.getType() == Field::Types::String)
                {
                    try
                    {
                        const_value = convertFieldToType(const_value, *column_type);
                    }
                    catch (const Exception & e)
                    {
                        if (!isParseError(e.code()) && e.code() != ErrorCodes::TYPE_MISMATCH)
                            throw;

                        LOG_DEBUG(getLogger("ConditionSelectivityEstimator"),
                            "Cannot convert value to column type, skipping statistics estimation. The exception is : {}",
                            getCurrentExceptionMessage(false));

                        if (func_name == "equals" && e.code() != ErrorCodes::TYPE_MISMATCH)
                        {
                            out.function = RPNElement::ALWAYS_FALSE;
                            return true;
                        }
                        return false;
                    }
                    if (const_value.isNull())
                        return false;
                }
                else
                {
                    DataTypePtr common_type = tryGetLeastSupertype(DataTypes{column_type, const_type});
                    if (!common_type)
                        return false;

                    if (!const_type->equals(*common_type))
                    {
                        // Replace direct call that throws exception with try version
                        Field converted = tryConvertFieldToType(const_value, *common_type, const_type.get(), {});
                        if (converted.isNull())
                            return false;

                        const_value = converted;
                    }
                    if (!column_type->equals(*common_type))
                    {
                        /// The common type is wider than the column type (e.g. Float64 literal on a
                        /// Float32 column). For floating-point columns, narrow the constant to the
                        /// column type so that column statistics can be used.
                        /// For other combinations (e.g. Int32 column with Float64 constant) the
                        /// conversion semantics are non-trivial (ceiling vs. floor for range queries),
                        /// so we skip statistics estimation.
                        if (!isFloat(column_type))
                            return false;

                        Field converted = tryConvertFieldToType(const_value, *column_type, const_type.get(), {});
                        if (converted.isNull())
                            return false;

                        /// Narrowing to the column type is only semantically sound when the literal is
                        /// exactly representable in that type. At execution time the column value is
                        /// widened to the literal's type and compared against the original literal, not
                        /// against its narrowed value. For a non-representable literal (e.g. `f32 = 0.1`)
                        /// the comparison is always false, but narrowing would round the literal to a
                        /// representable value and make an impossible predicate look selective, which can
                        /// reorder PREWHERE incorrectly. Detect this with a round-trip and short-circuit
                        /// equality/inequality instead of estimating from the narrowed value.
                        if (func_name == "equals" || func_name == "notEquals")
                        {
                            Field round_trip = tryConvertFieldToType(converted, *common_type, column_type.get(), {});
                            if (round_trip.isNull() || round_trip != const_value)
                            {
                                out.function = func_name == "equals" ? RPNElement::ALWAYS_FALSE : RPNElement::ALWAYS_TRUE;
                                return true;
                            }
                        }

                        const_value = converted;
                    }
                }
            }

            /// Every check that could reject this atom has passed, so the ranges will actually be used.
            if (set_for_ranges)
            {
                auto set_ranges = set_for_ranges->getPlainRanges();
                if (!set_ranges)
                    return false;

                chassert(is_in_operator);
                out.function = RPNElement::FUNCTION_IN_RANGE;
                if (func_name == "in")
                    out.column_ranges.emplace(column_name, *set_ranges);
                else
                    out.column_not_ranges.emplace(column_name, *set_ranges);
                return true;
            }

            /// The atom handlers for IN / NOT IN expect a Tuple but we may have parsed a single scalar in the case of IN (single_value).
            if (is_in_operator && const_value.getType() != Field::Types::Tuple)
                const_value = Tuple{const_value};

            atom_it = atom_map.find(func_name);
            atom_it->second(out, column_name, const_value);
            return true;
        }
    }

    /// Bare `<col>.null` UInt8 subcolumn reference, e.g. `SELECT … WHERE x.null`. Treat it as `IS NULL`.
    if (!node.isFunction() && !node.isConstant() && metadata)
    {
        if (auto parent_name = tryGetNullMapParentColumn(node.getColumnName(), *metadata))
        {
            out.function = RPNElement::FUNCTION_IS_NULL;
            out.null_check_columns.insert(*parent_name);
            return true;
        }
    }

    return false;
}

ConditionSelectivityEstimatorBuilder::ConditionSelectivityEstimatorBuilder(ContextPtr context_)
    : estimator(std::make_shared<ConditionSelectivityEstimator>(context_))
{
}

void ConditionSelectivityEstimatorBuilder::incrementRowCount(UInt64 rows)
{
    estimator->total_rows += rows;
    estimator->described_rows += rows;
}

void ConditionSelectivityEstimatorBuilder::subtractDeletedRows(UInt64 rows)
{
    chassert(rows <= estimator->total_rows);
    estimator->total_rows -= std::min(rows, estimator->total_rows);
}

void ConditionSelectivityEstimatorBuilder::addStatistics(const String & column_name, const ColumnStatisticsPtr & column_stats)
{
    if (column_stats == nullptr)
        return;

    has_data = true;
    auto & column_estimator = estimator->column_estimators[column_name];

    /// The statistics of a part are shared through the statistics cache, so they are never merged into
    /// in place: the estimator accumulates the parts into its own copy, starting from an empty one of
    /// the same structure.
    if (column_estimator.stats == nullptr)
    {
        column_estimator.stats = column_stats->cloneEmpty();
        column_estimator.stats->merge(column_stats);
        ProfileEvents::increment(ProfileEvents::SelectivityEstimatorMergedStatistics);
    }
    else if (column_estimator.stats->structureEquals(*column_stats))
    {
        column_estimator.stats->merge(column_stats);
        ProfileEvents::increment(ProfileEvents::SelectivityEstimatorMergedStatistics);
    }
    /// else: incompatible statistics (e.g. a concurrent ALTER changed the column type,
    /// shifting the aggregate-function state layout). Skip this part's statistics so the
    /// estimator still works with the compatible parts instead of crashing.
}

void ConditionSelectivityEstimatorBuilder::setCardinality(const String & column_name, UInt64 cardinality)
{
    estimator->column_estimators.at(column_name).stats->setCardinality(cardinality);
}

ConditionSelectivityEstimatorPtr ConditionSelectivityEstimatorBuilder::getEstimator() const
{
    return has_data ? estimator : nullptr;
}

ConditionSelectivityEstimator::Selectivity ConditionSelectivityEstimator::Selectivity::applyNot() const
{
    return {1.0 - true_sel - null_sel, null_sel, uses_default};
}

ConditionSelectivityEstimator::Selectivity ConditionSelectivityEstimator::Selectivity::applyOr(const Selectivity & other) const
{
    /// case1: NULL or (FALSE/NULL) = NULL
    /// case2: FALSE or NULL = NULL
    /// case3: TRUE or (...) = TRUE
    /// case4: FALSE/NULL or TRUE = TRUE
    return {
        true_sel + (1 - true_sel) * other.true_sel,
        null_sel * (1 - other.true_sel) + (1 - null_sel - true_sel) * other.null_sel,
        uses_default || other.uses_default,
    };
}

ConditionSelectivityEstimator::Selectivity ConditionSelectivityEstimator::Selectivity::applyAnd(const Selectivity & other) const
{
    return {
        true_sel * other.true_sel,
        null_sel * (other.true_sel + other.null_sel) + true_sel * other.null_sel,
        uses_default || other.uses_default,
    };
}

ConditionSelectivityEstimator::Selectivity ConditionSelectivityEstimator::ColumnEstimator::estimateRanges(const PlainRanges & ranges) const
{
    if (stats->getNumRows() == 0)
        return {0, 0};
    Float64 result = 0;
    bool uses_default = assumesNoNulls(*stats);
    for (const Range & range : ranges.ranges)
    {
        if (auto estimate = stats->estimateRange(range))
            result += *estimate;
        else
        {
            if (range.left == range.right)
                result += static_cast<Float64>(stats->getNonNullRowCount()) * getEqualFactor(stats->getDataType());
            else
                result += static_cast<Float64>(stats->getNonNullRowCount()) * default_cond_range_factor;
            uses_default = true;
        }
    }
    Float64 rows = static_cast<Float64>(stats->getNumRows());
    Float64 selectivity = result / rows;
    /// Range predicates evaluate to NULL on NULL rows, so `true_sel` cannot exceed the
    /// non-NULL share of the column. Without this bound, summing estimates across many
    /// disjoint ranges (e.g. IN with many values) on a column with a large NULL share can
    /// produce `true_sel = 1, null_sel = 0.9`, leaving `false_sel = 1 - true_sel - null_sel`
    /// negative — which then breaks `applyAnd` / `applyOr` / `applyNot`.
    Float64 null_sel = static_cast<Float64>(stats->getNullCount()) / rows;
    Float64 non_null_share = std::max(0.0, 1.0 - null_sel);
    return {std::max(0.0, std::min(non_null_share, selectivity)), null_sel, uses_default};
}

UInt64 ConditionSelectivityEstimator::ColumnEstimator::estimateCardinality() const
{
    return stats->estimateCardinality();
}

Float64 ConditionSelectivityEstimator::getEqualFactor(const DataTypePtr & type, size_t num_values)
{
    /// Like PostgreSQL, assume the two values of a `Bool` are equally frequent.
    if (type && isBool(removeLowCardinalityAndNullable(type)))
        return std::min(default_bool_equal_factor * static_cast<Float64>(num_values), 1.0);
    return default_cond_equal_factor;
}


ConditionSelectivityEstimator::Selectivity ConditionSelectivityEstimator::estimateSelectivityFromSetSize(
    const StorageMetadataPtr & metadata, const String & column_name, const IColumn & set_elements,
    const DataTypePtr & set_type, bool negative) const
{
    ProfileEvents::increment(ProfileEvents::SelectivityEstimatorInSetEstimatedFromSize);

    /// `Set::appendSetElements` appends only the rows flagged by the deduplication filter, so this is the
    /// set's exact number of distinct values, directly comparable with the column's estimated cardinality.
    const size_t set_size = set_elements.size();

    auto it = column_estimators.find(column_name);
    if (it == column_estimators.end() || !isCompatibleStatistics(metadata, it->second.stats, column_name))
    {
        /// No statistics: match what `finalize` assumes for a list of point ranges on an unknown column.
        const Selectivity selectivity = Selectivity::fromDefaultFactor(std::min(static_cast<Float64>(set_size) * getEqualFactor(set_type), 1.0));
        return negative ? selectivity.applyNot() : selectivity;
    }

    /// First upper bound: a row outside the set's bounds cannot be in the set. This is exactly as
    /// accurate as any other range atom on this column - `estimateRanges` degrades to the same
    /// defaults whenever the statistics cannot answer for a range.
    Selectivity selectivity{1.0, 0};
    bool bounded = false;
    Field min_value;
    Field max_value;
    set_elements.getExtremes(min_value, max_value, 0, set_size);
    if (!min_value.isNull() && !max_value.isNull())
    {
        selectivity = it->second.estimateRanges(PlainRanges(Range(min_value, true, max_value, true)));
        bounded = true;
    }

    /// Second upper bound: at most `set_size` of the column's distinct values can match, and the
    /// estimator assumes every distinct value carries the same share of the non-NULL rows, so at most
    /// `set_size / cardinality` of those do. Only when the cardinality is measured - without a uniq
    /// sketch `estimateCardinality` returns a fixed fraction of the row count, and dividing by that
    /// guess would make the condition look arbitrarily selective and promote it into PREWHERE on no
    /// evidence.
    const UInt64 cardinality = it->second.estimateCardinality();
    if (cardinality && it->second.stats->hasCardinality())
    {
        const Float64 cap = (1.0 - selectivity.null_sel) * static_cast<Float64>(set_size) / static_cast<Float64>(cardinality);
        if (cap <= selectivity.true_sel)
        {
            selectivity.true_sel = cap;
            selectivity.uses_default = false;
        }
        bounded = true;
    }

    if (!bounded || assumesNoNulls(*it->second.stats))
        selectivity.uses_default = true;

    return negative ? selectivity.applyNot() : selectivity;
}

bool ConditionSelectivityEstimator::decideByColumnBounds(
    const StorageMetadataPtr & metadata, const RPNBuilderTreeNode & node, const String & compared_name, RPNElement & out) const
{
    const auto * predicate = node.getDAGNode();
    if (!predicate)
        return false;

    /// Not a boolean context: the estimate of the atom is negated by `NOT`, so NULL and FALSE must stay apart.
    ActionsDAGWithInversionPushDown filter_dag(predicate, node.getContext(), /*boolean_context=*/ false);
    if (!filter_dag.dag)
        return false;

    const NamesAndTypesList inputs = filter_dag.dag->getRequiredColumns();
    if (inputs.size() != 1 || inputs.front().name == compared_name)
        return false;
    const String & column_name = inputs.front().name;

    auto it = column_estimators.find(column_name);
    if (it == column_estimators.end() || !isCompatibleStatistics(metadata, it->second.stats, column_name))
        return false;

    const ColumnStatisticsPtr & stats = it->second.stats;
    const Estimate estimate = stats->getEstimate();
    if (!estimate.min_max_covers_all_values || !estimate.null_count_covers_all_rows || stats->getNumRows() < described_rows)
        return false;

    /// Statistics of another type predate an ALTER. `equals` ignores the time zone, so `KeyCondition` gets the input's type.
    const DataTypePtr type = inputs.front().type;
    if (!type->equals(*stats->getDataType()))
        return false;
    const auto range = createRangeFromEstimate(estimate, isNullableOrLowCardinalityNullable(type));
    if (!range)
        return false;

    KeyCondition condition(
        filter_dag, node.getContext(), Names{column_name},
        std::make_shared<ExpressionActions>(ActionsDAG(NamesAndTypesList{{column_name, type}})),
        /*single_point_=*/ false, /*skip_analysis_=*/ false, /*require_ready_sets_=*/ true);
    const BoolMask mask = condition.checkInHyperrectangle(Hyperrectangle(1, *range), DataTypes{type});

    std::optional<PlainRanges> ranges;
    if (!mask.can_be_false && !condition.isRelaxed())
        ranges = PlainRanges::makeUniverse();
    /// The bounds skip NaN, which a function can map to a matching value. Counting NaN as matching is what the bare
    /// column's estimate does too, so only the claim that no row matches needs a type without NaN.
    else if (!mask.can_be_true && !KeyCondition::typeMayHideNaN(type))
        ranges = PlainRanges::makeBlank();
    else
        return false;

    out.function = RPNElement::FUNCTION_IN_RANGE;
    out.column_ranges.emplace(column_name, std::move(*ranges));
    return true;
}

const ConditionSelectivityEstimator::AtomMap ConditionSelectivityEstimator::atom_map
{
        {
            "notEquals",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.column_not_ranges.emplace(column, Range(value));
            }
        },
        {
            "equals",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.column_ranges.emplace(column, Range(value));
            }
        },
        {
            "in",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                Ranges ranges;
                for (const Field & field : value.safeGet<Tuple>())
                {
                    ranges.emplace_back(field);
                }
                out.column_ranges.emplace(column, PlainRanges(ranges, /*intersect*/ true, /*ordered*/ false));
            }
        },
        {
            "notIn",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                Ranges ranges;
                for (const Field & field : value.safeGet<Tuple>())
                {
                    ranges.emplace_back(field);
                }
                out.column_not_ranges.emplace(column, PlainRanges(ranges, /*intersect*/ true, /*ordered*/ false));
            }
        },
        {
            "less",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.column_ranges.emplace(column, Range::createRightBounded(value, false));
            }
        },
        {
            "greater",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.column_ranges.emplace(column, Range::createLeftBounded(value, false));
            }
        },
        {
            "lessOrEquals",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.column_ranges.emplace(column, Range::createRightBounded(value, true));
            }
        },
        {
            "greaterOrEquals",
            [] (RPNElement & out, const String & column, const Field & value)
            {
                out.function = RPNElement::FUNCTION_IN_RANGE;
                out.column_ranges.emplace(column, Range::createLeftBounded(value, true));
            }
        },
        {
            "isNull",
            [] (RPNElement & out, const String & column, const Field &)
            {
                out.function = RPNElement::FUNCTION_IS_NULL;
                out.null_check_columns.insert(column);
            }
        },
        {
            "isNotNull",
            [] (RPNElement & out, const String & column, const Field &)
            {
                out.function = RPNElement::FUNCTION_IS_NOT_NULL;
                out.not_null_check_columns.insert(column);
            }
        }
};

/// merge CNF or DNF
bool ConditionSelectivityEstimator::RPNElement::tryToMergeClauses(RPNElement & lhs, RPNElement & rhs)
{
    /// Conditions on one column are NULL on the same rows, so under `OR` two factors of a column combine into one, and
    /// `IS NULL` adds exactly the rows on which the factor is NULL. No other disjunction with a factor is merged.
    if (function == FUNCTION_OR && (lhs.isSingleColumnFactor() || rhs.isSingleColumnFactor()))
    {
        const RPNElement & pattern = lhs.isSingleColumnFactor() ? lhs : rhs;
        const RPNElement & other = lhs.isSingleColumnFactor() ? rhs : lhs;
        const auto & [column_name, factor] = *pattern.column_factors.begin();
        if (other.isSingleColumnFactor() && other.column_factors.contains(column_name))
        {
            function = FUNCTION_IN_RANGE;
            column_factors.emplace(column_name, 1.0 - (1.0 - factor) * (1.0 - other.column_factors.at(column_name)));
            return true;
        }
        if (other.function == FUNCTION_IS_NULL && !other.finalized && other.null_check_columns.contains(column_name))
        {
            column_factors.emplace(column_name, factor);
            null_check_columns.insert(column_name);
            return true;
        }
    }

    auto can_merge_with = [](const RPNElement & e, Function function_to_merge)
    {
        /// An operand carrying no ranges contributes a bare factor that a merge cannot represent as a
        /// range. Under `AND` it is still absorbable: its selectivity is kept aside in
        /// `absorbed_and_selectivity` and applied by `finalize`, which lets the ranges around it keep
        /// merging with each other. This covers an unknown atom and a negated one that `FUNCTION_NOT`
        /// already finalized. Under `OR` there is no such factorisation, so it stays unmergeable and is
        /// finalized as its own operand.
        if (e.isConstantFactor())
            return function_to_merge == FUNCTION_AND;

        /// A clause that already absorbed an unknown atom, or holds column factors, is a conjunction
        /// times a factor. That composes with another conjunction, but not with a disjunction:
        /// `P((a AND u) OR b)` is not the selectivity of the united ranges times the factor.
        if ((e.hasAbsorbed() || !e.column_factors.empty()) && function_to_merge != FUNCTION_AND)
            return false;

        /// The factor of a disjunction with `IS NULL` does not apply to that whole clause.
        if (e.function == FUNCTION_OR && !e.column_factors.empty())
            return false;

        return (e.function == FUNCTION_IN_RANGE
                || e.function == FUNCTION_IS_NULL
                || e.function == FUNCTION_IS_NOT_NULL
                /// if the sub-clause is also cnf/dnf, it's good to merge
                || e.function == function_to_merge
                /// if the sub-clause is different, but has only one column, it also works, e.g
                /// (a > 0 and a < 5) or (a > 3 and a < 10) can be merged to (a > 0 and a < 10)
                || (e.column_ranges.size() + e.column_not_ranges.size()
                    + e.null_check_columns.size() + e.not_null_check_columns.size()) == 1)
                && !e.finalized;
    };
    /// we will merge normal expression and not expression separately.
    auto merge_column_ranges = [this](ColumnRanges & result_ranges, ColumnRanges & l_ranges, ColumnRanges & r_ranges, bool is_not)
    {
        for (auto & [column_name, ranges] : l_ranges)
        {
            auto rit = r_ranges.find(column_name);
            if (rit != r_ranges.end())
            {
                /// not a or not b means not (a and b), so we should use intersect here.
                if ((function == FUNCTION_AND && !is_not) || (function == FUNCTION_OR && is_not))
                    result_ranges.emplace(column_name, ranges.intersectWith(rit->second));
                else
                    result_ranges.emplace(column_name, ranges.unionWith(rit->second));
            }
            else
                result_ranges.emplace(column_name, ranges);
        }
        for (auto & [column_name, ranges] : r_ranges)
        {
            if (!l_ranges.contains(column_name))
                result_ranges.emplace(column_name, ranges);
        }
    };
    if (can_merge_with(lhs, function) && can_merge_with(rhs, function))
    {
        /// Carry over what either side absorbed, and absorb a side that is itself only a factor. Both
        /// are conjunctive factors, so they multiply into this clause's own factor. A finalized side
        /// already knows its selectivity. An unknown atom does not: it only marks the clause, and
        /// `foldedSelectivity` gives all unknown conjuncts of the clause `default_unknown_cond_factor` once.
        for (const RPNElement * side : {&lhs, &rhs})
        {
            if (side->hasAbsorbed())
            {
                absorbed_and_selectivity = absorbed_and_selectivity.applyAnd(side->absorbed_and_selectivity);
                has_unknown_conjunct = has_unknown_conjunct || side->has_unknown_conjunct;
            }
            else if (side->absorbed_and_selectivity.uses_default)
                absorbed_and_selectivity.uses_default = true;

            for (const auto & [column_name, factor] : side->column_factors)
            {
                auto [it, inserted] = column_factors.emplace(column_name, factor);
                if (!inserted)
                    it->second *= factor;
            }

            if (!side->isConstantFactor())
                continue;

            if (side->finalized)
                absorbed_and_selectivity = absorbed_and_selectivity.applyAnd(side->selectivity);
            else if (side->function == FUNCTION_UNKNOWN)
                has_unknown_conjunct = true;
        }

        merge_column_ranges(column_ranges, lhs.column_ranges, rhs.column_ranges, false);
        merge_column_ranges(column_not_ranges, lhs.column_not_ranges, rhs.column_not_ranges, true);
        null_check_columns.insert(lhs.null_check_columns.begin(), lhs.null_check_columns.end());
        null_check_columns.insert(rhs.null_check_columns.begin(), rhs.null_check_columns.end());
        not_null_check_columns.insert(lhs.not_null_check_columns.begin(), lhs.not_null_check_columns.end());
        not_null_check_columns.insert(rhs.not_null_check_columns.begin(), rhs.not_null_check_columns.end());
        return true;
    }
    return false;
}

ConditionSelectivityEstimator::Selectivity ConditionSelectivityEstimator::RPNElement::foldedSelectivity() const
{
    return has_unknown_conjunct ? selectivity.applyAnd(Selectivity::fromDefaultFactor(default_unknown_cond_factor)) : selectivity;
}

/// finalization of a expression means we would calculate the seletivity and no longer analyze ranges further.
void ConditionSelectivityEstimator::RPNElement::finalize(const ColumnEstimators & column_estimators_, const StorageMetadataPtr & metadata)
{
    if (finalized)
        return;

    finalized = true;

    /// Take what was absorbed and clear it. It is folded into `selectivity` below, and from then on
    /// this clause is a number: a later merge has to take that number and nothing else. Leaving the
    /// factor behind would let the merge carry it over a second time, on top of the result it is
    /// already part of. Every exit below clears it, which is why it is taken here rather than at each.
    const Selectivity absorbed = absorbed_and_selectivity;
    const bool had_absorbed = hasAbsorbed();
    absorbed_and_selectivity = Selectivity{1.0, 0.0};
    const auto factors = std::exchange(column_factors, {});

    /// The factor of an unknown atom is not part of `selectivity`, see `has_unknown_conjunct`.
    if (function == FUNCTION_UNKNOWN)
    {
        selectivity = Selectivity(1.0, 0.0);
        has_unknown_conjunct = true;
        return;
    }

    if (function == ALWAYS_FALSE)
    {
        selectivity = Selectivity();
        return;
    }

    if (function == ALWAYS_TRUE)
    {
        selectivity = Selectivity(1.0, 0.0);
        return;
    }

    auto estimate_unknown_ranges = [&](const String & column_name, const PlainRanges & ranges) -> Selectivity
    {
        const ColumnDescription * column_desc = metadata ? metadata->getColumns().tryGet(column_name) : nullptr;
        const Float64 equal_factor = getEqualFactor(column_desc ? column_desc->type : nullptr);
        const bool may_hold_null = !column_desc || canContainNull(*column_desc->type);
        Float64 equal_selectivity = 0;
        for (const Range & range : ranges.ranges)
        {
            if (range.isInfinite())
                return Selectivity{1.0, 0.0, may_hold_null};

            if (range.left == range.right)
                equal_selectivity += equal_factor;
            else
                return Selectivity::fromDefaultFactor(default_cond_range_factor);
        }
        return Selectivity{std::min(equal_selectivity, 1.0), 0, /*uses_default_=*/ may_hold_null || !ranges.ranges.empty()};
    };

    auto get_estimator = [&](const String & column_name) -> const ColumnEstimator *
    {
        auto it = column_estimators_.find(column_name);
        if (it == column_estimators_.end() || !isCompatibleStatistics(metadata, it->second.stats, column_name))
            return nullptr;
        return &it->second;
    };

    /// Per-column accumulator. The map enforces independence across columns: each column
    /// contributes a single `Selectivity` to the final AND/OR product, with intra-column
    /// merging (e.g. `col > 0 AND col IS NOT NULL`) folded in via `applyAnd`/`applyOr`.
    std::unordered_map<String, Selectivity> estimate_results;
    for (const auto & [column_name, ranges] : column_ranges)
    {
        if (const auto * est = get_estimator(column_name))
            estimate_results.emplace(column_name, est->estimateRanges(ranges));
        else
            estimate_results.emplace(column_name, estimate_unknown_ranges(column_name, ranges));
    }

    for (const auto & [column_name, ranges] : column_not_ranges)
    {
        Selectivity not_ranges_selectivity;
        if (const auto * est = get_estimator(column_name))
            not_ranges_selectivity = est->estimateRanges(ranges).applyNot();
        else
            not_ranges_selectivity = estimate_unknown_ranges(column_name, ranges).applyNot();

        auto it = estimate_results.find(column_name);
        if (it == estimate_results.end())
        {
            estimate_results.emplace(column_name, not_ranges_selectivity);
        }
        else if (function == FUNCTION_AND)
        {
            it->second = it->second.applyAnd(not_ranges_selectivity);
        }
        else /// FUNCTION_OR or FUNCTION_IN_RANGE
        {
            it->second = it->second.applyOr(not_ranges_selectivity);
        }
    }

    /// A factor scales the TRUE share of its column: with no other condition on the column, all of its non-NULL rows.
    for (const auto & [column_name, factor] : factors)
    {
        auto it = estimate_results.find(column_name);
        if (it == estimate_results.end())
        {
            const PlainRanges non_null(Range::createWholeUniverseWithoutNull());
            const auto * est = get_estimator(column_name);
            it = estimate_results.emplace(
                column_name, est ? est->estimateRanges(non_null) : estimate_unknown_ranges(column_name, non_null)).first;
        }
        it->second.true_sel *= factor;
        /// A pattern that matches none or all of the values has an exact factor of 0 or 1. Any other factor is a default.
        if (factor != 0 && factor != 1)
            it->second.uses_default = true;
    }

    if (function == FUNCTION_AND)
    {
        /// `x IS NULL AND x IS NOT NULL` is a contradiction → selectivity = 0.
        /// Note: the previous explicit check for `x IS NULL AND (range on x)` is no longer
        /// needed — `applyAnd` over `Selectivity` reduces it to `true_sel = 0` automatically
        /// because range predicates have `true_sel = 0` on rows where the column is NULL.
        for (const auto & col : null_check_columns)
        {
            if (not_null_check_columns.contains(col))
            {
                /// A contradiction is zero whatever was absorbed alongside it.
                selectivity = Selectivity();
                return;
            }
        }
    }
    else if (function == FUNCTION_OR)
    {
        /// `x IS NULL OR x IS NOT NULL` is a tautology → selectivity = 1
        for (const auto & col : null_check_columns)
        {
            if (not_null_check_columns.contains(col))
            {
                selectivity = Selectivity(1, 0);
                if (had_absorbed)
                    selectivity = selectivity.applyAnd(absorbed);
                else if (absorbed.uses_default)
                    selectivity.uses_default = true;
                return;
            }
        }
    }

    for (const auto & column_name : null_check_columns)
    {
        Float64 cur_selectivity = default_cond_equal_factor;
        bool cur_uses_default = true;
        if (const auto * est = get_estimator(column_name))
        {
            cur_selectivity = est->stats->estimateIsNull();
            cur_uses_default = !est->stats->hasNullCount();
        }

        if (!estimate_results.contains(column_name))
        {
            estimate_results.emplace(column_name, Selectivity{cur_selectivity, 0});
        }
        else if (function == FUNCTION_AND)
        {
            /// `x IS NULL AND <other predicate on x>`: any non-IS-NULL predicate on the same
            /// column has `true_sel = 0` on NULL rows, so the AND's `true_sel` is 0. The NULL
            /// share is `P(x IS NULL)` — IS NULL is TRUE there but the range predicate is NULL,
            /// so the AND evaluates to NULL on those rows. Store this per-column result so the
            /// final cross-column AND keeps folding in predicates on other columns.
            estimate_results[column_name] = Selectivity(0, cur_selectivity);
        }
        else
        {
            Float64 is_true = std::min(1.0, estimate_results[column_name].true_sel + cur_selectivity);
            estimate_results[column_name] = Selectivity(is_true, 0, estimate_results[column_name].uses_default);
        }

        if (cur_uses_default)
            estimate_results[column_name].uses_default = true;
    }

    for (const auto & column_name : not_null_check_columns)
    {
        Float64 cur_selectivity = 1.0 - default_cond_equal_factor;
        bool cur_uses_default = true;
        if (const auto * est = get_estimator(column_name))
        {
            cur_selectivity = est->stats->estimateIsNotNull();
            cur_uses_default = !est->stats->hasNullCount();
        }

        if (!estimate_results.contains(column_name))
        {
            estimate_results.emplace(column_name, Selectivity{cur_selectivity, 0, cur_uses_default});
        }
        else if (function == FUNCTION_OR)
        {
            /// Under OR, `IS NOT NULL` dominates any range predicate on the same column,
            /// because non-NULL rows where the range is FALSE still satisfy IS NOT NULL.
            estimate_results[column_name].true_sel = cur_selectivity;
            estimate_results[column_name].uses_default = cur_uses_default;
        }
        else
        {
            /// Under AND, the range predicate already filters NULLs; the only effect of
            /// `IS NOT NULL` is to zero out the column's NULL share.
            estimate_results[column_name].null_sel = 0;
        }
    }

    if (function == FUNCTION_OR)
        selectivity = Selectivity();
    else
        selectivity = Selectivity(1, 0);
    for (const auto & estimate_result : estimate_results)
    {
        if (function == FUNCTION_OR)
            selectivity = selectivity.applyOr(estimate_result.second);
        else
            selectivity = selectivity.applyAnd(estimate_result.second);
    }

    /// Clamp to valid probability range. Selectivity can exceed [0, 1] when
    /// estimateRanges() sums individual range estimates that together exceed the
    /// total row count (e.g. IN with many values and over-counting statistics),
    /// or become NaN from floating-point edge cases.
    if (!std::isfinite(selectivity.true_sel))
    {
        selectivity.true_sel = default_unknown_cond_factor;
        selectivity.uses_default = true;
    }
    else
        selectivity.true_sel = std::max(0.0, std::min(1.0, selectivity.true_sel));

    /// Atoms absorbed by a conjunctive merge contribute no range, so they are applied here, after the
    /// ranges they were interleaved with have been merged and estimated together.
    if (had_absorbed)
        selectivity = selectivity.applyAnd(absorbed);
    else if (absorbed.uses_default)
        selectivity.uses_default = true;
}

}

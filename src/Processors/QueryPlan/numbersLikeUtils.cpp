#include <Processors/QueryPlan/numbersLikeUtils.h>

#include <algorithm>
#include <limits>

#include <base/arithmeticOverflow.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionContainsArrayJoin.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/SizeLimits.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/MergeTree/KeyCondition.h>

namespace DB
{

namespace Setting
{
extern const SettingsUInt64 max_rows_to_read;
extern const SettingsUInt64 max_rows_to_read_leaf;
extern const SettingsOverflowMode read_overflow_mode;
extern const SettingsOverflowMode read_overflow_mode_leaf;
}

namespace ErrorCodes
{
extern const int TOO_MANY_ROWS;
}

namespace NumbersLikeUtils
{

/// A comparison with `DateTime64` can leave a `Decimal64` bound in the key condition.
/// The numbers and primes sources read `UInt64` bounds after intersecting with their domain.
static void normalizeDateTime64Bound(FieldRef & bound, bool & included, bool is_left)
{
    if (bound.getType() != Field::Types::Decimal64)
        return;

    const auto & decimal = bound.safeGet<DecimalField<Decimal64>>();
    const Int64 value = decimal.getValue().value;
    if (value < 0)
        return; /// Negative bounds cannot survive intersection with the unsigned domain.

    /// For integer keys both lower bounds at 5.5 mean > 5, and both upper bounds mean <= 5.
    const Int64 multiplier = decimal.getScaleMultiplier().value;
    if (value % multiplier != 0)
        included = !is_left;
    bound = FieldRef(static_cast<UInt64>(value / multiplier));
}

ExtractedRanges extractRanges(const KeyCondition & condition)
{
    ExtractedRanges result;

    if (condition.extractPlainRanges(result.ranges))
        result.kind = ExtractedRanges::Kind::ExactRanges;
    else
        result.ranges = condition.extractBounds();

    for (auto & range : result.ranges)
    {
        normalizeDateTime64Bound(range.left, range.left_included, true);
        normalizeDateTime64Bound(range.right, range.right_included, false);
        range.shrinkToIncludedIfPossible();
    }
    return result;
}

void applyQueryLimit(std::optional<UInt64> & effective_limit, const std::optional<size_t> & query_limit)
{
    if (!query_limit)
        return;

    const UInt64 query_limit_64 = static_cast<UInt64>(*query_limit);
    effective_limit = std::min(effective_limit.value_or(query_limit_64), query_limit_64);
}

void addNullSource(Pipe & pipe, SharedHeader header)
{
    pipe.addSource(std::make_shared<NullSource>(std::move(header)));
}

namespace
{

bool shouldPushdownLimit(const SelectQueryInfo & query_info, const InterpreterSelectQuery::LimitInfo & lim_info)
{
    /// Reject negative, fractional, and zero limits for pushdown, and limits whose
    /// `limit_length + limit_offset` does not fit in `UInt64`, leaving no representable bound.
    if (lim_info.is_limit_length_negative
        || lim_info.fractional_limit > 0
        || lim_info.fractional_offset > 0
        || lim_info.limit_length == 0
        || lim_info.limit_length > std::numeric_limits<UInt64>::max() - lim_info.limit_offset)
        return false;

    chassert(query_info.query);

    const auto & query = query_info.query->as<ASTSelectQuery &>();

    /// `arrayJoin` (function or `ARRAY JOIN` clause) changes row cardinality after the
    /// source has run. Pushing the outer `LIMIT` into the source would truncate input
    /// rows BEFORE expansion, silently dropping output rows when arrays are empty or
    /// producing wrong rows when arrays expand. See issue #82279 and the sibling guards
    /// in the query-plan optimizer passes (`liftUpFunctions`, `optimizeLazyMaterialization`,
    /// `optimizeTopK`, `topKThroughJoin`, `pushLimitByIntoSort`,
    /// `optimizePrimaryKeyConditionAndLimit`).
    ///
    /// The `arrayJoin` function call appears in the SELECT clause, while the `ARRAY JOIN`
    /// clause is a separate element of the TABLES list, checked below (the clause itself is
    /// already an array-join operation, regardless of what its expressions contain).
    /// Both forms must reject pushdown.
    /// The function may sit in any clause, e.g. only in WHERE through a WITH alias, and still multiply the rows.
    ///
    /// The whole query is walked on purpose, and the walk is deliberately not narrowed to the
    /// definitions an alias substitution can still reach. Under the old analyzer a top-level
    /// `WITH arrayJoin(...) AS unused` survives into this AST even when nothing references it,
    /// so such a query is classified as row-expanding although it expands nothing. That costs no
    /// behaviour: the verdict is consumed only through `getLimitFromQueryInfo`, whose only readers
    /// are the `limit` hint of `ReadFromSystemNumbersStep` and `ReadFromSystemPrimesStep`, and the
    /// outer `LIMIT` still reaches those sources through the plan. Refusing the hint therefore
    /// cannot make a bounded query read more rows, while a missed `arrayJoin` would be a
    /// correctness bug - so the asymmetry is resolved in favour of the conservative answer.
    /// `05183_unreferenced_with_array_join_limit_pushdown` pins the user-visible half of this.
    /// `expressionContainsArrayJoin` resolves the function name to its canonical one, so the
    /// case-insensitive `unnest` alias is caught even when `normalize_function_names` is disabled,
    /// and it also descends into the bodies of SQL UDFs.
    if (expressionContainsArrayJoin(query_info.query))
        return false;

    /// With a `JOIN` the outer `LIMIT` counts joined rows, not rows of this source: an `INNER` join
    /// (or any join that filters) can drop the first rows of the source, so stopping it after
    /// `limit + offset` rows loses the rows that would have matched later. The source may sit on
    /// either side of the join, and a comma join is represented as a join as well.
    /// Every `JOIN` and `ARRAY JOIN` clause is a separate element of the TABLES list.
    if (query.tables() && query.tables()->children.size() > 1)
        return false;

    /// Just ignore some minor cases, such as:
    ///     select * from system.numbers order by number asc limit 10
    return !query.distinct
        && !query.limitBy()
        && !query_info.has_order_by
        && !query_info.need_aggregate
        /// For the analyzer, window will be deleted from AST, so we should not use query.window()
        && !query_info.has_window
        && !query_info.additional_filter_ast
        && !query.limit_with_ties
        && !query.limitAfter()
        && !query.limitUntil();
}

}

std::optional<size_t> getLimitFromQueryInfo(const SelectQueryInfo & query_info, const ContextPtr & context)
{
    if (!query_info.query)
        return {};

    const auto lim_info = InterpreterSelectQuery::getLimitLengthAndOffset(query_info.query->as<ASTSelectQuery &>(), context);

    if (!shouldPushdownLimit(query_info, lim_info))
        return {};

    /// The OFFSET is applied on top of the rows this source generates, so it has to generate
    /// `length + offset` of them. When that sum does not fit into `UInt64` the source is simply
    /// unbounded: without this check the addition wraps around and, for
    /// `LIMIT 18446744073709551615 OFFSET 1`, asks the source for zero rows.
    UInt64 limit_with_offset = 0;
    if (common::addOverflow(lim_info.limit_length, lim_info.limit_offset, limit_with_offset))
        return {};

    return limit_with_offset;
}

void checkLimits(const Context & context, size_t rows)
{
    const auto & settings = context.getSettingsRef();
    if (settings[Setting::read_overflow_mode] == OverflowMode::THROW && settings[Setting::max_rows_to_read])
    {
        const auto limits = SizeLimits(settings[Setting::max_rows_to_read], 0, settings[Setting::read_overflow_mode]);
        limits.check(rows, 0, "rows (controlled by 'max_rows_to_read' setting)", ErrorCodes::TOO_MANY_ROWS);
    }

    if (context.getClientInfo().distributed_depth > 0
        && settings[Setting::read_overflow_mode_leaf] == OverflowMode::THROW && settings[Setting::max_rows_to_read_leaf])
    {
        const auto leaf_limits = SizeLimits(settings[Setting::max_rows_to_read_leaf], 0, settings[Setting::read_overflow_mode_leaf]);
        leaf_limits.check(rows, 0, "rows (controlled by 'max_rows_to_read_leaf' setting)", ErrorCodes::TOO_MANY_ROWS);
    }
}

}

}

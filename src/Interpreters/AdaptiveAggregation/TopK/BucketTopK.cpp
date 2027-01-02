#include <Interpreters/AdaptiveAggregation/TopK/BucketTopK.h>

#include <algorithm>
#include <limits>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveMissBatch.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKAvg.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>
#include <Interpreters/AggregateDescription.h>

namespace DB
{

namespace
{

bool isNarrowIntegerType(const DataTypePtr & type)
{
    const WhichDataType which(type);
    return which.isNativeInteger() && type->getSizeOfValueInMemory() <= 4;
}

/// A NULL value adds nothing to a sum, and a NULL condition is false.
void fillSumArgument(TypeIndex type, const IColumn & column, const UInt32 * rows, size_t size, PaddedPODArray<Int64> & images)
{
    const ColumnPtr full = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    const auto * nullable = typeid_cast<const ColumnNullable *>(full.get());
    images.resize(size);
    fillOrderedImages(type, nullable ? nullable->getNestedColumn() : *full, rows, size, images.data());
    if (const auto * is_null = nullable ? nullable->tryGetNullMapColumn() : nullptr)
        for (size_t i = 0; i < size; ++i)
            if (is_null->getData()[rows[i]])
                images[i] = 0;
}

}

BucketTopK::Kind BucketTopK::rankOf(const AggregateDescription & aggregate, bool ascending, bool nulls_last)
{
    if (!aggregate.parameters.empty())
        return Kind::Result;

    /// The number of rows bounds both forms of `count` and the exact distinct count, including
    /// `uniqExactIf` over the rows its condition admits. An approximate `uniq` estimate or a
    /// combinator that takes several values from a row, such as `-Array`, could exceed that bound.
    const auto & function = *aggregate.function;
    const String name = function.getName();
    if (name == "count" || ((name == "uniqExact" || name == "uniqExactIf") && WhichDataType(function.getResultType()).isUInt64()))
        return Kind::Count;

    const auto & arguments = function.getArgumentTypes();
    auto nested = function.getNestedFunction();
    if (name == "avg" || name == (ascending ? "min" : "max"))
    {
        /// A `Nullable` argument adds the `Null` combinator. Rank keys put NULLs and NaNs last.
        if (arguments.size() != 1)
            return Kind::Result;
        if (arguments.front()->isNullable())
        {
            if (!nulls_last || !function.getResultType()->isNullable() || !nested || nested->getName() != name || nested->getNestedFunction())
                return Kind::Result;
        }
        else if (canContainNull(*arguments.front()) || nested)
            return Kind::Result;

        if (name == "avg")
        {
            const auto type = removeNullable(arguments.front())->getTypeId();
            return AdaptiveTopKAvg::supports(type) && (nulls_last || !WhichDataType(type).isFloat()) ? Kind::Avg : Kind::Result;
        }

        /// Floating-point extrema have no such key because their merge ignores NaNs.
        return isRowSelectionOrderingType(removeNullable(function.getResultType())->getTypeId()) ? Kind::Extremum : Kind::Result;
    }

    /// A descending `sum` or `sumIf` of an integer up to 32 bits adds at most one counter's
    /// worth of magnitude per row. A `countIf` adds one for each true condition.
    const bool count_if = name == "countIf";
    if (ascending || (name != "sum" && !count_if && name != "sumIf"))
        return Kind::Result;
    if (std::ranges::any_of(arguments, [](const DataTypePtr & type) { return canContainNull(*type) && !type->isNullable(); }))
        return Kind::Result;
    if (function.getResultType()->isNullable() && !nulls_last)
        return Kind::Result;

    /// The `Null` combinator wraps a function with a `Nullable` argument, and the `If` combinator
    /// wraps the `sum` or `count`.
    if (nested && nested->getName() == name)
        nested = nested->getNestedFunction();
    if (name == "sum")
        return arguments.size() == 1 && !nested && isNarrowIntegerType(removeNullable(arguments.front())) ? Kind::Sum : Kind::Result;
    if (!nested || nested->getNestedFunction() || nested->getName() != (count_if ? "count" : "sum")
        || arguments.size() != (count_if ? 1 : 2) || !WhichDataType(removeNullable(arguments.back())).isUInt8())
        return Kind::Result;
    if (count_if)
        return Kind::CountIf;
    return isNarrowIntegerType(removeNullable(arguments.front())) ? Kind::SumIf : Kind::Result;
}

BucketTopK BucketTopK::forAggregate(
    size_t limit,
    size_t index,
    const AggregateDescription & aggregate,
    const SortColumnDescription & sort,
    std::optional<HavingBound> having,
    Ties ties)
{
    BucketTopK selection;
    selection.kind = rankOf(aggregate, sort.direction > 0, sort.nulls_direction == sort.direction);
    const auto & function = *aggregate.function;
    const auto & type = function.getResultType();
    if (!selection.isCount() && (sort.collator || !type->isComparable()))
        return {};

    selection.limit = limit;
    selection.ties = ties;
    selection.aggregate_index = index;
    selection.direction = sort.direction;
    selection.nulls_direction = sort.nulls_direction;
    if (selection.hasRank() && !selection.isCount())
    {
        selection.result_type = removeNullable(type)->getTypeId();
        selection.nullable_result = type->isNullable();
        selection.argument_type = removeNullable(function.getArgumentTypes().front())->getTypeId();
        selection.signed_sum = (selection.kind == Kind::Sum || selection.kind == Kind::SumIf) && selection.result_type == TypeIndex::Int64;
    }

    if (having && selection.hasRank())
    {
        /// Move a strict cutoff one rank inward. At an endpoint keep the tie for `HAVING` to
        /// reject so the key cannot wrap. Only ascending counts use smaller ranks for better values.
        UInt64 cutoff = selection.rank(*having->value);
        if (having->strict)
        {
            if (selection.rankAscending() && cutoff > 0)
                --cutoff;
            else if (!selection.rankAscending() && cutoff < std::numeric_limits<UInt64>::max())
                ++cutoff;
        }
        selection.having_rank = cutoff;
    }
    selection.having = std::move(having);
    return selection;
}

size_t BucketTopK::candidateLimit(size_t groups) const
{
    /// Allow another K groups for small buckets. Beyond that, picking and buffering ties pays
    /// while most groups still lose. Cap the extra space even for a very large bucket.
    constexpr size_t max_buffered_ties = 4096;
    return keepsTies() ? limit + std::max(limit, std::min(groups / 4, max_buffered_ties)) : limit;
}

bool BucketTopK::selectsBestGroups(size_t groups) const
{
    if (isCount())
        return groups != 0;

    /// Finalizing a value for each group pays for small limits or when few groups survive.
    constexpr size_t any_bucket_limit = 50;
    constexpr size_t min_groups_per_row = 64;
    return limit && groups > limit && (limit <= any_bucket_limit || groups >= min_groups_per_row * limit);
}

PaddedPODArray<size_t> BucketTopK::bestResultRows(const IColumn & results) const
{
    chassert(limit && results.size() > limit);
    const auto sort_direction
        = direction == -1 ? IColumn::PermutationSortDirection::Descending : IColumn::PermutationSortDirection::Ascending;
    IColumn::Permutation best;
    size_t keep = limit;
    if (keepsTies())
    {
        /// As in `sortBlock`, extend the sorted prefix through the equal range that crosses K.
        /// A trailing range of NULLs can start beyond the cutoff.
        best.resize(results.size());
        iota(best.data(), best.size(), size_t{0});
        EqualRanges ranges;
        ranges.emplace_back(0, best.size());
        results.updatePermutation(sort_direction, IColumn::PermutationSortStability::Unstable, limit, nulls_direction, best, ranges);
        while (!ranges.empty() && ranges.back().from >= limit)
            ranges.pop_back();
        if (!ranges.empty())
            keep = std::max(limit, ranges.back().to);
    }
    else
        results.getPermutation(sort_direction, IColumn::PermutationSortStability::Unstable, limit, nulls_direction, best);
    best.resize(keep);
    return best;
}

BucketTopK::Bound BucketTopK::bound() const
{
    chassert(hasRank());
    if (isCount())
        return Bound::Count;
    if (isExtremum() || isAverage())
        return Bound::Maximum;
    return signed_sum ? Bound::SignedSum : Bound::UnsignedSum;
}

UInt64 BucketTopK::sumMagnitude(UInt64 key, const IColumn & results, size_t row) const
{
    if (nullable_result && key == 0 && results.isNullAt(row))
        return 0;
    return adaptiveSumMagnitudeOfKey(key, /*signed_keys=*/true);
}

UInt64 BucketTopK::rank(const IColumn & result) const
{
    if (isCount())
        return assert_cast<const ColumnUInt64 &>(result).getData().front();

    const IColumn * values = &result;
    if (nullable_result)
    {
        const auto & nullable = assert_cast<const ColumnNullable &>(result);
        if (nullable.isNullAt(0))
            return 0;
        values = &nullable.getNestedColumn();
    }
    if (isNumericAverage())
        return AdaptiveTopKAvg::rankKey(assert_cast<const ColumnFloat64 &>(*values).getData()[0], direction > 0);
    return integerKey(orderedImageAt(result_type, *values, 0));
}

std::span<const UInt64> BucketTopK::ranks(const IColumn & results, PaddedPODArray<UInt64> & keys) const
{
    if (isCount())
        return assert_cast<const ColumnUInt64 &>(results).getData();
    keys.resize(results.size());
    fillKeys(results, nullptr, keys.size(), keys.data());
    return {keys.data(), keys.size()};
}

void BucketTopK::fillKeys(const IColumn & column, const UInt32 * rows, size_t size, UInt64 * keys) const
{
    ColumnPtr full;
    const IColumn * values = &column;
    const ColumnUInt8 * null_map = nullptr;
    if (nullable_result)
    {
        full = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        const auto & nullable = assert_cast<const ColumnNullable &>(*full);
        values = &nullable.getNestedColumn();
        null_map = nullable.tryGetNullMapColumn();
    }

    /// Numeric averages compare as `Float64`. Dates, times and intervals use the ordered integer
    /// images of `min` and `max` for both arguments and results.
    if (isNumericAverage())
    {
        chassert(!rows);
        AdaptiveTopKAvg::fillResultKeys(*values, size, keys, direction > 0);
    }
    else
    {
        auto * images = reinterpret_cast<Int64 *>(keys);
        fillOrderedImages(result_type, *values, rows, size, images);
        for (size_t i = 0; i < size; ++i)
            keys[i] = integerKey(images[i]);
    }
    if (null_map)
    {
        const auto & is_null = null_map->getData();
        for (size_t i = 0; i < size; ++i)
            if (is_null[rows ? rows[i] : i])
                keys[i] = 0;
    }
}

void BucketTopK::addToBins(
    const Columns & columns,
    const ColumnNumbers & positions,
    const AdaptiveMissBatch & misses,
    size_t slot,
    AdaptiveTopKBins & bins,
    Scratch & scratch) const
{
    const size_t total = misses.size();
    const UInt64 * hashes = misses.getHashes().data();
    const IColumn & argument = *columns[positions.front()];
    if (isNumericAverage())
    {
        AdaptiveTopKAvg::addToBins(argument_type, argument, misses, bins, direction > 0);
        return;
    }

    const UInt32 * rows = misses.slotRows(slot);
    if (isExtremum() || isAverage())
    {
        scratch.keys.resize(total);
        fillKeys(argument, rows, total, scratch.keys.data());
        for (size_t i = 0; i < total; ++i)
            bins.addExtreme(hashes[i], scratch.keys[i]);
        return;
    }

    if (bins.positiveSumsGivenUp())
        return;
    chassert(!misses.hasMultiplicities());
    if (kind != Kind::CountIf)
        fillSumArgument(argument_type, argument, rows, total, scratch.values);
    if (kind != Kind::Sum)
        fillSumArgument(TypeIndex::UInt8, *columns[positions.back()], rows, total, scratch.conditions);

    const auto add = [&](size_t i, Int64 value)
    {
        if (value)
            bins.addSum(hashes[i], adaptiveSumMagnitude(value));
    };
    if (kind == Kind::Sum)
    {
        for (size_t i = 0; i < total; ++i)
            add(i, scratch.values[i]);
    }
    else if (kind == Kind::CountIf)
    {
        for (size_t i = 0; i < total; ++i)
            add(i, scratch.conditions[i] != 0);
    }
    else
    {
        chassert(kind == Kind::SumIf);
        for (size_t i = 0; i < total; ++i)
            add(i, scratch.conditions[i] != 0 ? scratch.values[i] : 0);
    }
    bins.countPositiveSumRecords(total, having_rank.value_or(0), signed_sum);
}

}

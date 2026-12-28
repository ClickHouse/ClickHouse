
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnIndex.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/PODArray.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int ARGUMENT_OUT_OF_BOUND;
extern const int FAULT_INJECTED;
extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
extern const char aggregator_merge_batch_throw[];
}

namespace
{

/// The choice of this number is arbitrary; it is the per-level limit of -Resample.
constexpr size_t max_zero_sized_nested_states = 1048576;

}

DataTypePtr IAggregateFunction::getStateType() const
{
    return make_intrusive<DataTypeAggregateFunction>(shared_from_this(), argument_types, parameters);
}

DataTypePtr IAggregateFunction::getStateTypeWithVersionOf(const IAggregateFunction & nested) const
{
    std::optional<size_t> version;
    /// The state type has to be held in a named variable: `getStateType` returns a fresh
    /// `DataTypePtr` by value, and a temporary would be destroyed at the end of the full
    /// expression, leaving `nested_state` dangling.
    const DataTypePtr nested_state_type = nested.getStateType();
    if (const auto * nested_state = typeid_cast<const DataTypeAggregateFunction *>(nested_state_type.get()))
        version = nested_state->getVersionIfExplicit();
    return make_intrusive<DataTypeAggregateFunction>(shared_from_this(), argument_types, parameters, version);
}

DataTypePtr IAggregateFunction::getNormalizedStateType() const
{
    DataTypes normalized_argument_types;
    normalized_argument_types.reserve(argument_types.size());
    for (const auto & arg : argument_types)
        normalized_argument_types.emplace_back(arg->getNormalizedType());
    return make_intrusive<DataTypeAggregateFunction>(shared_from_this(), normalized_argument_types, parameters);
}

String IAggregateFunction::getDescription() const
{
    String description;

    description += getName();

    description += '(';

    for (const auto & parameter : parameters)
    {
        description += parameter.dump();
        description += ", ";
    }

    if (!parameters.empty())
    {
        description.pop_back();
        description.pop_back();
    }

    description += ')';

    description += '(';

    for (const auto & argument_type : argument_types)
    {
        description += argument_type->getName();
        description += ", ";
    }

    if (!argument_types.empty())
    {
        description.pop_back();
        description.pop_back();
    }

    description += ')';

    return description;
}

bool IAggregateFunction::haveEqualArgumentTypes(const IAggregateFunction & rhs) const
{
    return std::equal(
        argument_types.begin(),
        argument_types.end(),
        rhs.argument_types.begin(),
        rhs.argument_types.end(),
        [](const auto & t1, const auto & t2) { return t1->equals(*t2); });
}

thread_local constinit bool IAggregateFunction::NestedStatesScope::active = false;
thread_local constinit size_t IAggregateFunction::NestedStatesScope::zero_sized_states = 0;

void IAggregateFunction::NestedStatesScope::addZeroSizedStates(size_t count, const IAggregateFunction & function)
{
    if (common::addOverflow(zero_sized_states, count, zero_sized_states) || zero_sized_states > max_zero_sized_nested_states)
        throw Exception(
            ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "Too many states of aggregate function {} that occupy no memory would be created at once, the maximum is {}",
            function.getName(),
            max_zero_sized_nested_states);
}

void IAggregateFunction::createNestedStates(AggregateDataPtr __restrict place, size_t count, size_t stride) const
{
    NestedStatesScope scope;
    if (stride == 0)
        scope.addZeroSizedStates(count, *this);

    size_t i = 0;
    try
    {
        for (; i < count; ++i)
            create(place + i * stride);
    }
    catch (...)
    {
        for (size_t j = 0; j < i; ++j)
            destroy(place + j * stride);
        throw;
    }
}

DataTypePtr IAggregateFunction::getReturnTypeToPredict() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Prediction is not supported for {}", getName());
}

bool IAggregateFunction::haveSameStateRepresentation(const IAggregateFunction & rhs) const
{
    const auto & lhs_base = getBaseAggregateFunctionWithSameStateRepresentation();
    const auto & rhs_base = rhs.getBaseAggregateFunctionWithSameStateRepresentation();

    return lhs_base.haveSameStateRepresentationImpl(rhs_base);
}

bool IAggregateFunction::haveSameStateRepresentationImpl(const IAggregateFunction & rhs) const
{
    return getStateType()->equals(*rhs.getStateType());
}

void IAggregateFunction::parallelizeMergePrepare(
    AggregateDataPtrs & /*places*/, ThreadPool & /*thread_pool*/, std::atomic<bool> & /*is_cancelled*/) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "parallelizeMergePrepare() with thread pool parameter isn't implemented for {} ", getName());
}

char * IAggregateFunction::serializeToMemory(ConstAggregateDataPtr __restrict, char *, std::optional<size_t>) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeToMemory is not implemented for {}, it reported no serialized size bound", getName());
}

bool IAggregateFunction::intersect(AggregateDataPtr __restrict /*place*/, ConstAggregateDataPtr /*rhs*/, Arena * /*arena*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Aggregate function {} does not support the intersection of states", getName());
}

void IAggregateFunction::setSumAndCount(AggregateDataPtr __restrict /*place*/, const Field & /*sum*/, UInt64 /*count*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method setSumAndCount is not implemented for {}", getName());
}

void IAggregateFunction::mergeImpl(
    AggregateDataPtr __restrict /*place*/,
    ConstAggregateDataPtr /*rhs*/,
    ThreadPool & /*thread_pool*/,
    std::atomic<bool> & /*is_cancelled*/,
    Arena * /*arena*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "merge() with thread pool parameter isn't implemented for {} ", getName());
}

void IAggregateFunction::parallelizeMergeMulti(
    AggregateDataPtrs & places,
    ThreadPool & thread_pool,
    std::atomic<bool> & is_cancelled,
    Arena * arena) const
{
    /// Default: fall back to pairwise parallel merge.
    for (size_t i = 1; i < places.size(); ++i)
    {
        if (is_cancelled.load(std::memory_order_seq_cst))
            return;
        merge(places[0], places[i], thread_pool, is_cancelled, arena);
    }
}

void IAggregateFunction::mergeAndDestroyBatchOrDefer(
    AggregateDataPtr * dst_places,
    AggregateDataPtr * rhs_places,
    size_t size,
    size_t offset,
    PaddedPODArray<AggregateDataPtr> & deferred_dst,
    PaddedPODArray<AggregateDataPtr> & deferred_src,
    Arena * arena) const
{
    /// The caller has already detached the source states from their hash table, so a pair that is neither
    /// merged nor recorded in `deferred_*` would leak. Reserve the slots for the deferred pairs before
    /// anything is merged, so that recording a pair cannot throw. The destinations of a batch are distinct
    /// and a merge changes only its own destination, so the decisions below do not change in the loop.
    /// If something throws, the source states that are neither destroyed nor recorded yet are destroyed here.
    size_t i = 0;
    try
    {
        size_t num_large = 0;
        for (size_t j = 0; j < size; ++j)
            num_large += isLargeMergePair(dst_places[j] + offset, rhs_places[j] + offset);
        if (num_large)
        {
            deferred_dst.reserve(deferred_dst.size() + num_large);
            deferred_src.reserve(deferred_src.size() + num_large);
        }

        for (; i < size; ++i)
        {
            chassert(!isSelfMerge(dst_places[i] + offset, rhs_places[i] + offset),
                     "IAggregateFunction::mergeAndDestroyBatchOrDefer called with the same source and destination state");
            if (isLargeMergePair(dst_places[i] + offset, rhs_places[i] + offset))
            {
                chassert(deferred_dst.size() < deferred_dst.capacity() && deferred_src.size() < deferred_src.capacity());
                deferred_dst.push_back(dst_places[i] + offset);
                deferred_src.push_back(rhs_places[i] + offset);
                continue;
            }

            mergeImpl(dst_places[i] + offset, rhs_places[i] + offset, arena);
            destroy(rhs_places[i] + offset);
        }
    }
    catch (...)
    {
        for (; i < size; ++i)
            destroy(rhs_places[i] + offset);
        throw;
    }
}

void IAggregateFunction::mergeBatchOrDefer(
    size_t row_begin,
    size_t row_end,
    AggregateDataPtr * places,
    size_t place_offset,
    const AggregateDataPtr * rhs,
    PaddedPODArray<AggregateDataPtr> & deferred_dst,
    PaddedPODArray<AggregateDataPtr> & deferred_src,
    Arena * arena) const
{
    for (size_t i = row_begin; i < row_end; ++i)
    {
        if (!places[i])
            continue;

        chassert(!isSelfMerge(places[i] + place_offset, rhs[i]),
                 "IAggregateFunction::mergeBatchOrDefer called with the same source and destination state");
        if (isLargeMergePair(places[i] + place_offset, rhs[i]))
        {
            deferred_dst.push_back(places[i] + place_offset);
            deferred_src.push_back(rhs[i]);
            continue;
        }

        mergeImpl(places[i] + place_offset, rhs[i], arena);
    }
}

void IAggregateFunction::injectMergeBatchFault()
{
    fiu_do_on(FailPoints::aggregator_merge_batch_throw,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault in the batch merge of aggregate function states");
    });
}

void IAggregateFunction::insertMergeResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const
{
    if (isState())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED, "Function {} is marked as State but method insertMergeResultInto is not implemented", getName());

    insertResultInto(place, to, arena);
}

void IAggregateFunction::insertMergeResultIntoBatch(const AggregateDataPtr * places, size_t size, IColumn & to, Arena * arena) const
{
    for (size_t i = 0; i < size; ++i)
        insertMergeResultInto(places[i], to, arena);
}

/// Resolve the add function once per batch so all aggregates share the loop for each index width.
void IAggregateFunction::addBatchIndexed(
    size_t row_begin,
    size_t row_end,
    AggregateDataPtr * places,
    size_t place_offset,
    const IColumn ** columns,
    const ColumnIndex & value_indexes,
    Arena * arena) const
{
    const auto add_one = getAddressOfAddFunction();
    const bool skips_repeats = getRowSelection().ignoresRepeatedRows();

    /// With positions `[2, 0, 2]`, the last row can skip updating `min` only if its group already
    /// received position 2. Remember the last group per position when there are at least twice as
    /// many rows as stored values. Otherwise, check only consecutive rows.
    if (skips_repeats && columns[0]->size() <= (row_end - row_begin) / 2)
    {
        PaddedPODArray<AggregateDataPtr> last_group(columns[0]->size(), nullptr);
        value_indexes.visitIndexes([&](const auto & indexes)
        {
            for (size_t i = row_begin; i < row_end; ++i)
            {
                auto * const place = places[i];
                if (!place)
                    continue;
                const size_t position = indexes[i];
                auto & last = last_group[position];
                if (last == place)
                    continue;
                last = place;
                add_one(this, place + place_offset, columns, position, arena);
            }
        });
        return;
    }

    value_indexes.visitIndexes([&](const auto & indexes)
    {
        for (size_t i = row_begin; i < row_end; ++i)
        {
            /// Consecutive rows can reuse a value but belong to different groups.
            if (!places[i] || (skips_repeats && i > row_begin && places[i] == places[i - 1] && indexes[i] == indexes[i - 1]))
                continue;
            add_one(this, places[i] + place_offset, columns, indexes[i], arena);
        }
    });
}

void IAggregateFunction::addBatchIndexedSinglePlace(
    size_t row_begin,
    size_t row_end,
    AggregateDataPtr __restrict place,
    const IColumn ** columns,
    const ColumnIndex & value_indexes,
    Arena * arena) const
{
    const auto add_one = getAddressOfAddFunction();
    const auto selection = getRowSelection();
    if (selection.kind == AggregateFunctionRowSelection::Kind::AnyRow && row_begin < row_end)
    {
        add_one(this, place, columns, value_indexes.getIndexAt(row_begin), arena);
        return;
    }

    const bool skips_repeats = selection.ignoresRepeatedRows();
    value_indexes.visitIndexes([&](const auto & indexes)
    {
        for (size_t i = row_begin; i < row_end; ++i)
        {
            if (skips_repeats && i > row_begin && indexes[i] == indexes[i - 1])
                continue;
            add_one(this, place, columns, indexes[i], arena);
        }
    });
}

void IAggregateFunction::addBatchSparseSinglePlace(
    size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena * arena) const
{
    const auto & column_sparse = assert_cast<const ColumnSparse &>(*columns[0]);
    const auto * values = &column_sparse.getValuesColumn();
    const auto & offsets = column_sparse.getOffsetsData();

    auto from = std::lower_bound(offsets.begin(), offsets.end(), row_begin) - offsets.begin() + 1;
    auto to = std::lower_bound(offsets.begin(), offsets.end(), row_end) - offsets.begin() + 1;

    size_t num_defaults = (row_end - row_begin) - (to - from);
    if (from < to)
        addBatchSinglePlace(from, to, place, &values, arena, -1);
    if (num_defaults > 0)
        addManyDefaults(place, &values, num_defaults, arena);
}

void IAggregateFunction::addBatchLookupTable8(
    size_t /* row_begin */,
    size_t /* row_end */,
    AggregateDataPtr * /* places */,
    size_t /* place_offset */,
    std::function<void(AggregateDataPtr &)> /* init */,
    const UInt8 * /* key */,
    const IColumn ** /* columns */,
    Arena * /* arena */) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Aggregate function {} has no method `addBatchLookupTable8`", getName());
}

void IAggregateFunction::predictValues(
    ConstAggregateDataPtr __restrict /* place */,
    IColumn & /*to*/,
    const ColumnsWithTypeAndName & /*arguments*/,
    size_t /*offset*/,
    size_t /*limit*/,
    ContextPtr /*context*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method predictValues is not supported for {}", getName());
}

void IAggregateFunction::compileCreate(llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_ptr*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
}

void IAggregateFunction::compileAdd(
    llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_ptr*/, const ValuesWithType & /*arguments*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
}

void IAggregateFunction::compileMerge(
    llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_dst_ptr*/, llvm::Value * /*aggregate_data_src_ptr*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
}

llvm::Value * IAggregateFunction::compileGetResult(llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_ptr*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
}

}

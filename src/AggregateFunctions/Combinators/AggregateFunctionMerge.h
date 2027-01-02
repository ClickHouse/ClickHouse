#pragma once

#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}


/** Not an aggregate function, but an adapter of aggregate functions,
  * Aggregate functions with the `Merge` suffix accept `DataTypeAggregateFunction` as an argument
  * (state of the aggregate function obtained earlier using the aggregate function with the `State` suffix)
  * and combine them with aggregation.
  *
  * It also implements the aggregate function `merge`, which takes the nested function from the type of its argument
  * instead of its own name: `merge(state)` is `sumMerge(state)` for a state of type `AggregateFunction(sum, UInt64)`.
  */

class AggregateFunctionMerge final : public IAggregateFunctionHelper<AggregateFunctionMerge>
{
public:
    /// How the function is named, and so how it is created again from its name and the types of its arguments
    /// (see `DataTypeAggregateFunction`, which is the type of the intermediate states of this function).
    enum class Kind : uint8_t
    {
        /// `sumMerge`: the name of the nested function with the `Merge` suffix.
        Combinator,
        /// `merge`: the nested function is the function of the argument type.
        Function,
    };

private:
    AggregateFunctionPtr nested_func;
    Kind kind;

public:
    AggregateFunctionMerge(
        const AggregateFunctionPtr & nested_, const DataTypePtr & argument, const Array & params_, Kind kind_ = Kind::Combinator)
        : IAggregateFunctionHelper<AggregateFunctionMerge>({argument}, params_, createResultType(nested_))
        , nested_func(nested_)
        , kind(kind_)
    {
        const DataTypeAggregateFunction * data_type = typeid_cast<const DataTypeAggregateFunction *>(argument.get());

        if (!data_type || !nested_func->haveSameStateRepresentation(*data_type->getFunction()))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument for aggregate function {}, "
                            "expected {} or equivalent type", argument->getName(), getName(), getStateType()->getName());
    }

    String getName() const override
    {
        if (kind == Kind::Function)
            return "merge";
        return nested_func->getName() + "Merge";
    }

    static DataTypePtr createResultType(const AggregateFunctionPtr & nested_)
    {
        return nested_->getResultType();
    }

    const IAggregateFunction & getBaseAggregateFunctionWithSameStateRepresentation() const override
    {
        return nested_func->getBaseAggregateFunctionWithSameStateRepresentation();
    }

    /// Merging states only combines what the states already hold, it does not do what the settings may forbid
    /// (e.g. `estimateCompressionRatioMerge` only adds byte counters and never runs the codec).
    void checkAllowedBySettings(const Settings & /*settings*/) const override
    {
    }

    /// The state is the state of the nested function.
    [[nodiscard]] bool canIntersect() const override { return nested_func->canIntersect(); }

    bool intersect(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        return nested_func->intersect(place, rhs, arena);
    }

    bool isVersioned() const override
    {
        return nested_func->isVersioned();
    }

    /** `Merge` was the one combinator that forwarded `isVersioned` and `getDefaultVersion` but not
      * this, so it answered the base class's `0` for every revision while claiming to be versioned.
      * No shape of `...MergeState...` was found where that is observable - the state type carries
      * the version through the chain on its own, and a round trip of `uniqMergeState` /
      * `uniqMergeStateIf` over `remote()` was verified to announce `AggregateFunction(1, uniq, ...)`
      * and to write a byte-identical payload either way - but a function that reports a version
      * independent of the revision it is asked about is a trap for the next caller of it.
      */
    size_t getVersionFromRevision(size_t revision) const override
    {
        /// Older servers write `-Merge` states at version 0 and do not announce it.
        if (revision < DBMS_MIN_REVISION_WITH_MERGE_COMBINATOR_STATE_VERSION)
            return 0;
        return nested_func->getVersionFromRevision(revision);
    }

    size_t getDefaultVersion() const override
    {
        return nested_func->getDefaultVersion();
    }

    DataTypePtr getStateType() const override
    {
        return nested_func->getStateType();
    }

    void create(AggregateDataPtr __restrict place) const override
    {
        nested_func->create(place);
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        nested_func->destroy(place);
    }

    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override
    {
        nested_func->destroyUpToState(place);
    }

    bool hasTrivialDestructor() const override
    {
        return nested_func->hasTrivialDestructor();
    }

    size_t sizeOfData() const override
    {
        return nested_func->sizeOfData();
    }

    size_t alignOfData() const override
    {
        return nested_func->alignOfData();
    }

    /// Merging a small state of a fixed size, as of `count` or `sum`, takes nanoseconds.
    bool addMergesLargeState() const override
    {
        static constexpr size_t max_size_of_small_state = 256;
        return !nested_func->hasTrivialDestructor() || nested_func->allocatesMemoryInArena()
            || nested_func->sizeOfData() > max_size_of_small_state;
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override;

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        nested_func->merge(place, rhs, arena);
    }

    bool isAbleToParallelizeMerge() const override { return nested_func->isAbleToParallelizeMerge(); }
    bool isParallelizeMergePrepareNeeded() const override { return nested_func->isParallelizeMergePrepareNeeded(); }
    size_t getEstimatedMergeWork(ConstAggregateDataPtr place) const override { return nested_func->getEstimatedMergeWork(place); }

    bool isLargeMergePair(ConstAggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs) const override
    {
        return nested_func->isLargeMergePair(place, rhs);
    }
    bool canOptimizeEqualKeysRanges() const override { return nested_func->canOptimizeEqualKeysRanges(); }

    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled) const override
    {
        nested_func->parallelizeMergePrepare(places, thread_pool, is_cancelled);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        nested_func->merge(place, rhs, thread_pool, is_cancelled, arena);
    }

    void parallelizeMergeMulti(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        nested_func->parallelizeMergeMulti(places, thread_pool, is_cancelled, arena);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        nested_func->serialize(place, buf, version);
    }

    std::optional<size_t> getSerializedSizeBound(std::optional<size_t> version) const override
    {
        return nested_func->getSerializedSizeBound(version);
    }

    char * serializeToMemory(ConstAggregateDataPtr __restrict place, char * dst, std::optional<size_t> version) const override
    {
        return nested_func->serializeToMemory(place, dst, version);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override
    {
        nested_func->deserialize(place, buf, version, arena);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        nested_func->insertResultInto(place, to, arena);
    }

    /// `isState` is propagated from the nested function, so for chains like
    /// `sumStateMerge` (`Merge` wrapping a `State`-returning nested function)
    /// callers — e.g. `runningAccumulate` — pick the `insertMergeResultInto`
    /// path. Without this override they'd hit the base implementation in
    /// `IAggregateFunction::insertMergeResultInto`, which throws
    /// `NOT_IMPLEMENTED` whenever `isState` is true. Delegate to the nested
    /// function so the right materialization path is chosen.
    void insertMergeResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        nested_func->insertMergeResultInto(place, to, arena);
    }

    void rollbackInsertResult(ConstAggregateDataPtr __restrict place, IColumn & to) const noexcept override
    {
        nested_func->rollbackInsertResult(place, to);
    }

    bool allocatesMemoryInArena() const override
    {
        return nested_func->allocatesMemoryInArena();
    }

    AggregateFunctionPtr getNestedFunction() const override { return nested_func; }

    bool isState() const override
    {
        return nested_func->isState();
    }
};

}

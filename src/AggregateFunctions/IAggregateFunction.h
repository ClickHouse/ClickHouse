#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <Core/ColumnNumbers.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <Core/IResolvedFunction.h>
#include <Core/ValuesWithType.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>

#include <cstddef>
#include <limits>
#include <memory>
#include <vector>
#include <type_traits>

namespace llvm
{
    class LLVMContext;
    class Value;
    class IRBuilderBase;
}

namespace DB
{
struct Settings;

class Arena;
class ReadBuffer;
class WriteBuffer;
class IColumn;
class IDataType;

using DataTypes = VectorWithMemoryTracking<DataTypePtr>;

struct AggregateFunctionProperties;

/** Aggregate functions interface.
  * Instances of classes with this interface do not contain the data itself for aggregation,
  *  but contain only metadata (description) of the aggregate function,
  *  as well as methods for creating, deleting and working with data.
  * The data resulting from the aggregation (intermediate computing states) is stored in other objects
  *  (which can be created in some memory pool),
  *  and IAggregateFunction is the external interface for manipulating them.
  */
class IAggregateFunction : public std::enable_shared_from_this<IAggregateFunction>, public IResolvedFunction
{
public:
    IAggregateFunction(const DataTypes & argument_types_, const Array & parameters_, const DataTypePtr & result_type_)
        : argument_types(argument_types_)
        , parameters(parameters_)
        , result_type(result_type_)
    {}

    /// Get main function name.
    virtual String getName() const = 0;

    /// Get the data type of internal state. By default it is AggregateFunction(name(params), argument_types...).
    virtual DataTypePtr getStateType() const;

    /// Same as the above but normalize state types so that variants with the same binary representation will use the same type.
    virtual DataTypePtr getNormalizedStateType() const;

    /// State type for a pass-through combinator - one that stores nested states inside its own state
    /// and forwards `isVersioned` / `getDefaultVersion` to the nested function (`-If`, `-Array`,
    /// `-ForEach`, `-Map`, `-ArgMin` / `-ArgMax`, `-OrNull` / `-OrDefault`, `-Resample`, `-Distinct`,
    /// and the implicit adaptor for `Nullable` arguments).
    /// If the nested function spells its current state version out in its state type, the combinator's
    /// state type must spell the same version: a fresh state column otherwise falls back to the legacy
    /// default version on local serialization round trips of the column (`groupArray` over the states,
    /// sorting, views), losing the information the newer version carries.
    DataTypePtr getStateTypeWithVersionOf(const IAggregateFunction & nested) const;

    /// Returns true if two aggregate functions have the same state representation in memory and the same serialization,
    /// so state of one aggregate function can be safely used with another.
    /// Examples:
    ///  - quantile(x), quantile(a)(x), quantile(b)(x) - parameter doesn't affect state and used for finalization only
    ///  - foo(x) and fooIf(x) - If combinator doesn't affect state
    /// By default returns true only if functions have exactly the same names, combinators and parameters.
    bool haveSameStateRepresentation(const IAggregateFunction & rhs) const;
    virtual bool haveSameStateRepresentationImpl(const IAggregateFunction & rhs) const;

    virtual const IAggregateFunction & getBaseAggregateFunctionWithSameStateRepresentation() const { return *this; }

    bool haveEqualArgumentTypes(const IAggregateFunction & rhs) const;

    /// Get type which will be used for prediction result in case if function is an ML method.
    virtual DataTypePtr getReturnTypeToPredict() const;

    virtual bool isVersioned() const { return false; }

    virtual size_t getVersionFromRevision(size_t /* revision */) const { return 0; }

    virtual size_t getDefaultVersion() const { return 0; }

    /// Some aggregate functions have more efficient implementation for merging final states.
    /// See AggregateFunctionAny for example.
    virtual AggregateFunctionPtr getAggregateFunctionForMergingFinal() const { return shared_from_this(); }

    ~IAggregateFunction() override = default;

    /** Data manipulating functions. */

    /** Create empty data for aggregation with `placement new` at the specified location.
      * You will have to destroy them using the `destroy` method.
      */
    virtual void create(AggregateDataPtr __restrict place) const = 0;

    /// Delete data for aggregation.
    virtual void destroy(AggregateDataPtr __restrict place) const noexcept = 0;

    /// Create `count` states at `place + i * stride`; on exception, destroy the ones already created.
    /// Zero-sized states (`stride == 0`) are not bounded by memory, so their number is limited per `NestedStatesScope`.
    void createNestedStates(AggregateDataPtr __restrict place, size_t count, size_t stride) const;

    /// While alive, the zero-sized states created on this thread count against one limit. A `create` that creates
    /// states of several nested functions (`-Tuple`) opens one around them and counts the zero-sized ones itself.
    class NestedStatesScope
    {
    public:
        NestedStatesScope() : outermost(!active)
        {
            if (outermost)
            {
                active = true;
                zero_sized_states = 0;
            }
        }

        ~NestedStatesScope()
        {
            if (outermost)
                active = false;
        }

        NestedStatesScope(const NestedStatesScope &) = delete;
        NestedStatesScope & operator=(const NestedStatesScope &) = delete;

        void addZeroSizedStates(size_t count, const IAggregateFunction & function);

    private:
        static thread_local constinit bool active;
        static thread_local constinit size_t zero_sized_states;

        const bool outermost;
    };

    /// Delete all combinator states that were used after combinator -State.
    /// For example for uniqArrayStateForEachMap(...) it will destroy
    /// states that were created by combinators Map and ForEach.
    /// It's needed because ColumnAggregateFunction in the result will be
    /// responsible only for destruction of states that were created
    /// by aggregate function and all combinators before -State combinator.
    virtual void destroyUpToState(AggregateDataPtr __restrict place) const noexcept
    {
        destroy(place);
    }

    /// It is not necessary to delete data.
    virtual bool hasTrivialDestructor() const = 0;

    /// Get `sizeof` of structure with data.
    virtual size_t sizeOfData() const = 0;

    /// How the data structure should be aligned.
    virtual size_t alignOfData() const = 0;

    /** Adds a value into aggregation data on which place points to.
     *  columns points to columns containing arguments of aggregation function.
     *  row_num is number of row which should be added.
     *  Additional parameter arena should be used instead of standard memory allocator if the addition requires memory allocation.
     */
    virtual void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const = 0;

    /// Adds several default values of arguments into aggregation data on which place points to.
    /// Default values must be a the 0-th positions in columns.
    virtual void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t length, Arena * arena) const = 0;

    virtual bool isParallelizeMergePrepareNeeded() const { return false; }

    constexpr static bool parallelizeMergeWithKey() { return false; }

    virtual void
    parallelizeMergePrepare(AggregateDataPtrs & /*places*/, ThreadPool & /*thread_pool*/, std::atomic<bool> & /*is_cancelled*/) const;

    /// Merges state (on which place points to) with other state of current aggregation function.
    /// Non-virtual public entry point that asserts the source and destination states do not alias
    /// (self-merging is undefined for aggregate functions whose `mergeImpl` reallocates the destination's
    /// internal storage and then reads from it; e.g. `quantilesExact`, `groupArray`, `sequenceMatch`).
    /// All overrides must be done on `mergeImpl` below.
    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const
    {
        chassert(!isSelfMerge(place, rhs), "IAggregateFunction::merge called with the same source and destination state");
        mergeImpl(place, rhs, arena);
    }

    /// Implementation of `merge` for a specific aggregate function. Must not be called directly;
    /// use `merge` (or the batch variants) which performs the self-aliasing check.
    virtual void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const = 0;

    /// Tells if merge() with thread pool parameter could be used.
    virtual bool isAbleToParallelizeMerge() const { return false; }

    /// Estimates merge work in independently mergeable state elements, or returns zero without an estimate.
    /// Callers compare states in these units to decide which merges warrant additional parallelism.
    virtual size_t getEstimatedMergeWork(ConstAggregateDataPtr /*place*/) const { return 0; }

    /// Estimates state growth in bytes per distinct argument tuple, excluding the fixed storage from
    /// `sizeOfData`. Returns zero when a linear model of distinct inputs does not describe the state.
    virtual size_t getStateBytesPerDistinctInput() const { return 0; }
    /// Whether merging `rhs` into `place` is expensive enough to be deferred by `mergeBatchOrDefer` /
    /// `mergeAndDestroyBatchOrDefer` and merged later in parallel via `parallelizeMergeMulti`.
    /// Overridden by functions whose merge cost grows with the state size (e.g. `uniqExact`);
    /// combinators forward it to the nested function so that wrapped states are deferred too.
    virtual bool isLargeMergePair(ConstAggregateDataPtr __restrict /*place*/, ConstAggregateDataPtr __restrict /*rhs*/) const
    {
        return false;
    }

    /// Whether `intersect` is implemented. It is possible for the functions whose state holds the set of distinct
    /// arguments (`uniqExact`, `groupUniqArray`, `groupBitmap`) or a deterministic sample or a sketch of it (`uniq`, `uniqTheta`).
    virtual bool canIntersect() const { return false; }

    /// Replaces the state in `place` with the state of the intersection of the sets of arguments aggregated in `place`
    /// and in `rhs`, i.e. with the state that would be produced by aggregating only the arguments present in both.
    /// The functions keeping the exact set produce exactly such a state. The functions keeping a sample or a sketch
    /// produce a valid state of the intersection, which estimates it with an error of the same kind, but which is not
    /// necessarily identical to a state aggregated from the intersection directly (it may be sampled more coarsely).
    /// The states must belong to the same function or have the same state representation (see `haveSameStateRepresentation`).
    /// Returns whether the resulting state has aggregated any value (for the `Nullable` adapter, which keeps a flag of that).
    /// Throws `NOT_IMPLEMENTED` if `canIntersect` returns false.
    virtual bool intersect(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const;

    /// Return true if it is allowed to replace call of `addBatch`
    /// to `addBatchSinglePlace` for ranges of consecutive equal keys,
    /// and the calls of `add` for one array in `addBatchArray`:
    /// `addBatchSinglePlace` must give exactly what `add` gives row by row.
    virtual bool canOptimizeEqualKeysRanges() const { return true; }

    /// `addBatchArray` of `IAggregateFunctionHelper` passes an array of at least this many elements to `addBatchSinglePlace`
    /// in one call; a shorter one is added element by element, as the call would cost more than it saves.
    constexpr static size_t minArraySizeForAddBatchSinglePlace() { return 16; }
    /// Returned by `minArraySizeForAddBatchSinglePlace` to add every array element by element.
    constexpr static size_t never_add_batch_single_place_for_arrays = std::numeric_limits<size_t>::max();

    /// Which rows of a group the result depends on, so that a caller may add fewer rows than the group has
    /// (see `AggregateFunctionRowSelection`). Most combinators keep the default, every row, because they
    /// change which rows reach the nested function. `-Distinct` reports the distinct rows, whatever its
    /// nested function. `-If` and `-Null` report them when the nested function ignores repeated rows (see
    /// `AggregateFunctionRowSelection::ofRowFilter`).
    [[nodiscard]] virtual AggregateFunctionRowSelection getRowSelection() const { return {}; }

    /// Should be used only if isAbleToParallelizeMerge() returned true.
    /// Non-virtual public entry point that asserts the source and destination states do not alias.
    /// All overrides must be done on `mergeImpl` below.
    void merge(
        AggregateDataPtr __restrict place,
        ConstAggregateDataPtr rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const
    {
        chassert(!isSelfMerge(place, rhs), "IAggregateFunction::merge called with the same source and destination state");
        mergeImpl(place, rhs, thread_pool, is_cancelled, arena);
    }

    /// Implementation of the parallel `merge` for a specific aggregate function.
    virtual void mergeImpl(
        AggregateDataPtr __restrict /*place*/,
        ConstAggregateDataPtr /*rhs*/,
        ThreadPool & /*thread_pool*/,
        std::atomic<bool> & /*is_cancelled*/,
        Arena * /*arena*/) const;

    /// Batch merge multiple states into the first one in parallel.
    /// Should be used only if isAbleToParallelizeMerge() returned true.
    /// Default implementation falls back to pairwise merge with thread pool.
    /// Override for optimized implementations (e.g. bucket-wise merge).
    virtual void parallelizeMergeMulti(
        AggregateDataPtrs & /*places*/,
        ThreadPool & /*thread_pool*/,
        std::atomic<bool> & /*is_cancelled*/,
        Arena * /*arena*/) const;

    /// Merges states (on which src places points to) with other states (on which dst places points to) of current aggregation function
    /// then destroy states (on which src places points to).
    /// If it throws, every source state of the batch has been destroyed.
    virtual void mergeAndDestroyBatch(AggregateDataPtr * dst_places, AggregateDataPtr * src_places, size_t size, size_t offset, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const = 0;

    /// Same as `mergeAndDestroyBatch`, but pairs of states that are too large to merge serially on this
    /// thread are skipped and appended (with `offset` already applied) to `deferred_dst`/`deferred_src`.
    /// The caller must later merge each deferred destination with all its deferred sources — e.g. via
    /// `parallelizeMergeMulti` — and destroy the deferred source states.
    /// Functions that cannot parallelize their merge (see `isAbleToParallelizeMerge`) defer nothing.
    /// If it throws, every source state of the batch has been destroyed or recorded in `deferred_src`.
    /// Should be used only if `isAbleToParallelizeMerge` returned true. It is not a member of `IAggregateFunctionHelper`
    /// on purpose: the merges of such functions are expensive anyway, so the virtual calls cost nothing, while a
    /// devirtualized copy for every aggregate function and combinator would only bloat the binary.
    void mergeAndDestroyBatchOrDefer(
        AggregateDataPtr * dst_places,
        AggregateDataPtr * src_places,
        size_t size,
        size_t offset,
        PaddedPODArray<AggregateDataPtr> & deferred_dst,
        PaddedPODArray<AggregateDataPtr> & deferred_src,
        Arena * arena) const;

    /// Same as `mergeBatch`, but pairs of states that are too large to merge serially on this thread are
    /// skipped and appended (with `place_offset` already applied to the destination) to `deferred_dst`/`deferred_src`.
    /// The caller must later merge each deferred destination with all its deferred sources — e.g. via
    /// `parallelizeMergeMulti`. The sources stay owned by the caller (they live in an aggregate column)
    /// and are not destroyed. Functions that cannot parallelize their merge defer nothing.
    /// Should be used only if `isAbleToParallelizeMerge` returned true (see `mergeAndDestroyBatchOrDefer`).
    void mergeBatchOrDefer(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        PaddedPODArray<AggregateDataPtr> & deferred_dst,
        PaddedPODArray<AggregateDataPtr> & deferred_src,
        Arena * arena) const;

    /// Serializes state (to transmit it over the network, for example).
    virtual void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version = std::nullopt) const = 0; /// NOLINT

    /// Devirtualize serialize call.
    virtual void serializeBatch(PaddedSpan<const AggregateDataPtr> data, size_t start, size_t size, WriteBuffer & buf, std::optional<size_t> version = std::nullopt) const = 0; /// NOLINT

    /// An upper bound on the bytes `serialize` writes, if one exists. When it does, `serializeBatch`
    /// fills the destination buffer with states back to back through `serializeToMemory` instead of
    /// going through the WriteBuffer once per field. Returning a value requires overriding
    /// `serializeToMemory` too.
    virtual std::optional<size_t> getSerializedSizeBound(std::optional<size_t> /*version*/) const { return std::nullopt; }

    /// Writes exactly what `serialize` writes into `dst`, which holds at least
    /// `getSerializedSizeBound` bytes, and returns the position past the last byte written.
    virtual char * serializeToMemory(ConstAggregateDataPtr __restrict place, char * dst, std::optional<size_t> version) const;

    /// Deserializes state. This function is called only for empty (just created) states.
    virtual void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version = std::nullopt, Arena * arena = nullptr) const = 0; /// NOLINT

    /// Devirtualize create and deserialize calls. Used in deserialization of ColumnAggregateFunction.
    virtual void createAndDeserializeBatch(PaddedPODArray<AggregateDataPtr> & data, AggregateDataPtr __restrict place, size_t total_size_of_state, size_t limit, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const = 0;

    /// Sets a just-created state to what it would be after aggregating `count` rows whose values add up to `sum`, for
    /// callers that already know both (e.g. the aggregation from column statistics). Implemented by `sum`, `avg`,
    /// `sumCount` and `count`; `sum` is a `Field` of the result type of `sum` over the argument, and ignored by `count`.
    /// Over a `Nullable` argument, `count` is the number of non-NULL rows. Other functions throw.
    virtual void setSumAndCount(AggregateDataPtr __restrict place, const Field & sum, UInt64 count) const;

    /// Returns true if a function requires Arena to handle own states (see add(), merge(), deserialize()).
    virtual bool allocatesMemoryInArena() const = 0;

    /// Inserts results into a column. This method might modify the state (e.g.
    /// sort an array), so must be called once, from single thread. The state
    /// must remain valid though, and the subsequent calls to add/merge/
    /// insertResultInto must work correctly. This kind of call sequence occurs
    /// in `runningAccumulate`, or when calculating an aggregate function as a
    /// window function.
    virtual void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const = 0;

    /// Special method for aggregate functions with -State combinator, it behaves the same way as insertResultInto,
    /// but if we need to insert AggregateData into ColumnAggregateFunction we use special method
    /// insertInto that inserts default value and then performs merge with provided AggregateData
    /// instead of just copying pointer to this AggregateData. Used in WindowTransform.
    virtual void insertMergeResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const;

    /// Calls `insertMergeResultInto` for each of the `size` states of `places`.
    virtual void insertMergeResultIntoBatch(const AggregateDataPtr * places, size_t size, IColumn & to, Arena * arena) const;

    /// Undoes one insertResultInto(place, to): removes from `to` exactly the rows that call appended, in
    /// the reverse of the order it appended them, and leaves every state still owned by `place` alive.
    /// Callers invoke it from a `catch` block while an exception is in flight, so it must not allocate
    /// and must not throw. Every insertResultInto appends exactly one top-level row, hence the default.
    virtual void rollbackInsertResult(ConstAggregateDataPtr __restrict /*place*/, IColumn & to) const noexcept
    {
        to.popBack(1);
    }

    /// Used for machine learning methods. Predict result from trained model.
    /// Will insert result into `to` column for rows in range [offset, offset + limit).
    virtual void predictValues(
        ConstAggregateDataPtr __restrict /* place */,
        IColumn & /*to*/,
        const ColumnsWithTypeAndName & /*arguments*/,
        size_t /*offset*/,
        size_t /*limit*/,
        ContextPtr /*context*/) const;

    /** Returns true for aggregate functions of type -State
      * They are executed as other aggregate functions, but not finalized (return an aggregation state that can be combined with another).
      * Also returns true when the final value of this aggregate function contains State of other aggregate function inside.
      */
    virtual bool isState() const { return false; }

    /** How the finalized value of a merged state relates to the finalized values of the states
      * being merged; see the `MergedValueBound` enum. A function may declare a bound only if the
      * relation holds exactly for any set of states and any data, and its `insertResultInto` does
      * not modify the state (the values of partial states are peeked before they are merged).
      * The safe default is `Unknown`, which excludes the function from the threshold merge.
      */
    virtual MergedValueBound getMergedValueBound() const { return MergedValueBound::Unknown; }

    /** The inner loop that uses the function pointer is better than using the virtual function.
      * The reason is that in the case of virtual functions the compiler can generate code,
      *  which, at each iteration of the loop, reloads the function address (the offset value in the virtual function table) from memory to the register.
      * This gives a performance drop on simple queries around 12%.
      * After the appearance of better compilers, the code can be removed.
      */
    using AddFunc = void (*)(const IAggregateFunction *, AggregateDataPtr, const IColumn **, size_t, Arena *);
    virtual AddFunc getAddressOfAddFunction() const = 0;

    /** Contains a loop with calls to "add" function. You can collect arguments into array "places"
      *  and do a single call to "addBatch" for devirtualization and inlining.
      */
    virtual void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const = 0;

    /** A version of `addBatch` for callers that guarantee that every entry in `places` is non-null.
      * Implementations that don't benefit from this guarantee can use the default implementation.
      */
    virtual void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const
    {
        addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    /// The version of "addBatch", that handle sparse columns as arguments.
    virtual void addBatchSparse(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena) const = 0;

    virtual void mergeBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const = 0;

    virtual void mergeBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        Arena * arena) const = 0;

    /** The same for single place.
      */
    virtual void addBatchSinglePlace( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const = 0;

    /// The version of "addBatchSinglePlace", that handle sparse columns as arguments.
    virtual void addBatchSparseSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena) const;

    /** The same for single place when need to aggregate only filtered data.
      * Instead of using an if-column, the condition is combined inside the null_map
      */
    virtual void addBatchSinglePlaceNotNull( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos = -1) const = 0;

    /** In addition to addBatch, this method collects multiple rows of arguments into array "places"
      *  as long as they are between offsets[static_cast<ssize_t>(i) - 1] and offsets[i]. This is used for arrayReduce and
      *  -Array combinator. It might also be used generally to break data dependency when array
      *  "places" contains a large number of same values consecutively.
      */
    virtual void addBatchArray(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        const UInt64 * offsets,
        Arena * arena) const = 0;

    /** Row `i` of [row_begin, row_end) goes to the state at `place + (i - row_begin) * place_stride`.
      * Used by -ForEach, whose nested states for one array are consecutive.
      * With `place_stride` 0, all the rows go to one state, in order (used by `arrayReduceInRanges`).
      */
    virtual void addBatchConsecutivePlaces(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        size_t place_stride,
        const IColumn ** columns,
        Arena * arena) const = 0;

    /// The same as addBatchConsecutivePlaces, but the rows with `null_map[i] != 0` are skipped.
    virtual void addBatchConsecutivePlacesNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        size_t place_stride,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena) const = 0;

    /** The case when the aggregation key is UInt8
      * and pointers to aggregation states are stored in AggregateDataPtr[256] lookup table.
      *
      * Only a few functions have this method: the ones with small states that are cheap to update, such as `sum`,
      * where it is a few times faster than `addBatch` (see `IAggregateFunctionDataHelperWithLookupTable8`).
      * For any other function it would be one more copy of the loop over `add` for every type of the arguments,
      * so the caller finds the states of the rows in the lookup table and calls `addBatchWithNonNullPlaces`,
      * as with the other types of keys.
      */
    [[nodiscard]] virtual bool hasAddBatchLookupTable8() const { return false; }

    /// Can be called only if `hasAddBatchLookupTable8` returns true.
    virtual void addBatchLookupTable8(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        std::function<void(AggregateDataPtr &)> init,
        const UInt8 * key,
        const IColumn ** columns,
        Arena * arena) const;

    /** Insert result of aggregate function into result column with batch size.
      * The implementation of this method will destroy aggregate place up to -State if insert state into result column was successful.
      * All places that were not inserted must be destroyed if there was exception during insert into result column.
      */
    virtual void insertResultIntoBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        IColumn & to,
        Arena * arena) const = 0;

    /** The same devirtualized loop, but the states stay usable afterwards (`insertResultInto`
      * guarantees it) - for peeking the values of live states, e.g. by the top-K threshold
      * merge, which ranks partial states by value before deciding which ones to merge.
      */
    virtual void insertResultIntoBatchWithoutDestroying(
        size_t row_begin,
        size_t row_end,
        const AggregateDataPtr * places,
        size_t place_offset,
        IColumn & to,
        Arena * arena) const = 0;

    /** Destroy batch of aggregate places.
      */
    virtual void destroyBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset) const noexcept = 0;

    /** By default all NULLs are skipped during aggregation.
     *  If it returns nullptr, the default one will be used.
     *  If an aggregate function wants to use something instead of the default one, it overrides this function and returns its own null adapter.
     *  nested_function is a smart pointer to this aggregate function itself.
     *  arguments and params are for nested_function.
     */
    virtual AggregateFunctionPtr getOwnNullAdapter(
        const AggregateFunctionPtr & /*nested_function*/, const DataTypes & /*arguments*/,
        const Array & /*params*/, const AggregateFunctionProperties & /*properties*/) const
    {
        return nullptr;
    }

    /// For most functions if one of arguments is always NULL, we return NULL (it's implemented in combinator Null),
    /// but in some functions we can want to process this argument somehow (for example condition argument in If combinator).
    /// This method returns the set of argument indexes that can be always NULL, they will be skipped in combinator Null.
    virtual UnorderedSetWithMemoryTracking<size_t> getArgumentsThatCanBeOnlyNull() const { return {}; }

    /** Return the nested function if this is an Aggregate Function Combinator.
      * Otherwise return nullptr.
      */
    virtual AggregateFunctionPtr getNestedFunction() const { return {}; }

    /** Whether the function answers the same for the same input. `groupArraySample` without an explicit
      * seed draws from a thread-local generator for every state it creates, so it does not - and an
      * expression that runs it (`arrayReduce('groupArraySample(2)', ...)`) must not be presented to the
      * optimizer as deterministic. Combinators propagate the wrapped function's answer.
      */
    virtual bool isDeterministic() const
    {
        if (auto nested = getNestedFunction())
            return nested->isDeterministic();
        return true;
    }

    /** Throws if the settings of the query scope that uses the function forbid what the function does,
      * e.g. `estimateCompressionRatio` with a codec whose enable setting is disabled. It is called where a query
      * uses the function, not by the factory: the factory also reconstructs the types of already stored states
      * (`Dynamic`, `Native`), and these must stay readable. Combinators forward to the wrapped function.
      */
    virtual void checkAllowedBySettings(const Settings & settings) const
    {
        if (auto nested = getNestedFunction())
            nested->checkAllowedBySettings(settings);
    }

    const DataTypePtr & getResultType() const override { return result_type; }
    const DataTypes & getArgumentTypes() const override { return argument_types; }

    /// Returns the parameters passed to the constructor as is.
    const Array & getParameters() const override { return parameters; }

    /// Description of AggregateFunction in form of name(parameters)(argument_types).
    String getDescription() const;

    /// Is function JIT compilable
    virtual bool isCompilable() const { return false; }

    /// compileCreate should generate code for initialization of aggregate function state in aggregate_data_ptr
    virtual void compileCreate(llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_ptr*/) const;

    /// compileAdd should generate code for updating aggregate function state stored in aggregate_data_ptr
    virtual void compileAdd(llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_ptr*/, const ValuesWithType & /*arguments*/) const;

    /// compileMerge should generate code for merging aggregate function states stored in aggregate_data_dst_ptr and aggregate_data_src_ptr
    virtual void compileMerge(
        llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_dst_ptr*/, llvm::Value * /*aggregate_data_src_ptr*/) const;

    /// compileGetResult should generate code for getting result value from aggregate function state stored in aggregate_data_ptr
    virtual llvm::Value * compileGetResult(llvm::IRBuilderBase & /*builder*/, llvm::Value * /*aggregate_data_ptr*/) const;

protected:
    /// Distinct zero-size states can share an address: a zero-byte arena allocation does not advance the arena.
    [[nodiscard]] bool isSelfMerge(ConstAggregateDataPtr place, ConstAggregateDataPtr rhs) const { return place == rhs && sizeOfData() != 0; }

    /// Throws if the failpoint `aggregator_merge_batch_throw` is enabled.
    static void injectMergeBatchFault();

    DataTypes argument_types;
    Array parameters;
    DataTypePtr result_type;
};


/// Implement method to obtain an address of 'add' function.
template <typename Derived>
class IAggregateFunctionHelper : public IAggregateFunction
{
private:
    static void addFree(const IAggregateFunction * that, AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena)
    {
        static_cast<const Derived &>(*that).add(place, columns, row_num, arena);
    }

    /// Fills the buffer with states back to back, so the write cursor stays in a register across a
    /// run instead of being reloaded from the WriteBuffer for every field.
    void ALWAYS_INLINE serializeBatchToMemory(
        const Derived * function,
        PaddedSpan<const AggregateDataPtr> data,
        size_t start,
        size_t end,
        WriteBuffer & buf,
        size_t size_bound,
        std::optional<size_t> version) const
    {
        chassert(size_bound > 0);

        /// Hoisted: a store into the buffer may alias `data`, which would force a reload per state.
        const AggregateDataPtr * places = data.data();

        size_t i = start;
        while (i < end)
        {
            buf.nextIfAtEnd();

            if (buf.available() < size_bound)
            {
                /// The rest of the buffer cannot hold a whole state; let the generic path split it.
                function->serialize(places[i], buf, version);
                ++i;
                continue;
            }

            char * dst = buf.position();
            for (size_t run_end = i + std::min(end - i, buf.available() / size_bound); i < run_end; ++i)
            {
                char * state_begin = dst;
                dst = function->serializeToMemory(places[i], dst, version);
                /// Overrunning the declared bound would corrupt the buffer past working_buffer.end().
                chassert(static_cast<size_t>(dst - state_begin) <= size_bound);
            }
            buf.position() = dst;
        }
    }

    /// Kept out of the loop of `addBatchArray`: inlined, the batch loop slows down the rows added by `add`.
    NO_INLINE void addBatchSinglePlaceOutOfLine(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena * arena) const
    {
        static_cast<const Derived *>(this)->addBatchSinglePlace(row_begin, row_end, place, columns, arena, -1);
    }

public:
    IAggregateFunctionHelper(const DataTypes & argument_types_, const Array & parameters_, const DataTypePtr & result_type_)
        : IAggregateFunction(argument_types_, parameters_, result_type_) {}

    AddFunc getAddressOfAddFunction() const final { return &addFree; }

    void addManyDefaults(
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        size_t length,
        Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        for (size_t i = 0; i < length; ++i)
            derived.add(place, columns, 0, arena);
    }

    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (flags[i] && places[i])
                    derived.add(places[i] + place_offset, columns, i, arena);
            }
        }
        else
        {
            for (size_t i = row_begin; i < row_end; ++i)
                if (places[i])
                    derived.add(places[i] + place_offset, columns, i, arena);
        }
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (flags[i])
                    derived.add(places[i] + place_offset, columns, i, arena);
            }
        }
        else
        {
            /// This is the main loop of aggregation with keys. The hint tells that it has many iterations: without it
            /// the inliner does not consider the call hot, and `add` of a medium size (`groupArraySorted`, `entropy`)
            /// is not inlined, which makes such functions up to two times slower.
            for (size_t i = row_begin; likely(i < row_end); ++i)
                derived.add(places[i] + place_offset, columns, i, arena);
        }
    }

    void serializeBatch(PaddedSpan<const AggregateDataPtr> data, size_t start, size_t size, WriteBuffer & buf, std::optional<size_t> version) const final // NOLINT
    {
        if (start >= size)
            return;

        const auto * derived = static_cast<const Derived *>(this);

        if (std::optional<size_t> size_bound = derived->getSerializedSizeBound(version))
        {
            serializeBatchToMemory(derived, data, start, size, buf, *size_bound, version);
            return;
        }

        const AggregateDataPtr * places = data.data();
        for (size_t i = start; i < size; ++i)
            derived->serialize(places[i], buf, version);
    }

    void createAndDeserializeBatch(
        PaddedPODArray<AggregateDataPtr> & data,
        AggregateDataPtr __restrict place,
        size_t total_size_of_state,
        size_t limit,
        ReadBuffer & buf,
        std::optional<size_t> version,
        Arena * arena) const final
    {
        const auto & derived = static_cast<const Derived &>(*this);
        for (size_t i = 0; i < limit; ++i)
        {
            if (buf.eof())
                break;

            derived.create(place);

            try
            {
                derived.deserialize(place, buf, version, arena);

                /// Appending the pointer allocates, so it can throw as well, and then the state
                /// would be neither destroyed here nor owned by the column.
                data.push_back(place);
            }
            catch (...)
            {
                derived.destroy(place);
                throw;
            }

            place += total_size_of_state;
        }
    }

    void addBatchSparse(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        const auto & column_sparse = assert_cast<const ColumnSparse &>(*columns[0]);
        const auto * values = &column_sparse.getValuesColumn();
        auto offset_it = column_sparse.getIterator(row_begin);

        for (size_t i = row_begin; i < row_end; ++i, ++offset_it)
            if (places[offset_it.getCurrentRow()])
                derived.add(places[offset_it.getCurrentRow()] + place_offset,
                                                        &values, offset_it.getValueIndex(), arena);
    }

    void mergeBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        for (size_t i = row_begin; i < row_end; ++i)
        {
            if (places[i])
            {
                /// Devirtualized call to `mergeImpl`; the public non-virtual `merge` performs
                /// the same self-aliasing check, but we add it here to keep the assertion
                /// when calling `mergeImpl` directly bypasses the wrapper.
                chassert(!this->isSelfMerge(places[i] + place_offset, rhs[i]),
                         "IAggregateFunction::mergeBatch called with the same source and destination state");
                if constexpr (Derived::parallelizeMergeWithKey())
                    derived.mergeImpl(places[i] + place_offset, rhs[i], thread_pool, is_cancelled, arena);
                else
                    derived.mergeImpl(places[i] + place_offset, rhs[i], arena);
            }
        }
    }

    void mergeBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        Arena * arena) const override
    {
        for (size_t i = row_begin; i < row_end; ++i)
        {
            if (places[i])
            {
                chassert(!this->isSelfMerge(places[i] + place_offset, rhs[i]),
                         "IAggregateFunction::mergeBatch called with the same source and destination state");
                static_cast<const Derived *>(this)->mergeImpl(places[i] + place_offset, rhs[i], arena);
            }
        }
    }

    void mergeAndDestroyBatch(AggregateDataPtr * dst_places, AggregateDataPtr * rhs_places, size_t size, size_t offset, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        size_t i = 0;
        try
        {
            for (; i < size; ++i)
            {
                if (unlikely(i == 1))
                    injectMergeBatchFault();

                chassert(!this->isSelfMerge(dst_places[i] + offset, rhs_places[i] + offset),
                         "IAggregateFunction::mergeAndDestroyBatch called with the same source and destination state");
                if constexpr (Derived::parallelizeMergeWithKey())
                    derived.mergeImpl(dst_places[i] + offset, rhs_places[i] + offset, thread_pool, is_cancelled, arena);
                else
                    derived.mergeImpl(dst_places[i] + offset, rhs_places[i] + offset, arena);

                derived.destroy(rhs_places[i] + offset);
            }
        }
        catch (...)
        {
            /// `destroy` does not throw, so the sources from `i` on are not destroyed yet.
            destroyBatch(i, size, rhs_places, offset);
            throw;
        }
    }

    void addBatchSinglePlace( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        if (if_argument_pos >= 0)
        {
            alignas(32) const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();

            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (flags[i])
                    derived.add(place, columns, i, arena);
            }
        }
        else
        {
            for (size_t i = row_begin; i < row_end; ++i)
                derived.add(place, columns, i, arena);
        }
    }

    void addBatchSinglePlaceNotNull( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; ++i)
                if (!null_map[i] && flags[i])
                    derived.add(place, columns, i, arena);
        }
        else
        {
            for (size_t i = row_begin; i < row_end; ++i)
                if (!null_map[i])
                    derived.add(place, columns, i, arena);
        }
    }

    void addBatchArray(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        const UInt64 * offsets,
        Arena * arena)
        const override
    {
        /// The elements of a row all go to one state, so a long row is a single `addBatchSinglePlace`
        /// call, which reaches the specialized batch loops (the nested batch calls of `-Null` and `-If`,
        /// vectorized `max`), if `canOptimizeEqualKeysRanges` says it gives what `add` gives. For a short
        /// row that call costs more than it saves. The path depends only on the row itself, because the
        /// batch loop of a float `sum` may round differently; when no row of the block can be long, the
        /// test of each row is skipped, as it costs more than an empty row.
        static constexpr size_t min_array_size_for_batch = Derived::minArraySizeForAddBatchSinglePlace();
        const auto & derived = static_cast<const Derived &>(*this);
        size_t current_offset = offsets[static_cast<ssize_t>(row_begin) - 1];
        const bool use_batch = min_array_size_for_batch != never_add_batch_single_place_for_arrays
            && offsets[static_cast<ssize_t>(row_end) - 1] - current_offset >= min_array_size_for_batch
            && derived.canOptimizeEqualKeysRanges();

        /// One loop with one call of `add`: with two, the compiler inlines less of it into each.
        for (size_t i = row_begin; i < row_end; ++i)
        {
            size_t next_offset = offsets[i];
            if (use_batch && next_offset - current_offset >= min_array_size_for_batch)
            {
                if (places[i])
                    addBatchSinglePlaceOutOfLine(current_offset, next_offset, places[i] + place_offset, columns, arena);
            }
            else
            {
                /// `places[i]` is tested inside the loop over elements, so an empty row costs no load of it.
                for (size_t j = current_offset; j < next_offset; ++j)
                    if (places[i])
                        derived.add(places[i] + place_offset, columns, j, arena);
            }
            current_offset = next_offset;
        }
    }

    void addBatchConsecutivePlaces(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        size_t place_stride,
        const IColumn ** columns,
        Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        for (size_t i = row_begin; i < row_end; ++i, place += place_stride)
            derived.add(place, columns, i, arena);
    }

    void addBatchConsecutivePlacesNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        size_t place_stride,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        for (size_t i = row_begin; i < row_end; ++i, place += place_stride)
            if (!null_map[i])
                derived.add(place, columns, i, arena);
    }

    void insertMergeResultIntoBatch(const AggregateDataPtr * places, size_t size, IColumn & to, Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        if constexpr (std::is_same_v<decltype(&Derived::insertMergeResultInto), decltype(&IAggregateFunction::insertMergeResultInto)>)
        {
            if (!this->isState())
            {
                for (size_t i = 0; i < size; ++i)
                    derived.insertResultInto(places[i], to, arena);
                return;
            }
        }

        for (size_t i = 0; i < size; ++i)
            derived.insertMergeResultInto(places[i], to, arena);
    }

    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override
    {
        static_cast<const Derived &>(*this).destroy(place);
    }

    void insertResultIntoBatchWithoutDestroying(
        size_t row_begin,
        size_t row_end,
        const AggregateDataPtr * places,
        size_t place_offset,
        IColumn & to,
        Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        for (size_t i = row_begin; i < row_end; ++i)
            derived.insertResultInto(places[i] + place_offset, to, arena);
    }

    void insertResultIntoBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        IColumn & to,
        Arena * arena) const override
    {
        const auto & derived = static_cast<const Derived &>(*this);
        size_t batch_index = row_begin;

        try
        {
            for (; batch_index < row_end; ++batch_index)
            {
                derived.insertResultInto(places[batch_index] + place_offset, to, arena);
                /// For State AggregateFunction ownership of aggregate place is passed to result column after insert,
                /// so we need to destroy all states up to state of -State combinator.
                derived.destroyUpToState(places[batch_index] + place_offset);
            }
        }
        catch (...)
        {
            for (size_t destroy_index = batch_index; destroy_index < row_end; ++destroy_index)
                derived.destroy(places[destroy_index] + place_offset);

            throw;
        }
    }

    void destroyBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset) const noexcept final
    {
        const auto & derived = static_cast<const Derived &>(*this);
        for (size_t i = row_begin; i < row_end; ++i)
        {
            derived.destroy(places[i] + place_offset);
        }
    }
};


/// Implements several methods for manipulation with data. T - type of structure with data for aggregation.
template <typename T, typename Derived>
class IAggregateFunctionDataHelper : public IAggregateFunctionHelper<Derived>
{
protected:
    using Data = T;

    static Data & data(AggregateDataPtr __restrict place) { return *reinterpret_cast<Data *>(place); }  /// NOLINT(readability-non-const-parameter)
    static const Data & data(ConstAggregateDataPtr __restrict place) { return *reinterpret_cast<const Data *>(place); }

public:
    // Derived class can `override` this to flag that DateTime64 is not supported.
    static constexpr bool DateTime64Supported = true;

    IAggregateFunctionDataHelper(const DataTypes & argument_types_, const Array & parameters_, const DataTypePtr & result_type_)
        : IAggregateFunctionHelper<Derived>(argument_types_, parameters_, result_type_)
    {
        /// To prevent derived classes changing the destroy() without updating hasTrivialDestructor() to match it
        /// Enforce that either both of them are changed or none are
        constexpr bool declares_destroy_and_has_trivial_destructor =
            std::is_same_v<decltype(&IAggregateFunctionDataHelper::destroy), decltype(&Derived::destroy)> ==
            std::is_same_v<decltype(&IAggregateFunctionDataHelper::hasTrivialDestructor), decltype(&Derived::hasTrivialDestructor)>;
        static_assert(declares_destroy_and_has_trivial_destructor,
            "destroy() and hasTrivialDestructor() methods of an aggregate function must be either both overridden or not");
    }

    void create(AggregateDataPtr __restrict place) const override /// NOLINT
    {
        new (place) Data;
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        data(place).~Data();
    }

    [[nodiscard]] bool hasTrivialDestructor() const override
    {
        return std::is_trivially_destructible_v<Data>;
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        return sizeof(Data);
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return alignof(Data);
    }
};


/** Adds `addBatchLookupTable8` to an aggregate function: the aggregation by an 8-bit key in temporary tables of states.
  *
  * The block is split into a few ranges of rows, and every range is added to its own temporary table of 256 states.
  * The ranges are processed together, a row of every range in turn, so the updates of the state of one key
  * do not have to wait for each other, and the state of a row is found without the indirection through the pointer to it.
  * Then the tables are merged into the states of the keys, in the order of the ranges.
  *
  * For the functions like `sum`, `count` and `avg` it is 1.5 times faster than `addBatchWithNonNullPlaces`
  * if the keys are random, and 3 times faster if the same key repeats in many consecutive rows.
  * It gives nothing to the functions with large states, or with `add` that is not trivial.
  * This method is generated for every instantiation of the function, so it is only for the functions where it matters:
  * the other ones get the states of the rows from the caller, see `IAggregateFunction::hasAddBatchLookupTable8`.
  *
  * `Base` is the class to derive from: `IAggregateFunctionDataHelper<Data, Derived>` or its descendant.
  */
template <typename Data, typename Derived, typename Base = IAggregateFunctionDataHelper<Data, Derived>>
class IAggregateFunctionDataHelperWithLookupTable8 : public Base
{
public:
    using Base::Base;

    /// There are a thousand temporary states, and they are created and merged without an arena,
    /// so the states have to be small and to have the same size for all instances of the function.
    [[nodiscard]] bool hasAddBatchLookupTable8() const final
    {
        const Derived & func = *static_cast<const Derived *>(this);
        return sizeof(Data) <= max_size_of_state && !func.allocatesMemoryInArena() && func.sizeOfData() == sizeof(Data);
    }

    void addBatchLookupTable8(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * map,
        size_t place_offset,
        std::function<void(AggregateDataPtr &)> init,
        const UInt8 * key,
        const IColumn ** columns,
        Arena * arena) const final
    {
        /// The size of the state is known at compile time, so the loops are not generated for large states.
        if constexpr (sizeof(Data) <= max_size_of_state)
        {
            if (hasAddBatchLookupTable8())
            {
                addBatchLookupTable8Impl(row_begin, row_end, map, place_offset, init, key, columns);
                return;
            }
        }

        /// It throws an exception.
        IAggregateFunction::addBatchLookupTable8(row_begin, row_end, map, place_offset, std::move(init), key, columns, arena);
    }

private:
    static constexpr size_t max_size_of_state = 16;

    /// A state like `SingleValueDataFixed` knows if a row was added to it, so it needs no separate flag.
    static constexpr bool state_has_flag = requires(const Data & data) { data.has(); };

    static bool hasRows(const Data & place, bool flag)
    {
        if constexpr (state_has_flag)
            return place.has();
        else
            return flag;
    }

    void addBatchLookupTable8Impl(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * map,
        size_t place_offset,
        const std::function<void(AggregateDataPtr &)> & init,
        const UInt8 * key,
        const IColumn ** columns) const
    {
        const Derived & func = *static_cast<const Derived *>(this);

        /// Will use UNROLL_COUNT number of lookup tables.

        static constexpr size_t UNROLL_COUNT = 4;

        std::unique_ptr<Data[]> places{new Data[256 * UNROLL_COUNT]};
        bool has_data[256 * UNROLL_COUNT]{}; /// Separate flags array to avoid heavy initialization.

        /// Table `j` gets the `j`-th of `UNROLL_COUNT` consecutive row ranges, so merging tables in order keeps row order.
        size_t range_size = (row_end - row_begin) / UNROLL_COUNT;
        for (size_t offset = 0; offset < range_size; ++offset)
        {
            for (size_t j = 0; j < UNROLL_COUNT; ++j)
            {
                size_t row = row_begin + j * range_size + offset;
                size_t idx = j * 256 + key[row];
                if constexpr (!state_has_flag)
                {
                    if (unlikely(!has_data[idx]))
                        has_data[idx] = true;
                }
                func.add(reinterpret_cast<char *>(&places[idx]), columns, row, nullptr);
            }
        }

        /// Merge data from every lookup table to the final destination.

        for (size_t k = 0; k < 256; ++k)
        {
            for (size_t j = 0; j < UNROLL_COUNT; ++j)
            {
                size_t idx = j * 256 + k;
                if (hasRows(places[idx], has_data[idx]))
                {
                    AggregateDataPtr & place = map[k];
                    if (unlikely(!place))
                        init(place);

                    func.merge(place + place_offset, reinterpret_cast<const char *>(&places[idx]), nullptr);
                }
            }
        }

        /// Process tails and add directly to the final destination.

        for (size_t i = row_begin + range_size * UNROLL_COUNT; i < row_end; ++i)
        {
            size_t k = key[i];
            AggregateDataPtr & place = map[k];
            if (unlikely(!place))
                init(place);

            func.add(place + place_offset, columns, i, nullptr);
        }
    }
};


/// Which arguments of `Variant` type an aggregate function cannot process natively.
/// `AggregateFunctionFactory` converts such arguments to `Nullable` of the least common supertype
/// of the alternatives with `AggregateFunctionVariantAdapter`.
enum class VariantArgumentsConversion : UInt8
{
    /// The function processes `Variant` arguments natively (example: any, count, groupArray), or does not accept them at all.
    None,
    /// The function does not support `Variant` arguments (example: sum, avg, quantile).
    All,
    /// The first argument is processed natively, and the other arguments are not supported (example: argMin, topKWeighted).
    AllExceptFirst,
};

/// Properties of aggregate function that are independent of argument types and parameters.
struct AggregateFunctionProperties
{
    /** When the function is wrapped with Null combinator,
      * should we return Nullable type with NULL when no values were aggregated
      * or we should return non-Nullable type with default value (example: count, countDistinct).
      */
    bool returns_default_when_only_null = false;

    /** Result varies depending on the data order (example: groupArray).
      * Some may also name this property as "non-commutative".
      */
    bool is_order_dependent = false;

    /** The result is correct only if each state receives its rows in order. In another order the result is wrong,
      * not just different as for `is_order_dependent` (examples: `deltaSum` and `deltaSumTimestamp`, which compare
      * each row with the previous one). `deltaSumTimestamp` orders the states it merges by their timestamps, so it
      * is correct on any number of streams, while `deltaSum` is correct only on one. An aggregation that adds the
      * rows of several streams to one state cannot honor it.
      */
    bool requires_ordered_rows_per_state = false;

    /// Indicates if it's actually window function.
    bool is_window_function = false;

    VariantArgumentsConversion variant_arguments_conversion = VariantArgumentsConversion::None;

    /// Duplicate rows do not change the result (examples: min, max, any, uniq), so the -Distinct combinator is redundant.
    bool ignores_identical_values = false;
};


}

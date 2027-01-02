#pragma once

#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnDecimal.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/Prefetching.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/AlignedUnion.h>

namespace DB
{
class Arena;
class ReadBuffer;
struct Settings;
class WriteBuffer;

/// Base class for Aggregation data that stores one of passed values: min, any, argMax...
/// It's setup as a virtual class so we can avoid templates when we need to extend them (argMax, SingleValueOrNull)
struct SingleValueDataBase
{
    /// Any subclass (numeric, string, generic) must be smaller than MAX_STORAGE_SIZE
    /// We use this knowledge to create composite data classes that use them directly by reserving a 'memory_block'
    /// For example argMin holds 1 of these (for the result), while keeping a template for the value
    static constexpr UInt32 MAX_STORAGE_SIZE = 64;

    virtual ~SingleValueDataBase() = default;
    [[nodiscard]] virtual bool has() const = 0;
    virtual void insertResultInto(IColumn &, const DataTypePtr & type) const = 0;
    virtual void write(WriteBuffer &, const ISerialization &) const = 0;
    virtual void read(ReadBuffer &, const ISerialization &, const DataTypePtr & type, Arena *) = 0;

    [[nodiscard]] virtual bool isEqualTo(const IColumn & column, size_t row_num) const = 0;
    [[nodiscard]] virtual bool isEqualTo(const SingleValueDataBase &) const = 0;
    virtual void set(const IColumn &, size_t row_num, Arena *) = 0;
    virtual void set(const SingleValueDataBase &, Arena *) = 0;
    virtual bool setIfSmaller(const IColumn &, size_t row_num, Arena *) = 0;
    virtual bool setIfSmaller(const SingleValueDataBase &, Arena *) = 0;
    virtual bool setIfGreater(const IColumn &, size_t row_num, Arena *) = 0;
    virtual bool setIfGreater(const SingleValueDataBase &, Arena *) = 0;
    /// Whether `setIfSmaller` / `setIfGreater` with the same argument would replace the value, without replacing it.
    [[nodiscard]] virtual bool wouldSetIfSmaller(const SingleValueDataBase &) const = 0;
    [[nodiscard]] virtual bool wouldSetIfGreater(const SingleValueDataBase &) const = 0;

    /// Given a column, sets the internal value to the smallest or greatest value from the column
    /// Used to implement batch min/max
    virtual void setSmallest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena);
    virtual void setGreatest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena);
    virtual void setSmallestNotNullIf(const IColumn &, const UInt8 * __restrict, const UInt8 * __restrict, size_t, size_t, Arena *);
    virtual void setGreatestNotNullIf(const IColumn &, const UInt8 * __restrict, const UInt8 * __restrict, size_t, size_t, Arena *);

    /// Given a column returns the index of the smallest or greatest value in it
    /// Doesn't return anything if the column is empty
    /// There are used to implement argMin / argMax
    [[nodiscard]] virtual std::optional<size_t> getSmallestIndex(const IColumn & column, size_t row_begin, size_t row_end) const;
    [[nodiscard]] virtual std::optional<size_t> getGreatestIndex(const IColumn & column, size_t row_begin, size_t row_end) const;
    virtual std::optional<size_t> getSmallestIndexNotNullIf(
        const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const;
    virtual std::optional<size_t> getGreatestIndexNotNullIf(
        const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const;
};


#define FOR_SINGLE_VALUE_NUMERIC_TYPES(M) \
    M(UInt8) \
    M(UInt16) \
    M(UInt32) \
    M(UInt64) \
    M(UInt128) \
    M(UInt256) \
    M(Int8) \
    M(Int16) \
    M(Int32) \
    M(Int64) \
    M(Int128) \
    M(Int256) \
    M(Float32) \
    M(Float64) \
    M(Decimal32) \
    M(Decimal64) \
    M(Decimal128) \
    M(Decimal256) \
    M(DateTime64)

/// The 512-bit types do not fit into `SingleValueDataNumeric` and `SingleValueDataBaseMemoryBlock`, and making
/// room for them there would enlarge the state of `min`, `max`, `any`, `argMin` and `argMax` for every type.
/// So they have `SingleValueDataFixed` only: it is used where the type of the data is known at compile time,
/// and the composite data, which is built in a memory block, takes the generic implementation for them.
#define FOR_SINGLE_VALUE_WIDE_NUMERIC_TYPES(M) \
    M(UInt512) \
    M(Int512) \
    M(Decimal512)

/// For numeric values (without inheritance, for performance sensitive functions and JIT)
template <typename T>
struct SingleValueDataFixed
{
    static constexpr bool is_compilable = true;
    using Self = SingleValueDataFixed;
    using ColVecType = ColumnVectorOrDecimal<T>;

    T value = T{};
    /// We need to remember if at least one value has been passed.
    /// This is necessary for AggregateFunctionIf, merging states, JIT (where simple add is used), etc
    bool has_value = false;

    static constexpr size_t serialized_size_bound = sizeof(bool) + sizeof(T);

    [[nodiscard]] bool has() const { return has_value; }
    void insertResultInto(IColumn & to, const DataTypePtr & type) const;

    /// `out` is either a WriteBuffer or a raw `char *` cursor; both are advanced past the state.
    template <typename Out>
    void write(Out & out, const ISerialization &) const
    {
        writeBinary(has(), out);
        if (has())
            writeBinaryLittleEndian(value, out);
    }

    void read(ReadBuffer & buf, const ISerialization &, const DataTypePtr &, Arena *)
    {
        readBinary(has_value, buf);
        if (has())
            readBinaryLittleEndian(value, buf);
    }

    [[nodiscard]] bool isEqualTo(const IColumn & column, size_t index) const;
    [[nodiscard]] bool isEqualTo(const Self & to) const;

    void set(const IColumn & column, size_t row_num, Arena *);
    void set(const Self & to, Arena *);

    bool setIfSmaller(const T & to);
    bool setIfGreater(const T & to);

    bool setIfSmaller(const Self & to, Arena * arena);
    bool setIfGreater(const Self & to, Arena * arena);
    [[nodiscard]] bool wouldSetIfSmaller(const Self & to) const;
    [[nodiscard]] bool wouldSetIfGreater(const Self & to) const;
    bool setIfSmaller(const IColumn & column, size_t row_num, Arena * arena);
    bool setIfGreater(const IColumn & column, size_t row_num, Arena * arena);
    void setSmallest(const IColumn & column, size_t row_begin, size_t row_end, Arena *);
    void setGreatest(const IColumn & column, size_t row_begin, size_t row_end, Arena *);
    void setSmallestNotNullIf(
        const IColumn & column,
        const UInt8 * __restrict null_map,
        const UInt8 * __restrict if_map,
        size_t row_begin,
        size_t row_end,
        Arena *);
    void setGreatestNotNullIf(
        const IColumn & column,
        const UInt8 * __restrict null_map,
        const UInt8 * __restrict if_map,
        size_t row_begin,
        size_t row_end,
        Arena *);

    [[nodiscard]] std::optional<size_t> getSmallestIndex(const IColumn & column, size_t row_begin, size_t row_end) const;
    [[nodiscard]] std::optional<size_t> getGreatestIndex(const IColumn & column, size_t row_begin, size_t row_end) const;
    std::optional<size_t> getSmallestIndexNotNullIf(
        const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const;
    std::optional<size_t> getGreatestIndexNotNullIf(
        const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const;

    static bool allocatesMemoryInArena() { return false; }

#if USE_EMBEDDED_COMPILER
    static constexpr size_t has_value_offset = offsetof(Self, has_value);
    static constexpr size_t value_offset = offsetof(Self, value);

    static bool isCompilable(const IDataType & type);
    static llvm::Value * getValuePtrFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr);
    static llvm::Value * getValueFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr);
    static llvm::Value * getHasValuePtrFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr);
    static llvm::Value * getHasValueFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr);

    static void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr);
    static llvm::Value * compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr);

    static void compileSetValueFromNumber(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check);
    static void
    compileSetValueFromAggregation(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * aggregate_data_src_ptr);

    static void compileAny(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check);
    static void compileAnyMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr);

    static void compileAnyLast(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check);
    static void
    compileAnyLastMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr);

    template <bool isMin>
    static void compileMinMax(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check);
    template <bool isMin>
    static void
    compileMinMaxMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr);
    static void compileMin(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check);
    static void compileMinMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr);
    static void compileMax(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check);
    static void compileMaxMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr);
#endif
};

#define DISPATCH(TYPE) \
    extern template struct SingleValueDataFixed<TYPE>; \
    static_assert( \
        sizeof(SingleValueDataFixed<TYPE>) <= SingleValueDataBase::MAX_STORAGE_SIZE, "Incorrect size of SingleValueDataFixed struct");

FOR_SINGLE_VALUE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH

#define DISPATCH(TYPE) extern template struct SingleValueDataFixed<TYPE>;

FOR_SINGLE_VALUE_WIDE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH

/// For numeric values inheriting from SingleValueDataBase
template <typename T>
struct SingleValueDataNumeric final : public SingleValueDataBase
{
    using Self = SingleValueDataNumeric<T>;
    using Base = SingleValueDataFixed<T>;

private:
    /// 32 bytes for types of 256 bits, + 8 bytes for the virtual table pointer.
    static constexpr size_t base_memory_reserved_size = 40;
    struct alignas(alignof(Base)) PrivateMemory
    {
        char memory[base_memory_reserved_size];
        Base & get() { return *reinterpret_cast<Base *>(memory); }
        [[nodiscard]] const Base & get() const { return *reinterpret_cast<const Base *>(memory); }
    };
    static_assert(sizeof(Base) <= base_memory_reserved_size);

    PrivateMemory memory;

public:
    static constexpr bool is_compilable = false;

    SingleValueDataNumeric();
    ~SingleValueDataNumeric() override;

    [[nodiscard]] bool has() const override;
    void insertResultInto(IColumn & to, const DataTypePtr & type) const override;
    void write(WriteBuffer & buf, const ISerialization & serialization) const override;
    void read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr &, Arena * arena) override;
    [[nodiscard]] bool isEqualTo(const IColumn & column, size_t index) const override;
    [[nodiscard]] bool isEqualTo(const SingleValueDataBase & to) const override;

    void set(const IColumn & column, size_t row_num, Arena * arena) override;
    void set(const SingleValueDataBase & to, Arena * arena) override;

    bool setIfSmaller(const SingleValueDataBase & to, Arena * arena) override;
    bool setIfGreater(const SingleValueDataBase & to, Arena * arena) override;
    [[nodiscard]] bool wouldSetIfSmaller(const SingleValueDataBase & other) const override;
    [[nodiscard]] bool wouldSetIfGreater(const SingleValueDataBase & other) const override;
    bool setIfSmaller(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfGreater(const IColumn & column, size_t row_num, Arena * arena) override;
    void setSmallest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena) override;
    void setGreatest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena) override;
    void setSmallestNotNullIf(
        const IColumn & column,
        const UInt8 * __restrict null_map,
        const UInt8 * __restrict if_map,
        size_t row_begin,
        size_t row_end,
        Arena * arena) override;
    void setGreatestNotNullIf(
        const IColumn & column,
        const UInt8 * __restrict null_map,
        const UInt8 * __restrict if_map,
        size_t row_begin,
        size_t row_end,
        Arena * arena) override;

    [[nodiscard]] std::optional<size_t> getSmallestIndex(const IColumn & column, size_t row_begin, size_t row_end) const override;
    [[nodiscard]] std::optional<size_t> getGreatestIndex(const IColumn & column, size_t row_begin, size_t row_end) const override;
    std::optional<size_t> getSmallestIndexNotNullIf(
        const IColumn & column,
        const UInt8 * __restrict null_map,
        const UInt8 * __restrict if_map,
        size_t row_begin,
        size_t row_end) const override;
    std::optional<size_t> getGreatestIndexNotNullIf(
        const IColumn & column,
        const UInt8 * __restrict null_map,
        const UInt8 * __restrict if_map,
        size_t row_begin,
        size_t row_end) const override;

    static bool allocatesMemoryInArena() { return false; }
};

#define DISPATCH(TYPE) \
    extern template struct SingleValueDataNumeric<TYPE>; \
    static_assert( \
        sizeof(SingleValueDataNumeric<TYPE>) <= SingleValueDataBase::MAX_STORAGE_SIZE, "Incorrect size of SingleValueDataNumeric struct");

FOR_SINGLE_VALUE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH


/** For strings. Short strings are stored in the object itself, and long strings are allocated separately.
  * NOTE It could also be suitable for arrays of numbers.
//  */
struct SingleValueDataString final : public SingleValueDataBase
{
private:
    using Self = SingleValueDataString;

    /// Size of the string plus one. Zero indicates that there is no value.
    UInt32 size = 0;
    UInt32 capacity = 0; /// power of two or zero

    //// TODO: Maybe instead of a virtual class we need to go with a std::variant of the 3 to avoid reserving space for the vtable
    static constexpr UInt32 MAX_SMALL_STRING_SIZE
        = SingleValueDataBase::MAX_STORAGE_SIZE - sizeof(size) - sizeof(capacity) - sizeof(SingleValueDataBase);
    static constexpr UInt32 MAX_STRING_SIZE = std::numeric_limits<Int32>::max();

    union
    {
        char * large_data{}; /// Always allocated in arena
        char small_data[MAX_SMALL_STRING_SIZE];
    };

    [[nodiscard]] bool isSmall() const { return capacity == 0; }
    char * getDataMutable();
    [[nodiscard]] const char * getData() const;
    [[nodiscard]] std::string_view getStringView() const;
    void allocateLargeDataIfNeeded(UInt32 size_to_reserve, Arena * arena);
    void changeImpl(std::string_view value, Arena * arena);

public:
    static constexpr bool is_compilable = false;

    [[nodiscard]] bool has() const override { return size != 0; }
    /// The value when its bytes are in an arena allocation apart from the state, and empty otherwise.
    [[nodiscard]] std::string_view getValueOutsideState() const
    {
        return has() && !isSmall() ? std::string_view{large_data, size - 1} : std::string_view{};
    }
    void insertResultInto(IColumn & to, const DataTypePtr & type) const override;
    void write(WriteBuffer & buf, const ISerialization & /*serialization*/) const override;
    void read(ReadBuffer & buf, const ISerialization & /*serialization*/, const DataTypePtr & /*type*/, Arena * arena) override;

    [[nodiscard]] bool isEqualTo(const IColumn & column, size_t row_num) const override;
    [[nodiscard]] bool isEqualTo(const SingleValueDataBase &) const override;
    void set(const IColumn & column, size_t row_num, Arena * arena) override;
    void set(const SingleValueDataBase &, Arena * arena) override;

    bool setIfSmaller(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfSmaller(const SingleValueDataBase &, Arena * arena) override;

    bool setIfGreater(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfGreater(const SingleValueDataBase &, Arena * arena) override;
    [[nodiscard]] bool wouldSetIfSmaller(const SingleValueDataBase & other) const override;
    [[nodiscard]] bool wouldSetIfGreater(const SingleValueDataBase & other) const override;

    static bool allocatesMemoryInArena() { return true; }
};

static_assert(sizeof(SingleValueDataString) == SingleValueDataBase::MAX_STORAGE_SIZE, "Incorrect size of SingleValueDataString struct");

/// Prefetches the cache lines that `[begin, begin + size)` intersects, at most `max_lines` of them.
ALWAYS_INLINE inline void prefetchLines(const void * begin, size_t size, size_t max_lines)
{
    if (size == 0 || max_lines == 0)
        return;
    const uintptr_t first = reinterpret_cast<uintptr_t>(begin) / CH_CACHE_LINE_SIZE;
    const uintptr_t last_in_range = (reinterpret_cast<uintptr_t>(begin) + size - 1) / CH_CACHE_LINE_SIZE;
    const uintptr_t last = first + std::min<uintptr_t>(last_in_range - first, max_lines - 1);
    for (uintptr_t line = first; line <= last; ++line)
        prefetchAddress(reinterpret_cast<const void *>(line * CH_CACHE_LINE_SIZE));
}

template <typename Data, bool destroy, typename Function, typename GetValueOutsideState>
void insertResultsWithPrefetch(
    const Function & function,
    size_t row_begin,
    size_t row_end,
    const AggregateDataPtr * places,
    size_t place_offset,
    IColumn & to,
    Arena * arena,
    GetValueOutsideState && get_value_outside_state)
{
    /// A value is prefetched later than its state, because its address is read from the state.
    static constexpr size_t state_prefetch_distance = 32;
    static constexpr size_t value_prefetch_distance = 16;
    static constexpr size_t max_state_lines = sizeof(Data) / CH_CACHE_LINE_SIZE + 2;
    static constexpr size_t max_value_lines = 4;

    size_t i = row_begin;
    try
    {
        for (; i < row_end; ++i)
        {
            if (i + state_prefetch_distance < row_end)
                prefetchLines(places[i + state_prefetch_distance] + place_offset, sizeof(Data), max_state_lines);
            if (i + value_prefetch_distance < row_end)
            {
                const std::string_view value = get_value_outside_state(places[i + value_prefetch_distance] + place_offset);
                prefetchLines(value.data(), value.size(), max_value_lines);
            }
            function.insertResultInto(places[i] + place_offset, to, arena);
            if constexpr (destroy)
                function.destroyUpToState(places[i] + place_offset);
        }
    }
    catch (...)
    {
        if constexpr (destroy)
            for (; i < row_end; ++i)
                function.destroy(places[i] + place_offset);
        throw;
    }
}

template <typename Derived>
class SingleStringDataHelper : public IAggregateFunctionDataHelper<SingleValueDataString, Derived>
{
private:
    using Base = IAggregateFunctionDataHelper<SingleValueDataString, Derived>;

    template <bool destroy>
    void insertResults(
        size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena * arena) const
    {
        insertResultsWithPrefetch<SingleValueDataString, destroy>(
            static_cast<const Derived &>(*this), row_begin, row_end, places, place_offset, to, arena,
            [](ConstAggregateDataPtr place) { return Base::data(place).getValueOutsideState(); });
    }

public:
    using Base::Base;

    void insertResultIntoBatch(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena * arena) const override
    {
        insertResults<true>(row_begin, row_end, places, place_offset, to, arena);
    }

    void insertResultIntoBatchWithoutDestroying(
        size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena * arena) const override
    {
        insertResults<false>(row_begin, row_end, places, place_offset, to, arena);
    }
};

template <typename Data, typename Derived>
using SingleValueDataHelper = std::conditional_t<
    std::is_same_v<Data, SingleValueDataString>, SingleStringDataHelper<Derived>, IAggregateFunctionDataHelper<Data, Derived>>;

/// For any other value types.
template <bool holds_strings>
struct SingleValueDataGenericImpl final : public SingleValueDataBase
{
    static constexpr bool is_compilable = false;

private:
    using Self = SingleValueDataGenericImpl;
    Field value;

public:
    [[nodiscard]] bool has() const override { return !value.isNull(); }
    void insertResultInto(IColumn & to, const DataTypePtr & type) const override;
    void write(WriteBuffer & buf, const ISerialization & serialization) const override;
    void read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & type, Arena *) override;

    [[nodiscard]] bool isEqualTo(const IColumn & column, size_t row_num) const override;
    [[nodiscard]] bool isEqualTo(const SingleValueDataBase & other) const override;
    void set(const IColumn & column, size_t row_num, Arena *) override;
    void set(const SingleValueDataBase & other, Arena *) override;

    bool setIfSmaller(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfSmaller(const SingleValueDataBase & other, Arena *) override;
    bool setIfGreater(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfGreater(const SingleValueDataBase & other, Arena *) override;
    [[nodiscard]] bool wouldSetIfSmaller(const SingleValueDataBase & other) const override;
    [[nodiscard]] bool wouldSetIfGreater(const SingleValueDataBase & other) const override;

    static bool allocatesMemoryInArena() { return false; }
};

using SingleValueDataGeneric = SingleValueDataGenericImpl<false>;
/// For value types that can hold strings: a `Field` allocates them with `operator new`, which the memory tracker counts
/// but does not refuse, so every store is followed by `checkMemoryLimitAfterStoringField`.
using SingleValueDataGenericWithStrings = SingleValueDataGenericImpl<true>;
extern template struct SingleValueDataGenericImpl<false>;
extern template struct SingleValueDataGenericImpl<true>;

static_assert(sizeof(SingleValueDataGeneric) <= SingleValueDataBase::MAX_STORAGE_SIZE, "Incorrect size of SingleValueDataGeneric struct");
static_assert(sizeof(SingleValueDataGenericWithStrings) <= SingleValueDataBase::MAX_STORAGE_SIZE, "Incorrect size of SingleValueDataGenericWithStrings struct");

/// The same as SingleValueDataGeneric but stores value inside IColumn instead of Field.
/// It's less performant as IColumn is not optimized to store single value.
/// But for some data types storing value inside Field can lead to issues, for such
/// types this struct can be used.
struct SingleValueDataGenericWithColumn final : public SingleValueDataBase
{
    static constexpr bool is_compilable = false;

private:
    using Self = SingleValueDataGenericWithColumn;
    ColumnPtr value;

public:
    [[nodiscard]] bool has() const override { return value.operator bool(); }
    void insertResultInto(IColumn & to, const DataTypePtr & type) const override;
    void write(WriteBuffer & buf, const ISerialization & serialization) const override;
    void read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & type, Arena *) override;

    [[nodiscard]] bool isEqualTo(const IColumn & column, size_t row_num) const override;
    [[nodiscard]] bool isEqualTo(const SingleValueDataBase & other) const override;
    void set(const IColumn & column, size_t row_num, Arena *) override;
    void set(const SingleValueDataBase & other, Arena *) override;

    bool setIfSmaller(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfSmaller(const SingleValueDataBase & other, Arena *) override;
    bool setIfGreater(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfGreater(const SingleValueDataBase & other, Arena *) override;
    [[nodiscard]] bool wouldSetIfSmaller(const SingleValueDataBase & other) const override;
    [[nodiscard]] bool wouldSetIfGreater(const SingleValueDataBase & other) const override;

    static bool allocatesMemoryInArena() { return false; }
};

static_assert(sizeof(SingleValueDataGenericWithColumn) <= SingleValueDataBase::MAX_STORAGE_SIZE, "Incorrect size of SingleValueDataGenericWithColumn struct");

/// A variant of SingleValueData that does not own the value, but rather references a value in a column
struct SingleValueReference final : public SingleValueDataBase
{
    static constexpr bool is_compilable = false;
    using Self = SingleValueReference;

    ColumnPtr column_ref;
    size_t row_number{};

    [[nodiscard]] bool has() const override { return column_ref != nullptr; }
    void insertResultInto(IColumn & to, const DataTypePtr & type) const override;
    void write(WriteBuffer & buf, const ISerialization & /*serialization*/) const override;
    void read(ReadBuffer & buf, const ISerialization & /*serialization*/, const DataTypePtr & /*type*/, Arena * arena) override;

    [[nodiscard]] bool isEqualTo(const IColumn & column, size_t row_num) const override;
    [[nodiscard]] bool isEqualTo(const SingleValueDataBase &) const override;
    void set(const IColumn & column, size_t row_num, Arena * arena) override;
    void set(const SingleValueDataBase &, Arena * arena) override;

    bool setIfSmaller(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfSmaller(const SingleValueDataBase &, Arena * arena) override;

    bool setIfGreater(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfGreater(const SingleValueDataBase &, Arena * arena) override;
    [[nodiscard]] bool wouldSetIfSmaller(const SingleValueDataBase & other) const override;
    [[nodiscard]] bool wouldSetIfGreater(const SingleValueDataBase & other) const override;

    static bool allocatesMemoryInArena() { return false; }
};

static_assert(sizeof(SingleValueReference) <= SingleValueDataBase::MAX_STORAGE_SIZE, "Incorrect size of SingleValueReference struct");

bool canUseFieldForValueData(const DataTypePtr & value_type);
/// False only for types whose values cannot hold strings in a `Field`: numbers and `Nullable`/`Array`/`Tuple`/`Map` of them.
bool singleValueTypeHoldsStrings(const DataTypePtr & value_type);
/// Checks the memory limits when the memory of this thread has grown by 1 MiB or shrunk since its last check, or when
/// it is charged to another tracker than at that check.
void checkMemoryLimitAfterStoringField();

/// min, max, any, anyLast, anyHeavy, etc...
template <template <typename, bool...> class AggregateFunctionTemplate, bool unary, bool... isMin>
static IAggregateFunction *
createAggregateFunctionSingleValue(const String & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertNoParameters(name, parameters);
    if constexpr (unary)
        assertUnary(name, argument_types);
    else
        assertBinary(name, argument_types);

    const DataTypePtr & value_type = unary ? argument_types[0] : argument_types[1];
    WhichDataType which(value_type);
#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) \
        return new AggregateFunctionTemplate<SingleValueDataFixed<TYPE>, isMin...>(argument_types); /// NOLINT
    FOR_SINGLE_VALUE_NUMERIC_TYPES(DISPATCH)
    FOR_SINGLE_VALUE_WIDE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH

    if (which.idx == TypeIndex::Date)
        return new AggregateFunctionTemplate<SingleValueDataFixed<DataTypeDate::FieldType>, isMin...>(argument_types);
    if (which.idx == TypeIndex::DateTime)
        return new AggregateFunctionTemplate<SingleValueDataFixed<DataTypeDateTime::FieldType>, isMin...>(argument_types);
    if (which.idx == TypeIndex::String)
        return new AggregateFunctionTemplate<SingleValueDataString, isMin...>(argument_types);

    if (canUseFieldForValueData(value_type))
    {
        if (singleValueTypeHoldsStrings(value_type))
            return new AggregateFunctionTemplate<SingleValueDataGenericWithStrings, isMin...>(argument_types);
        return new AggregateFunctionTemplate<SingleValueDataGeneric, isMin...>(argument_types);
    }
    return new AggregateFunctionTemplate<SingleValueDataGenericWithColumn, isMin...>(argument_types);
}

/// Helper to allocate enough memory to store any derived class
struct SingleValueDataBaseMemoryBlock
{
    AlignedUnionT<
        SingleValueDataBase::MAX_STORAGE_SIZE,
        SingleValueDataNumeric<Decimal256>, /// We check all types in generateSingleValueFromType
        SingleValueDataString,
        SingleValueDataGeneric,
        SingleValueDataGenericWithStrings,
        SingleValueDataGenericWithColumn>
        memory;
    SingleValueDataBase & get() { return *reinterpret_cast<SingleValueDataBase *>(&memory); }
    [[nodiscard]] const SingleValueDataBase & get() const { return *reinterpret_cast<const SingleValueDataBase *>(&memory); }
};

static_assert(alignof(SingleValueDataBaseMemoryBlock) == 8);

/// For Data classes that want to compose on top of SingleValueDataBase values, like argMax or singleValueOrNull
/// It will build the object based on the type on the memory block provided
void generateSingleValueFromType(const DataTypePtr & type, SingleValueDataBaseMemoryBlock & data);

bool singleValueTypeAllocatesMemoryInArena(TypeIndex idx);

/// Whether the comparisons of the single-value states order the values of `type` totally, so that the extreme
/// of several values does not depend on their order. Floating point is excluded, because a `NaN` compares as
/// neither larger nor smaller, and so are compound types, which may contain floating-point elements.
bool singleValueTypeIsTotallyOrdered(const DataTypePtr & type);

/// Bridges the single-value Data classes to IAggregateFunction's bulk serialization hooks: only the
/// fixed-width ones declare a bound, the string and generic ones keep the per-state path.
template <typename Data>
concept HasSerializedSizeBound = requires { Data::serialized_size_bound; };

template <typename Data>
constexpr std::optional<size_t> singleValueSerializedSizeBound()
{
    if constexpr (HasSerializedSizeBound<Data>)
        return Data::serialized_size_bound;
    else
        return std::nullopt;
}
}

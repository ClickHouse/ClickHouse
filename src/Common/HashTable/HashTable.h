#pragma once

#include <Core/Defines.h>
#include <base/types.h>
#include <base/sanitizer_defs.h>
#include <base/arithmeticOverflow.h>
#include <Common/Exception.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>

#include <Common/CacheLine.h>
#include <Common/HashTable/HashTableAllocator.h>
#include <Common/HashTable/HashTableGrowthBudget.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/HashTable/Prefetching.h>

#include <boost/noncopyable.hpp>

#include <algorithm>
#include <concepts>
#include <limits>
#include <optional>
#include <utility>
#include <math.h>
#include <string.h>

#ifdef DBMS_HASH_MAP_DEBUG_RESIZES
    #include <iostream>
    #include <iomanip>
    #include <Common/Stopwatch.h>
#endif

/** NOTE HashTable could only be used for memmoveable (position independent) types.
  * Example: std::string is not position independent in libstdc++ with C++11 ABI or in libc++.
  * Also, key in hash table must be of a type, such as that zero bytes is compared equals to zero key.
  */


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NO_AVAILABLE_DATA;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int TOO_LARGE_ARRAY_SIZE;
}
}


/** The state of the hash table that affects the properties of its cells.
  * Used as a template parameter.
  * For example, there is an implementation of an instantly clearable hash table - ClearableHashMap.
  * For it, each cell holds the version number, and in the hash table itself is the current version.
  *  When clearing, the current version simply increases; All cells with a mismatching version are considered empty.
  *  Another example: for an approximate calculation of the number of unique visitors, there is a hash table for UniquesHashSet.
  *  It has the concept of "degree". At each overflow, cells with keys that do not divide by the corresponding power of the two are deleted.
  */
struct HashTableNoState
{
    /// Serialization, in binary and text form.
    void write(DB::WriteBuffer &) const         {}
    void writeText(DB::WriteBuffer &) const     {}

    /// Deserialization, in binary and text form.
    void read(DB::ReadBuffer &)                 {}
    void readText(DB::ReadBuffer &)             {}
};


/** Numbers are compared bitwise.
  * Complex types are compared by operator== as usual (this is important if there are gaps).
  *
  * This is needed if you use floats as keys. They are compared by bit equality.
  * Otherwise the invariants in hash table probing do not met when NaNs are present.
  */
template <typename T>
inline ALWAYS_INLINE bool bitEquals(T a, T b)
{
    if constexpr (is_floating_point<T>)
        /// Note that memcmp with constant size is a compiler builtin.
        return 0 == memcmp(&a, &b, sizeof(T)); /// NOLINT
    else
        return a == b;
}


/// These functions can be overloaded for custom types.
namespace ZeroTraits
{

template <typename T>
bool check(const T x)
{
    return bitEquals(x, T{});
}

template <typename T>
void set(T & x) { x = T{}; }

}


/**
  * getKey/Mapped -- methods to get key/"mapped" values from the LookupResult returned by find() and
  * emplace() methods of HashTable. Must not be called for a null LookupResult.
  *
  * We don't use iterators for lookup result. Instead, LookupResult is a pointer of some kind. There
  * are methods getKey/Mapped, that return references or values to key/"mapped" values.
  *
  * Different hash table implementations support this interface to a varying degree:
  *
  * 1) Hash tables that store neither the key in its original form, nor a "mapped" value:
  *    FixedHashTable or StringHashTable. Neither GetKey nor GetMapped are supported, the only valid
  *    operation is checking LookupResult for null.
  *
  * 2) Hash maps that do not store the key, e.g. FixedHashMap or StringHashMap. Only GetMapped is
  *    supported.
  *
  * 3) Hash tables that store the key and do not have a "mapped" value, e.g. the normal HashTable.
  *    GetKey returns the key, and GetMapped returns a zero void pointer. This simplifies generic
  *    code that works with mapped values: it can overload on the return type of GetMapped(), and
  *    doesn't need other parameters. One example is Cell::setMapped() function.
  *
  * 4) Hash tables that store both the key and the "mapped" value, e.g. HashMap. Both GetKey and
  *    GetMapped are supported.
  *
  * The implementation side goes as follows:
  *
  * for (1), LookupResult->getKey = const VoidKey, LookupResult->getMapped = VoidMapped;
  *
  * for (2), LookupResult->getKey = const VoidKey, LookupResult->getMapped = Mapped &;
  *
  * for (3) and (4), LookupResult->getKey = const Key [&], LookupResult->getMapped = Mapped &;
  * VoidKey and VoidMapped may have specialized function overloads for generic code.
  */

struct VoidKey {};
struct VoidMapped
{
    template <typename T>
    auto & operator=(const T &)
    {
        return *this;
    }
};

/** Compile-time interface for cell of the hash table.
  * Different cell types are used to implement different hash tables.
  * The cell must contain a key.
  * It can also contain a value and arbitrary additional data
  *  (example: the stored hash value; version number for ClearableHashMap).
  */
template <typename Key, typename Hash, typename TState = HashTableNoState>
struct HashTableCell
{
    using State = TState;

    using key_type = Key;
    using value_type = Key;
    using mapped_type = VoidMapped;

    Key key;

    HashTableCell() {} /// NOLINT

    /// Create a cell with the given key / key and value.
    HashTableCell(const Key & key_, const State &) : key(key_) {}

    /// Get the key (externally).
    [[nodiscard]] const Key & getKey() const { return key; }
    [[nodiscard]] VoidMapped getMapped() const { return {}; }
    [[nodiscard]] const value_type & getValue() const { return key; }

    /// Get the key (internally).
    static const Key & getKey(const value_type & value) { return value; }  /// NOLINT(bugprone-return-const-ref-from-parameter)

    /// Are the keys at the cells equal?
    [[nodiscard]] bool ALWAYS_INLINE keyEquals(const Key & key_) const { return bitEquals(key, key_); }
    [[nodiscard]] bool ALWAYS_INLINE keyEquals(const Key & key_, size_t /*hash_*/) const { return bitEquals(key, key_); }
    [[nodiscard]] bool ALWAYS_INLINE keyEquals(const Key & key_, size_t /*hash_*/, const State & /*state*/) const { return bitEquals(key, key_); }

    /// If the cell can remember the value of the hash function, then remember it.
    void setHash(size_t /*hash_value*/) {}

    /// If the cell can store the hash value in itself, then return the stored value.
    /// It must be at least once calculated before.
    /// If storing the hash value is not provided, then just compute the hash.
    [[nodiscard]] size_t getHash(const Hash & hash) const { return hash(key); }

    /// Whether the key is zero. In the main buffer, cells with a zero key are considered empty.
    /// If zero keys can be inserted into the table, then the cell for the zero key is stored separately, not in the main buffer.
    /// Zero keys must be such that the zeroed-down piece of memory is a zero key.
    [[nodiscard]] bool isZero(const State & state) const { return isZero(key, state); }
    static bool isZero(const Key & key, const State & /*state*/) { return ZeroTraits::check(key); }

    /// Set the key value to zero.
    void setZero() { ZeroTraits::set(key); }

    /// Do the hash table need to store the zero key separately (that is, can a zero key be inserted into the hash table).
    static constexpr bool need_zero_value_storage = true;

    /// Set the mapped value, if any (for HashMap), to the corresponding `value`.
    void setMapped(const value_type & /*value*/) {}

    /// Serialization, in binary and text form.
    void write(DB::WriteBuffer & wb) const         { DB::writeBinaryLittleEndian(key, wb); }
    void writeText(DB::WriteBuffer & wb) const     { DB::writeDoubleQuoted(key, wb); }

    /// Deserialization, in binary and text form.
    void read(DB::ReadBuffer & rb)        { DB::readBinaryLittleEndian(key, rb); }
    void readText(DB::ReadBuffer & rb)    { DB::readDoubleQuoted(key, rb); }

};

/** Determines the size of the hash table, and when and how much it should be resized.
  * Has very small state (one UInt8) and useful for Set-s allocated in automatic memory (see uniqExact as an example).
  */
template <size_t initial_size_degree = 8>
struct HashTableGrower
{
    /// The state of this structure is enough to get the buffer size of the hash table.

    UInt8 size_degree = initial_size_degree;
    static constexpr auto initial_count = 1ULL << initial_size_degree;

    /// If collision resolution chains are contiguous, we can implement erase operation by moving the elements.
    static constexpr auto performs_linear_probing_with_single_step = true;

    static constexpr size_t max_size_degree = 23;

    /// The size of the hash table in the cells.
    [[nodiscard]] size_t bufSize() const               { return 1ULL << size_degree; }

    [[nodiscard]] size_t maxFill() const               { return 1ULL << (size_degree - 1); }
    [[nodiscard]] size_t mask() const                  { return bufSize() - 1; }

    /// From the hash value, get the cell number in the hash table.
    [[nodiscard]] size_t place(size_t x) const         { return x & mask(); }

    /// The next cell in the collision resolution chain.
    [[nodiscard]] size_t next(size_t pos) const        { ++pos; return pos & mask(); }

    /// Whether the hash table is sufficiently full. You need to increase the size of the hash table, or remove something unnecessary from it.
    [[nodiscard]] bool overflow(size_t elems) const    { return elems > maxFill(); }

    /// Increase the size of the hash table.
    void increaseSize()
    {
        size_degree += size_degree >= max_size_degree ? 1 : 2;
    }

    /// Set the buffer size by the number of elements in the hash table. Used when deserializing a hash table.
    void set(size_t num_elems)
    {
        if (num_elems <= 1)
            size_degree = initial_size_degree;
        else if (initial_size_degree > static_cast<size_t>(log2(num_elems - 1)) + 2)
            size_degree = initial_size_degree;
        else
            size_degree = static_cast<UInt8>(static_cast<size_t>(log2(num_elems - 1)) + 2);
    }

    void setBufSize(size_t buf_size_)
    {
        size_degree = static_cast<UInt8>(static_cast<size_t>(log2(buf_size_ - 1) + 1));
    }
};

/** Determines the size of the hash table, and when and how much it should be resized.
  * This structure is aligned to cache line boundary and also occupies it all.
  * Precalculates some values to speed up lookups and insertion into the HashTable (and thus has bigger memory footprint than HashTableGrower).
  * This grower assume 0.5 load factor
  */
template <size_t initial_size_degree = 8>
class alignas(DB::CH_CACHE_LINE_SIZE) HashTableGrowerWithPrecalculation
{
    /// The state of this structure is enough to get the buffer size of the hash table.

    UInt8 size_degree = initial_size_degree;
    size_t precalculated_mask = (1ULL << initial_size_degree) - 1;
    size_t precalculated_max_fill = 1ULL << (initial_size_degree - 1);
    static constexpr size_t max_size_degree = 23;

public:
    [[nodiscard]] UInt8 sizeDegree() const { return size_degree; }

    void increaseSizeDegree(UInt8 delta)
    {
        size_degree += delta;
        precalculated_mask = (1ULL << size_degree) - 1;
        precalculated_max_fill = 1ULL << (size_degree - 1);
    }

    static constexpr auto initial_count = 1ULL << initial_size_degree;

    /// If collision resolution chains are contiguous, we can implement erase operation by moving the elements.
    static constexpr auto performs_linear_probing_with_single_step = true;

    /// The size of the hash table in the cells.
    [[nodiscard]] size_t bufSize() const { return 1ULL << size_degree; }

    /// From the hash value, get the cell number in the hash table.
    [[nodiscard]] size_t place(size_t x) const { return x & precalculated_mask; }

    /// The next cell in the collision resolution chain.
    [[nodiscard]] size_t next(size_t pos) const { return (pos + 1) & precalculated_mask; }

    /// Whether the hash table is sufficiently full. You need to increase the size of the hash table, or remove something unnecessary from it.
    [[nodiscard]] bool overflow(size_t elems) const { return elems > precalculated_max_fill; }

    /// Increase the size of the hash table.
    void increaseSize() { increaseSizeDegree(size_degree >= max_size_degree ? 1 : 2); }

    /// Set the buffer size by the number of elements in the hash table. Used when deserializing a hash table.
    void set(size_t num_elems)
    {
        if (num_elems <= 1)
            size_degree = initial_size_degree;
        else if (initial_size_degree > static_cast<size_t>(log2(num_elems - 1)) + 2)
            size_degree = initial_size_degree;
        else
            size_degree = static_cast<UInt8>(log2(num_elems - 1)) + 2;
        increaseSizeDegree(0);
    }

    void setBufSize(size_t buf_size_)
    {
        size_degree = static_cast<UInt8>(log2(buf_size_ - 1) + 1);
        increaseSizeDegree(0);
    }
};

static_assert(sizeof(HashTableGrowerWithPrecalculation<>) == DB::CH_CACHE_LINE_SIZE);

/** Like `HashTableGrowerWithPrecalculation`, but adapts to large hash tables.
  *
  * For large hash tables, random memory access is the main bottleneck, not the computations.
  * When the buffer reaches 2^robin_hood_size_degree cells, the grower switches the hash table to the Robin Hood mode
  * (with `RobinHoodMode::Always`):
  * the max load factor is increased from 0.5 to robin_hood_max_load_factor_percent / 100 (the hash table becomes up to two times smaller),
  * and the elements inside collision resolution chains are ordered by their optimal positions,
  * so a lookup of a missing key can stop early instead of walking to the end of the chain.
  *
  * With `RobinHoodMode::OnMemoryPressure` the hash table stays out of the Robin Hood mode until a `HashTableGrowthBudget`
  * says that the next growth would cost too much memory. Then it switches in place, at any size where the Robin Hood mode
  * holds more elements. `halveInRobinHoodMode` also moves it into the Robin Hood mode.
  *
  * With `RobinHoodMode::OnDenseKeys` a hash table of at least 2^robin_hood_size_degree cells that would grow switches in place
  * if the mean distance of its elements from their optimal positions is at most 1/4. It grows and leaves the mode once more than
  * half full with a mean distance above 1/2, see `increaseSize(elems, dense_distance_sum)`. A grower that also switches on memory
  * pressure asks the budget first, and measures the keys only when the budget lets the hash table grow.
  * Only a grower with `with_dense_keys_mode` measures the keys: any other treats `OnDenseKeys` as `Never` and
  * `OnMemoryPressureOrDenseKeys` as `OnMemoryPressure`, at no cost.
  *
  * The memory layout is the same in both modes, and switching happens in place, without growing the buffer.
  * Hash tables check the mode only if the grower has the `isRobinHood` method (see `GrowerWithRobinHood`),
  * so there is no cost for other growers.
  *
  * Requirements to the cell: obtaining the hash value with `getHash` must be cheap (the hash is saved or cheap to compute),
  * and the hash table must not keep pointers to cells while inserting other elements,
  * because an insertion may move other elements along the collision resolution chain.
  */
template <
    size_t initial_size_degree = 8,
    size_t max_size_degree_quadratic = 23,
    size_t robin_hood_size_degree = 16,
    size_t robin_hood_max_load_factor_percent = 90,
    bool with_dense_keys_mode = false>
class alignas(DB::CH_CACHE_LINE_SIZE) HashTableGrowerWithPrecalculationAndRobinHood
{
    static_assert(initial_size_degree >= 1);
    static_assert(robin_hood_max_load_factor_percent > 50 && robin_hood_max_load_factor_percent < 100);

    UInt8 size_degree = initial_size_degree;
    bool robin_hood = false;
    RobinHoodMode robin_hood_mode = RobinHoodMode::Always;
    /// In the Robin Hood mode because the keys are dense. Only then `distance_sum` is kept.
    bool robin_hood_for_dense_keys = false;
    size_t precalculated_mask = (1ULL << initial_size_degree) - 1;
    size_t precalculated_max_fill = 1ULL << (initial_size_degree - 1);
    HashTableGrowthBudget * budget = nullptr;
    /// The sum of the distances of the elements from their optimal positions.
    size_t distance_sum = 0;

    /// An insert takes a cell before `resize`, and undoing it when `resize` throws needs an empty cell. So in the Robin Hood mode
    /// the hash table holds at most all cells but two, and an insert that overflows it leaves a cell empty.
    static constexpr size_t maxFill(UInt8 size_degree_, bool robin_hood_)
    {
        const size_t cells = 1ULL << size_degree_;
        if (!robin_hood_)
            return cells / 2;
        return std::min(
            cells - 2, cells / 100 * robin_hood_max_load_factor_percent + cells % 100 * robin_hood_max_load_factor_percent / 100);
    }

    void setSizeDegree(UInt8 size_degree_, bool robin_hood_)
    {
        size_degree = size_degree_;
        robin_hood = robin_hood_;
        precalculated_mask = (1ULL << size_degree) - 1;
        precalculated_max_fill = maxFill(size_degree, robin_hood);
        if (!robin_hood)
            clearDenseKeys();
    }

    void clearDenseKeys()
    {
        robin_hood_for_dense_keys = false;
        distance_sum = 0;
    }

    /// The smallest size that holds `num_elems` elements in the Robin Hood mode.
    static UInt8 sizeDegreeInRobinHoodMode(size_t num_elems)
    {
        UInt8 result = initial_size_degree;
        while (maxFill(result, true) < num_elems)
            ++result;
        return result;
    }

public:
    static constexpr bool has_dense_keys_mode = with_dense_keys_mode;

    [[nodiscard]] UInt8 sizeDegree() const { return size_degree; }
    [[nodiscard]] bool isRobinHood() const { return robin_hood; }

    [[nodiscard]] bool isRobinHoodForDenseKeys() const { return robin_hood_for_dense_keys; }

    /// The modes that switch on memory pressure need a `budget`, which must outlive every growth of the hash table.
    void setRobinHoodMode(RobinHoodMode mode, HashTableGrowthBudget * budget_)
    {
        chassert(!switchesOnMemoryPressure(mode) || budget_);
        robin_hood_mode = mode;
        budget = budget_;
    }

    /// Makes the grower describe half the cells in the Robin Hood mode. Returns false and changes nothing in a mode that does not
    /// switch on memory pressure (see `switchesOnMemoryPressure`), in the Robin Hood mode, at the initial size,
    /// or if `num_elems` do not fit half the cells.
    bool halveInRobinHoodMode(size_t num_elems)
    {
        if (!switchesOnMemoryPressure(robin_hood_mode) || robin_hood || size_degree <= initial_size_degree)
            return false;
        const UInt8 half_size_degree = static_cast<UInt8>(size_degree - 1);
        if (num_elems > maxFill(half_size_degree, true))
            return false;
        setSizeDegree(half_size_degree, true);
        return true;
    }

    void increaseSizeDegree(UInt8 delta)
    {
        UInt8 new_size_degree = size_degree + delta;
        setSizeDegree(new_size_degree, robin_hood || (robin_hood_mode == RobinHoodMode::Always && new_size_degree > robin_hood_size_degree));
    }

    static constexpr auto initial_count = 1ULL << initial_size_degree;

    /// If collision resolution chains are contiguous, we can implement erase operation by moving the elements.
    static constexpr auto performs_linear_probing_with_single_step = true;

    /// The size of the hash table in the cells.
    [[nodiscard]] size_t bufSize() const { return 1ULL << size_degree; }

    /// From the hash value, get the cell number in the hash table.
    [[nodiscard]] size_t place(size_t x) const { return x & precalculated_mask; }

    /// The next cell in the collision resolution chain.
    [[nodiscard]] size_t next(size_t pos) const { return (pos + 1) & precalculated_mask; }

    /// Whether the hash table is sufficiently full. You need to increase the size of the hash table, or remove something unnecessary from it.
    [[nodiscard]] bool overflow(size_t elems) const { return elems > precalculated_max_fill; }

    /// Increase the size of the hash table, or switch it to the Robin Hood mode without changing the size.
    /// In a mode that switches on memory pressure it asks the budget, which records the answer, so call it only when the hash table grows.
    void increaseSize()
    {
        const UInt8 step = (robin_hood || size_degree >= max_size_degree_quadratic) ? 1 : 2;

        bool in_place = false;
        if (!robin_hood)
        {
            if (robin_hood_mode == RobinHoodMode::Always)
                in_place = size_degree >= robin_hood_size_degree;
            else if (switchesOnMemoryPressure(robin_hood_mode) && maxFill(size_degree, true) > maxFill(size_degree, false))
                in_place = budget->preferSmallerTable(bufSize() * ((1ULL << step) - 1), bufSize());
        }

        if (in_place)
            setSizeDegree(size_degree, true);
        else
            increaseSizeDegree(step);
    }

    /// Whether the next growth may switch the hash table in place because its keys are dense.
    [[nodiscard]] bool needsDistanceSample() const
    {
        return switchesOnDenseKeys(robin_hood_mode) && !robin_hood && size_degree >= robin_hood_size_degree;
    }

    void addDistance(size_t distance) { distance_sum += distance; }
    void setDistanceSum(size_t sum) { distance_sum = sum; }
    void resetDistanceSum() { distance_sum = 0; }

    /// Whether a hash table in the Robin Hood mode for dense keys has to grow because its elements are too far from their
    /// optimal positions. A buffer that is at most half full is not larger than in the ordinary mode, so it can stay.
    [[nodiscard]] bool distanceOverflow(size_t elems) const
    {
        return robin_hood_for_dense_keys && elems > bufSize() / 2 && distance_sum * 2 > elems;
    }

    [[nodiscard]] size_t distanceSum() const { return distance_sum; }

    /// Like `increaseSize`, for a hash table with `elems` elements. A grower that switches on memory pressure asks the budget
    /// first, as `increaseSize` does, and measures the keys only if the budget lets it grow: `dense_distance_sum(limit)` gives the
    /// sum of the distances of the elements from their optimal positions if it is at most `limit`, else `std::nullopt`.
    template <typename DenseDistanceSum>
    void increaseSize(size_t elems, DenseDistanceSum && dense_distance_sum)
    {
        if (robin_hood_for_dense_keys && distance_sum * 2 > elems)
        {
            robin_hood_for_dense_keys = false;
            const UInt8 step = size_degree >= max_size_degree_quadratic ? 1 : 2;
            if (!switchesOnMemoryPressure(robin_hood_mode) || !budget->preferSmallerTable(bufSize() * ((1ULL << step) - 1), bufSize()))
            {
                setSizeDegree(static_cast<UInt8>(size_degree + step), false);
                return;
            }
            /// Under memory pressure the hash table stays in the Robin Hood mode, as in the mode `OnMemoryPressure`.
            distance_sum = 0;
            if (!overflow(elems))
                return;
        }

        if (needsDistanceSample())
        {
            const UInt8 step = size_degree >= max_size_degree_quadratic ? 1 : 2;
            const size_t growth_cells = bufSize() * ((1ULL << step) - 1);
            const bool asks_budget = switchesOnMemoryPressure(robin_hood_mode) && maxFill(size_degree, true) > maxFill(size_degree, false);
            if (asks_budget && budget->preferSmallerTableUncounted(growth_cells, bufSize()))
            {
                setSizeDegree(size_degree, true);
                return;
            }
            /// A mean distance of at most 1/4. Random keys have about 1/2 in a half full buffer.
            if (const std::optional<size_t> sum = dense_distance_sum(elems / 4))
            {
                setSizeDegree(size_degree, true);
                robin_hood_for_dense_keys = true;
                distance_sum = *sum;
                return;
            }
            if (asks_budget)
                budget->countGrowth(growth_cells, bufSize());
            increaseSizeDegree(step);
            return;
        }

        /// A hash table in the mode for its keys grows in the mode without asking. It was not counted when it switched.
        if (robin_hood_for_dense_keys && switchesOnMemoryPressure(robin_hood_mode))
            budget->countGrowth(bufSize(), bufSize());
        increaseSize();
    }

    /// Set the buffer size by the number of elements in the hash table. Used when deserializing a hash table
    /// and to size it up front. Like `increaseSize`, it may ask the budget.
    void set(size_t num_elems)
    {
        clearDenseKeys();
        size_t plain_size_degree = initial_size_degree;
        if (num_elems > 1)
            plain_size_degree = std::max(plain_size_degree, static_cast<size_t>(log2(num_elems - 1)) + 2);

        bool robin_hood_size = false;
        if (robin_hood_mode == RobinHoodMode::Always)
        {
            robin_hood_size = plain_size_degree > robin_hood_size_degree;
        }
        /// Lookups are slower in the Robin Hood mode, so it is taken only when it needs fewer cells.
        else if (
            switchesOnMemoryPressure(robin_hood_mode) && (1ULL << plain_size_degree) > bufSize()
            && sizeDegreeInRobinHoodMode(num_elems) < plain_size_degree)
        {
            robin_hood_size = budget->preferSmallerTable((1ULL << plain_size_degree) - bufSize(), bufSize());
        }

        if (!robin_hood_size)
        {
            setSizeDegree(static_cast<UInt8>(plain_size_degree), false);
            return;
        }

        setSizeDegree(sizeDegreeInRobinHoodMode(num_elems), true);
    }

    void setBufSize(size_t buf_size_)
    {
        clearDenseKeys();
        UInt8 new_size_degree = static_cast<UInt8>(log2(buf_size_ - 1) + 1);
        setSizeDegree(new_size_degree, robin_hood_mode == RobinHoodMode::Always && new_size_degree > robin_hood_size_degree);
    }
};

static_assert(sizeof(HashTableGrowerWithPrecalculationAndRobinHood<>) == DB::CH_CACHE_LINE_SIZE);

/// A grower that can switch a hash table to the Robin Hood mode, see `HashTableGrowerWithPrecalculationAndRobinHood`.
template <typename Grower>
concept GrowerWithRobinHood = Grower::performs_linear_probing_with_single_step && requires(const Grower & grower)
{
    { grower.isRobinHood() } -> std::same_as<bool>;
};

/// A grower that can switch a hash table to the Robin Hood mode because its keys are dense, see `RobinHoodMode::OnDenseKeys`.
template <typename Grower>
concept GrowerWithDenseKeysMode = GrowerWithRobinHood<Grower> && Grower::has_dense_keys_mode;

/** When used as a Grower, it turns a hash table into something like a lookup table.
  * It remains non-optimal - the cells store the keys.
  * Also, the compiler can not completely remove the code of passing through the collision resolution chain, although it is not needed.
  * NOTE: Better to use FixedHashTable instead.
  */
template <size_t key_bits>
struct HashTableFixedGrower
{
    static constexpr auto initial_count = 1ULL << key_bits;

    static constexpr auto performs_linear_probing_with_single_step = true;

    [[nodiscard]] size_t bufSize() const               { return 1ULL << key_bits; }
    [[nodiscard]] size_t place(size_t x) const         { return x; }
    /// You could write UNREACHABLE(), but the compiler does not optimize everything, and it turns out less efficiently.
    [[nodiscard]] size_t next(size_t pos) const        { return pos + 1; }
    [[nodiscard]] bool overflow(size_t /*elems*/) const { return false; }

    void increaseSize() { UNREACHABLE(); }
    void set(size_t /*num_elems*/) {}
    void setBufSize(size_t /*buf_size_*/) {}
};


/** If you want to store the zero key separately - a place to store it. */
template <bool need_zero_value_storage, typename Cell>
struct ZeroValueStorage;

template <typename Cell>
struct ZeroValueStorage<true, Cell> // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - `zero_value_storage` is raw storage for placement new, only written when `has_zero` becomes true
{
private:
    bool has_zero = false;
    alignas(Cell) std::byte zero_value_storage[sizeof(Cell)];

public:
    [[nodiscard]] bool hasZero() const { return has_zero; }

    void setHasZero()
    {
        has_zero = true;
        new (zeroValue()) Cell();
    }

    void clearHasZero()
    {
        has_zero = false;
        zeroValue()->~Cell();
    }

    void clearHasZeroFlag()
    {
        has_zero = false;
    }

    Cell * zeroValue()             { return std::launder(reinterpret_cast<Cell*>(&zero_value_storage)); }
    [[nodiscard]] const Cell * zeroValue() const { return std::launder(reinterpret_cast<const Cell*>(&zero_value_storage)); }
};

template <typename Cell>
struct ZeroValueStorage<false, Cell>
{
    [[nodiscard]] bool hasZero() const { return false; }
    void setHasZero() { throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "HashTable: logical error"); }
    void clearHasZero() {}
    void clearHasZeroFlag() {}

    Cell * zeroValue()             { return nullptr; }
    [[nodiscard]] const Cell * zeroValue() const { return nullptr; }
};

// The HashTable
template <typename Key, typename Cell, typename Hash, typename Grower, typename Allocator>
class HashTable : private boost::noncopyable,
                  protected Hash,
                  protected Allocator,
                  protected Cell::State,
                  public ZeroValueStorage<Cell::need_zero_value_storage, Cell> /// empty base optimization
{
public:
    // If we use an allocator with inline memory, check that the initial
    // size of the hash table is in sync with the amount of this memory.
    static constexpr size_t initial_buffer_bytes
        = Grower::initial_count * sizeof(Cell);
    static_assert(allocatorInitialBytes<Allocator> == 0
        || allocatorInitialBytes<Allocator> == initial_buffer_bytes);

protected:
    friend class const_iterator;
    friend class iterator;
    friend class Reader;

    template <typename, typename, typename, typename, typename, typename, size_t>
    friend class TwoLevelHashTable;

    template <typename, typename, size_t>
    friend class TwoLevelStringHashTable;

    template <typename SubMaps>
    friend class StringHashTable;

    using HashValue = size_t;
    using Self = HashTable;

    size_t m_size = 0;        /// Amount of elements
    Cell * buf;               /// A piece of memory for all elements except the element with zero key.
    Grower grower;

#ifdef DBMS_HASH_MAP_COUNT_COLLISIONS
    mutable size_t collisions = 0;
#endif

    /// Find a cell with the same key or an empty cell, starting from the specified position and further along the collision resolution chain.
    [[nodiscard]] size_t ALWAYS_INLINE findCell(const Key & x, size_t hash_value, size_t place_value) const
    {
        while (!buf[place_value].isZero(*this) && !buf[place_value].keyEquals(x, hash_value, *this))
        {
            place_value = grower.next(place_value);
#ifdef DBMS_HASH_MAP_COUNT_COLLISIONS
            ++collisions;
#endif
        }

        return place_value;
    }


    /// Find an empty cell, starting with the specified position and further along the collision resolution chain.
    [[nodiscard]] size_t ALWAYS_INLINE findEmptyCell(size_t place_value) const
    {
        while (!buf[place_value].isZero(*this))
        {
            place_value = grower.next(place_value);
#ifdef DBMS_HASH_MAP_COUNT_COLLISIONS
            ++collisions;
#endif
        }

        return place_value;
    }

    /// Whether the hash table is in the Robin Hood mode, see `HashTableGrowerWithPrecalculationAndRobinHood`.
    [[nodiscard]] bool ALWAYS_INLINE isRobinHood() const
    {
        if constexpr (GrowerWithRobinHood<Grower>)
            return grower.isRobinHood();
        else
            return false;
    }

    /// The distance of the element in the cell at place_value from its optimal position.
    /// Positions are modulo the buffer size, so the subtraction wraps around for chains that cross the end of the buffer.
    [[nodiscard]] size_t ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW distanceFromOptimalPosition(const Cell & cell, size_t place_value) const
    {
        return grower.place(place_value - grower.place(cell.getHash(*this)));
    }

    /** Find a cell with the same key, or the place where the key has to be inserted, in the Robin Hood mode.
      * The elements in a collision resolution chain are ordered by their optimal positions,
      * so the search stops at the first element that is closer to its optimal position than the searched key would be.
      * The returned cell can be non-empty even if the key is not found - then the key has to be inserted before it.
      */
    size_t ALWAYS_INLINE findCellRobinHood(const Key & x, size_t hash_value, size_t place_value, bool & found) const
    {
        for (size_t distance = 0;; ++distance)
        {
            const Cell & cell = buf[place_value];
            if (cell.isZero(*this))
            {
                found = false;
                return place_value;
            }
            if (cell.keyEquals(x, hash_value, *this))
            {
                found = true;
                return place_value;
            }
            /// The element at the optimal position of the key cannot be closer to its own optimal position, so do not compute its hash.
            if (distance && distanceFromOptimalPosition(cell, place_value) < distance)
            {
                found = false;
                return place_value;
            }
            place_value = grower.next(place_value);
#ifdef DBMS_HASH_MAP_COUNT_COLLISIONS
            ++collisions;
#endif
        }
    }

    /// Same as `findCellRobinHood`, but for a key that is known to be absent.
    [[nodiscard]] size_t ALWAYS_INLINE findInsertionPlaceRobinHood(size_t place_value) const
    {
        for (size_t distance = 0;; ++distance)
        {
            const Cell & cell = buf[place_value];
            if (cell.isZero(*this) || (distance && distanceFromOptimalPosition(cell, place_value) < distance))
                return place_value;
            place_value = grower.next(place_value);
        }
    }

    /// Find the cell with the key (it must not be zero). Return nullptr if the key is not found.
    [[nodiscard]] Cell * ALWAYS_INLINE findNonZeroCell(const Key & x, size_t hash_value) const
    {
        size_t place_value = grower.place(hash_value);
        if (isRobinHood())
        {
            bool found = false;
            place_value = findCellRobinHood(x, hash_value, place_value, found);
            return found ? &buf[place_value] : nullptr;
        }

        place_value = findCell(x, hash_value, place_value);
        return !buf[place_value].isZero(*this) ? &buf[place_value] : nullptr;
    }

    /// Make the cell at place_value empty by moving it and the following elements of the collision resolution chain one cell to the right.
    /// Returns the number of moved elements. Not inlined to keep the code of inserts small.
    size_t NO_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW shiftCellsRight(size_t place_value)
    {
        size_t empty_place = findEmptyCell(place_value);
        size_t moved = 0;
        if constexpr (GrowerWithDenseKeysMode<Grower>)
            moved = grower.place(empty_place - place_value);

        if (empty_place < place_value)
        {
            /// The chain wraps around the end of the buffer.
            size_t last_place = grower.bufSize() - 1;
            memmove(static_cast<void *>(&buf[1]), static_cast<const void *>(&buf[0]), empty_place * sizeof(Cell));
            memcpy(static_cast<void *>(&buf[0]), static_cast<const void *>(&buf[last_place]), sizeof(Cell));
            empty_place = last_place;
        }

        memmove(static_cast<void *>(&buf[place_value + 1]), static_cast<const void *>(&buf[place_value]), (empty_place - place_value) * sizeof(Cell));
        buf[place_value].setZero();
        return moved;
    }

    /// Whether a few windows of the buffer have a mean distance of the elements from their optimal positions of at most 1/4.
    /// It only rejects: a sample can miss long chains, so `distanceSumAtMost` confirms it.
    [[nodiscard]] bool sampleLooksDense() const
    {
        static constexpr size_t windows = 8;
        static constexpr size_t window_cells = 512;

        const size_t buf_size = grower.bufSize();
        const size_t step = buf_size / windows;
        const size_t cells_per_window = std::min(window_cells, step);

        size_t sampled = 0;
        size_t distance = 0;
        for (size_t window = 0; window < windows; ++window)
        {
            for (size_t i = window * step, end = i + cells_per_window; i < end; ++i)
            {
                if (buf[i].isZero(*this))
                    continue;
                ++sampled;
                distance += distanceFromOptimalPosition(buf[i], i);
            }
        }
        return sampled > 0 && distance * 4 <= sampled;
    }

    /// The sum of the distances of all elements from their optimal positions, or `std::nullopt` once it exceeds `limit`.
    [[nodiscard]] std::optional<size_t> distanceSumAtMost(size_t limit) const
    {
        size_t res = 0;
        for (size_t i = 0, buf_size = grower.bufSize(); i < buf_size; ++i)
        {
            if (buf[i].isZero(*this))
                continue;
            res += distanceFromOptimalPosition(buf[i], i);
            if (res > limit)
                return std::nullopt;
        }
        return res;
    }

    /// Accounts for an element inserted at place_value in the Robin Hood mode for dense keys, which moved `shifted` elements.
    void ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW addDistanceOfInsert(size_t place_value, size_t hash_value, size_t shifted)
    {
        if constexpr (GrowerWithDenseKeysMode<Grower>)
            if (grower.isRobinHoodForDenseKeys())
                grower.addDistance(grower.place(place_value - grower.place(hash_value)) + shifted);
    }

    [[nodiscard]] bool ALWAYS_INLINE distanceOverflow() const
    {
        if constexpr (GrowerWithDenseKeysMode<Grower>)
            return grower.distanceOverflow(m_size);
        else
            return false;
    }

    /** Reorder the elements in every collision resolution chain by their optimal positions, as required in the Robin Hood mode.
      * Used after the elements were placed by the ordinary linear probing: on resize, or when switching to the Robin Hood mode.
      * It is an insertion sort, which is fast for the chains that are already almost ordered.
      * Positions are modulo the buffer size, so going back from position zero wraps around.
      * Returns the sum of the distances of the elements from their optimal positions, which the reordering does not change.
      */
    size_t NO_SANITIZE_UNSIGNED_OVERFLOW orderCollisionResolutionChains()
    {
        if (empty())
            return 0;

        size_t buf_size = grower.bufSize();

        /// Start from an empty cell, so that no chain crosses the starting point.
        size_t start = 0;
        while (!buf[start].isZero(*this))
            ++start;

        alignas(Cell) std::byte tmp[sizeof(Cell)];

        /// compiler assumes that moving a cell can change them, and would reload them for every cell.
        Cell * const cells = buf;
        const Grower local_grower = grower;
        auto distance_from_optimal = [&](size_t pos) { return local_grower.place(common::subIgnoreOverflow(pos, local_grower.place(cells[pos].getHash(*this)))); };

        size_t distance_sum = 0;
        for (size_t i = 1; i < buf_size; ++i)
        {
            size_t place_value = local_grower.place(start + i);
            if (cells[place_value].isZero(*this))
                continue;

            /// Find the new place of the element: before all elements whose optimal positions are after its own.
            size_t distance = distance_from_optimal(place_value);
            distance_sum += distance;
            size_t new_place = place_value;
            while (distance > 0)
            {
                size_t prev_place = local_grower.place(new_place - 1);
                if (cells[prev_place].isZero(*this) || distance_from_optimal(prev_place) + 1 >= distance)
                    break;
                new_place = prev_place;
                --distance;
            }

            if (new_place == place_value)
                continue;

            memcpy(static_cast<void *>(tmp), static_cast<const void *>(&cells[place_value]), sizeof(Cell));
            for (size_t pos = place_value; pos != new_place;)
            {
                size_t prev_pos = local_grower.place(pos - 1);
                memcpy(static_cast<void *>(&cells[pos]), static_cast<const void *>(&cells[prev_pos]), sizeof(Cell));
                pos = prev_pos;
            }
            memcpy(static_cast<void *>(&cells[new_place]), static_cast<const void *>(tmp), sizeof(Cell));
        }
        return distance_sum;
    }

    /// Remove the element at place_value without calling its destructor, moving the following elements of the collision resolution chain to keep them reachable.
    void eraseCellAt(size_t erased_key_position)
    {
        /// We need to guarantee loop termination because there will be empty position
        chassert(m_size < grower.bufSize());

        size_t next_position = erased_key_position;

        /**
         * During element deletion there is a possibility that the search will be broken for one
         * of the following elements, because this place erased_key_position is empty. We will check
         * next_element. Consider a sequence from (erased_key_position, next_element], if the
         * optimal_position of next_element falls into it, then removing erased_key_position
         * will not break search for next_element.
         * If optimal_position of the element does not fall into the sequence (erased_key_position, next_element]
         * then deleting a erased_key_position will break search for it, so we need to move next_element
         * to erased_key_position. Now we have empty place at next_element, so we apply the identical
         * procedure for it.
         * If an empty element is encountered then means that there is no more next elements for which we can
         * break the search so we can exit.
         *
         * In the Robin Hood mode, the elements of a chain are ordered by their optimal positions,
         * and this procedure moves them one cell to the left, keeping the order.
        */

        /// Walk to the right through collision resolution chain and move elements to better positions
        while (true)
        {
            next_position = grower.next(next_position);

            /// If there's no more elements in the chain
            if (buf[next_position].isZero(*this))
                break;

            /// The optimal position of the element in the cell at next_position
            size_t optimal_position = grower.place(buf[next_position].getHash(*this));

            /// If position of this element is already optimal - proceed to the next element.
            if (optimal_position == next_position)
                continue;

            /// Cannot move this element because optimal position is after the freed place
            /// The second condition is tricky - if the chain was overlapped before erased_key_position,
            ///  and the optimal position is actually before in collision resolution chain:
            ///
            /// [*xn***----------------***]
            ///   ^^-next elem          ^
            ///   |                     |
            ///   erased elem           the optimal position of the next elem
            ///
            /// so, the next elem should be moved to position of erased elem

            /// The case of non overlapping part of chain
            if (next_position > erased_key_position
               && (optimal_position > erased_key_position) && (optimal_position < next_position))
            {
                continue;
            }

            /// The case of overlapping chain
            if (next_position < erased_key_position
                /// Cannot move this element because optimal position is after the freed place
                && ((optimal_position > erased_key_position) || (optimal_position < next_position)))
            {
                continue;
            }

            /// Move the element to the freed place
            memcpy(static_cast<void *>(&buf[erased_key_position]), static_cast<void *>(&buf[next_position]), sizeof(Cell));

            /// Now we have another freed place
            erased_key_position = next_position;
        }

        buf[erased_key_position].setZero();
        --m_size;
    }

    static size_t allocCheckOverflow(size_t buffer_size)
    {
        size_t size = 0;
        if (common::mulOverflow(buffer_size, sizeof(Cell), size))
            throw DB::Exception(
                DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY,
                "Integer overflow trying to allocate memory for HashTable. Trying to allocate {} cells of {} bytes each",
                buffer_size, sizeof(Cell));

        return size;
    }

    void alloc(const Grower & new_grower)
    {
        buf = reinterpret_cast<Cell *>(Allocator::alloc(allocCheckOverflow(new_grower.bufSize())));
        grower = new_grower;
    }

    void free()
    {
        if (buf)
        {
            Allocator::free(buf, getBufferSizeInBytes());
            buf = nullptr;
        }
    }

    /// Increase the size of the buffer.
    void resize(size_t for_num_elems = 0, size_t for_buf_size = 0)
    {
#ifdef DBMS_HASH_MAP_DEBUG_RESIZES
        Stopwatch watch;
#endif

        size_t old_size = grower.bufSize();

        /** In case of exception for the object to remain in the correct state,
          *  changing the variable `grower` (which determines the buffer size of the hash table)
          *  is postponed for a moment after a real buffer change.
          * The temporary variable `new_grower` is used to determine the new size.
          */
        Grower new_grower = grower;

        if (for_num_elems)
        {
            new_grower.set(for_num_elems);
            /// The higher load factor of the Robin Hood mode may fit the elements without growing the buffer,
            /// then the hash table switches to the Robin Hood mode in place.
            bool switches_to_robin_hood = false;
            if constexpr (GrowerWithRobinHood<Grower>)
                switches_to_robin_hood = new_grower.bufSize() == old_size && !grower.isRobinHood() && new_grower.isRobinHood();
            if (new_grower.bufSize() <= old_size && !switches_to_robin_hood)
                return;
        }
        else if (for_buf_size)
        {
            new_grower.setBufSize(for_buf_size);
            if (new_grower.bufSize() <= old_size)
                return;
        }
        else if constexpr (GrowerWithDenseKeysMode<Grower>)
            new_grower.increaseSize(m_size, [this](size_t limit) -> std::optional<size_t>
            {
                if (!sampleLooksDense())
                    return std::nullopt;
                return distanceSumAtMost(limit);
            });
        else
            new_grower.increaseSize();

        /// Expand the space. The size does not change if the grower only switches to the Robin Hood mode.
        size_t old_buffer_size = getBufferSizeInBytes();
        if (new_grower.bufSize() != old_size)
            buf = reinterpret_cast<Cell *>(Allocator::realloc(buf, old_buffer_size, allocCheckOverflow(new_grower.bufSize())));
        grower = new_grower;

        if (!empty() && grower.bufSize() != old_size)
        {
            /// compiler assumes that moving a cell can change them, and would reload them for every cell.
            Cell * const cells = buf;
            /** Now some items may need to be moved to a new location.
              * The element can stay in place, or move to a new location "on the right",
              *  or move to the left of the collision resolution chain, because the elements to the left of it have been moved to the new "right" location.
              */
            size_t i = 0;
            for (; i < old_size; ++i)
                if (!cells[i].isZero(*this))
                    reinsert(cells, new_grower, cells[i], cells[i].getHash(*this));

            /** There is also a special case:
              *    if the element was to be at the end of the old buffer,                  [        x]
              *    but is at the beginning because of the collision resolution chain,      [o       x]
              *    then after resizing, it will first be out of place again,               [        xo        ]
              *    and in order to transfer it where necessary,
              *    after transferring all the elements from the old halves you need to     [         o   x    ]
              *    process tail from the collision resolution chain immediately after it   [        o    x    ]
              */
            size_t new_size = grower.bufSize();
            for (; i < new_size && !cells[i].isZero(*this); ++i)
                reinsert(cells, new_grower, cells[i], cells[i].getHash(*this));
        }

        if (isRobinHood())
        {
            const size_t distance_sum = orderCollisionResolutionChains();
            if constexpr (GrowerWithDenseKeysMode<Grower>)
                if (grower.isRobinHoodForDenseKeys())
                    grower.setDistanceSum(distance_sum);
        }

#ifdef DBMS_HASH_MAP_DEBUG_RESIZES
        watch.stop();
        std::cerr << std::fixed << std::setprecision(3)
            << "Resize from " << old_size << " to " << grower.bufSize() << " took " << watch.elapsedSeconds() << " sec."
            << std::endl;
#endif
    }


    /** Paste into the new buffer the value that was in the old buffer.
      * Used when increasing the buffer size.
      * It uses the ordinary linear probing, and in the Robin Hood mode the order of the elements has to be restored afterwards.
      */
    void reinsert(Cell * cells, const Grower & new_grower, Cell & x, size_t hash_value)
    {
        size_t place_value = new_grower.place(hash_value);

        /// The keys are unique, so comparing addresses is same as comparing keys.
        while (&cells[place_value] != &x && !cells[place_value].isZero(*this))
            place_value = new_grower.next(place_value);

        if (&cells[place_value] == &x)
            return;

        /// Copy to a new location and zero the old one.
        memcpy(static_cast<void*>(&cells[place_value]), &x, sizeof(x)); /// NOLINT(bugprone-undefined-memory-manipulation)
        x.setZero();
    }


    void destroyElements()
    {
        if (!std::is_trivially_destructible_v<Cell>)
        {
            for (iterator it = begin(), it_end = end(); it != it_end;)
            {
                auto ptr = it.ptr;
                ++it;
                ptr->~Cell();
            }

            /// Everything had been destroyed in the loop above, reset the flag
            /// only, without calling destructor.
            this->clearHasZeroFlag();
        }
        else
        {
            /// NOTE: it is OK to call dtor for trivially destructible type
            /// even the object hadn't been initialized, so no need to has
            /// hasZero() check.
            this->clearHasZero();
        }
    }

    // Prefetching keys will reduce cache misses and improve performance.
    // Maybe reusing iterator_base is better
    template <typename Derived, bool is_const>
    class prefetching_iterator_base
    {
        using Container = std::conditional_t<is_const, const Self, Self>;
        using cell_type = std::conditional_t<is_const, const Cell, Cell>;
        Container * container;
        cell_type * ptr;
        cell_type * prefetch_ptr = nullptr;
        DB::PrefetchingHelper prefetching;
        size_t prefetch_ahead = 2;
        size_t prefetched_count = 0;
        size_t iter_count = 0;

        friend class HashTable;

    public:
        prefetching_iterator_base() {} /// NOLINT
        prefetching_iterator_base(Container * container_, cell_type * ptr_) : container(container_), ptr(ptr_) {}

        bool operator== (const prefetching_iterator_base & rhs) const { return ptr == rhs.ptr; }
        bool operator!= (const prefetching_iterator_base & rhs) const { return ptr != rhs.ptr; }

        Derived & operator++()
        {
            if (ptr->isZero(*container)) [[unlikely]]
            {
                ptr = container->buf;
                prefetch_ptr = ptr;
            }
            else if (!prefetch_ptr) [[unlikely]]
            {
                ++ptr;
                prefetch_ptr = ptr;
            }
            else
                ++ptr;

            prefetch();

            /// Skip empty cells in the main buffer.
            auto * buf_end = container->buf + container->grower.bufSize();
            while (ptr < buf_end && ptr->isZero(*container))
                ++ptr;

            if (prefetched_count > 0)
                prefetched_count--;
            return static_cast<Derived &>(*this);
        }

        auto & operator* () const { return *ptr; }
        auto * operator->() const { return ptr; }
        operator Cell * () const { return nullptr; } /// NOLINT

    private:

        void prefetch()
        {
            static_assert(CouldPrefetchKey<cell_type>);
            auto * buf_end = container->buf + container->grower.bufSize();
            iter_count++;
            if (prefetch_ptr < buf_end && prefetched_count < prefetch_ahead) [[likely]]
            {
                if (iter_count == DB::PrefetchingHelper::iterationsToMeasure()) [[unlikely]]
                    prefetch_ahead = prefetching.calcPrefetchLookAhead();
                auto n = prefetch_ahead - prefetched_count;
                cell_type * last_ptr = nullptr;
                for (size_t i = 0; i < n; ++i)
                {
                    while (prefetch_ptr < buf_end && prefetch_ptr->isZero(*container))
                        ++prefetch_ptr;

                    if (prefetch_ptr < buf_end) [[likely]]
                    {
                        last_ptr = prefetch_ptr;
                        prefetch_ptr++;
                        prefetched_count++;
                    }
                    else
                        break;
                }

                if (last_ptr) [[likely]]
                    keyPrefetch(last_ptr->getKey());
            }
        }
    };

    class const_prefetching_iterator
        : public prefetching_iterator_base<const const_prefetching_iterator, true>
    {
    public:
        using prefetching_iterator_base<const const_prefetching_iterator, true>::prefetching_iterator_base;
    };

    class prefetching_iterator
        : public prefetching_iterator_base<prefetching_iterator, false>
    {
    public:
        using prefetching_iterator_base<prefetching_iterator, false>::prefetching_iterator_base;
    };

    template <typename Derived, bool is_const>
    class iterator_base /// NOLINT
    {
        using Container = std::conditional_t<is_const, const Self, Self>;
        using cell_type = std::conditional_t<is_const, const Cell, Cell>;

        Container * container;
        cell_type * ptr;

        friend class HashTable;

    public:
        iterator_base() {} /// NOLINT
        iterator_base(Container * container_, cell_type * ptr_) : container(container_), ptr(ptr_) {}

        bool operator== (const iterator_base & rhs) const { return ptr == rhs.ptr; }
        bool operator!= (const iterator_base & rhs) const { return ptr != rhs.ptr; }

        Derived & operator++()
        {
            /// If iterator was pointed to ZeroValueStorage, move it to the beginning of the main buffer.
            if (unlikely(ptr->isZero(*container)))
                ptr = container->buf;
            else
                ++ptr;

            /// Skip empty cells in the main buffer.
            auto * buf_end = container->buf + container->grower.bufSize();
            while (ptr < buf_end && ptr->isZero(*container))
                ++ptr;
            return static_cast<Derived &>(*this);
        }

        auto & operator* () const { return *ptr; }
        auto * operator->() const { return ptr; }

        [[nodiscard]] auto getPtr() const { return ptr; }
        [[nodiscard]] size_t getHash() const { return ptr->getHash(*container); }

        /// Positions are modulo the buffer size, so the subtraction wraps around for chains that cross the end of the buffer.
        [[nodiscard]] size_t NO_SANITIZE_UNSIGNED_OVERFLOW getCollisionChainLength() const
        {
            return container->grower.place((ptr - container->buf) - container->grower.place(getHash()));
        }

        /**
          * A hack for HashedDictionary.
          *
          * The problem: std-like find() returns an iterator, which has to be
          * compared to end(). On the other hand, HashMap::find() returns
          * LookupResult, which is compared to nullptr. HashedDictionary has to
          * support both hash maps with the same code, hence the need for this
          * hack.
          *
          * The proper way would be to remove iterator interface from our
          * HashMap completely, change all its users to the existing internal
          * iteration interface, and redefine end() to return LookupResult for
          * compatibility with std find(). Unfortunately, now is not the time to
          * do this.
          */
        operator Cell * () const { return nullptr; } /// NOLINT
    };


public:
    using key_type = Key;
    using grower_type = Grower;
    using mapped_type = typename Cell::mapped_type;
    using value_type = typename Cell::value_type;
    using cell_type = Cell;

    using LookupResult = Cell *;
    using ConstLookupResult = const Cell *;

    [[nodiscard]] size_t hash(const Key & x) const { return Hash::operator()(x); }


    HashTable()
    {
        if (Cell::need_zero_value_storage)
            this->zeroValue()->setZero();
        alloc(grower);
    }

    explicit HashTable(const Grower & grower_)
        : grower(grower_)
    {
        if (Cell::need_zero_value_storage)
            this->zeroValue()->setZero();
        alloc(grower);
    }

    HashTable(size_t reserve_for_num_elements) /// NOLINT
    {
        if (Cell::need_zero_value_storage)
            this->zeroValue()->setZero();
        grower.set(reserve_for_num_elements);
        alloc(grower);
    }

    HashTable(HashTable && rhs) noexcept
        : buf(nullptr)
    {
        *this = std::move(rhs);
    }

    ~HashTable()
    {
        destroyElements();
        free();
    }

    HashTable & operator=(HashTable && rhs) noexcept
    {
        destroyElements();
        free();

        std::swap(buf, rhs.buf);
        std::swap(m_size, rhs.m_size);
        std::swap(grower, rhs.grower);

        Hash::operator=(std::move(rhs)); ///NOLINT
        Allocator::operator=(std::move(rhs)); ///NOLINT
        Cell::State::operator=(std::move(rhs)); ///NOLINT
        ZeroValueStorage<Cell::need_zero_value_storage, Cell>::operator=(std::move(rhs)); ///NOLINT

        return *this;
    }

    HashTable & operator=(const HashTable & rhs)
    {
        if (this == &rhs)
            return *this;

        size_t new_buffer_size = rhs.getBufferSizeInBytes();
        size_t old_buffer_size = getBufferSizeInBytes();
        destroyElements();
        if (new_buffer_size != old_buffer_size)
        {
            free();
            buf = reinterpret_cast<Cell *>(Allocator::alloc(new_buffer_size));
        }

        grower = rhs.grower;
        m_size = rhs.m_size;
        static_assert(std::is_trivially_copyable_v<Cell>);
        std::memcpy(buf, rhs.buf, new_buffer_size);

        Hash::operator=(rhs);
        Cell::State::operator=(rhs);
        ZeroValueStorage<Cell::need_zero_value_storage, Cell>::operator=(rhs);

        return *this;
    }

    class Reader final : private Cell::State
    {
    public:
        explicit Reader(DB::ReadBuffer & in_)
            : in(in_)
        {
        }

        Reader(const Reader &) = delete;
        Reader & operator=(const Reader &) = delete;

        bool next()
        {
            if (!is_initialized)
            {
                Cell::State::read(in);
                DB::readVarUInt(size, in);
                is_initialized = true;
            }

            if (read_count == size)
            {
                is_eof = true;
                return false;
            }

            cell.read(in);
            ++read_count;

            return true;
        }

        [[nodiscard]] const value_type & get() const
        {
            if (!is_initialized || is_eof)
                throw DB::Exception(DB::ErrorCodes::NO_AVAILABLE_DATA, "No available data");

            return cell.getValue();
        }

    private:
        DB::ReadBuffer & in;
        Cell cell{};
        size_t read_count = 0;
        size_t size = 0;
        bool is_eof = false;
        bool is_initialized = false;
    };

    class iterator : public iterator_base<iterator, false> /// NOLINT
    {
    public:
        using iterator_base<iterator, false>::iterator_base;
    };

    class const_iterator : public iterator_base<const_iterator, true> /// NOLINT
    {
    public:
        using iterator_base<const_iterator, true>::iterator_base;
    };


    template <bool prefetch = false>
    [[nodiscard]] auto begin() const
    {
        using ConstIterator = std::conditional_t<prefetch && CouldPrefetchKey<cell_type>, const_prefetching_iterator, const_iterator>;
        if (!buf)
            return end<prefetch>();

        if (this->hasZero())
            return ConstIterator(this, this->zeroValue());

        const Cell * ptr = buf;
        auto buf_end = buf + grower.bufSize();
        while (ptr < buf_end && ptr->isZero(*this))
            ++ptr;

        return ConstIterator(this, ptr);
    }

    template <bool prefetch = false>
    auto cbegin() const { return begin<prefetch>(); }

    template <bool prefetch = false>
    auto begin()
    {
        using Iterator = std::conditional_t<prefetch && CouldPrefetchKey<cell_type>, prefetching_iterator, iterator>;
        if (!buf)
            return end<prefetch>();

        if (this->hasZero())
            return Iterator(this, this->zeroValue());

        Cell * ptr = buf;
        auto * buf_end = buf + grower.bufSize();
        while (ptr < buf_end && ptr->isZero(*this))
            ++ptr;

        return Iterator(this, ptr);
    }

    template <bool prefetch = false>
    [[nodiscard]] auto end() const
    {
        using ConstIterator = std::conditional_t<prefetch && CouldPrefetchKey<cell_type>, const_prefetching_iterator, const_iterator>;
        /// Avoid UBSan warning about adding zero to nullptr. It is valid in C++20 (and earlier) but not valid in C.
        return ConstIterator(this, buf ? buf + grower.bufSize() : buf);
    }

    template <bool prefetch = false>
    auto cend() const
    {
        return end<prefetch>();
    }

    template <bool prefetch = false>
    auto end()
    {
        using Iterator = std::conditional_t<prefetch && CouldPrefetchKey<cell_type>, prefetching_iterator, iterator>;
        return Iterator(this, buf ? buf + grower.bufSize() : buf);
    }


protected:
    const_iterator iteratorTo(const Cell * ptr) const { return const_iterator(this, ptr); }
    iterator iteratorTo(Cell * ptr)                   { return iterator(this, ptr); }
    [[nodiscard]] const_iterator iteratorToZero() const             { return iteratorTo(this->zeroValue()); }
    iterator iteratorToZero()                         { return iteratorTo(this->zeroValue()); }


    /// If the key is zero, insert it into a special place and return true.
    /// We don't have to persist a zero key, because it's not actually inserted.
    /// That's why we just take a Key by value, an not a key holder.
    bool ALWAYS_INLINE emplaceIfZero(const Key & x, LookupResult & it, bool & inserted, size_t hash_value)
    {
        /// If it is claimed that the zero key can not be inserted into the table.
        if constexpr (!Cell::need_zero_value_storage)
            return false;

        if (unlikely(Cell::isZero(x, *this)))
        {
            it = this->zeroValue();

            if (!this->hasZero())
            {
                ++m_size;
                this->setHasZero();
                this->zeroValue()->setHash(hash_value);
                inserted = true;
            }
            else
                inserted = false;

            return true;
        }

        return false;
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE emplaceNonZeroImpl(size_t place_value, KeyHolder && key_holder,
                                          LookupResult & it, bool & inserted, size_t hash_value)
    {
        it = &buf[place_value];

        if (!buf[place_value].isZero(*this))
        {
            keyHolderDiscardKey(key_holder);
            inserted = false;
            return;
        }

        keyHolderPersistKey(key_holder);
        const auto & key = keyHolderGetKey(key_holder);

        new (&buf[place_value]) Cell(key, *this);
        buf[place_value].setHash(hash_value);
        inserted = true;
        ++m_size;

        if (unlikely(grower.overflow(m_size)))
        {
            try
            {
                resize();
            }
            catch (...)
            {
                /** If we have not resized successfully, then there will be problems.
                  * There remains a key, but uninitialized mapped-value,
                  *  which, perhaps, can not even be called a destructor.
                  */
                --m_size;
                buf[place_value].setZero();
                inserted = false;
                keyHolderDiscardKey(key_holder);
                throw;
            }

            // The hash table was rehashed, so we have to re-find the key.
            it = findNonZeroCell(key, hash_value);
            chassert(it);
        }
    }

    /// Same as `emplaceNonZero`, but in the Robin Hood mode.
    /// It must be inlined: if the arguments are passed by reference to a function that is not inlined,
    /// the key, the iterator and the flag have to be kept in memory instead of registers in the ordinary linear probing as well,
    /// and inserts into the hash tables that are not in the Robin Hood mode become up to 15% slower.
    template <typename KeyHolder>
    void ALWAYS_INLINE emplaceNonZeroRobinHood(KeyHolder && key_holder, LookupResult & it,
                                               bool & inserted, size_t hash_value)
    {
        bool found = false;
        size_t place_value = findCellRobinHood(keyHolderGetKey(key_holder), hash_value, grower.place(hash_value), found);
        it = &buf[place_value];

        if (found)
        {
            keyHolderDiscardKey(key_holder);
            inserted = false;
            return;
        }

        keyHolderPersistKey(key_holder);
        const auto & key = keyHolderGetKey(key_holder);

        /// The elements that are farther from their optimal positions go first.
        size_t shifted = 0;
        if (!buf[place_value].isZero(*this))
            shifted = shiftCellsRight(place_value);

        new (&buf[place_value]) Cell(key, *this);
        buf[place_value].setHash(hash_value);
        inserted = true;
        ++m_size;
        addDistanceOfInsert(place_value, hash_value, shifted);

        if (unlikely(grower.overflow(m_size) || distanceOverflow()))
        {
            try
            {
                resize();
            }
            catch (...)
            {
                /// Remove the key with uninitialized mapped-value, see `emplaceNonZeroImpl`.
                eraseCellAt(place_value);
                inserted = false;
                keyHolderDiscardKey(key_holder);
                throw;
            }

            it = findNonZeroCell(key, hash_value);
            chassert(it);
        }
    }

    /// Only for non-zero keys. Find the right place, insert the key there, if it does not already exist. Set iterator to the cell in output parameter.
    template <typename KeyHolder>
    void ALWAYS_INLINE emplaceNonZero(KeyHolder && key_holder, LookupResult & it,
                                      bool & inserted, size_t hash_value)
    {
        if (isRobinHood())
        {
            emplaceNonZeroRobinHood(key_holder, it, inserted, hash_value);
            return;
        }

        const auto & key = keyHolderGetKey(key_holder);
        size_t place_value = findCell(key, hash_value, grower.place(hash_value));
        emplaceNonZeroImpl(place_value, key_holder, it, inserted, hash_value);
    }

public:
    void ALWAYS_INLINE prefetchByHash(size_t hash_key) const
    {
        const auto place = grower.place(hash_key);
        DB::prefetchAddress(&buf[place]);
    }

    [[nodiscard]] bool ALWAYS_INLINE isEmptyCell(size_t hash_key) const
    {
        const auto place = grower.place(hash_key);
        return buf[place].isZero(*this);
    }

    /// A reservation of zero must be a no-op: the parameterless `resize` below is the
    /// grow-one-step primitive, so forwarding zero would double the buffer instead. Repeated
    /// zero reservations (e.g. `reserve(size() + additional)` with both terms zero) would then
    /// grow an empty table without bound.
    void reserve(size_t num_elements)
    {
        if (num_elements)
            resize(num_elements);
    }

    /// Insert a value. In the case of any more complex values, it is better to use the `emplace` function.
    std::pair<LookupResult, bool> ALWAYS_INLINE insert(const value_type & x)
    {
        std::pair<LookupResult, bool> res;

        size_t hash_value = hash(Cell::getKey(x));
        if (!emplaceIfZero(Cell::getKey(x), res.first, res.second, hash_value))
        {
            emplaceNonZero(Cell::getKey(x), res.first, res.second, hash_value);
        }

        if (res.second)
            res.first->setMapped(x);

        return res;
    }

    std::pair<LookupResult, bool> ALWAYS_INLINE insert(const Cell & cell)
    {
        std::pair<LookupResult, bool> res;
        auto hash = cell.getHash(*this);
        const value_type & x = cell.getValue();
        const Key & key = cell.getKey();

        if (!emplaceIfZero(key, res.first, res.second, hash))
        {
            emplaceNonZero(key, res.first, res.second, hash);
        }

        if (res.second)
            res.first->setMapped(x);

        return res;
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE prefetch(KeyHolder && key_holder) const
    {
        const auto & key = keyHolderGetKey(key_holder);
        const auto key_hash = hash(key);
        prefetchByHash(key_hash);
        /// Release any temporary key memory held by the holder (e.g. `SerializedKeyHolder` rolls back the Arena allocation).
        /// Without this, every prefetch would leak the serialized key bytes in the aggregation pool.
        keyHolderDiscardKey(key_holder);
    }

    /** Insert the key.
      * Return values:
      * 'it' -- a LookupResult pointing to the corresponding key/mapped pair.
      * 'inserted' -- whether a new key was inserted.
      *
      * You have to make `placement new` of value if you inserted a new key,
      * since when destroying a hash table, it will call the destructor!
      *
      * Example usage:
      *
      * Map::LookupResult it;
      * bool inserted;
      * map.emplace(key, it, inserted);
      * if (inserted)
      *     new (&it->getMapped()) Mapped(value);
      */
    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted)
    {
        const auto & key = keyHolderGetKey(key_holder);
        emplace(key_holder, it, inserted, hash(key));
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it,
                                  bool & inserted, size_t hash_value)
    {
        const auto & key = keyHolderGetKey(key_holder);
        if (!emplaceIfZero(key, it, inserted, hash_value))
            emplaceNonZero(key_holder, it, inserted, hash_value);
    }

    /// Emplaces a key that an iteration of a table of this type handed out, with its hash.
    void ALWAYS_INLINE emplaceIteratedKey(const Key & key, LookupResult & it, bool & inserted, size_t hash_value)
    {
        emplace(key, it, inserted, hash_value);
    }

    /// Copy the cell from another hash table. It is assumed that the cell is not zero, and also that there was no such key in the table yet.
    void ALWAYS_INLINE insertUniqueNonZero(const Cell * cell, size_t hash_value)
    {
        size_t place_value = grower.place(hash_value);
        if (isRobinHood())
        {
            place_value = findInsertionPlaceRobinHood(place_value);
            size_t shifted = 0;
            if (!buf[place_value].isZero(*this))
                shifted = shiftCellsRight(place_value);
            addDistanceOfInsert(place_value, hash_value, shifted);
        }
        else
            place_value = findEmptyCell(place_value);

        memcpy(static_cast<void*>(&buf[place_value]), cell, sizeof(*cell));
        ++m_size;

        if (unlikely(grower.overflow(m_size) || distanceOverflow()))
            resize();
    }

    LookupResult ALWAYS_INLINE find(const Key & x)
    {
        if (Cell::isZero(x, *this))
            return this->hasZero() ? this->zeroValue() : nullptr;

        return findNonZeroCell(x, hash(x));
    }

    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(const Key & x) const
    {
        return const_cast<std::decay_t<decltype(*this)> *>(this)->find(x);
    }

    LookupResult ALWAYS_INLINE find(const Key & x, size_t hash_value)
    {
        if (Cell::isZero(x, *this))
            return this->hasZero() ? this->zeroValue() : nullptr;

        return findNonZeroCell(x, hash_value);
    }

    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(const Key & x, size_t hash_value) const
    {
        return const_cast<std::decay_t<decltype(*this)> *>(this)->find(x, hash_value);
    }

    ALWAYS_INLINE bool erase(const Key & x)
    requires Grower::performs_linear_probing_with_single_step
    {
        return erase(x, hash(x));
    }

    ALWAYS_INLINE bool erase(const Key & x, size_t hash_value)
    requires Grower::performs_linear_probing_with_single_step
    {
        /** Deletion from open addressing hash table without tombstones
          *
          * https://en.wikipedia.org/wiki/Linear_probing
          * https://en.wikipedia.org/wiki/Open_addressing
          * Algorithm without recomputing hash but keep probes difference value (difference of natural cell position and inserted one)
          * in cell https://arxiv.org/pdf/0909.2547
          *
          * Currently we use algorithm with hash recomputing on each step from https://en.wikipedia.org/wiki/Open_addressing
          */

        if (Cell::isZero(x, *this))
        {
            if (this->hasZero())
            {
                --m_size;
                this->clearHasZero();
                return true;
            }

            return false;
        }

        Cell * erased_cell = findNonZeroCell(x, hash_value);

        /// Key is not found
        if (!erased_cell)
            return false;

        eraseCellAt(erased_cell - buf);
        return true;
    }

    [[nodiscard]] bool ALWAYS_INLINE has(const Key & x) const
    {
        if (Cell::isZero(x, *this))
            return this->hasZero();

        return findNonZeroCell(x, hash(x)) != nullptr;
    }


    [[nodiscard]] bool ALWAYS_INLINE has(const Key & x, size_t hash_value) const
    {
        if (Cell::isZero(x, *this))
            return this->hasZero();

        return findNonZeroCell(x, hash_value) != nullptr;
    }

    [[nodiscard]] bool ALWAYS_INLINE contains(const Key & x) const
    {
        return has(x);
    }

    void write(DB::WriteBuffer & wb) const
    {
        Cell::State::write(wb);
        DB::writeVarUInt(m_size, wb);

        if (this->hasZero())
            this->zeroValue()->write(wb);

        if (!buf)
            return;

        for (auto ptr = buf, buf_end = buf + grower.bufSize(); ptr < buf_end; ++ptr)
            if (!ptr->isZero(*this))
                ptr->write(wb);
    }

    void writeText(DB::WriteBuffer & wb) const
    {
        Cell::State::writeText(wb);
        DB::writeText(m_size, wb);

        if (this->hasZero())
        {
            DB::writeChar(',', wb);
            this->zeroValue()->writeText(wb);
        }

        if (!buf)
            return;

        for (auto ptr = buf, buf_end = buf + grower.bufSize(); ptr < buf_end; ++ptr)
        {
            if (!ptr->isZero(*this))
            {
                DB::writeChar(',', wb);
                ptr->writeText(wb);
            }
        }
    }

    void read(DB::ReadBuffer & rb)
    {
        Cell::State::read(rb);

        destroyElements();
        m_size = 0;

        size_t new_size = 0;
        DB::readVarUInt(new_size, rb);
        if (new_size > 100'000'000'000)
            throw DB::Exception(DB::ErrorCodes::TOO_LARGE_ARRAY_SIZE, "The size of serialized hash table is suspiciously large: {}", new_size);

        free();
        Grower new_grower = grower;
        new_grower.set(new_size);
        alloc(new_grower);

        for (size_t i = 0; i < new_size; ++i)
        {
            Cell x;
            x.read(rb);
            insert(x.getValue());
        }
    }

    void readText(DB::ReadBuffer & rb)
    {
        Cell::State::readText(rb);

        destroyElements();
        m_size = 0;

        size_t new_size = 0;
        DB::readText(new_size, rb);

        free();
        Grower new_grower = grower;
        new_grower.set(new_size);
        alloc(new_grower);

        for (size_t i = 0; i < new_size; ++i)
        {
            Cell x;
            DB::assertChar(',', rb);
            x.readText(rb);
            insert(x.getValue());
        }
    }


    [[nodiscard]] size_t size() const
    {
        return m_size;
    }

    [[nodiscard]] bool empty() const
    {
        return 0 == m_size;
    }

    void clear()
    {
        destroyElements();
        m_size = 0;
        if constexpr (GrowerWithDenseKeysMode<Grower>)
            grower.resetDistanceSum();

        memset(static_cast<void*>(buf), 0, grower.bufSize() * sizeof(*buf));
    }

    /// After executing this function, the table can only be destroyed,
    ///  and also you can use the methods `size`, `empty`, `begin`, `end`.
    void clearAndShrink()
    {
        destroyElements();
        m_size = 0;
        free();
    }

    [[nodiscard]] size_t getBufferSizeInBytes() const
    {
        return grower.bufSize() * sizeof(Cell);
    }

    /// The bytes that `halveInRobinHoodMode` would free now, 0 if it would not change the hash table.
    [[nodiscard]] size_t bytesFreedByHalving() const
    requires GrowerWithRobinHood<Grower>
    {
        Grower half = grower;
        return half.halveInRobinHoodMode(m_size) ? getBufferSizeInBytes() - half.bufSize() * sizeof(Cell) : 0;
    }

    /// Rebuilds the hash table in the Robin Hood mode in half the cells, if its elements fit there, and returns the bytes freed.
    /// The new buffer is allocated before the old one is touched, so an exception leaves the hash table as it was.
    size_t halveInRobinHoodMode()
    requires GrowerWithRobinHood<Grower>
    {
        Grower half = grower;
        if (!half.halveInRobinHoodMode(m_size))
            return 0;

        Cell * const old_buf = buf;
        const size_t old_cells = grower.bufSize();
        const size_t old_bytes = getBufferSizeInBytes();
        Cell * const new_buf = reinterpret_cast<Cell *>(Allocator::alloc(allocCheckOverflow(half.bufSize())));
        for (size_t i = 0; i < old_cells; ++i)
        {
            if (old_buf[i].isZero(*this))
                continue;
            size_t place_value = half.place(old_buf[i].getHash(*this));
            while (!new_buf[place_value].isZero(*this))
                place_value = half.next(place_value);
            memcpy(static_cast<void *>(&new_buf[place_value]), static_cast<const void *>(&old_buf[i]), sizeof(Cell));
        }

        Allocator::free(old_buf, old_bytes);
        buf = new_buf;
        grower = half;
        orderCollisionResolutionChains();
        return old_bytes - getBufferSizeInBytes();
    }

    /// Estimates the additional memory charged while inserting this many new keys. Each resize charges
    /// its replacement before releasing the old buffer's accounting, even when allocation grows in place.
    /// Capacity gained by preceding resizes remains charged throughout subsequent resizes.
    /// Saturates at the maximum of `size_t` when the projected capacity or memory is not representable.
    [[nodiscard]] size_t estimateGrowthMemory(size_t additional_keys) const noexcept
    {
        auto projected_grower = grower;
        const size_t initial_bytes = getBufferSizeInBytes();
        constexpr size_t max_size = std::numeric_limits<size_t>::max();
        size_t projected_size = 0;
        if (common::addOverflow(m_size, additional_keys, projected_size))
            return max_size;
        size_t buffer_bytes = initial_bytes;
        size_t peak_extra_bytes = 0;
        while (projected_grower.overflow(projected_size))
        {
            /// The largest representable power-of-two capacity cannot grow further.
            if (projected_grower.bufSize() > max_size / 2)
                return max_size;
            size_t prev_buf_size = projected_grower.bufSize();
            projected_grower.increaseSize();
            /// Switching to the Robin Hood mode does not allocate.
            if (projected_grower.bufSize() == prev_buf_size)
                continue;
            size_t next_bytes = 0;
            size_t extra_bytes = 0;
            if (common::mulOverflow(projected_grower.bufSize(), sizeof(Cell), next_bytes)
                || common::addOverflow(buffer_bytes - initial_bytes, next_bytes, extra_bytes))
                return max_size;
            peak_extra_bytes = std::max(peak_extra_bytes, extra_bytes);
            buffer_bytes = next_bytes;
        }
        return peak_extra_bytes;
    }

    [[nodiscard]] size_t getBufferSizeInCells() const
    {
        return grower.bufSize();
    }

    /// Return offset for result in internal buffer.
    /// Result can have value up to `getBufferSizeInCells() + 1`
    /// because offset for zero value considered to be 0
    /// and for other values it will be `offset in buffer + 1`
    size_t offsetInternal(ConstLookupResult ptr) const
    {
        if (ptr->isZero(*this))
            return 0;
        return ptr - buf + 1;
    }

    /// Calls `func(cell)` for each occupied cell whose `offsetInternal` is in `[begin, end)`, in iteration order.
    template <typename Func>
    void forEachCellInOffsetRange(size_t begin, size_t end, Func && func) const
    {
        if (!buf || begin >= end)
            return;
        if (begin == 0)
        {
            if (this->hasZero())
                func(*this->zeroValue());
            begin = 1;
        }
        end = std::min(end, grower.bufSize() + 1);
        for (size_t offset = begin; offset < end; ++offset)
            if (!buf[offset - 1].isZero(*this))
                func(buf[offset - 1]);
    }

#ifdef DBMS_HASH_MAP_COUNT_COLLISIONS
    size_t getCollisions() const
    {
        return collisions;
    }
#endif
};

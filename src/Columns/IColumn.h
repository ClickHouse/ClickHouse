#pragma once

#include <string_view>
#include <Columns/IColumn_fwd.h>
#include <Core/TypeId.h>
#include <base/types.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/PODArray_fwd.h>
#include <Common/PaddedSpan.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypePtr_fwd.h>

#include "config.h"

#include <span>

class SipHash;
class Collator;

namespace llvm
{
    class LLVMContext;
    class Value;
    class IRBuilderBase;
}

namespace DB
{

class Arena;
class ColumnGathererStream;
class Field;
class ColumnConst;
class ColumnReplicated;
class IDataType;
class Block;
class ReadBuffer;
struct StoredBlock;
class RowDataStore;
using IColumnPermutation = PaddedPODArray<size_t>;
using IColumnFilter = PaddedPODArray<UInt8>;
/// The code that only reads a permutation or a filter should take them as spans (by value) instead of references to the arrays.
using IColumnPermutationView = PaddedSpan<const size_t>;
using IColumnFilterView = PaddedSpan<const UInt8>;
class WriteBufferFromOwnString;

/// Type trait to indicate if a column type requires endian conversion during serialization.
/// Default is false. Specialize this for column types that need endian conversion.
template <typename T>
struct HasEndianSerialization : std::false_type {};

/// Concept to check if a type supports endian serialization
template <typename T>
concept EndianSerialization = HasEndianSerialization<T>::value;

/// A range of column values between row indexes `from` and `to`. The name "equal range" is due to table sorting as its main use case: With
/// a PRIMARY KEY (c_pk1, c_pk2, ...), the first PK column is fully sorted. The second PK column is sorted within equal-value runs of the
/// first PK column, and so on. The number of runs (ranges) per column increases from one primary key column to the next. An "equal range"
/// is a run in a previous column, within the values of the current column can be sorted.
struct EqualRange
{
    size_t from;   /// inclusive
    size_t to;     /// exclusive
    EqualRange(size_t from_, size_t to_) : from(from_), to(to_) { chassert(from <= to); }
    [[nodiscard]] size_t size() const { return to - from; }
};

/// The planes a column's rows live in, for a reader that copies rows by number straight from
/// memory. `shape` says how `data` and `aux` are read and what `children` are.
struct ColumnPlanes
{
    enum class Shape : UInt8
    {
        Fixed, /// `data` holds the values, `stride` bytes each
        Nullable, /// `data` is the null map, one byte per row; `children[0]` is the nested column
        String, /// `data` is the offsets, one UInt64 per row; `aux` is the chars
        Array, /// `data` is the offsets, one UInt64 per row; `children[0]` is the nested column
        Tuple, /// `children` are the elements, all sharing the row numbers
        Variant, /// `data` is the local discriminators, one byte per row; `aux` is the offsets, one UInt64
        /// per row; `children[g]` is the variant with global discriminator `g`, and local
        /// discriminator `d` is global `local_to_global[d]`
        Map, /// `children[0]` is the nested `Array(Tuple(key, value))`, which is the whole of a `Map`
        Rows, /// no planes: `data` is the column itself, whose rows only `insertRangeFrom` can copy
    };

    explicit ColumnPlanes(Shape shape_, const void * data_ = nullptr, const void * aux_ = nullptr, size_t stride_ = 0)
        : shape(shape_)
        , data(data_)
        , aux(aux_)
        , stride(stride_)
    {
    }

    Shape shape = Shape::Rows;
    const void * data = nullptr;
    const void * aux = nullptr;
    size_t stride = 0;
    VectorWithMemoryTracking<const IColumn *> children;
    VectorWithMemoryTracking<UInt8> local_to_global;
};

/// A checkpoint that contains size of column and all its subcolumns.
/// It can be used to rollback column to the previous state, for example
/// after failed parsing when column may be in inconsistent state.
struct ColumnCheckpoint
{
    size_t size;

    explicit ColumnCheckpoint(size_t size_) : size(size_) {}
    virtual ~ColumnCheckpoint() = default;
};

struct ColumnCheckpointWithNested : public ColumnCheckpoint
{
    ColumnCheckpointWithNested(size_t size_, ColumnCheckpointPtr nested_)
        : ColumnCheckpoint(size_), nested(std::move(nested_))
    {
    }

    ColumnCheckpointPtr nested;
};

struct ColumnCheckpointWithMultipleNested : public ColumnCheckpoint
{
    ColumnCheckpointWithMultipleNested(size_t size_, ColumnCheckpoints nested_)
        : ColumnCheckpoint(size_), nested(std::move(nested_))
    {
    }

    ColumnCheckpoints nested;
};

/// Pre-resolved pointers to rows, one entry per output row.
using RowPointers = VectorWithMemoryTracking<const char *>;

/// Helper throw functions so Column headers don't need to include Exception.h.
[[noreturn]] void throwCannotPopBack(size_t n, const std::string & column_name, size_t column_size);
[[noreturn]] void throwColumnConvertNotSupported(std::string_view type_name, const char * as_type);

/// Declares interface to store columns in memory.
class IColumn : public COW<IColumn>
{
private:
    friend class COW<IColumn>;

    /// Creates the same column with the same data.
    /// This is internal method to use from COW.
    /// It performs shallow copy with copy-ctor and not useful from outside.
    /// If you want to copy column for modification, look at 'mutate' method.
    [[nodiscard]] virtual MutablePtr clone() const = 0;

public:
    /// Name of a Column. It is used in info messages.
    [[nodiscard]] virtual std::string getName() const { return getFamilyName(); }

    /// Name of a Column kind, without parameters (example: FixedString, Array).
    [[nodiscard]] virtual const char * getFamilyName() const = 0;

    /// Type of data that column contains. It's an underlying type: UInt16 for Date, UInt32 for DateTime, so on.
    [[nodiscard]] virtual TypeIndex getDataType() const = 0;

    /** If column isn't constant, returns itself.
      * If column is constant, transforms constant to full column (if column type allows such transform) and return it.
      */
    [[nodiscard]] virtual Ptr convertToFullColumnIfConst() const { return getPtr(); }

    /// If column isn't ColumnLowCardinality, return itself.
    /// If column is ColumnLowCardinality, transforms it to full column.
    [[nodiscard]] virtual Ptr convertToFullColumnIfLowCardinality() const { return getPtr(); }

    /// If column isn't ColumnSparse, return itself.
    /// If column is ColumnSparse, transforms it to full column.
    [[nodiscard]] virtual Ptr convertToFullColumnIfSparse() const { return getPtr(); }

    /// If column isn't ColumnReplicated, return itself.
    /// If column is ColumnReplicated, transforms it to full column.
    [[nodiscard]] virtual Ptr convertToFullColumnIfReplicated() const { return getPtr(); }

    /// If column isn't ColumnBLOB, return itself.
    /// If column is ColumnBLOB, deserializes the BLOB back into the column it holds.
    [[nodiscard]] virtual Ptr convertToFullColumnIfDetached() const { return getPtr(); }

    /// Recursively strip internal representation wrappers (Const, Detached, Replicated, Sparse)
    /// from this column and all its subcolumns. Does NOT strip LowCardinality — that is
    /// a semantic type, not a representation wrapper. Callers that also need LowCardinality
    /// removed should chain ->convertToFullColumnIfLowCardinality() for top-level removal,
    /// or use recursiveRemoveLowCardinality for recursive removal.
    [[nodiscard]] virtual Ptr convertToFullIfWrapped() const
    {
        /// Detached goes first: the BLOB holds the serialized form of everything below it.
        Ptr converted = convertToFullColumnIfDetached()
            ->convertToFullColumnIfConst()
            ->convertToFullColumnIfReplicated()
            ->convertToFullColumnIfSparse();

        Columns new_subcolumns;
        bool any_changed = false;

        converted->forEachSubcolumn([&](const WrappedPtr & subcolumn)
        {
            auto new_sub = subcolumn->convertToFullIfWrapped();
            any_changed |= (new_sub.get() != subcolumn.get());
            new_subcolumns.push_back(std::move(new_sub));
        });

        if (!any_changed)
            return converted;

        auto mutable_column = IColumn::mutate(std::move(converted));
        size_t i = 0;
        mutable_column->forEachMutableSubcolumn([&](WrappedPtr & subcolumn)
        {
            subcolumn = std::move(new_subcolumns[i]);
            ++i;
        });

        return std::move(mutable_column);
    }

    /// Creates empty column with the same type.
    [[nodiscard]] virtual MutablePtr cloneEmpty() const { return cloneResized(0); }

    /// Creates column with the same type and specified size.
    /// If size is less than current size, then data is cut.
    /// If size is greater, then default values are appended.
    [[nodiscard]] virtual MutablePtr cloneResized(size_t /*size*/) const;

    /// Returns number of values in column.
    [[nodiscard]] virtual size_t size() const = 0;

    /// There are no values in columns.
    [[nodiscard]] bool empty() const { return size() == 0; }

    /// Returns value of n-th element in universal Field representation.
    /// Is used in rare cases, since creation of Field instance is expensive usually.
    [[nodiscard]] virtual Field operator[](size_t n) const = 0;

    /// Like the previous one, but avoids extra copying if Field is in a container, for example.
    virtual void get(size_t n, Field & res) const = 0;

    struct Options
    {
        Int64 optimize_const_name_size = -1;
        bool notFull(WriteBufferFromOwnString & buf) const;
    };

    virtual void getValueNameImpl(WriteBufferFromOwnString &, size_t, const Options &) const = 0;
    String getValueName(size_t n, const Options & options) const;

    /// If possible, returns pointer to memory chunk which contains n-th element (if it isn't possible, throws an exception)
    /// Is used to optimize some computations (in aggregation, for example).
    [[nodiscard]] virtual std::string_view getDataAt(size_t n) const = 0;

    /// Whether getDataAt is implemented for this column (for ColumnNullable - for its non-NULL rows).
    /// Columns that store a value in multiple non-contiguous memory regions (e.g. Tuple, Map, Object, Variant,
    /// Array of non-fixed elements) cannot return a single contiguous chunk and throw an exception from getDataAt.
    [[nodiscard]] virtual bool supportsGetDataAt() const { return true; }

    /// If column stores integers, it returns n-th element transformed to UInt64 using static_cast.
    /// If column stores floating point numbers, bits of n-th elements are copied to lower bits of UInt64, the remaining bits are zeros.
    /// Is used to optimize some computations (in aggregation, for example).
    [[nodiscard]] virtual UInt64 get64(size_t /*n*/) const;

    /// If column stores native numeric type, it returns n-th element cast to Float64
    /// Is used in regression methods to cast each features into uniform type
    [[nodiscard]] virtual Float64 getFloat64(size_t /*n*/) const;

    [[nodiscard]] virtual Float32 getFloat32(size_t /*n*/) const;

    /** If column is numeric, return value of n-th element, cast to UInt64.
      * For NULL values of Nullable column it is allowed to return arbitrary value.
      * Otherwise throw an exception.
      */
    [[nodiscard]] virtual UInt64 getUInt(size_t /*n*/) const;

    [[nodiscard]] virtual Int64 getInt(size_t /*n*/) const;

    [[nodiscard]] virtual bool isDefaultAt(size_t n) const = 0;
    [[nodiscard]] virtual bool isNullAt(size_t /*n*/) const { return false; }

    /** If column is numeric, return value of n-th element, cast to bool.
      * For NULL values of Nullable column returns false.
      * Otherwise throw an exception.
      */
    [[nodiscard]] virtual bool getBool(size_t /*n*/) const;

    /// Removes all elements outside of specified range.
    /// Is used in LIMIT operation, for example.
    /// The result may share the original column. Use `IColumn::mutate` before modifying it.
    [[nodiscard]] virtual Ptr cut(size_t start, size_t length) const
    {
        if (start == 0 && length == size())
            return getPtr();
        MutablePtr res = cloneEmpty();
        res->insertRangeFrom(*this, start, length);
        return res;
    }

    /// Same as `cut`, but the result may refer to the memory of this column instead of copying the range.
    /// Then the result keeps this column alive, with all of its memory, however small the range is,
    /// and this column must not be modified in place (through `assumeMutable`) while the result exists.
    /// So it is for a range that does not outlive the column by much, or that is a large part of it:
    /// a block served from a cache entry, a piece of a block that is passed on in pieces.
    /// The result is the only owner of itself, but not of the memory that it refers to. So it is to be treated
    /// as a column that has other owners: modified only after `IColumn::mutate`, which copies that memory
    /// (see `copyBorrowedMemory`), and not through `assumeMutable`.
    /// `ensureOwnership` makes the result independent of this column as well.
    /// Columns that cannot share their memory copy the range, as `cut` does.
    [[nodiscard]] Ptr slice(size_t start, size_t length) const
    {
        return sliceImpl(start, length, *this);
    }

    /// What `slice` does for this column. `owner` is the column that `slice` was called for: this column,
    /// or the one that this column is a part of, whose `sliceImpl` calls this method for its parts.
    /// For the memory of `owner` and of its parts that the result refers to, it keeps `owner` alive, not the parts
    /// (and if that memory is not their own, the column that it belongs to), so the reference count of a column
    /// tells whether its memory is still in use. The result is this column itself only for the whole range of `owner`.
    [[nodiscard]] virtual Ptr sliceImpl(size_t start, size_t length, const IColumn & owner) const
    {
        if (&owner == this)
            return cut(start, length);

        MutablePtr res = cloneEmpty();
        res->insertRangeFrom(*this, start, length);
        return res;
    }

    /// Appends new value at the end of column (column's size is increased by 1).
    /// Is used to transform raw strings to Blocks (for example, inside input format parsers)
    virtual void insert(const Field & x) = 0;

    /// Appends new value at the end of the column if it has appropriate type and
    /// returns true if insert is successful and false otherwise.
    virtual bool tryInsert(const Field & x) = 0;

    /// Appends n-th element from other column with the same type.
    /// Is used in merge-sort and merges. It could be implemented in inherited classes more optimally than default implementation.
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    virtual void insertFrom(const IColumn & src, size_t n);
#else
    void insertFrom(const IColumn & src, size_t n)
    {
        assertTypeEquality(src);
        doInsertFrom(src, n);
    }
#endif

    /// Appends range of elements from other column with the same type.
    /// Could be used to concatenate columns.
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    virtual void insertRangeFrom(const IColumn & src, size_t start, size_t length) = 0;
#else
    void insertRangeFrom(const IColumn & src, size_t start, size_t length)
    {
        assertTypeEquality(src);
        doInsertRangeFrom(src, start, length);
    }
#endif

    /// Appends one element from other column with the same type multiple times.
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    virtual void insertManyFrom(const IColumn & src, size_t position, size_t length)
    {
        for (size_t i = 0; i < length; ++i)
            insertFrom(src, position);
    }
#else
    void insertManyFrom(const IColumn & src, size_t position, size_t length)
    {
        assertTypeEquality(src);
        doInsertManyFrom(src, position, length);
    }
#endif

    /// Appends one field multiple times. Can be optimized in inherited classes.
    virtual void insertMany(const Field & field, size_t length)
    {
        for (size_t i = 0; i < length; ++i)
            insert(field);
    }

    /// Appends data located in specified memory chunk if it is possible (throws an exception if it cannot be implemented).
    /// Is used to optimize some computations (in aggregation, for example).
    /// Parameter length could be ignored if column values have fixed size.
    /// All data will be inserted as single element
    virtual void insertData(const char * pos, size_t length) = 0;
    void insertData(std::string_view sv) { insertData(sv.data(), sv.size()); }

    /// Appends "default value".
    /// Is used when there are need to increase column size, but inserting value doesn't make sense.
    /// For example, ColumnNullable(Nested) absolutely ignores values of nested column if it is marked as NULL.
    virtual void insertDefault() = 0;

    /// Appends "default value" multiple times.
    virtual void insertManyDefaults(size_t length)
    {
        reserve(size() + length);
        for (size_t i = 0; i < length; ++i)
            insertDefault();
    }

    /** Removes last n elements.
      * Is used to support exception-safety of several operations.
      *  For example, sometimes insertion should be reverted if we catch an exception during operation processing.
      * If column has less than n elements or n == 0 - undefined behavior.
      */
    virtual void popBack(size_t n) = 0;

    struct SerializationSettings
    {
        /// Serialize a `String` value with a zero byte at the end, counted in its size, as it was when `ColumnString`
        /// kept the byte after every value. Only the states of aggregate functions need it, see below.
        /// Everything else serializes without the byte.
        bool serialize_string_with_zero_byte = false;

        static SerializationSettings createForAggregationState()
        {
            /// Some aggregate functions keep the values serialized by the methods below in their states, and write
            /// them as is when a state is serialized, e.g. `groupUniqArray(Array(String))` or `groupArray(Tuple(String, UInt8))`.
            /// Such states are stored in tables (in columns of the `AggregateFunction` type) and are sent between servers,
            /// so the byte is a part of the data format, and it cannot be removed.
            return SerializationSettings{.serialize_string_with_zero_byte = true};
        }
    };

    /** Serializes n-th element. Serialized element should be placed continuously inside Arena's memory.
      * Serialized value can be deserialized to reconstruct original object. Is used in aggregation.
      * The method is similar to getDataAt(), but can work when element's value cannot be mapped to existing continuous memory chunk,
      *  For example, to obtain unambiguous representation of Array of strings, strings data should be interleaved with their sizes.
      * Parameter begin should be used with Arena::allocContinue.
      */
    virtual std::string_view serializeValueIntoArena(size_t /* n */, Arena & /* arena */, char const *& /* begin */, const SerializationSettings * settings) const;

    /// Same as above but serialize into already allocated continuous memory.
    /// Return pointer to the end of the serialization data.
    virtual char * serializeValueIntoMemory(size_t /* n */, char * /* memory */, const SerializationSettings * settings) const;

    /// Returns size in bytes required to serialize value into memory using the previous method.
    /// If size cannot be calculated in advance, return nullopt. In this case serializeValueIntoMemory
    /// cannot be used and serializeValueIntoArena should be used instead,
    virtual std::optional<size_t> getSerializedValueSize(size_t n, const SerializationSettings *) const { return byteSizeAt(n); }

    /// Serialize the rows starting from `start_row`, one row into each element of `memories`, and advance the elements.
    virtual void batchSerializeValueIntoMemory(std::span<char *> /* memories */, size_t /* start_row */, const SerializationSettings * settings) const;

    /// Nullable variant to avoid calling virtualized method inside ColumnNullable.
    virtual std::string_view serializeValueIntoArenaWithNull(
        size_t /* n */,
        Arena & /* arena */,
        char const *& /* begin */,
        const UInt8 * /* is_null */,
        const SerializationSettings * settings) const;

    virtual char * serializeValueIntoMemoryWithNull(size_t /* n */, char * /* memory */, const UInt8 * /* is_null */, const SerializationSettings * settings) const;

    virtual void batchSerializeValueIntoMemoryWithNull(std::span<char *> /* memories */, size_t /* start_row */, const UInt8 * /* is_null */, const SerializationSettings * settings) const;

    /// Calculate all the sizes of serialized data (as in the methods above) in the column and add to `sizes`.
    /// If `is_null` is not nullptr, also take null byte into account.
    /// This is currently used to facilitate the allocation of memory for an entire continuous row
    /// in a single step. For more details, refer to the HashMethodSerialized implementation.
    virtual void collectSerializedValueSizes(PaddedPODArray<UInt64> & /* sizes */, const UInt8 * /* is_null */, const SerializationSettings * settings) const;

    /// Append byte-comparable encoding of row n to `out`.
    /// memcmp on the output preserves the same ordering as compareAt.
    virtual void serializeAsComparable(size_t n, String & out) const;

    /// Batch serialize rows: append the encoding of row `src` (where
    /// `src = permutation ? (*permutation)[r] : r`) to `out[r]`. `out` is
    /// grown to `num_rows` if needed; existing contents are preserved.
    /// When `null_map` is non-null, rows with `null_map[src]` set are skipped.
    ///
    /// Precondition: `num_rows <= size()`; `permutation` (if non-null) has
    /// `num_rows` entries each < `size()`; `null_map` (if non-null) has at
    /// least `size()` elements. The caller must validate; no bounds checking.
    using Permutation = IColumnPermutation;
    using PermutationView = IColumnPermutationView;
    virtual void batchSerializeAsComparable(
        size_t num_rows,
        VectorWithMemoryTracking<String> & out,
        const Permutation * permutation,
        const UInt8 * null_map) const;

    /// Deserializes a value that was serialized using IColumn::serializeValueIntoArena method.
    /// Note that it needs to deal with user input
    virtual void deserializeAndInsertFromArena(ReadBuffer & in, const SerializationSettings * settings) = 0;

    /// Update state of hash function with value of n-th element.
    /// On subsequent calls of this method for sequence of column values of arbitrary types,
    ///  passed bytes to hash must identify sequence of values unambiguously.
    virtual void updateHashWithValue(size_t n, SipHash & hash) const = 0;

    /// Update state of hash function with values in range [begin, end).
    /// Used for deduplication, which works per query: only a retry of the same query has to land on
    /// the same hash. So the hash may depend on the in-memory representation (e.g. the dynamic/shared
    /// path layout in ColumnObject, or the variant layout in ColumnDynamic) as long as the same query
    /// rebuilds the same one.
    /// ColumnSparse is the exception: sparseness is chosen by the storage, and a merge flips it under
    /// an unchanged query, so insert deduplication removes it before hashing.
    /// Default implementation calls updateHashWithValue for each element.
    virtual void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const;

    /// Per-row weak hash kernel. Writes a 32-bit CRC32C-based hash for each row in
    /// [row_begin, row_end) into the caller-provided buffer `hash_out` (which must hold at
    /// least row_end - row_begin entries). It's a fast weak hash, mainly needed to scatter
    /// data between threads (`grace_hash` joins, parallel-window partitioning, hash-join
    /// scatter).
    ///
    /// `h(row)` denotes the finalized per-row hash. With `initial == true` the buffer is
    /// overwritten with it; with `initial == false` the buffer is combined with it via
    /// `combineWeakHash32`, composing hashes across multiple key columns without an
    /// intermediate per-column array:
    ///     initial:  hash_out[i] = h(row_begin + i)
    ///     combine:  hash_out[i] = combineWeakHash32(h(row_begin + i), hash_out[i])
    /// Scatter consumers seed `hash_out` with `WEAK_HASH32_INITIAL_VALUE` and chain
    /// `computeHashInto(..., initial=false)` over every key column.
    ///
    /// REPRESENTATION-INDEPENDENCE CONTRACT: the non-initial path must combine the same
    /// finalized `h(row)`, not a column-private intermediate (e.g. the raw value before
    /// hashing). This makes two physically different but logically equal columns — a
    /// materialized column and a transparent wrapper of the same values (`ColumnConst`,
    /// `ColumnLowCardinality`, `ColumnSparse`, `ColumnReplicated`) — produce identical
    /// composed hashes. A wrapper can only obtain the nested column's finalized `h` (via
    /// `computeHashInto(initial=true)`), so every column must combine `h`, never its
    /// pre-finalized form. Violating this routes equal multi-column keys to different
    /// aggregation shards or `grace_hash` join partitions.
    ///
    /// Primitive columns must not allocate; composite columns may use a transient scratch
    /// buffer for their nested columns.
    virtual void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const = 0;

    /// Update state of hash with all column.
    virtual void updateHashFast(SipHash & hash) const = 0;

    /** Removes elements that don't match the filter.
      * Is used in WHERE and HAVING operations.
      * If result_size_hint > 0, then makes advance reserve(result_size_hint) for the result column;
      * if 0, then don't makes reserve(),
      * otherwise (i.e. < 0), makes reserve() using size of source column.
      */
    using Filter = IColumnFilter;
    using FilterView = IColumnFilterView;
    [[nodiscard]] virtual Ptr filter(FilterView filt, ssize_t result_size_hint) const = 0;

    /// In-place filter that modifies the current column directly.
    /// Elements that don't match the filter are removed from the current column.
    virtual void filter(FilterView filt) = 0;

    /** Expand column by mask inplace. After expanding column will
      * satisfy the following: if we filter it by given mask, we will
      * get initial column. Values with indexes i: mask[i] = 0
      * shouldn't be used after expanding.
      * If inverted is true, inverted mask will be used.
      */
    virtual void expand(FilterView /*mask*/, bool /*inverted*/) = 0;

    /// Appends `condition.size()` rows: row `i` of `src_true` where `condition[i]` is non-zero and row `i` of
    /// `src_false` otherwise. A source with `*_is_const` set has a single row, used for every row it provides
    /// (e.g. the data column of a `ColumnConst`, or a default value). The sources must have the type of this
    /// column and must not be this column. Is used in `if` and to fill the non-joined rows of a `JOIN`.
    virtual void insertFromEither(
        const IColumn & src_true, bool src_true_is_const, const IColumn & src_false, bool src_false_is_const, FilterView condition);

    /// A range of rows of a column, for `insertRangesFrom`.
    struct SourceRange
    {
        const IColumn * column = nullptr;
        size_t start = 0;
        size_t length = 0;
    };

    /// Appends the rows of each range, in order. The columns must have the type of this column and must not be this
    /// column. Is used in the merge of sorted streams.
    virtual void insertRangesFrom(std::span<const SourceRange> ranges);

    /// Permutes elements using specified permutation. Is used in sorting.
    /// limit - if it isn't 0, puts only first limit elements in the result.
    [[nodiscard]] virtual Ptr permute(PermutationView perm, size_t limit) const = 0;

    /// Creates new column with values column[indexes[:limit]]. If limit is 0, all indexes are used.
    /// Indexes must be one of the ColumnUInt. For default implementation, see selectIndexImpl from ColumnsCommon.h
    [[nodiscard]] virtual Ptr index(const IColumn & indexes, size_t limit) const = 0;

    /** Compares (*this)[n] and rhs[m]. Column rhs should have the same type.
      * Returns negative number, 0, or positive number (*this)[n] is less, equal, greater than rhs[m] respectively.
      * Is used in sorting.
      *
      * If one of element's value is NaN or NULLs, then:
      * - if nan_direction_hint == -1, NaN and NULLs are considered as less than everything other;
      * - if nan_direction_hint ==  1, NaN and NULLs are considered as greater than everything other.
      * For example, if nan_direction_hint == -1 is used by descending sorting, NaNs will be at the end.
      *
      * For non-Nullable and non-floating point types, nan_direction_hint is ignored.
      */
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    [[nodiscard]] virtual int compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const = 0;
#else
    [[nodiscard]] int compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
    {
        assertTypeEquality(rhs);
        return doCompareAt(n, m, rhs, nan_direction_hint);
    }
#endif

    /** Compares (*this)[n] and rhs[m] like compareAt, additionally reporting how far the run of
      * lesser values on the lesser side extends. Returns 0 if the values are equal; -N if rows
      * [n, n + N) of *this are all less than rhs[m]; +N if rows [m, m + N) of rhs are all less
      * than (*this)[n]. N >= 1 and the runs are maximal.
      *
      * PRECONDITION: the tail of the lesser column (starting at n, respectively m) is sorted
      * ascending consistently with compareAt under the same nan_direction_hint; the run end is
      * found by galloping (findEqualRangeEndAssumeSorted), which relies on it.
      *
      * The main reason for the function is to fuse the comparison and the run search into one
      * virtual call. IColumnHelper implements it for all concrete columns with devirtualized
      * compareAt probes; ColumnVector, ColumnDecimal and ColumnFixedString specialize it to probe
      * raw data with the per-call setup (data pointers, the Decimal scale dispatch) hoisted out
      * of the run search.
      */
    [[nodiscard]] virtual Int64 compareTrackAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const = 0;

    /** Returns the end (exclusive) of the run of values equal to the value at `begin`, i.e. the smallest
      * r in (begin, end] with compareAt(r, begin, ...) != 0, or `end` if all values in [begin, end) equal
      * the value at `begin`. Returns `begin` if begin >= end. Equality is by value (`compareAt`), not collation-aware.
      *
      * PRECONDITION: [begin, end) is sorted so that equal values are contiguous. Only contiguity matters:
      * the sort direction (ascending or descending) is irrelevant.
      */
    [[nodiscard]] virtual size_t getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const;

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] virtual bool isComparatorCompilable() const { return false; }

    [[nodiscard]] virtual llvm::Value * compileComparator(
        llvm::IRBuilderBase & /*builder*/, llvm::Value * /*lhs*/, llvm::Value * /*rhs*/, llvm::Value * /*nan_direction_hint*/) const;

#endif

    /// Equivalent to compareAt, but collator is used to compare values.
    [[nodiscard]] virtual int compareAtWithCollation(size_t, size_t, const IColumn &, int, const Collator &) const;

    /// Compare the whole column with single value from rhs column.
    /// If row_indexes is nullptr, it's ignored. Otherwise, it is a set of rows to compare.
    /// compare_results[i] will be equal to compareAt(row_indexes[i], rhs_row_num, rhs, nan_direction_hint) * direction
    /// row_indexes (if not ignored) will contain row numbers for which compare result is 0
    /// see compareImpl for default implementation.
    virtual void compareColumn(const IColumn & rhs, size_t rhs_row_num,
                               PaddedPODArray<UInt64> * row_indexes, PaddedPODArray<Int8> & compare_results,
                               int direction, int nan_direction_hint) const = 0;

    /// Check if all elements in the column have equal values. Return true if column is empty.
    [[nodiscard]] virtual bool hasEqualValues() const = 0;

    enum class PermutationSortDirection : uint8_t
    {
        Ascending = 0,
        Descending
    };

    enum class PermutationSortStability : uint8_t
    {
        Unstable = 0,
        Stable
    };

    /** Returns a permutation that sorts elements of this column,
      *  i.e. perm[i]-th element of source column should be i-th element of sorted column.
      * direction - permutation direction.
      * stability - stability of result permutation.
      * limit - if isn't 0, then only first limit elements of the result column could be sorted.
      * nan_direction_hint - see above.
      */
    virtual void getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                            size_t limit, int nan_direction_hint, Permutation & res) const = 0;

    /*in updatePermutation we pass the current permutation and the intervals at which it should be sorted
     * Then for each interval separately (except for the last one, if there is a limit)
     * We sort it based on data about the current column, and find all the intervals within this
     * interval that had the same values in this column. we can't tell about these values in what order they
     * should have been, we form a new array with intervals that need to be sorted
     * If there is a limit, then for the last interval we do partial sorting and all that is described above,
     * but in addition we still find all the elements equal to the largest sorted, they will also need to be sorted.
     * `equal_ranges` must be sorted in ascending order of `from`, both on input and on output: the limit
     * handling relies on it (IColumn::updatePermutationImpl treats `equal_ranges.back()` as the only range
     * that may straddle the limit, and getBlockSortPermutationImpl pops trailing ranges by `from`). An
     * implementation that returns unsorted ranges silently drops below-limit ranges and yields wrong results
     * (see issue #104376). Single-element equal ranges are usually omitted.
     */
    virtual void updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                            size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const = 0;

    /** Equivalent to getPermutation and updatePermutation but collator is used to compare values.
      * Supported for String, LowCardinality(String), Nullable(String) and for Array and Tuple, containing them.
      */
    virtual void getPermutationWithCollation(
        const Collator & /*collator*/,
        PermutationSortDirection /*direction*/,
        PermutationSortStability /*stability*/,
        size_t /*limit*/,
        int /*nan_direction_hint*/,
        Permutation & /*res*/) const;

    virtual void updatePermutationWithCollation(
        const Collator & /*collator*/,
        PermutationSortDirection /*direction*/,
        PermutationSortStability /*stability*/,
        size_t /*limit*/,
        int /*nan_direction_hint*/,
        Permutation & /*res*/,
        EqualRanges & /*equal_ranges*/) const;

    /// Estimate the cardinality (number of unique values) of the values in 'equal_range' after permutation, formally: |{ column[permutation[r]] : r in equal_range }|.
    virtual size_t estimateCardinalityInPermutedRange(PermutationView permutation, const EqualRange & equal_range) const;

    /** Copies each element according offsets parameter.
      * (i-th element should be copied offsets[i] - offsets[static_cast<ssize_t>(i) - 1] times.)
      * It is necessary in ARRAY JOIN operation.
      */
    using Offset = UInt64;
    using Offsets = PaddedPODArray<Offset>;
    using OffsetsView = PaddedSpan<const Offset>;
    [[nodiscard]] virtual Ptr replicate(OffsetsView offsets) const = 0;

    /** Split column to smaller columns. Each value goes to column index, selected by corresponding element of 'selector'.
      * Selector must contain values from 0 to num_columns - 1.
      * For default implementation, see scatterImpl.
      */
    using Selector = PaddedPODArray<UInt64>;
    using SelectorView = PaddedSpan<const UInt64>;
    [[nodiscard]] virtual VectorWithMemoryTracking<MutablePtr> scatter(size_t num_columns, SelectorView selector) const = 0;

    /// Insert data from several other columns according to source mask (used in vertical merge).
    /// For now it is a helper to de-virtualize calls to insert*() functions inside gather loop
    /// (descendants should call gatherer_stream.gather(*this) to implement this function.)
    /// TODO: interface decoupled from ColumnGathererStream that allows non-generic specializations.
    virtual void gather(ColumnGathererStream & gatherer_stream) = 0;

    /** Computes minimum and maximum element of the column in the range [start, end).
      * In addition to numeric types, the function is completely implemented for Date and DateTime.
      * For strings and arrays function should return default value.
      *  (except for constant columns; they should return value of the constant).
      * If the range is empty the function should return default value.
      */
    virtual void getExtremes(Field & min, Field & max, size_t start, size_t end) const = 0;

    /// Reserves memory for specified amount of elements. If reservation isn't possible, does nothing.
    /// It affects performance only (not correctness).
    virtual void reserve(size_t /*n*/) {}

    /// Returns the number of elements allocated in reserve.
    virtual size_t capacity() const { return size(); }

    /// Reserve memory before squashing all specified source columns into this column.
    virtual void prepareForSquashing(const VectorWithMemoryTracking<Ptr> & source_columns, size_t factor)
    {
        size_t new_size = size();
        for (const auto & source_column : source_columns)
            new_size += source_column->size();
        reserve(new_size * factor);
    }

    /// Requests the removal of unused capacity.
    /// It is a non-binding request to reduce the capacity of the underlying container to its size.
    virtual void shrinkToFit() {}

    /// If we have another column as a source (owner of data), copy all data to ourself and reset source.
    virtual void ensureOwnership() { copyBorrowedMemory(); }

    /// Whether the arrays of this column refer to the memory of another column, see `slice`.
    /// It is about this column itself, not about its subcolumns.
    [[nodiscard]] virtual bool refersToBorrowedMemory() const { return false; }

    /// If the arrays of this column refer to the memory of another column, copies that memory, so that the values
    /// can be modified in place. It is about this column itself, not about its subcolumns: `mutate` calls it
    /// for every column of the tree.
    /// The non-constant accessors of the columns do not do that (the test would be in every loop that calls them):
    /// they only assert, in debug and sanitizer builds, that the column owns its memory.
    virtual void copyBorrowedMemory() {}

    /// Size of column data in memory (may be approximate) - for profiling. Zero, if could not be determined.
    [[nodiscard]] virtual size_t byteSize() const = 0;

    /// Size of single value in memory (for accounting purposes)
    [[nodiscard]] virtual size_t byteSizeAt(size_t /*n*/) const = 0;

    /// Size of memory, allocated for column.
    /// This is greater or equals to byteSize due to memory reservation in containers.
    /// Zero, if could not be determined.
    [[nodiscard]] virtual size_t allocatedBytes() const = 0;

    /// `sizeof` of the column object itself, which `allocatedBytes` does not count. Implemented by `COWHelper`.
    [[nodiscard]] virtual size_t sizeOfObject() const = 0;

    /// Make memory region readonly with mprotect if it is large enough.
    /// The operation is slow and performed only for debug builds.
    virtual void protect() {}

    /// Returns checkpoint of current state of column.
    virtual ColumnCheckpointPtr getCheckpoint() const { return std::make_shared<ColumnCheckpoint>(size()); }

    /// Updates the checkpoint with current state. It is used to avoid extra allocations in 'getCheckpoint'.
    virtual void updateCheckpoint(ColumnCheckpoint & checkpoint) const { checkpoint.size = size(); }

    /// Rollbacks column to the checkpoint.
    /// Unlike 'popBack' this method should work correctly even if column has invalid state.
    /// Sizes of columns in checkpoint must be less or equal than current size.
    virtual void rollback(const ColumnCheckpoint & checkpoint) { popBack(size() - checkpoint.size); }

    /// If the column contains subcolumns (such as Array, Nullable, etc), do callback on them.
    /// Shallow: doesn't do recursive calls; don't do call for itself.

    using MutableColumnCallback = std::function<void(WrappedPtr &)>;
    virtual void forEachMutableSubcolumn(MutableColumnCallback) {}

    /// Note: If you implement forEachSubcolumn(Recursively), you must also implement forEachMutableSubcolumn(Recursively), and vice versa
    using ColumnCallback = std::function<void(const WrappedPtr &)>;
    virtual void forEachSubcolumn(ColumnCallback) const {}

    /// Similar to forEachSubcolumn but it also do recursive calls.
    /// In recursive calls it's prohibited to replace pointers
    /// to subcolumns, so we use another callback function.

    using RecursiveMutableColumnCallback = std::function<void(IColumn &)>;
    virtual void forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback) {}

    /// Default implementation calls the mutable overload using const_cast.
    using RecursiveColumnCallback = std::function<void(const IColumn &)>;
    virtual void forEachSubcolumnRecursively(RecursiveColumnCallback) const {}

    /// Columns have equal structure.
    /// If true - you can use "compareAt", "insertFrom", etc. methods.
    [[nodiscard]] virtual bool structureEquals(const IColumn &) const;

    /// Returns ratio of values in column, that are equal to default value of column.
    /// Checks only @sample_ratio ratio of rows.
    [[nodiscard]] virtual double getRatioOfDefaultRows(double sample_ratio = 1.0) const = 0; /// NOLINT

    /// Returns number of values in column, that are equal to default value of column.
    [[nodiscard]] virtual UInt64 getNumberOfDefaultRows() const = 0;

    /// Returns true if every value in the column is the type-default value.
    /// Optimized for early exit and may use bulk memory checks for fixed-size types.
    [[nodiscard]] virtual bool hasOnlyTypeDefaults() const = 0;

    /// Returns indices of values in column, that not equal to default value of column.
    virtual void getIndicesOfNonDefaultRows(Offsets & indices, size_t from, size_t limit) const = 0;

    /// Returns column with @total_size elements.
    /// In result column values from current column are at positions from @offsets.
    /// Other values are filled by value from @column_with_default_value.
    /// @shift means how much rows to skip from the beginning of current column.
    /// Used to create full column from sparse.
    [[nodiscard]] virtual Ptr createWithOffsets(OffsetsView offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const;

    using Version = UInt64;
    using Versions = PaddedPODArray<Version>;

    struct Patch
    {
        /// It is an aggregate with a reference and a span, so it cannot be created without its members,
        /// while the check proposes to initialize the span with `{}`.
        struct Source /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        {
            const IColumn & column;
            PaddedSpan<const Version> versions;
        };

        VectorWithMemoryTracking<Source> sources;

        /// Can be omitted in case of one source.
        const Offsets * src_col_indices = nullptr;
        const Offsets & src_row_indices;
        const Offsets & dst_row_indices;

        /// Versions of the values. Value (and dst version) is updated only
        /// if source version is greater than destination version for the value.
        Versions & dst_versions;
    };

    /// Updates value at dst_pos from src[src_pos].
    /// Implemented only for columns for which isFixedAndContiguous returns true.
    virtual void updateAt(const IColumn & src, size_t dst_pos, size_t src_pos);

    /// Creates a copy of column with updated values according to patch.
    virtual Ptr updateFrom(const Patch & patch) const = 0;

    /// Updates values in column inplace according to patch.
    /// Implementation uses updateAt method.
    virtual void updateInplaceFrom(const Patch & patch) = 0;

    /// Compress column in memory to some representation that allows to decompress it back.
    /// Return itself if compression is not applicable for this column type.
    /// The flag `force_compression` indicates that compression should be performed even if it's not efficient (if only compression factor < 1).
    [[nodiscard]] virtual Ptr compress([[maybe_unused]] bool force_compression) const
    {
        /// No compression by default.
        return getPtr();
    }

    /// If it's CompressedColumn, decompress it and return.
    /// Otherwise return itself.
    [[nodiscard]] virtual Ptr decompress() const
    {
        return getPtr();
    }

    /// Appends the field at `field_offset` of rows `[begin, begin + count)` of `rows`.
    /// With `null_map`, the field starts with the null byte.
    virtual void gatherFromRows(const RowPointers & rows, size_t field_offset, size_t field_size, size_t begin, size_t count, PaddedPODArray<UInt8> * null_map);

    void gatherFromRows(const RowPointers & rows, size_t field_offset, size_t field_size, size_t begin, size_t count)
    {
        gatherFromRows(rows, field_offset, field_size, begin, count, /*null_map=*/ nullptr);
    }

    /// Writes rows `[start, start + count)` into the row at `field_offset` of consecutive rows of `row_length` bytes.
    /// With `null_map`, the field starts with the null byte.
    virtual void gatherRangeIntoRows(char * rows, size_t row_length, size_t field_offset, size_t start, size_t count, char *& overflow_cursor, const UInt8 * null_map) const;

    /// Writes fixed-width values of `source_rows` into the field at `field_offset` of `destination_rows`.
    /// With the null byte first when `null_map` is set.
    virtual void gatherSelectedIntoRows(std::span<const UInt32> source_rows, std::span<char * const> destination_rows, size_t field_offset, const UInt8 * null_map) const;

    virtual size_t rowStoreOverflowBytes(size_t /*start*/, size_t /*count*/) const { return 0; }

    /// Some columns may require finalization before using of other operations.
    virtual void finalize() {}
    virtual bool isFinalized() const { return true; }

    MutablePtr cloneFinalized() const
    {
        auto finalized = IColumn::mutate(getPtr());
        finalized->finalize();
        return finalized;
    }

    /// Implementation detail of `mutate`: makes every sub-column of an already-mutable column
    /// exclusively owned, and does it without ever leaving a sub-column slot empty.
    /// A sub-column that is already exclusively owned is mutated in place - nothing is cloned,
    /// so the walk stays free for the unshared case. A shared sub-column has to be copied
    /// anyway, and the copy is built completely (including its own recursion) before it is
    /// published into the slot, so an exception leaves the original sub-column tree untouched.
    /// Nothing here holds an extra reference to a sub-column, so a shared sub-column is still
    /// reported as shared and the ownership assertions still surface the sites we look for.
    static void mutateSubcolumnsDeeply(IColumn & column)
    {
        /// A column that refers to the memory of another column (see `slice`) is the only owner of itself
        /// but not of that memory: what `mutate` returns is modified in place, so the memory is copied.
        column.copyBorrowedMemory();

        column.forEachMutableSubcolumn([](WrappedPtr & subcolumn)
        {
            if (std::as_const(subcolumn)->use_count() == 1)
            {
                mutateSubcolumnsDeeply(*subcolumn);
            }
            else
            {
                MutablePtr replacement = std::as_const(subcolumn)->shallowMutate();
                mutateSubcolumnsDeeply(*replacement);
                subcolumn = std::move(replacement);
            }

            chassert(std::as_const(subcolumn)->use_count() == 1);
        });
    }

    /// The rvalue overload leaves the source intact if anything throws. This is important for
    /// owning slots: callers can move a slot into `mutate` without publishing a null slot when
    /// allocation fails. The caller's slot is released only after the whole deep-ownership walk
    /// has succeeded, and the walk itself never takes a sub-column out of its slot, so no part of
    /// the source tree is null or half-built while a cloning step can still throw.
    [[nodiscard]] static MutablePtr mutate(Ptr && ptr)
    {
        MutablePtr res = ptr->shallowMutate(); /// Now use_count is 2 for an exclusively owned source.
        mutateSubcolumnsDeeply(*res);
#if defined(DEBUG_OR_SANITIZER_BUILD)
        /// Verify that all sub-columns, at every depth, are exclusively owned. This is done once for
        /// the whole tree here rather than at every level of `mutateSubcolumnsDeeply`: a check of the
        /// whole subtree at every level costs O(depth * size) and makes deeply nested columns
        /// (e.g. nested `Dynamic`) extremely slow in debug and sanitizer builds.
        /// Use the recursive callback that takes `const IColumn &` directly: passing a `WrappedPtr`
        /// to a callback for columns that store children as `ColumnPtr` (e.g.
        /// `ColumnFunction::captured_columns`) would construct a temporary `WrappedPtr` that itself
        /// holds a reference, making the `use_count() == 1` check over-count by one.
        std::as_const(*res).forEachSubcolumnRecursively([](const IColumn & sub)
        {
            chassert(sub.use_count() == 1);
            chassert(!sub.refersToBorrowedMemory());
        });
        chassert(!res->refersToBorrowedMemory());
#endif
        /// Only now the source can be released: until this point an exception has to leave it valid.
        /// Keeping it alive does not affect the sub-column counters, so it does not hide sharing.
        ptr.reset(); /// Reset use_count to 1.
        return res;
    }

    [[nodiscard]] static MutablePtr mutate(const Ptr & ptr)
    {
        Ptr copy = ptr;
        return mutate(std::move(copy));
    }

    /// Checks if column has dynamic internal structure (like JSON or Dynamic).
    virtual bool hasDynamicStructure() const { return false; }

    /// For columns with dynamic structure checks if columns have equal dynamic structure.
    [[nodiscard]] virtual bool dynamicStructureEquals(const IColumn & rhs) const { return structureEquals(rhs); }

    /// Copies the exact dynamic structure from a single source column.
    /// Used when we need to match an existing column's structure precisely
    /// (e.g. taking structure from the first block during write, or during deserialization).
    virtual void takeExactDynamicStructureFrom(const IColumn & /*source*/) {}

    /// Determines the optimal dynamic structure for a merge by analyzing all source columns.
    /// May read source statistics to make structure decisions (e.g. which paths/variants to keep).
    /// Unlike `takeExactDynamicStructureFrom`, this method actively selects the best structure.
    /// Does NOT update statistics in the result — use `takeOrCalculateStatisticsFrom` for that.
    virtual void chooseDynamicStructureForMerge(const VectorWithMemoryTracking<Ptr> & /*source_columns*/, std::optional<size_t> /*max_dynamic_subcolumns*/) {}

    /// For columns with dynamic structure fix current dynamic structure so later inserts into this column won't change it.
    virtual void fixDynamicStructure() {}

    /** Some columns can contain another columns inside.
      * So, we have a tree of columns. But not all combinations are possible.
      * There are the following rules:
      *
      * ColumnConst may be only at top. It cannot be inside any column.
      * ColumnNullable can contain only simple columns.
      */

    /// Various properties on behaviour of column type.

    /// True if column contains something nullable inside. It's true for ColumnNullable, can be true or false for ColumnConst, etc.
    [[nodiscard]] virtual bool isNullable() const { return false; }

    /// It's a special kind of column, that contain single value, but is not a ColumnConst.
    [[nodiscard]] virtual bool isDummy() const { return false; }

    /** Memory layout properties.
      *
      * Each value of a column can be placed in memory contiguously or not.
      *
      * Example: simple columns like UInt64 or FixedString store their values contiguously in single memory buffer.
      *
      * Example: Tuple store values of each component in separate subcolumn, so the values of Tuples with at least two components are not contiguous.
      * Another example is Nullable. Each value have null flag, that is stored separately, so the value is not contiguous in memory.
      *
      * There are some important cases, when values are not stored contiguously, but for each value, you can get contiguous memory segment,
      *  that will unambiguously identify the value. In this case, methods getDataAt and insertData are implemented.
      * Example: String column: bytes of strings are stored concatenated in one memory buffer
      *  and offsets to that buffer are stored in another buffer. The same is for Array of fixed-size contiguous elements.
      *
      * To avoid confusion between these cases, we don't have isContiguous method.
      */

    /// Values in column have fixed size (including the case when values span many memory segments).
    [[nodiscard]] virtual bool valuesHaveFixedSize() const { return isFixedAndContiguous(); }

    /// Values in column are represented as continuous memory segment of fixed size. Implies valuesHaveFixedSize.
    [[nodiscard]] virtual bool isFixedAndContiguous() const { return false; }

    /// If isFixedAndContiguous, returns the underlying data array, otherwise throws an exception.
    [[nodiscard]] virtual std::string_view getRawData() const;

    /// If valuesHaveFixedSize, returns size of value, otherwise throw an exception.
    [[nodiscard]] virtual size_t sizeOfValueIfFixed() const;

    /// Where this column's rows live, for a reader that copies them by number straight from memory.
    /// The default covers a fixed-width contiguous column; everything else reports `Rows`.
    [[nodiscard]] virtual ColumnPlanes getPlanes() const;

    /// Appends n elements with unspecified values and returns a span pointing to their memory range.
    /// Can be used to decompress or deserialize data directly into the column.
    /// Supported only for simple column types like ColumnVector and ColumnFixedString.
    [[nodiscard]] virtual std::span<char> insertRawUninitialized(size_t count);

    /// Column is ColumnVector of numbers or ColumnConst of it. Note that Nullable columns are not numeric.
    [[nodiscard]] virtual bool isNumeric() const { return false; }

    /// If the only value column can contain is NULL.
    /// Does not imply type of object, because it can be ColumnNullable(ColumnNothing) or ColumnConst(ColumnNullable(ColumnNothing))
    [[nodiscard]] virtual bool onlyNull() const { return false; }

    /// Can be inside ColumnNullable.
    [[nodiscard]] virtual bool canBeInsideNullable() const { return false; }

    [[nodiscard]] virtual bool lowCardinality() const { return false; }

    [[nodiscard]] virtual bool isSparse() const { return false; }

    [[nodiscard]] virtual bool isReplicated() const { return false; }

    [[nodiscard]] virtual bool isConst() const { return false; }

    [[nodiscard]] virtual bool isCollationSupported() const { return false; }

    virtual ~IColumn() = default;
    IColumn() = default;
    IColumn(const IColumn &) = default;

    /** Print column name, size, and recursively print all subcolumns.
      */
    [[nodiscard]] String dumpStructure() const;

    virtual bool hasStatistics() const { return false; }

    /// Settings of the statistics a column takes or calculates from source columns.
    struct CalculateStatisticsSettings
    {
        /// The limit on the number of shared data paths in the statistics of Object; the limits of the sources if not set.
        std::optional<size_t> object_shared_data_max_paths;
    };

    /// Merges/takes statistics from source columns. For multiple sources, computes merged statistics.
    /// For ColumnObject/ColumnDynamic, must be called AFTER `chooseDynamicStructureForMerge` or `takeExactDynamicStructureFrom`,
    /// because statistics placement depends on the dynamic structure (e.g. which paths are dynamic vs shared).
    virtual void takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<Ptr> & /*source_columns*/, const CalculateStatisticsSettings & /*settings*/) {}

protected:
    template <typename Compare, typename Sort, typename PartialSort>
    void getPermutationImpl(size_t limit, Permutation & res, Compare compare, Sort full_sort, PartialSort partial_sort) const;

    template <typename Compare, typename Equals, typename Sort, typename PartialSort>
    void updatePermutationImpl(
        size_t limit,
        Permutation & res,
        EqualRanges & equal_ranges,
        Compare compare,
        Equals equals,
        Sort full_sort,
        PartialSort partial_sort) const;

#if defined(DEBUG_OR_SANITIZER_BUILD)
    virtual void doInsertFrom(const IColumn & src, size_t n);

    virtual void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) = 0;

    virtual void doInsertManyFrom(const IColumn & src, size_t position, size_t length)
    {
        for (size_t i = 0; i < length; ++i)
            insertFrom(src, position);
    }

    virtual int doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const = 0;

private:
    void assertTypeEquality(const IColumn & rhs) const
    {
        /// For Sparse, Const, and Replicated columns, we can compare only internal types. It is considered normal to e.g. insert from normal vector column to a sparse vector column.
        /// This case is specifically handled in ColumnSparse implementation. Similar situation with Const and Replicated columns.
        /// For the rest of column types we can compare the types directly.
        chassert((isConst() || isSparse() || isReplicated() || rhs.isConst() || rhs.isSparse() || rhs.isReplicated())
            ? getDataType() == rhs.getDataType()
            : typeid(*this) == typeid(rhs));
    }
#endif
};


template <typename ... Args>
struct IsMutableColumns;

template <typename Arg, typename ... Args>
struct IsMutableColumns<Arg, Args ...>
{
    static const bool value = std::is_assignable_v<MutableColumnPtr &&, Arg> && IsMutableColumns<Args ...>::value;
};

template <>
struct IsMutableColumns<> { static const bool value = true; };


/// Throws LOGICAL_ERROR if the type doesn't match.
template <typename Type>
const Type & checkAndGetColumn(const IColumn & column)
{
    return typeid_cast<const Type &>(column);
}

/// Returns nullptr if the type doesn't match.
/// If you're going to dereference the returned pointer without checking for null, use the
/// `const IColumn &` overload above instead.
template <typename Type>
const Type * checkAndGetColumn(const IColumn * column)
{
    return typeid_cast<const Type *>(column);
}

template <typename Type>
bool checkColumn(const IColumn & column)
{
    return checkAndGetColumn<Type>(&column);
}

template <typename Type>
bool checkColumn(const IColumn * column)
{
    return checkAndGetColumn<Type>(column);
}

/// True if column's an ColumnConst instance. It's just a syntax sugar for type check.
bool isColumnConst(const IColumn & column);

/// True if column's an ColumnNullable instance. It's just a syntax sugar for type check.
bool isColumnNullable(const IColumn & column);

/// True if column's is ColumnNullable or ColumnLowCardinality with nullable nested column.
bool isColumnNullableOrLowCardinalityNullable(const IColumn & column);

/// True if the column can contain NULL values: it is ColumnNullable, ColumnVariant, ColumnDynamic,
/// or ColumnLowCardinality with nullable nested column. The column-level counterpart of
/// canContainNull(const IDataType &).
bool canContainNull(const IColumn & column);

/// Implement methods to devirtualize some calls of IColumn in final descendants.
/// `typename Parent` is needed because some columns don't inherit IColumn directly.
/// See ColumnFixedSizeHelper for example.
template <typename Derived, typename Parent = IColumn>
class IColumnHelper : public Parent
{
private:
    using Self = IColumnHelper<Derived, Parent>;

    friend Derived;
    friend class COWHelper<Self, Derived>;

    IColumnHelper() = default;
    IColumnHelper(const IColumnHelper &) = default;

    /// Devirtualize insertFrom.
    [[nodiscard]] VectorWithMemoryTracking<MutableColumnPtr> scatter(size_t num_columns, IColumn::SelectorView selector) const override;

    /// Devirtualize insertFrom and insertRangeFrom.
    void gather(ColumnGathererStream & gatherer) override;

    /// Devirtualize insertFrom, insertRangeFrom and insertManyFrom.
    void insertFromEither(
        const IColumn & src_true,
        bool src_true_is_const,
        const IColumn & src_false,
        bool src_false_is_const,
        IColumn::FilterView condition) override;

    /// Devirtualize insertFrom.
    void insertRangesFrom(std::span<const IColumn::SourceRange> ranges) override;

    /// Devirtualize compareAt.
    void compareColumn(
        const IColumn & rhs_base,
        size_t rhs_row_num,
        PaddedPODArray<UInt64> * row_indexes,
        PaddedPODArray<Int8> & compare_results,
        int direction,
        int nan_direction_hint) const override;

    /// Devirtualize compareAt.
    [[nodiscard]] bool hasEqualValues() const override;

    /// Devirtualize compareAt.
    [[nodiscard]] Int64 compareTrackAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;

    /// Devirtualize isDefaultAt.
    [[nodiscard]] double getRatioOfDefaultRows(double sample_ratio) const override;

    /// Devirtualize isDefaultAt.
    [[nodiscard]] UInt64 getNumberOfDefaultRows() const override;

    /// Devirtualize isDefaultAt — early-exit loop.
    [[nodiscard]] bool hasOnlyTypeDefaults() const override;

    /// Devirtualize isDefaultAt.
    void getIndicesOfNonDefaultRows(IColumn::Offsets & indices, size_t from, size_t limit) const override;

    /// Devirtualize byteSizeAt.
    void collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;

    /// Devirtualize insertFrom.
    [[nodiscard]] ColumnPtr updateFrom(const IColumn::Patch & patch) const override;

    /// Devirtualize updateAt.
    void updateInplaceFrom(const IColumn::Patch & patch) override;

    /// Appends the field at `field_offset` of rows `[begin, begin + count)` of `rows`.
    void gatherFromRows(const RowPointers & rows, size_t field_offset, size_t field_size, size_t begin, size_t count, PaddedPODArray<UInt8> * null_map) override;

    /// Move common implementations into the same translation unit to ensure they are properly inlined.
    char * serializeValueIntoMemoryWithNull(size_t n, char * memory, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;
    void batchSerializeValueIntoMemoryWithNull(std::span<char *> memories, size_t start_row, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;

    char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override;
    void batchSerializeValueIntoMemory(std::span<char *> memories, size_t start_row, const IColumn::SerializationSettings * settings) const override;

    std::string_view serializeValueIntoArenaWithNull(size_t n, Arena & arena, char const *& begin, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;
    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
};

}

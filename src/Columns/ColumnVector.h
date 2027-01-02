#pragma once

#include <Columns/ColumnFixedSizeHelper.h>
#include <Columns/IColumn.h>
#include <Columns/IColumnImpl.h>
#include <Common/assert_cast.h>
#include <Core/CompareHelper.h>
#include <Core/Field.h>
#include <Core/TypeId.h>
#include <base/TypeName.h>
#include <base/unaligned.h>

#include <bit>

#include "config.h"

class SipHash;

namespace DB
{

/** A template for columns that use a simple array to store.
 */
template <typename T>
class ColumnVector final : public COWHelper<IColumnHelper<ColumnVector<T>, ColumnFixedSizeHelper>, ColumnVector<T>>
{
    static_assert(!is_decimal<T>);

private:
    using Self = ColumnVector;
    friend class COWHelper<IColumnHelper<Self, ColumnFixedSizeHelper>, Self>;

    struct less;
    struct less_stable;
    struct greater;
    struct greater_stable;
    struct equals;

public:
    using ValueType = T;
    using Container = PaddedPODArray<ValueType>;
    using ContainerView = PaddedSpan<const ValueType>;

private:
    ColumnVector() = default;
    explicit ColumnVector(const size_t n) : data(n) {}
    ColumnVector(const size_t n, const ValueType x) : data(n, x) {}
    ColumnVector(const ColumnVector & src) : data(src.data.begin(), src.data.end()) {}
    ColumnVector(Container::const_iterator begin, Container::const_iterator end) : data(begin, end) { }

    /// Sugar constructor.
    ColumnVector(std::initializer_list<T> il) : data{il} {}

public:
    [[nodiscard]] bool isNumeric() const override { return is_arithmetic_v<T>; }

    [[nodiscard]] size_t size() const final
    {
        return data.size();
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src, size_t n) override
#else
    void doInsertFrom(const IColumn & src, size_t n) override
#endif
    {
        /// Snapshot before growing: the source may be this column.
        const T value = assert_cast<const Self &>(src).getData()[n];
        data.push_back(value);
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertManyFrom(const IColumn & src, size_t position, size_t length) override
#else
    void doInsertManyFrom(const IColumn & src, size_t position, size_t length) override
#endif
    {
        ValueType v = assert_cast<const Self &>(src).getData()[position];
        data.resize_fill(data.size() + length, v);
    }

    void insertMany(const Field & field, size_t length) override
    {
        data.resize_fill(data.size() + length, static_cast<T>(field.safeGet<T>()));
    }

    void insertData(const char * pos, size_t) override
    {
        data.emplace_back(unalignedLoad<T>(pos));
    }

    void insertDefault() override
    {
        data.push_back(T());
    }

    void insertManyDefaults(size_t length) override
    {
        data.resize_fill(data.size() + length, T());
    }

    void popBack(size_t n) override
    {
        if (n > size())
            throwCannotPopBack(n, this->getName(), size());

        data.resize_assume_reserved(data.size() - n);
    }

    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;

    void updateHashWithValue(size_t n, SipHash & hash) const override;
    void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const override;

    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;

    void updateHashFast(SipHash & hash) const override;

    [[nodiscard]] size_t byteSize() const override
    {
        return data.size() * sizeof(data[0]);
    }

    [[nodiscard]] size_t byteSizeAt(size_t) const override
    {
        return sizeof(data[0]);
    }

    [[nodiscard]] size_t allocatedBytes() const override
    {
        return data.allocated_bytes();
    }

    void protect() override
    {
        data.protect();
    }

    void insertValue(const T value)
    {
        data.push_back(value);
    }

    template <class U>
    constexpr int compareAtOther(size_t n, size_t m, const ColumnVector<U> & rhs, int nan_direction_hint) const
    {
        return CompareHelper<T, U>::compare(data[n], rhs.data[m], nan_direction_hint);
    }

    /// This method implemented in header because it could be possibly devirtualized.
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    [[nodiscard]] int compareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const final
#else
    [[nodiscard]] int doCompareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const override
#endif
    {
        return CompareHelper<T>::compare(data[n], assert_cast<const Self &>(rhs_).data[m], nan_direction_hint);
    }

    [[nodiscard]] Int64 compareTrackAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const final;

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isComparatorCompilable() const override;

    llvm::Value * compileComparator(llvm::IRBuilderBase & /*builder*/, llvm::Value * /*lhs*/, llvm::Value * /*rhs*/, llvm::Value * /*nan_direction_hint*/) const override;

#endif

    void compareColumn(const IColumn & rhs, size_t rhs_row_num,
        PaddedPODArray<UInt64> * row_indexes, PaddedPODArray<Int8> & compare_results,
        int direction, int nan_direction_hint) const override;

    [[nodiscard]] size_t getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const final;

    void getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                    size_t limit, int nan_direction_hint, IColumn::Permutation & res) const override;

    void updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                    size_t limit, int nan_direction_hint, IColumn::Permutation & res, EqualRanges& equal_ranges) const override;

    [[nodiscard]] size_t estimateCardinalityInPermutedRange(IColumn::PermutationView permutation, const EqualRange & equal_range) const override;

    void reserve(size_t n) override
    {
        data.reserve_exact(n);
    }

    [[nodiscard]] size_t capacity() const override
    {
        return data.capacity();
    }

    void shrinkToFit() override
    {
        data.shrink_to_fit();
    }

    /// A column that refers to the memory of another column (see `slice`) copies it.
    void copyBorrowedMemory() override
    {
        data.makeOwned();
    }

    [[nodiscard]] bool refersToBorrowedMemory() const override
    {
        return data.isBorrowed();
    }

    /// The owner of the memory that the column refers to (see `slice`), or nullptr if the column owns its memory.
    /// Lets a caller keep that memory alive across `copyBorrowedMemory`, without asserting ownership as the mutable `getData` does.
    [[nodiscard]] BorrowedMemoryHolderPtr getBorrowedMemoryHolder() const
    {
        return data.getBorrowedMemoryHolder();
    }

    [[nodiscard]] const char * getFamilyName() const override { return TypeName<T>.data(); }
    [[nodiscard]] TypeIndex getDataType() const override { return TypeToTypeIndex<T>; }

    [[nodiscard]] MutableColumnPtr cloneResized(size_t size) const override;

    Field operator[](size_t n) const override
    {
        chassert(n < data.size()); /// This assert is more strict than the corresponding assert inside PODArray.
        return data[n];
    }


    void get(size_t n, Field & res) const override
    {
        res = (*this)[n];
    }

    void getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const IColumn::Options &) const override;

    [[nodiscard]] UInt64 get64(size_t n) const override;

    [[nodiscard]] Float64 getFloat64(size_t n) const override;
    [[nodiscard]] Float32 getFloat32(size_t n) const override;

    /// Out of range conversion is permitted.
    [[nodiscard]] UInt64 NO_SANITIZE_UNDEFINED getUInt(size_t n) const override
    {
        if constexpr (is_arithmetic_v<T>)
            return UInt64(data[n]);
        else
            throwColumnConvertNotSupported(TypeName<T>, "UInt");
    }

    /// Out of range conversion is permitted.
    [[nodiscard]] Int64 NO_SANITIZE_UNDEFINED getInt(size_t n) const override
    {
        if constexpr (is_arithmetic_v<T>)
            return Int64(data[n]);
        else
            throwColumnConvertNotSupported(TypeName<T>, "Int");
    }

    [[nodiscard]] bool getBool(size_t n) const override
    {
        if constexpr (is_arithmetic_v<T>)
            return bool(data[n]);
        else
            throwColumnConvertNotSupported(TypeName<T>, "bool");
    }

    void insert(const Field & x) override
    {
        data.push_back(static_cast<T>(x.safeGet<T>()));
    }

    bool tryInsert(const DB::Field & x) override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif

    void insertFromEither(
        const IColumn & src_true,
        bool src_true_is_const,
        const IColumn & src_false,
        bool src_false_is_const,
        IColumn::FilterView condition) override;

    /// The result refers to the values of this column instead of copying them.
    /// What precedes its first value in memory is what precedes the range in this column, not the zero of an array
    /// of its own: a column of offsets (see `ColumnArray`) is sliced from its first row only.
    [[nodiscard]] ColumnPtr sliceImpl(size_t start, size_t length, const IColumn & owner) const override;

    void insertRangesFrom(std::span<const IColumn::SourceRange> ranges) override
    {
        size_t length = 0;
        for (const auto & range : ranges)
            length += range.length;

        const size_t old_size = data.size();
        data.resize(old_size + length);
        T * dst = data.data() + old_size;
        for (const auto & range : ranges)
        {
            const T * src = assert_cast<const Self &>(*range.column).getData().data() + range.start;
            if (range.length == 1)
                *dst = *src;
            else
                memcpy(dst, src, range.length * sizeof(T));
            dst += range.length;
        }
    }

    [[nodiscard]] ColumnPtr filter(IColumn::FilterView filt, ssize_t result_size_hint) const override;

    void filter(IColumn::FilterView filt) override;

    void expand(IColumn::FilterView mask, bool inverted) override;

    [[nodiscard]] ColumnPtr permute(IColumn::PermutationView perm, size_t limit) const override;

    [[nodiscard]] ColumnPtr index(const IColumn & indexes, size_t limit) const override;

    template <typename Type>
    ColumnPtr indexImpl(PaddedSpan<const Type> indexes, size_t limit) const;

    [[nodiscard]] ColumnPtr replicate(IColumn::OffsetsView offsets) const override;

    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override;

    [[nodiscard]] bool canBeInsideNullable() const override { return true; }
    [[nodiscard]] bool isFixedAndContiguous() const override { return true; }
    [[nodiscard]] size_t sizeOfValueIfFixed() const override { return sizeof(T); }
    std::span<char> insertRawUninitialized(size_t count) override;

    [[nodiscard]] std::string_view getRawData() const override
    {
        return {reinterpret_cast<const char*>(data.data()), byteSize()};
    }

    [[nodiscard]] std::string_view getDataAt(size_t n) const override
    {
        return std::string_view(reinterpret_cast<const char *>(&data[n]), sizeof(data[n]));
    }

    [[nodiscard]] bool isDefaultAt(size_t n) const override
    {
        if constexpr (is_floating_point<T>)
        {
            /// For floating-point types, use bit_cast to compare raw bit patterns instead of
            /// arithmetic equality. IEEE 754 defines -0.0 == +0.0, so the arithmetic check
            /// would incorrectly treat -0.0 as the default value, losing the sign on
            /// deserialization. Comparing bits directly distinguishes the two: +0.0 is
            /// all-zero bits, while -0.0 has its sign bit set.
            ///
            /// std::conditional_t selects an unsigned integer type of the same size as T,
            /// satisfying the requirement of std::bit_cast that both types have equal size.
            /// Unsigned integers are chosen because their value equals their bit pattern,
            /// making the comparison to 0 unambiguous.
            using Bits = std::conditional_t<sizeof(T) == 2, UInt16,
                         std::conditional_t<sizeof(T) == 4, UInt32, UInt64>>;
            return std::bit_cast<Bits>(data[n]) == 0;
        }
        else
        {
            return data[n] == T{};
        }
    }

    [[nodiscard]] bool hasOnlyTypeDefaults() const override;

    [[nodiscard]] bool structureEquals(const IColumn & rhs) const override
    {
        return typeidEquals(typeid(rhs), typeid(ColumnVector<T>));
    }

    [[nodiscard]] ColumnPtr createWithOffsets(IColumn::OffsetsView offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const override;

    void updateAt(const IColumn & src, size_t dst_pos, size_t src_pos) override;

    [[nodiscard]] ColumnPtr compress(bool force_compression) const override;

    /// Replace elements that match the filter with zeroes. If inverted replaces not matched elements.
    void applyZeroMap(IColumn::FilterView filt, bool inverted = false);

    void serializeAsComparable(size_t n, String & out) const override;
    void batchSerializeAsComparable(size_t num_rows, VectorWithMemoryTracking<String> & out, const IColumn::Permutation * permutation, const UInt8 * null_map) const override;

    /** More efficient methods of manipulation - to manipulate with data directly.
      * A column that refers to the memory of another column (see `slice`) is not modified in place:
      * `IColumn::mutate` copies that memory, and the non-constant methods only assert that it was done.
      */
    Container & getData()
    {
        data.assertOwned();
        return data;
    }

    ContainerView getData() const
    {
        return data;
    }

    const T & getElement(size_t n) const
    {
        return data[n];
    }

    T & getElement(size_t n)
    {
        data.assertOwned();
        return data[n];
    }

protected:
    Container data;
};

template <class TCol>
concept is_col_vector = std::is_same_v<TCol, ColumnVector<typename TCol::ValueType>>;

/// Specialization of HasEndianSerialization for ColumnVector
/// Only multi-byte types require endian conversion
template <typename T>
struct HasEndianSerialization<ColumnVector<T>> : std::bool_constant<(sizeof(T) > 1)> {};

/// `IPv6` is already in network byte order on every platform.
template <>
struct HasEndianSerialization<ColumnVector<IPv6>> : std::false_type {};

/// Prevent implicit template instantiation of ColumnVector for common types

extern template class ColumnVector<UInt8>;
extern template class ColumnVector<UInt16>;
extern template class ColumnVector<UInt32>;
extern template class ColumnVector<UInt64>;
extern template class ColumnVector<UInt128>;
extern template class ColumnVector<UInt256>;
extern template class ColumnVector<UInt512>;
extern template class ColumnVector<Int8>;
extern template class ColumnVector<Int16>;
extern template class ColumnVector<Int32>;
extern template class ColumnVector<Int64>;
extern template class ColumnVector<Int128>;
extern template class ColumnVector<Int256>;
extern template class ColumnVector<Int512>;
extern template class ColumnVector<BFloat16>;
extern template class ColumnVector<Float32>;
extern template class ColumnVector<Float64>;
extern template class ColumnVector<UUID>;
extern template class ColumnVector<IPv4>;
extern template class ColumnVector<IPv6>;

}

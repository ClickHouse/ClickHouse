#pragma once

#include <base/TypeName.h>
#include <Core/Field.h>
#include <Core/TypeId.h>
#include <Common/typeid_cast.h>
#include <Columns/ColumnFixedSizeHelper.h>
#include <Columns/IColumn.h>

namespace DB
{

/// A ColumnVector for Decimals
template <is_decimal T>
class ColumnDecimal final : public COWHelper<IColumnHelper<ColumnDecimal<T>, ColumnFixedSizeHelper>, ColumnDecimal<T>>
{
private:
    using Self = ColumnDecimal;
    friend class COWHelper<IColumnHelper<Self, ColumnFixedSizeHelper>, Self>;

public:
    using ValueType = T;
    using NativeT = typename T::NativeType;
    using Container = PaddedPODArray<T>;
    using ContainerView = PaddedSpan<const T>;

private:
    ColumnDecimal(const size_t n, UInt32 scale_)
    :   data(n),
        scale(scale_)
    {}

    ColumnDecimal(const ColumnDecimal & src)
    :   data(src.data.begin(), src.data.end()),
        scale(src.scale)
    {}

public:
    [[nodiscard]] const char * getFamilyName() const final;
    [[nodiscard]] TypeIndex getDataType() const final;

    [[nodiscard]] bool isNumeric() const final { return false; }
    [[nodiscard]] bool canBeInsideNullable() const final { return true; }
    [[nodiscard]] bool isFixedAndContiguous() const final { return true; }
    [[nodiscard]] size_t sizeOfValueIfFixed() const final { return sizeof(T); }
    std::span<char> insertRawUninitialized(size_t count) final;

    [[nodiscard]] size_t size() const final { return data.size(); }
    [[nodiscard]] size_t byteSize() const final { return data.size() * sizeof(data[0]); }
    [[nodiscard]] size_t byteSizeAt(size_t) const final { return sizeof(data[0]); }
    [[nodiscard]] size_t allocatedBytes() const final { return data.allocated_bytes(); }
    void protect() final { data.protect(); }
    void reserve(size_t n) final { data.reserve_exact(n); }
    [[nodiscard]] size_t capacity() const final { return data.capacity(); }
    void shrinkToFit() final { data.shrink_to_fit(); }
    /// A column that refers to the memory of another column (see `slice`) copies it.
    void copyBorrowedMemory() final { data.makeOwned(); }
    [[nodiscard]] bool refersToBorrowedMemory() const final { return data.isBorrowed(); }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src, size_t n) final
#else
    void doInsertFrom(const IColumn & src, size_t n) final
#endif
    {
        /// Snapshot before growing: the source may be this column.
        const T value = static_cast<const Self &>(src).getData()[n];
        data.push_back(value);
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertManyFrom(const IColumn & src, size_t position, size_t length) final
#else
    void doInsertManyFrom(const IColumn & src, size_t position, size_t length) final
#endif
    {
        ValueType v = assert_cast<const Self &>(src).getData()[position];
        data.resize_fill(data.size() + length, v);
    }

    void insertData(const char * src, size_t /*length*/) final;
    void insertDefault() final { data.push_back(T()); }
    void insertManyDefaults(size_t length) final { data.resize_fill(data.size() + length); }
    void insert(const Field & x) final { data.push_back(x.safeGet<T>()); }
    bool tryInsert(const Field & x) final;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) final;
#else
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) final;
#endif

    void insertFromEither(
        const IColumn & src_true,
        bool src_true_is_const,
        const IColumn & src_false,
        bool src_false_is_const,
        IColumn::FilterView condition) final;

    void popBack(size_t n) final
    {
        if (n > size())
            throwCannotPopBack(n, this->getName(), size());

        data.resize_assume_reserved(data.size() - n);
    }

    [[nodiscard]] std::string_view getRawData() const final
    {
        return {reinterpret_cast<const char*>(data.data()), byteSize()};
    }

    [[nodiscard]] std::string_view getDataAt(size_t n) const final
    {
        return {reinterpret_cast<const char *>(&data[n]), sizeof(data[n])};
    }

    [[nodiscard]] Float64 getFloat64(size_t n) const final;

    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) final;
    void updateHashWithValue(size_t n, SipHash & hash) const final;
    void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const final;
    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const final;
    void updateHashFast(SipHash & hash) const final;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    [[nodiscard]] int compareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const final;
#else
    [[nodiscard]] int doCompareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const final;
#endif
    [[nodiscard]] Int64 compareTrackAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const final;

#if USE_EMBEDDED_COMPILER
    [[nodiscard]] bool isComparatorCompilable() const override;
    [[nodiscard]] llvm::Value * compileComparator(llvm::IRBuilderBase & /*builder*/, llvm::Value * /*lhs*/, llvm::Value * /*rhs*/, llvm::Value * /*nan_direction_hint*/) const override;
#endif

    [[nodiscard]] size_t getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const final;
    void getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, IColumn::Permutation & res) const final;
    void updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int, IColumn::Permutation & res, EqualRanges& equal_ranges) const final;
    [[nodiscard]] size_t estimateCardinalityInPermutedRange(IColumn::PermutationView permutation, const EqualRange & equal_range) const final;


    [[nodiscard]] MutableColumnPtr cloneResized(size_t size) const final;

    /// The result refers to the values of this column instead of copying them.
    [[nodiscard]] ColumnPtr sliceImpl(size_t start, size_t length, const IColumn & owner) const final;

    Field operator[](size_t n) const final { return DecimalField<ValueType>(data[n], scale); }
    void get(size_t n, Field & res) const final { res = (*this)[n]; }
    void getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const IColumn::Options &options) const final;
    [[nodiscard]] bool getBool(size_t n) const final { return bool(data[n].value); }
    [[nodiscard]] Int64 getInt(size_t n) const final { return Int64(data[n].value); }
    [[nodiscard]] UInt64 get64(size_t n) const final;
    [[nodiscard]] bool isDefaultAt(size_t n) const final { return data[n].value == 0; }

    [[nodiscard]] bool hasOnlyTypeDefaults() const override;
    [[nodiscard]] ColumnPtr createWithOffsets(IColumn::OffsetsView offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const final;

    [[nodiscard]] ColumnPtr filter(IColumn::FilterView filt, ssize_t result_size_hint) const final;
    void filter(IColumn::FilterView filt) final;
    void expand(IColumn::FilterView mask, bool inverted) final;

    [[nodiscard]] ColumnPtr permute(IColumn::PermutationView perm, size_t limit) const final;
    [[nodiscard]] ColumnPtr index(const IColumn & indexes, size_t limit) const final;

    template <typename Type>
    ColumnPtr indexImpl(PaddedSpan<const Type> indexes, size_t limit) const;

    [[nodiscard]] ColumnPtr replicate(IColumn::OffsetsView offsets) const final;
    void getExtremes(Field & min, Field & max, size_t start, size_t end) const final;

    [[nodiscard]] bool structureEquals(const IColumn & rhs) const final
    {
        if (auto rhs_concrete = typeid_cast<const ColumnDecimal<T> *>(&rhs))
            return scale == rhs_concrete->scale;
        return false;
    }

    void updateAt(const IColumn & src, size_t dst_pos, size_t src_pos) final;

    [[nodiscard]] ColumnPtr compress(bool force_compression) const final;

    void insertValue(const T value) { data.push_back(value); }

    /// A column that refers to the memory of another column (see `slice`) is not modified in place:
    /// `IColumn::mutate` copies that memory, and the non-constant methods only assert that it was done.
    Container & getData()
    {
        data.assertOwned();
        return data;
    }

    ContainerView getData() const { return data; }
    const T & getElement(size_t n) const { return data[n]; }

    T & getElement(size_t n)
    {
        data.assertOwned();
        return data[n];
    }

    [[nodiscard]] UInt32 getScale() const { return scale; }

    void serializeAsComparable(size_t n, String & out) const final;

    void batchSerializeAsComparable(size_t num_rows, VectorWithMemoryTracking<String> & out, const IColumn::Permutation * permutation, const UInt8 * null_map) const override;

protected:
    Container data;
    UInt32 scale;
};

/// Specialization of HasEndianSerialization for ColumnDecimal
/// Only multi-byte types require endian conversion
template <is_decimal T>
struct HasEndianSerialization<ColumnDecimal<T>> : std::bool_constant<(sizeof(T) > 1)> {};

template <class TCol>
concept is_col_over_big_decimal = std::is_same_v<TCol, ColumnDecimal<typename TCol::ValueType>>
    && is_decimal<typename TCol::ValueType> && is_over_big_int<typename TCol::NativeT>;

template <class TCol>
concept is_col_int_decimal = std::is_same_v<TCol, ColumnDecimal<typename TCol::ValueType>>
    && is_decimal<typename TCol::ValueType> && std::is_integral_v<typename TCol::NativeT>;

template <class> class ColumnVector;
template <class T> struct ColumnVectorOrDecimalT { using Col = ColumnVector<T>; };
template <is_decimal T> struct ColumnVectorOrDecimalT<T> { using Col = ColumnDecimal<T>; };
template <class T> using ColumnVectorOrDecimal = typename ColumnVectorOrDecimalT<T>::Col;

template <is_decimal T>
template <typename Type>
ColumnPtr ColumnDecimal<T>::indexImpl(PaddedSpan<const Type> indexes, size_t limit) const
{
    chassert(limit <= indexes.size());

    auto res = this->create(limit, scale);
    typename Self::Container & res_data = res->getData();
    for (size_t i = 0; i < limit; ++i)
        res_data[i] = data[indexes[i]];

    return res;
}


/// Prevent implicit template instantiation of ColumnDecimal for common decimal types

extern template class ColumnDecimal<Decimal32>;
extern template class ColumnDecimal<Decimal64>;
extern template class ColumnDecimal<Decimal128>;
extern template class ColumnDecimal<Decimal256>;
extern template class ColumnDecimal<Decimal512>;
extern template class ColumnDecimal<DateTime64>;
extern template class ColumnDecimal<Time64>;


}

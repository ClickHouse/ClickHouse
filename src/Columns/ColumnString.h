#pragma once

#include <array>
#include <cstddef>
#include <cstring>

#include <Columns/IColumn.h>
#include <Columns/IColumnImpl.h>
#include <Common/CacheLine.h>
#include <Common/PODArray.h>
#include <Common/memcpySmall.h>
#include <base/memcmpSmall.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>

#include <base/defines.h>


class Collator;
class SipHash;

namespace DB
{

class Arena;

/// Column for String values.
class ColumnString final : public COWHelper<IColumnHelper<ColumnString>, ColumnString>
{
public:
    using Char = UInt8;
    using Chars = PaddedPODArray<UInt8>;
    using CharsView = PaddedSpan<const UInt8>;

    static constexpr size_t min_size_to_compress = 4096;

private:
    friend class COWHelper<IColumnHelper<ColumnString>, ColumnString>;

    /// Maps i'th position to offset to i+1'th element. Last offset maps to the end of all chars (is the size of all chars).
    Offsets offsets;

    /// Bytes of strings, placed contiguously. Note that strings are not zero-terminated and could contain zero bytes in the middle.
    Chars chars;

    /// With the holders of borrowed memory in `offsets` and `chars` the column no longer fits in a cache line, and without
    /// the padding it takes 80 bytes: columns that different threads fill (the results of parallel aggregation) would share
    /// cache lines. In the AMD64 comparison `GROUP BY` of a `String` key took 21% longer.
    /// The padding makes the size a multiple of the cache line, and the allocator places objects of such size classes
    /// at the boundaries of cache lines. This is cheaper than `alignas`, which makes every allocation go through aligned `new`.
    static constexpr size_t unpadded_size = sizeof(COWHelper<IColumnHelper<ColumnString>, ColumnString>) + sizeof(Offsets) + sizeof(Chars);
    static constexpr size_t padding_size = (unpadded_size + CH_CACHE_LINE_SIZE - 1) / CH_CACHE_LINE_SIZE * CH_CACHE_LINE_SIZE - unpadded_size;
    [[maybe_unused, no_unique_address]] std::array<std::byte, padding_size> padding_to_cache_line{};

    size_t ALWAYS_INLINE offsetAt(ssize_t i) const { return offsets[i - 1]; }

    /// Size of i-th element
    size_t ALWAYS_INLINE sizeAt(ssize_t i) const
    {
        chassert(offsets[i] >= offsets[i - 1]);
        return offsets[i] - offsets[i - 1];
    }

    struct ComparatorBase;

    using ComparatorAscendingUnstable = ComparatorAscendingUnstableImpl<ComparatorBase>;
    using ComparatorAscendingStable = ComparatorAscendingStableImpl<ComparatorBase>;
    using ComparatorDescendingUnstable = ComparatorDescendingUnstableImpl<ComparatorBase>;
    using ComparatorDescendingStable = ComparatorDescendingStableImpl<ComparatorBase>;
    using ComparatorEqual = ComparatorEqualImpl<ComparatorBase>;

    struct ComparatorCollationBase;

    using ComparatorCollationAscendingUnstable = ComparatorAscendingUnstableImpl<ComparatorCollationBase>;
    using ComparatorCollationAscendingStable = ComparatorAscendingStableImpl<ComparatorCollationBase>;
    using ComparatorCollationDescendingUnstable = ComparatorDescendingUnstableImpl<ComparatorCollationBase>;
    using ComparatorCollationDescendingStable = ComparatorDescendingStableImpl<ComparatorCollationBase>;
    using ComparatorCollationEqual = ComparatorEqualImpl<ComparatorCollationBase>;

    ColumnString() = default;
    ColumnString(const ColumnString & src);

public:
    const char * getFamilyName() const override { return "String"; }
    TypeIndex getDataType() const override { return TypeIndex::String; }

    size_t size() const override
    {
        return offsets.size();
    }

    size_t byteSize() const override
    {
        return chars.size() + offsets.size() * sizeof(offsets[0]);
    }

    size_t byteSizeAt(size_t n) const override
    {
        chassert(n < size());
        return sizeAt(n) + sizeof(offsets[0]);
    }

    size_t allocatedBytes() const override
    {
        return chars.allocated_bytes() + offsets.allocated_bytes();
    }

    void protect() override;

    MutableColumnPtr cloneResized(size_t to_size) const override;

    Field operator[](size_t n) const override
    {
        chassert(n < size());
        return Field(&chars[offsetAt(n)], sizeAt(n));
    }

    void get(size_t n, Field & res) const override
    {
        chassert(n < size());
        res = std::string_view{reinterpret_cast<const char *>(&chars[offsetAt(n)]), sizeAt(n)};
    }

    void getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const override;

    std::string_view getDataAt(size_t n) const override
    {
        chassert(n < size());
        return std::string_view(reinterpret_cast<const char *>(&chars[offsetAt(n)]), sizeAt(n));
    }

    bool isDefaultAt(size_t n) const override
    {
        chassert(n < size());
        return sizeAt(n) == 0;
    }

    bool hasOnlyTypeDefaults() const override;

    ColumnPtr createWithOffsets(OffsetsView positions, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const override;

    void insert(const Field & x) override
    {
        const String & s = x.safeGet<String>();
        const size_t old_size = chars.size();
        const size_t size_to_append = s.size();
        const size_t new_size = old_size + size_to_append;

        chars.resize(new_size);
        memcpy(chars.data() + old_size, s.data(), size_to_append);
        offsets.push_back(new_size);
    }

    bool tryInsert(const Field & x) override
    {
        if (x.getType() != Field::Types::Which::String)
            return false;

        insert(x);
        return true;
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src_, size_t n) override
#else
    void doInsertFrom(const IColumn & src_, size_t n) override
#endif
    {
        const ColumnString & src = assert_cast<const ColumnString &>(src_);
        const size_t size_to_append = src.sizeAt(n);

        if (size_to_append == 0)
        {
            /// shortcut for empty string
            offsets.push_back(chars.size());
        }
        else
        {
            const size_t old_size = chars.size();
            const size_t offset = src.offsetAt(n);
            const size_t new_size = old_size + size_to_append;

            chars.resize(new_size);
            memcpySmallAllowReadWriteOverflow15(chars.data() + old_size, &src.chars[offset], size_to_append);
            offsets.push_back(new_size);
        }
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertManyFrom(const IColumn & src, size_t position, size_t length) override;
#else
    void doInsertManyFrom(const IColumn & src, size_t position, size_t length) override;
#endif

    void insertData(const char * pos, size_t length) override
    {
        const size_t old_size = chars.size();
        const size_t new_size = old_size + length;

        chars.resize(new_size);
        if (length)
            memcpy(chars.data() + old_size, pos, length);
        offsets.push_back(new_size);
    }

    void popBack(size_t n) override
    {
        if (n > size())
            throwCannotPopBack(n, getName(), size());

        size_t nested_n = offsets.back() - offsetAt(offsets.size() - n);
        chars.resize(chars.size() - nested_n);
        offsets.resize_assume_reserved(offsets.size() - n);
    }

    ColumnCheckpointPtr getCheckpoint() const override;
    void updateCheckpoint(ColumnCheckpoint & checkpoint) const override;
    void rollback(const ColumnCheckpoint & checkpoint) override;

    void collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;

    std::optional<size_t> getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const override;

    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    ALWAYS_INLINE char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override;

    void batchSerializeValueIntoMemory(std::span<char *> memories, size_t start_row, const IColumn::SerializationSettings * settings) const override;

    void serializeAsComparable(size_t n, String & out) const override;
    void batchSerializeAsComparable(size_t num_rows, VectorWithMemoryTracking<String> & out, const IColumn::Permutation * permutation, const UInt8 * null_map) const override;

    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;

    void gatherRangeIntoRows(char * rows, size_t row_length, size_t field_offset, size_t start, size_t count, char *& overflow_cursor, const UInt8 * null_map) const override;

    size_t rowStoreOverflowBytes(size_t start, size_t count) const override;

    void updateHashWithValue(size_t n, SipHash & hash) const override;
    void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const override;

    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;

    void updateHashFast(SipHash & hash) const override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif

    void insertRangesFrom(std::span<const SourceRange> ranges) override;

    void insertFromEither(
        const IColumn & src_true,
        bool src_true_is_const,
        const IColumn & src_false,
        bool src_false_is_const,
        IColumn::FilterView condition) override;

    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override;

    void filter(FilterView filt) override;

    void expand(FilterView mask, bool inverted) override;

    ColumnPtr permute(PermutationView perm, size_t limit) const override;

    ColumnPtr index(const IColumn & indexes, size_t limit) const override;

    template <typename Type>
    ColumnPtr indexImpl(PaddedSpan<const Type> indexes, size_t limit) const;

    void insertDefault() override
    {
        auto last = offsets.back();
        offsets.push_back(last);
    }

    void insertManyDefaults(size_t length) override
    {
        /// Only the offsets grow: a default string appends no characters.
        const auto last = offsets.back(); /// By value: `resize_fill` may reallocate.
        offsets.resize_fill(offsets.size() + length, last);
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs_, int /*nan_direction_hint*/) const override
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs_, int /*nan_direction_hint*/) const override
#endif
    {
        const ColumnString & rhs = assert_cast<const ColumnString &>(rhs_);
        return memcmpSmallAllowOverflow15(chars.data() + offsetAt(n), sizeAt(n), rhs.chars.data() + rhs.offsetAt(m), rhs.sizeAt(m));
    }

#if USE_EMBEDDED_COMPILER
    bool isComparatorCompilable() const override;
    llvm::Value * compileComparator(llvm::IRBuilderBase & b, llvm::Value * lhs, llvm::Value * rhs, llvm::Value * /*nan_direction_hint*/) const override;
#endif

    /// Variant of compareAt for string comparison with respect of collation.
    int compareAtWithCollation(size_t n, size_t m, const IColumn & rhs_, int, const Collator & collator) const override;

    size_t getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const override;

    void getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                    size_t limit, int nan_direction_hint, Permutation & res) const override;

    void updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                    size_t limit, int, Permutation & res, EqualRanges & equal_ranges) const override;

    /// Sorting with respect of collation.
    void getPermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                    size_t limit, int, Permutation & res) const override;

    void updatePermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                    size_t limit, int, Permutation & res, EqualRanges & equal_ranges) const override;

    size_t estimateCardinalityInPermutedRange(PermutationView permutation, const EqualRange & equal_range) const override;

    ColumnPtr replicate(OffsetsView replicate_offsets) const override;

    /// The result refers to the bytes of the strings of this column instead of copying them,
    /// and to the offsets as well if the range starts at the first row. The offsets of another range
    /// start from another byte, so they are copied.
    ColumnPtr sliceImpl(size_t start, size_t length, const IColumn & owner) const override;

    ColumnPtr compress(bool force_compression) const override;

    void reserve(size_t n) override;
    size_t capacity() const override;
    void prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor) override;
    void shrinkToFit() override;

    /// A column that refers to the memory of another column (see `slice`) copies it.
    void copyBorrowedMemory() override
    {
        chars.makeOwned();
        offsets.makeOwned();
    }

    bool refersToBorrowedMemory() const override
    {
        return chars.isBorrowed() || offsets.isBorrowed();
    }

    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override;

    bool canBeInsideNullable() const override { return true; }

    bool structureEquals(const IColumn & rhs) const override
    {
        return typeidEquals(typeid(rhs), typeid(ColumnString));
    }

    /// A column that refers to the memory of another column (see `slice`) is not modified in place:
    /// `IColumn::mutate` copies that memory, and the non-constant methods only assert that it was done.
    Chars & getChars()
    {
        chars.assertOwned();
        return chars;
    }

    CharsView getChars() const { return chars; }

    Offsets & getOffsets()
    {
        offsets.assertOwned();
        return offsets;
    }

    OffsetsView getOffsets() const { return offsets; }

    // Throws an exception if offsets/chars are messed up
    void validate() const;

    bool isCollationSupported() const override { return true; }
    ColumnPlanes getPlanes() const override;

    /// Constructs a ColumnUInt64 representing the `.size` subcolumn, derived from the string offsets.
    ColumnPtr createSizeSubcolumn() const;
};

static_assert(sizeof(ColumnString) % CH_CACHE_LINE_SIZE == 0);


}

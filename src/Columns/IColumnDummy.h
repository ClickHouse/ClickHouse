#pragma once

#include <Columns/IColumn.h>
#include <Common/HashTable/Hash.h>

namespace DB
{

class Arena;

/** Base class for columns-constants that contain a value that is not in the `Field`.
  * Not a full-fledged column and is used in a special way.
  */
class IColumnDummy : public IColumnHelper<IColumnDummy>
{
public:
    IColumnDummy() : s(0) {}
    explicit IColumnDummy(size_t s_) : s(s_) {}

    virtual MutableColumnPtr cloneDummy(size_t s_) const = 0;

    MutableColumnPtr cloneResized(size_t s_) const override { return cloneDummy(s_); }
    size_t size() const override { return s; }
    void insertDefault() override { checkSizeCanGrow(1); ++s; }
    void popBack(size_t n) override { s -= n; }
    size_t byteSize() const override { return 0; }
    size_t byteSizeAt(size_t) const override { return 0; }
    size_t allocatedBytes() const override { return 0; }
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t, size_t, const IColumn &, int) const override { return 0; }
#else
    int doCompareAt(size_t, size_t, const IColumn &, int) const override { return 0; }
#endif
    void compareColumn(const IColumn &, size_t, PaddedPODArray<UInt64> *, PaddedPODArray<Int8> &, int, int) const override
    {
    }

    bool hasEqualValues() const override { return true; }

    Field operator[](size_t) const override;
    void get(size_t, Field &) const override;
    void getValueNameImpl(WriteBufferFromOwnString &, size_t n, const Options &) const override;
    void insert(const Field &) override;
    bool tryInsert(const Field &) override { return false; }
    bool isDefaultAt(size_t) const override;

    std::string_view getDataAt(size_t) const override
    {
        return {};
    }

    void insertData(const char *, size_t) override
    {
        checkSizeCanGrow(1);
        ++s;
    }

    std::string_view serializeValueIntoArena(size_t /*n*/, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;

    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;

    void skipSerializedInArena(ReadBuffer & in) const override;

    void updateHashWithValue(size_t /*n*/, SipHash & /*hash*/) const override
    {
    }

    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override
    {
        /// A dummy column has a single fixed per-row hash (`WEAK_HASH32_INITIAL_VALUE`). The
        /// non-initial path still combines that finalized value (like an empty ColumnTuple) so a
        /// materialized dummy and a ColumnConst wrapper of it compose identically.
        /// See IColumn::computeHashInto.
        const size_t n = row_end - row_begin;
        if (initial)
            for (size_t i = 0; i < n; ++i)
                hash_out[i] = WEAK_HASH32_INITIAL_VALUE;
        else
            for (size_t i = 0; i < n; ++i)
                hash_out[i] = combineWeakHash32(WEAK_HASH32_INITIAL_VALUE, hash_out[i]);
    }

    void updateHashFast(SipHash & /*hash*/) const override
    {
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn &, size_t) override
#else
    void doInsertFrom(const IColumn &, size_t) override
#endif
    {
        checkSizeCanGrow(1);
        ++s;
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn & /*src*/, size_t /*start*/, size_t length) override
#else
    void doInsertRangeFrom(const IColumn & /*src*/, size_t /*start*/, size_t length) override
#endif
    {
        checkSizeCanGrow(length);
        s += length;
    }

    ColumnPtr filter(const Filter & filt, ssize_t /*result_size_hint*/) const override;

    void filter(const Filter & filt) override;

    void expand(const IColumn::Filter & mask, bool inverted) override;

    ColumnPtr permute(const Permutation & perm, size_t limit) const override;

    ColumnPtr index(const IColumn & indexes, size_t limit) const override;

    void getPermutation(IColumn::PermutationSortDirection /*direction*/, IColumn::PermutationSortStability /*stability*/,
                    size_t /*limit*/, int /*nan_direction_hint*/, Permutation & res) const override;

    void updatePermutation(IColumn::PermutationSortDirection /*direction*/, IColumn::PermutationSortStability /*stability*/,
                    size_t, int, Permutation &, EqualRanges&) const override
    {
    }

    ColumnPtr replicate(const Offsets & offsets) const override;

    VectorWithMemoryTracking<MutableColumnPtr> scatter(size_t num_columns, const Selector & selector) const override;

    double getRatioOfDefaultRows(double) const override;
    UInt64 getNumberOfDefaultRows() const override;
    void getIndicesOfNonDefaultRows(Offsets &, size_t, size_t) const override;
    void gather(ColumnGathererStream &) override;

    void getExtremes(Field &, Field &, size_t, size_t) const override
    {
    }

    void addSize(size_t delta)
    {
        checkSizeCanGrow(delta);
        s += delta;
    }

    bool isDummy() const override
    {
        return true;
    }

protected:
    /// A dummy column keeps only a row count, with no element memory to bound it, so the count itself must be
    /// checked for overflow.
    void checkSizeCanGrow(size_t delta) const;

    size_t s;
};

}

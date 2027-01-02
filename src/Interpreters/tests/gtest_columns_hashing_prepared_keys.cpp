#include <gtest/gtest.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Arena.h>
#include <Common/iota.h>
#include <Interpreters/AggregatedData.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/AggregationMethod.h>
#include <Interpreters/KeysNullMap.h>
#include <Interpreters/SetVariants.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <random>

using namespace DB;

/// A sub-range `HashMethodKeysFixed` batch-packs the keys of the rows it is told it will be asked about:
/// the whole column, or a sub-range of at least `min_rows_to_batch_pack_sub_range` rows; a shorter
/// sub-range is packed per row. Neither the choice nor the packed layout is observable from SQL: there
/// is no ProfileEvent for either, and the key column reordering that the layout goes with is undone
/// before results.
namespace
{

/// Two 8-byte non-nullable keys pack into 16 bytes, the widest key `usePreparedKeys` accepts.
using WholeBlockState = SetMethodKeysFixed<ClearableHashSet<UInt128, UInt128HashCRC32>>::State;
/// The state DISTINCT in order builds per equal-range of the sorting prefix (`SetVariants.h` keys128).
using PreparedState = ColumnsHashing::SubRangeState<WholeBlockState>;
/// Three of them need 24 bytes, which leaves that class; the sub-range variant packs them per row.
using UnpreparedState = ColumnsHashing::SubRangeState<SetMethodKeysFixed<ClearableHashSet<UInt256, UInt256HashCRC32>>::State>;

static_assert(!std::is_same_v<PreparedState, WholeBlockState>);
static_assert(!std::is_same_v<UnpreparedState, SetMethodKeysFixed<ClearableHashSet<UInt256, UInt256HashCRC32>>::State>);

/// Nullable keys128 and keys256 sets: packed in clause order after a 2- and a 4-byte NULL bitmap.
using NullableWholeBlockState128 = SetMethodKeysFixed<ClearableHashSet<UInt128, UInt128HashCRC32>, true>::State;
using NullableWholeBlockState256 = SetMethodKeysFixed<ClearableHashSet<UInt256, UInt256HashCRC32>, true>::State;

static_assert(!std::is_same_v<ColumnsHashing::SubRangeState<NullableWholeBlockState128>, NullableWholeBlockState128>);
static_assert(!std::is_same_v<ColumnsHashing::SubRangeState<NullableWholeBlockState256>, NullableWholeBlockState256>);

constexpr size_t num_rows = 64;
/// Long enough to hold sub-ranges on both sides of `min_rows_to_batch_pack_sub_range`.
constexpr size_t num_long_rows = 1024;
constexpr size_t min_batched_rows = ColumnsHashing::min_rows_to_batch_pack_sub_range;

template <size_t N>
[[nodiscard]] FixedColumnsData<N> getFixedColumnsData(const ColumnRawPtrs & key_columns, const Sizes & key_sizes)
{
    FixedColumnsData<N> res{};
    fillFixedColumnsData(key_columns, key_sizes, res);
    return res;
}

struct KeyColumns
{
    Columns holders;
    ColumnRawPtrs columns;
    Sizes sizes;
    size_t rows;

    explicit KeyColumns(size_t num_keys, size_t rows_ = num_rows) : rows(rows_)
    {
        for (size_t key = 0; key < num_keys; ++key)
        {
            auto column = ColumnUInt64::create();
            auto & data = column->getData();
            data.resize(rows);
            /// No value repeats across rows or columns, and none is zero, so a row that was not
            /// packed cannot accidentally compare equal to one that was.
            for (size_t row = 0; row < rows; ++row)
                data[row] = (row + 1) * (2 * key + 3);
            holders.emplace_back(std::move(column));
            columns.push_back(holders.back().get());
            sizes.push_back(sizeof(UInt64));
        }
    }
};

/// Widths 1, 8, 4, 2 in that clause order: 15 of the 16 bytes of a keys128 blob, and an order in which
/// no key lands at the same offset in clause order as it does in longest-first order.
struct MixedWidthKeyColumns
{
    Columns holders;
    ColumnRawPtrs columns;
    Sizes sizes;
    size_t rows;

    explicit MixedWidthKeyColumns(size_t rows_ = num_rows) : rows(rows_)
    {
        add<ColumnUInt8>(1);
        add<ColumnUInt64>(1000000);
        add<ColumnUInt32>(10000);
        add<ColumnUInt16>(1000);
    }

private:
    template <typename Column>
    void add(size_t base)
    {
        using Value = typename Column::ValueType;

        auto column = Column::create();
        auto & data = column->getData();
        data.resize(rows);
        /// Distinct and non-zero across rows and across columns, except that the 1-byte column wraps
        /// every 256 rows, so a key byte left unpacked, or packed at the wrong offset, changes the key
        /// of every row but the few whose own byte is zero.
        for (size_t row = 0; row < rows; ++row)
            data[row] = static_cast<Value>(base + row);
        holders.emplace_back(std::move(column));
        columns.push_back(holders.back().get());
        sizes.push_back(sizeof(Value));
    }
};

/// `Nullable(UInt32), UInt64`, and with `wide` a third `UInt64` column that needs keys256: rows
/// [0, num_long_rows / 2) hold no NULL, every third row after them is NULL.
/// The nested value stays non-zero under a NULL, so a NULL row packed without its bitmap gets another key.
struct NullableKeyColumns
{
    Columns holders;
    ColumnRawPtrs columns;
    ColumnRawPtrs nested;
    const UInt8 * null_map = nullptr;
    Sizes sizes;

    explicit NullableKeyColumns(bool wide = false)
    {
        auto values = ColumnUInt32::create();
        auto nulls = ColumnUInt8::create();
        auto other = ColumnUInt64::create();
        values->getData().resize(num_long_rows);
        nulls->getData().resize(num_long_rows);
        other->getData().resize(num_long_rows);
        for (size_t row = 0; row < num_long_rows; ++row)
        {
            values->getData()[row] = static_cast<UInt32>(row + 1);
            nulls->getData()[row] = row >= num_long_rows / 2 && row % 3 == 0;
            other->getData()[row] = (row + 1) * 7;
        }

        auto nullable = ColumnNullable::create(std::move(values), std::move(nulls));
        const ColumnNullable * nullable_column = nullable.get();
        null_map = nullable->getNullMapData().data();
        nested.push_back(&nullable_column->getNestedColumn());
        holders.emplace_back(std::move(nullable));
        columns.push_back(holders.back().get());
        sizes.push_back(sizeof(UInt32));

        nested.push_back(other.get());
        holders.emplace_back(std::move(other));
        columns.push_back(holders.back().get());
        sizes.push_back(sizeof(UInt64));

        if (wide)
        {
            auto third = ColumnUInt64::create();
            third->getData().resize(num_long_rows);
            for (size_t row = 0; row < num_long_rows; ++row)
                third->getData()[row] = (row + 1) * 11;

            nested.push_back(third.get());
            holders.emplace_back(std::move(third));
            columns.push_back(holders.back().get());
            sizes.push_back(sizeof(UInt64));
        }
    }

    /// The per-row packer over the nested columns, with the bitmap computed from the null map.
    template <typename Key>
    [[nodiscard]] Key expected(size_t row) const
    {
        KeysNullMap<Key> bitmap{};
        if (null_map[row] != 0)
            bitmap[0] |= 1;
        return packFixed<Key>(row, sizes.size(), getFixedColumnsData<sizeof(Key)>(nested, sizes).data(), sizes, bitmap);
    }

    [[nodiscard]] bool isNull(size_t row) const { return null_map[row] != 0; }
};

/// Runs `check` for a keys128 set and for a keys256 set too wide for keys128.
template <typename Check>
void forEachNullableWidth(Check && check)
{
    check.template operator()<NullableWholeBlockState128, UInt128>(NullableKeyColumns(/*wide=*/ false));
    check.template operator()<NullableWholeBlockState256, UInt256>(NullableKeyColumns(/*wide=*/ true));
}

}

/// The whole-block callers (every fixed-key `GROUP BY` outside the in-order path) must keep batching,
/// whatever range they pass.
TEST(ColumnsHashingPreparedKeys, WholeBlockIsBatched)
{
    const KeyColumns keys(2);
    Arena arena;

    WholeBlockState state(keys.columns, keys.sizes, nullptr);
    WholeBlockState given_range(keys.columns, keys.sizes, nullptr, {7, 29});
    PreparedState sub_range_state(keys.columns, keys.sizes, nullptr);

    ASSERT_EQ(state.prepared_keys.size(), num_rows);
    ASSERT_EQ(given_range.prepared_keys.size(), num_rows);
    ASSERT_EQ(sub_range_state.prepared_keys.size(), num_rows);
    ASSERT_FALSE(sub_range_state.covers_sub_range);
    for (size_t row = 0; row < num_rows; ++row)
    {
        const auto expected = packFixed<UInt128>(row, keys.sizes.size(), getFixedColumnsData<sizeof(UInt128)>(keys.columns, keys.sizes).data(), keys.sizes);
        ASSERT_EQ(state.getKeyHolder(row, arena), expected) << "row " << row;
        ASSERT_EQ(given_range.getKeyHolder(row, arena), expected) << "row " << row;
        ASSERT_EQ(sub_range_state.getKeyHolder(row, arena), expected) << "row " << row;
    }
}

/// An in-order block that happens to be a single run passes its whole extent explicitly, and must not
/// lose the batching for saying so.
TEST(ColumnsHashingPreparedKeys, ExplicitWholeBlockRangeIsBatched)
{
    const KeyColumns keys(2);
    Arena arena;

    PreparedState state(keys.columns, keys.sizes, nullptr, {0, num_rows});

    ASSERT_EQ(state.prepared_keys.size(), num_rows);
    ASSERT_FALSE(state.covers_sub_range);
    for (size_t row = 0; row < num_rows; ++row)
        ASSERT_EQ(state.getKeyHolder(row, arena), packFixed<UInt128>(row, keys.sizes.size(), getFixedColumnsData<sizeof(UInt128)>(keys.columns, keys.sizes).data(), keys.sizes))
            << "row " << row;
}

/// A state built over a short sub-range precomputes nothing and answers per row. The `{0, 29}` case is
/// the one that a range starting at row 0 would otherwise hide.
TEST(ColumnsHashingPreparedKeys, SubRangeIsNotBatched)
{
    const KeyColumns keys(2);
    Arena arena;

    PreparedState whole_block(keys.columns, keys.sizes, nullptr);

    for (const auto & range : {std::pair<size_t, size_t>{7, 29}, std::pair<size_t, size_t>{0, 29}})
    {
        PreparedState state(keys.columns, keys.sizes, nullptr, {range.first, range.second});

        const std::string range_name = std::to_string(range.first) + ".." + std::to_string(range.second);
        ASSERT_TRUE(state.prepared_keys.empty()) << "range " << range_name;
        ASSERT_TRUE(state.covers_sub_range) << "range " << range_name;
        for (size_t row = range.first; row < range.second; ++row)
            ASSERT_EQ(state.getKeyHolder(row, arena), whole_block.getKeyHolder(row, arena))
                << "range " << range_name << " row " << row;
    }
}

/// Separates "starts at row 0" from "covers the column".
TEST(ColumnsHashingPreparedKeys, SuffixSubRangeIsNotBatched)
{
    constexpr size_t range_begin = num_rows - 3;

    const KeyColumns keys(2);
    Arena arena;

    PreparedState whole_block(keys.columns, keys.sizes, nullptr);
    PreparedState state(keys.columns, keys.sizes, nullptr, {range_begin, num_rows});

    ASSERT_TRUE(state.prepared_keys.empty());
    ASSERT_TRUE(state.covers_sub_range);
    for (size_t row = range_begin; row < num_rows; ++row)
        ASSERT_EQ(state.getKeyHolder(row, arena), whole_block.getKeyHolder(row, arena)) << "row " << row;
}

/// The per-row packer has to reproduce the batch layout byte for byte: `shuffleKeyColumns` reorders the
/// output key columns into longest-first order for every `usePreparedKeys` key set, batched or not, so a
/// blob packed in clause order would be read back as a different key.
TEST(ColumnsHashingPreparedKeys, MixedWidthSubRangeMatchesBatchedLayout)
{
    constexpr size_t range_begin = 5;
    constexpr size_t range_end = 40;

    const MixedWidthKeyColumns keys;
    Arena arena;

    PreparedState batched(keys.columns, keys.sizes, nullptr);
    PreparedState ranged(keys.columns, keys.sizes, nullptr, {range_begin, range_end});

    ASSERT_EQ(batched.prepared_keys.size(), num_rows);
    ASSERT_TRUE(ranged.prepared_keys.empty());

    for (size_t row = range_begin; row < range_end; ++row)
    {
        ASSERT_EQ(ranged.getKeyHolder(row, arena), batched.getKeyHolder(row, arena)) << "row " << row;
        /// Clause order and longest-first order disagree for this key set, so this is what proves the
        /// assertion above compares layouts rather than coinciding on equal key widths.
        ASSERT_NE(batched.getKeyHolder(row, arena), packFixed<UInt128>(row, keys.sizes.size(), getFixedColumnsData<sizeof(UInt128)>(keys.columns, keys.sizes).data(), keys.sizes))
            << "row " << row;
    }
}

/// A sub-range long enough to pay for its own array is batch-packed over its own rows, and the packed
/// layout must still match the whole-block one byte for byte.
TEST(ColumnsHashingPreparedKeys, LongMixedWidthSubRangeIsBatchedInTheSameLayout)
{
    constexpr size_t range_begin = 300;
    constexpr size_t range_end = 900;

    const MixedWidthKeyColumns keys(num_long_rows);
    Arena arena;

    PreparedState batched(keys.columns, keys.sizes, nullptr);
    PreparedState ranged(keys.columns, keys.sizes, nullptr, {range_begin, range_end});

    ASSERT_EQ(batched.prepared_keys.size(), num_long_rows);
    ASSERT_TRUE(ranged.covers_sub_range);
    ASSERT_EQ(ranged.prepared_keys.size(), range_end - range_begin);
    ASSERT_EQ(ranged.prepared_keys_begin, range_begin);

    for (size_t row = range_begin; row < range_end; ++row)
    {
        ASSERT_EQ(ranged.getKeyHolder(row, arena), batched.getKeyHolder(row, arena)) << "row " << row;
        /// Clause order and longest-first order disagree for this key set, so this is what proves the
        /// assertion above compares layouts rather than coinciding on equal key widths.
        ASSERT_NE(batched.getKeyHolder(row, arena), packFixed<UInt128>(row, keys.sizes.size(), getFixedColumnsData<sizeof(UInt128)>(keys.columns, keys.sizes).data(), keys.sizes))
            << "row " << row;
    }
}

/// A batched sub-range holds no key for a row outside it, which the hash table still asks about when a
/// caller reuses the state: such a row is packed on its own instead of read from the array.
TEST(ColumnsHashingPreparedKeys, RowOutsideBatchedSubRangeIsPackedOnItsOwn)
{
    constexpr size_t range_begin = 300;
    constexpr size_t range_end = 900;

    const KeyColumns keys(2, num_long_rows);
    Arena arena;

    PreparedState whole_block(keys.columns, keys.sizes, nullptr);
    PreparedState ranged(keys.columns, keys.sizes, nullptr, {range_begin, range_end});

    ASSERT_EQ(ranged.prepared_keys.size(), range_end - range_begin);
    for (size_t row : {size_t{0}, range_begin - 1, range_end, num_long_rows - 1})
        ASSERT_EQ(ranged.getKeyHolder(row, arena), whole_block.getKeyHolder(row, arena)) << "row " << row;
}

/// Pins the threshold's two sides, so a sub-range shorter than it keeps allocating nothing.
TEST(ColumnsHashingPreparedKeys, SubRangeShorterThanTheThresholdIsNotBatched)
{
    constexpr size_t range_begin = 10;

    const KeyColumns keys(2, num_long_rows);
    Arena arena;

    PreparedState whole_block(keys.columns, keys.sizes, nullptr);
    PreparedState at_threshold(keys.columns, keys.sizes, nullptr, {range_begin, range_begin + min_batched_rows});
    PreparedState below_threshold(keys.columns, keys.sizes, nullptr, {range_begin, range_begin + min_batched_rows - 1});

    ASSERT_EQ(at_threshold.prepared_keys.size(), min_batched_rows);
    ASSERT_TRUE(below_threshold.prepared_keys.empty());

    for (size_t row = range_begin; row < range_begin + min_batched_rows - 1; ++row)
    {
        ASSERT_EQ(at_threshold.getKeyHolder(row, arena), whole_block.getKeyHolder(row, arena)) << "row " << row;
        ASSERT_EQ(below_threshold.getKeyHolder(row, arena), whole_block.getKeyHolder(row, arena)) << "row " << row;
    }
}

/// A nullable whole block is batch-packed, and the bitmap bit of a NULL row is in the array itself.
TEST(ColumnsHashingPreparedKeys, NullableWholeBlockIsBatched)
{
    forEachNullableWidth([]<typename WholeState, typename Key>(const NullableKeyColumns & keys)
    {
        SCOPED_TRACE("keys" + std::to_string(sizeof(Key) * 8));
        using RangeState = ColumnsHashing::SubRangeState<WholeState>;
        Arena arena;

        WholeState state(keys.columns, keys.sizes, nullptr);
        RangeState explicit_whole(keys.columns, keys.sizes, nullptr, {0, num_long_rows});

        /// A state that packs in chunks packs its first chunk when the first row is asked for.
        if constexpr (WholeState::packs_in_chunks)
            ASSERT_EQ(state.prepared_keys.capacity(), 0);
        else
            ASSERT_EQ(state.prepared_keys.size(), num_long_rows);
        ASSERT_EQ(explicit_whole.prepared_keys.size(), num_long_rows);
        ASSERT_FALSE(explicit_whole.covers_sub_range);

        size_t null_rows = 0;
        for (size_t row = 0; row < num_long_rows; ++row)
        {
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
            ASSERT_EQ(explicit_whole.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
            if (keys.isNull(row))
            {
                ++null_rows;
                ASSERT_TRUE(reinterpret_cast<const UInt8 *>(&state.prepared_keys[row - state.prepared_keys_begin])[0] & 1) << "row " << row;
            }
        }
        ASSERT_GT(null_rows, 0);
        ASSERT_LT(null_rows, num_long_rows);
    });
}

/// A long nullable sub-range is batch-packed over its own rows, and a row outside it is packed on its own.
TEST(ColumnsHashingPreparedKeys, NullableLongSubRangeIsBatched)
{
    forEachNullableWidth([]<typename WholeState, typename Key>(const NullableKeyColumns & keys)
    {
        SCOPED_TRACE("keys" + std::to_string(sizeof(Key) * 8));
        using RangeState = ColumnsHashing::SubRangeState<WholeState>;
        Arena arena;

        for (const auto & range : {std::pair<size_t, size_t>{100, 400}, std::pair<size_t, size_t>{600, 900}})
        {
            const size_t begin = range.first;
            const size_t end = range.second;
            RangeState ranged(keys.columns, keys.sizes, nullptr, {begin, end});

            const std::string range_name = std::to_string(begin) + ".." + std::to_string(end);
            ASSERT_TRUE(ranged.covers_sub_range) << "range " << range_name;
            ASSERT_EQ(ranged.prepared_keys.size(), end - begin) << "range " << range_name;
            ASSERT_EQ(ranged.prepared_keys_begin, begin) << "range " << range_name;
            for (size_t row = begin; row < end; ++row)
                ASSERT_EQ(ranged.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "range " << range_name << " row " << row;
            for (size_t row : {size_t{0}, begin - 1, end, num_long_rows - 1})
                ASSERT_EQ(ranged.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "range " << range_name << " row " << row;
        }
    });
}

/// Pins the threshold's two sides for a nullable sub-range.
TEST(ColumnsHashingPreparedKeys, NullableSubRangeShorterThanTheThresholdIsNotBatched)
{
    forEachNullableWidth([]<typename WholeState, typename Key>(const NullableKeyColumns & keys)
    {
        SCOPED_TRACE("keys" + std::to_string(sizeof(Key) * 8));
        using RangeState = ColumnsHashing::SubRangeState<WholeState>;
        constexpr size_t range_begin = 600;

        Arena arena;

        RangeState at_threshold(keys.columns, keys.sizes, nullptr, {range_begin, range_begin + min_batched_rows});
        RangeState below_threshold(keys.columns, keys.sizes, nullptr, {range_begin, range_begin + min_batched_rows - 1});

        ASSERT_EQ(at_threshold.prepared_keys.size(), min_batched_rows);
        ASSERT_TRUE(below_threshold.prepared_keys.empty());
        ASSERT_TRUE(below_threshold.covers_sub_range);

        for (size_t row = range_begin; row < range_begin + min_batched_rows - 1; ++row)
        {
            ASSERT_EQ(at_threshold.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
            ASSERT_EQ(below_threshold.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
        }
    });
}

namespace
{

/// Uses `ColumnFixedString` for every width, because `HashMethodKeysFixed` reads any fixed-width column as raw bytes.
struct FixedWidthKeyColumns
{
    Columns holders;
    ColumnRawPtrs columns;
    ColumnRawPtrs nested;
    const UInt8 * null_map = nullptr;
    Sizes sizes;
    size_t rows;
    std::string name;

    FixedWidthKeyColumns(std::string name_, const std::vector<size_t> & widths, bool nullable, size_t rows_)
        : rows(rows_), name(std::move(name_))
    {
        for (size_t column_index = 0; column_index < widths.size(); ++column_index)
        {
            const size_t width = widths[column_index];
            auto column = ColumnFixedString::create(width);
            auto & chars = column->getChars();
            chars.resize(rows * width);
            /// Distinct across rows and non-zero in every byte, also under `NULL`.
            for (size_t row = 0; row < rows; ++row)
            {
                const UInt64 value = common::addIgnoreOverflow(
                    common::mulIgnoreOverflow(UInt64{row + 1}, 0x9E3779B97F4A7C15ULL),
                    common::mulIgnoreOverflow(UInt64{column_index + 1}, 0x2545F4914F6CDD1DULL));
                for (size_t byte = 0; byte < width; ++byte)
                    chars[row * width + byte] = static_cast<UInt8>((value >> (8 * (byte % 8))) | 1) ^ static_cast<UInt8>(byte & ~7);
            }

            if (nullable && column_index == 0)
            {
                auto nulls = ColumnUInt8::create(rows);
                for (size_t row = 0; row < rows; ++row)
                    nulls->getData()[row] = row % 3 == (row < rows / 2 ? 0 : 1);
                auto nullable_column = ColumnNullable::create(std::move(column), std::move(nulls));
                null_map = nullable_column->getNullMapData().data();
                nested.push_back(&nullable_column->getNestedColumn());
                holders.emplace_back(std::move(nullable_column));
            }
            else
            {
                nested.push_back(column.get());
                holders.emplace_back(std::move(column));
            }
            columns.push_back(holders.back().get());
            sizes.push_back(width);
        }
    }

    template <typename Key>
    [[nodiscard]] Key expected(size_t row) const
    {
        if (!null_map)
            return packFixed<Key>(row, sizes.size(), getFixedColumnsData<sizeof(Key)>(nested, sizes).data(), sizes);
        KeysNullMap<Key> bitmap{};
        if (null_map[row])
            bitmap[0] |= 1;
        return packFixed<Key>(row, sizes.size(), getFixedColumnsData<sizeof(Key)>(nested, sizes).data(), sizes, bitmap);
    }
};

std::vector<std::pair<std::string, std::vector<size_t>>> askOrders(size_t rows)
{
    std::vector<std::pair<std::string, std::vector<size_t>>> orders;

    std::vector<size_t> ascending(rows);
    iota(ascending.data(), ascending.size(), size_t{0});
    orders.emplace_back("ascending", ascending);

    /// Prefetching asks 32 rows ahead of the current lookup.
    std::vector<size_t> look_ahead;
    for (size_t row = 0; row < rows; ++row)
    {
        if (row + 32 < rows)
            look_ahead.push_back(row + 32);
        look_ahead.push_back(row);
    }
    orders.emplace_back("look-ahead", look_ahead);

    orders.emplace_back("descending", std::vector<size_t>(ascending.rbegin(), ascending.rend()));

    std::vector<size_t> sparse;
    for (size_t row = 0; row < rows; row += 997)
        sparse.push_back(row);
    sparse.push_back(rows - 1);
    orders.emplace_back("sparse", sparse);

    std::vector<size_t> random = ascending;
    std::shuffle(random.begin(), random.end(), std::mt19937(42)); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    orders.emplace_back("random", random);

    return orders;
}

using WholeBlockState64 = SetMethodKeysFixed<ClearableHashSet<UInt64, HashCRC32<UInt64>>>::State;
using WholeBlockState256 = SetMethodKeysFixed<ClearableHashSet<UInt256, UInt256HashCRC32>>::State;

template <typename State, typename Key>
void checkPackedPerBlock(const FixedWidthKeyColumns & keys)
{
    static_assert(!State::packs_in_chunks);
    SCOPED_TRACE(keys.name);
    ASSERT_TRUE(State::useOrderedPreparedKeys(keys.sizes));
    ASSERT_FALSE(State::usePreparedKeys(keys.sizes));
    ASSERT_FALSE(State::packedKeysOrder(keys.sizes));
    Arena arena;

    State state(keys.columns, keys.sizes, nullptr);
    ASSERT_EQ(state.prepared_keys.size(), keys.rows);
#if defined(__SSSE3__) && !defined(MEMORY_SANITIZER)
    ASSERT_FALSE(state.masks);
#endif
    for (size_t row = 0; row < keys.rows; ++row)
        ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
}

/// `SubRangeState` batch-packs a long run in clause order, packs nothing for a short one, and packs outside rows per row.
template <typename State, typename Key>
void checkPackedPerRun(const FixedWidthKeyColumns & keys)
{
    using RangeState = ColumnsHashing::SubRangeState<State>;
    static_assert(!std::is_same_v<RangeState, State>);
    SCOPED_TRACE(keys.name);
    Arena arena;

    for (const auto & [begin, end] : {std::pair<size_t, size_t>{300, 900}, std::pair<size_t, size_t>{300, 300 + min_batched_rows - 1}})
    {
        SCOPED_TRACE(std::to_string(begin) + ".." + std::to_string(end));
        RangeState state(keys.columns, keys.sizes, nullptr, {begin, end});
        ASSERT_TRUE(state.covers_sub_range);
        ASSERT_EQ(state.prepared_keys.size(), end - begin >= min_batched_rows ? end - begin : 0);
        for (size_t row = begin; row < end; ++row)
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
        for (const size_t row : {size_t{0}, begin - 1, end, keys.rows - 1})
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
    }
}

template <typename State, typename Key>
void checkPackedPerRowForAPartialReader(const FixedWidthKeyColumns & keys)
{
    SCOPED_TRACE(keys.name);
    Arena arena;

    for (const auto & [name, rows] : std::vector<std::pair<std::string, ColumnsHashing::RowRange>>{
             {"skips rows", {.skips_rows = true}}, {"begins at row 100", {.begin = 100}}, {"ends before the last row", {0, keys.rows - 1}}})
    {
        SCOPED_TRACE(name);
        State state(keys.columns, keys.sizes, nullptr, rows);
        ASSERT_EQ(state.prepared_keys.capacity(), 0);
#if defined(__SSSE3__) && !defined(MEMORY_SANITIZER)
        if constexpr (!State::has_nullable_keys && sizeof(Key) <= 16)
            ASSERT_TRUE(state.masks);
#endif
        for (size_t row = rows.begin; row < std::min(rows.end, keys.rows); ++row)
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
    }

    ColumnsHashing::SubRangeState<State> ranged(keys.columns, keys.sizes, nullptr, {.begin = 300, .end = 900, .skips_rows = true});
    ASSERT_TRUE(ranged.covers_sub_range);
    ASSERT_EQ(ranged.prepared_keys.capacity(), 0);
    for (size_t row = 300; row < 900; ++row)
        ASSERT_EQ(ranged.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
}

}

/// Whole-block states with another key width batch-pack the block in clause order without building shuffle masks.
TEST(ColumnsHashingPreparedKeys, OtherWidthKeysArePackedPerBlock)
{
    checkPackedPerBlock<WholeBlockState, UInt128>({"FixedString(5), UInt64", {5, 8}, false, num_long_rows});
    checkPackedPerBlock<NullableWholeBlockState128, UInt128>({"Nullable(FixedString(3)), UInt32", {3, 4}, true, num_long_rows});
}

TEST(ColumnsHashingPreparedKeys, OtherWidthKeysArePackedPerRunInClauseOrder)
{
    checkPackedPerRun<WholeBlockState, UInt128>({"FixedString(5), UInt64", {5, 8}, false, num_long_rows});
    checkPackedPerRun<NullableWholeBlockState128, UInt128>({"Nullable(FixedString(3)), UInt32", {3, 4}, true, num_long_rows});
    checkPackedPerRun<WholeBlockState256, UInt256>({"FixedString(20), UInt16", {20, 2}, false, num_long_rows});
    checkPackedPerRun<NullableWholeBlockState256, UInt256>({"Nullable(FixedString(20)), UInt16", {20, 2}, true, num_long_rows});
}

/// Partial readers pack other-width keys per row, while nullable keys of widths 1, 2, 4, 8, and 16 still batch-pack the block.
TEST(ColumnsHashingPreparedKeys, OtherWidthKeysArePackedPerRowForAPartialReader)
{
    checkPackedPerRowForAPartialReader<WholeBlockState64, UInt64>({"FixedString(3), UInt8, UInt32", {3, 1, 4}, false, num_long_rows});
    checkPackedPerRowForAPartialReader<NullableWholeBlockState128, UInt128>(
        {"Nullable(FixedString(3)), UInt32", {3, 4}, true, num_long_rows});

    const NullableKeyColumns keys;
    Arena arena;
    NullableWholeBlockState128 state(keys.columns, keys.sizes, nullptr, {.begin = 100, .skips_rows = true});
    ASSERT_EQ(state.prepared_keys.size(), num_long_rows);
    for (size_t row = 100; row < num_long_rows; ++row)
        ASSERT_EQ(state.getKeyHolder(row, arena), keys.expected<UInt128>(row)) << "row " << row;
}

/// `packFixedBatchOrdered` matches `packFixed` for every width from 1 to 32 bytes, including a second key at a non-zero offset.
TEST(ColumnsHashingPreparedKeys, OrderedBatchOfEveryWidthMatchesPerRowPacking)
{
    constexpr size_t begin = 5;
    constexpr size_t end = 300;
    for (size_t width = 1; width <= 32; ++width)
    {
        std::vector<size_t> widths{width};
        if (width < 32)
            widths.push_back(32 - width);
        const FixedWidthKeyColumns keys("FixedString(" + std::to_string(width) + ")", widths, /*nullable=*/ false, end + 10);
        SCOPED_TRACE(keys.name);
        PaddedPODArray<UInt256> packed;
        packFixedBatchOrdered<UInt256>(keys.sizes.size(), keys.columns, keys.sizes, 0, packed, begin, end);
        ASSERT_EQ(packed.size(), end - begin);
        for (size_t row = begin; row < end; ++row)
            ASSERT_EQ(packed[row - begin], keys.expected<UInt256>(row)) << "row " << row;
    }
}

namespace
{

/// Forward, look-ahead, and sparse reads hold at most one chunk matching `estimatePreparedKeysMemory`; reading behind the chunk packs the whole block once.
template <typename State, typename Key>
void checkChunkedState(const FixedWidthKeyColumns & keys)
{
    static_assert(State::packs_in_chunks);
    SCOPED_TRACE(keys.name);
    ASSERT_TRUE(State::useOrderedPreparedKeys(keys.sizes));
    ASSERT_FALSE(State::packedKeysOrder(keys.sizes));
    const size_t chunk_rows = ColumnsHashing::maxBytesInKeyChunk() / sizeof(Key);
    ASSERT_GT(keys.rows, 2 * chunk_rows);
    Arena arena;

    for (const auto & [order_name, order] : askOrders(keys.rows))
    {
        SCOPED_TRACE(order_name);
        State state(keys.columns, keys.sizes, nullptr);
        ASSERT_EQ(state.prepared_keys.capacity(), 0);
        bool read_behind = false;
        for (const size_t row : order)
        {
            read_behind |= state.prepared_keys.capacity() && row < state.prepared_keys_begin;
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
            if (read_behind)
            {
                ASSERT_EQ(state.prepared_keys_begin, 0) << "row " << row;
                ASSERT_EQ(state.prepared_keys.size(), keys.rows) << "row " << row;
            }
            else
                ASSERT_LE(state.prepared_keys.size(), chunk_rows) << "row " << row;
        }
        ASSERT_EQ(read_behind, order_name == "descending" || order_name == "random");
        if (!read_behind)
            ASSERT_EQ(state.prepared_keys.allocated_bytes(), State::estimatePreparedKeysMemory(keys.rows, keys.sizes));
        if (order_name == "look-ahead")
            ASSERT_EQ(state.prepared_keys_begin + state.prepared_keys.size(), keys.rows);
    }
}

/// Chunks start up to 32 rows before the asked row and double from 256 rows to `maxBytesInKeyChunk() / sizeof(Key)` without reallocating.
template <typename State, typename Key>
void checkChunkPolicy(const FixedWidthKeyColumns & keys)
{
    SCOPED_TRACE(keys.name);
    const size_t chunk_rows = ColumnsHashing::maxBytesInKeyChunk() / sizeof(Key);
    const size_t min_rows = ColumnsHashing::min_rows_to_batch_pack_sub_range;
    Arena arena;

    {
        State state(keys.columns, keys.sizes, nullptr);
        ASSERT_EQ(state.getKeyHolder(0, arena), keys.template expected<Key>(0));
        ASSERT_EQ(state.prepared_keys_begin, 0);
        ASSERT_EQ(state.prepared_keys.size(), min_rows);
        const size_t allocated = state.prepared_keys.allocated_bytes();
        ASSERT_EQ(allocated, State::estimatePreparedKeysMemory(keys.rows, keys.sizes));
        const auto * buffer = state.prepared_keys.data();

        size_t expected_begin = 0;
        size_t expected_rows = min_rows;
        for (size_t row = 1; row < keys.rows; ++row)
        {
            const bool past_chunk = row >= expected_begin + expected_rows;
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
            if (past_chunk)
            {
                expected_begin = row - 32;
                expected_rows = std::min(chunk_rows, 2 * expected_rows);
                ASSERT_EQ(state.prepared_keys_begin, expected_begin) << "row " << row;
                ASSERT_EQ(state.prepared_keys.size(), std::min(expected_rows, keys.rows - expected_begin)) << "row " << row;
            }
            ASSERT_EQ(state.prepared_keys.allocated_bytes(), allocated) << "row " << row;
            ASSERT_EQ(state.prepared_keys.data(), buffer) << "row " << row;
        }
        ASSERT_EQ(expected_rows, chunk_rows);
    }

    {
        constexpr size_t first_row = 5000;
        State state(keys.columns, keys.sizes, nullptr);
        ASSERT_EQ(state.getKeyHolder(first_row, arena), keys.template expected<Key>(first_row));
        ASSERT_EQ(state.prepared_keys_begin, first_row - 32);
        ASSERT_EQ(state.prepared_keys.size(), min_rows);

        ASSERT_EQ(state.getKeyHolder(10, arena), keys.template expected<Key>(10));
        ASSERT_EQ(state.prepared_keys_begin, 0);
        ASSERT_EQ(state.prepared_keys.size(), keys.rows);
        const auto * buffer = state.prepared_keys.data();
        for (const auto & [order_name, order] : askOrders(keys.rows))
        {
            SCOPED_TRACE(order_name);
            for (const size_t row : order)
            {
                ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
                ASSERT_EQ(state.prepared_keys.data(), buffer) << "row " << row;
                ASSERT_EQ(state.prepared_keys.size(), keys.rows) << "row " << row;
            }
        }
    }
}

template <typename State, typename Key>
void checkChunks(const std::vector<size_t> & widths, bool nullable, const std::string & name)
{
    const FixedWidthKeyColumns keys(name, widths, nullable, 3 * ColumnsHashing::maxBytesInKeyChunk() / sizeof(Key) + 100);
    checkChunkedState<State, Key>(keys);
    checkChunkPolicy<State, Key>(keys);
}

/// `SparseState` packs per row when `skips_rows` is set, except nullable power-of-two widths without `asks_few_rows` (`packs_block`).
template <typename State, typename Key>
void checkSparseState(const FixedWidthKeyColumns & keys, bool packs_block)
{
    using Sparse = ColumnsHashing::SparseState<State>;
    static_assert(!std::is_same_v<Sparse, State>);
    SCOPED_TRACE(keys.name);
    Arena arena;
    Sparse state(keys.columns, keys.sizes, nullptr, {.skips_rows = true});
    ASSERT_EQ(state.prepared_keys.size(), packs_block ? keys.rows : 0);
    for (size_t row = 0; row < keys.rows; row += 3)
        ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
    if (!packs_block)
        ASSERT_EQ(state.prepared_keys.capacity(), 0);

    Sparse few(keys.columns, keys.sizes, nullptr, {.skips_rows = true, .asks_few_rows = true});
    for (size_t row = 0; row < keys.rows; row += 7)
        ASSERT_EQ(few.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
    ASSERT_EQ(few.prepared_keys.capacity(), 0);
}

}

TEST(ColumnsHashingPreparedKeys, NullableKeys256ArePackedInChunks)
{
    checkChunks<NullableWholeBlockState256, UInt256>({4, 8, 8}, /*nullable=*/ true, "Nullable(UInt32), UInt64, UInt64");
}

/// Whole-block `keys256` packs in chunks in clause order, while its `SubRangeState` packs power-of-two widths per row.
TEST(ColumnsHashingPreparedKeys, Keys256ArePackedInChunks)
{
    {
        const KeyColumns keys(3);
        UnpreparedState state(keys.columns, keys.sizes, nullptr);
        EXPECT_TRUE(WholeBlockState256::useOrderedPreparedKeys(keys.sizes));
        EXPECT_FALSE(UnpreparedState::useOrderedPreparedKeys(keys.sizes));
        EXPECT_FALSE(UnpreparedState::usePreparedKeys(keys.sizes));
        EXPECT_TRUE(state.prepared_keys.empty());
        EXPECT_FALSE(state.covers_sub_range);
    }

    checkChunks<WholeBlockState256, UInt256>({4, 8, 8}, /*nullable=*/false, "UInt32, UInt64, UInt64");
    checkChunks<WholeBlockState256, UInt256>({32}, /*nullable=*/false, "UInt256");

    const FixedWidthKeyColumns keys("UInt32, UInt64, UInt64", {4, 8, 8}, /*nullable=*/false, 100);
    for (size_t row = 0; row < keys.rows; ++row)
        ASSERT_NE(keys.expected<UInt256>(row), packFixedLongestFirst<UInt256>(row, keys.sizes.size(), keys.columns, keys.sizes));
}

TEST(ColumnsHashingPreparedKeys, KeysArePackedInChunksWhenRowsAreSkipped)
{
    auto check = [&]<typename State, typename Key>(const FixedWidthKeyColumns & keys)
    {
        static_assert(State::packs_in_chunks);
        SCOPED_TRACE(keys.name);
        Arena arena;
        State state(keys.columns, keys.sizes, nullptr, {.skips_rows = true});
        for (size_t row = 0; row < keys.rows; row += 3)
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
        ASSERT_GT(state.prepared_keys.size(), 0);
    };

    check.template operator()<WholeBlockState256, UInt256>({"UInt64, UInt64, UInt64", {8, 8, 8}, /*nullable=*/ false, num_long_rows});
    check.template operator()<NullableWholeBlockState256, UInt256>(
        {"Nullable(UInt32), UInt64, UInt64", {4, 8, 8}, /*nullable=*/ true, num_long_rows});
}

/// No chunk holds a row past the end of the rows the state is built for, and a row there is packed on its own.
TEST(ColumnsHashingPreparedKeys, ChunksEndAtTheEndOfTheAskedRows)
{
    const FixedWidthKeyColumns keys("UInt64, UInt64, UInt64", {8, 8, 8}, /*nullable=*/ false, num_long_rows);
    constexpr size_t end = 1000;
    Arena arena;
    WholeBlockState256 state(keys.columns, keys.sizes, nullptr, {.end = end});
    for (size_t row = 0; row < end; ++row)
    {
        ASSERT_EQ(state.getKeyHolder(row, arena), keys.expected<UInt256>(row)) << "row " << row;
        ASSERT_LE(state.prepared_keys_begin + state.prepared_keys.size(), end) << "row " << row;
    }
    ASSERT_EQ(state.getKeyHolder(end, arena), keys.expected<UInt256>(end));
    ASSERT_LE(state.prepared_keys_begin + state.prepared_keys.size(), end);
}

TEST(ColumnsHashingPreparedKeys, KeysAreNotPackedInChunksForFewAskedRows)
{
    auto check = [&]<typename State, typename Key>(const FixedWidthKeyColumns & keys)
    {
        static_assert(State::packs_in_chunks);
        SCOPED_TRACE(keys.name);
        Arena arena;
        State state(keys.columns, keys.sizes, nullptr, {.skips_rows = true, .asks_few_rows = true});
        for (size_t row = 0; row < keys.rows; row += 7)
            ASSERT_EQ(state.getKeyHolder(row, arena), keys.template expected<Key>(row)) << "row " << row;
        ASSERT_EQ(state.prepared_keys.capacity(), 0);
    };

    check.template operator()<WholeBlockState256, UInt256>({"UInt64, UInt64, UInt64", {8, 8, 8}, /*nullable=*/ false, num_long_rows});
    check.template operator()<NullableWholeBlockState256, UInt256>(
        {"Nullable(UInt32), UInt64, UInt64", {4, 8, 8}, /*nullable=*/ true, num_long_rows});
}

/// `ChunkedState` matches the layout of its whole-block 16-byte state and holds at most one chunk on ascending reads.
TEST(ColumnsHashingPreparedKeys, ChunkedStateHasTheKeysOfTheWholeBlockState)
{
    auto check = [&]<typename State, typename Key>(const FixedWidthKeyColumns & keys)
    {
        using Chunked = ColumnsHashing::ChunkedState<State>;
        static_assert(Chunked::packs_in_chunks && !State::packs_in_chunks);
        static_assert(std::is_same_v<ColumnsHashing::SparseState<Chunked>, State>);
        SCOPED_TRACE(keys.name);
        Arena arena;
        State whole(keys.columns, keys.sizes, nullptr);
        for (const auto & [order_name, order] : askOrders(keys.rows))
        {
            SCOPED_TRACE(order_name);
            Chunked state(keys.columns, keys.sizes, nullptr);
            for (const size_t row : order)
                ASSERT_EQ(state.getKeyHolder(row, arena), whole.getKeyHolder(row, arena)) << "row " << row;
            if (order_name == "ascending")
                ASSERT_LE(state.prepared_keys.size(), ColumnsHashing::maxBytesInKeyChunk() / sizeof(Key));
        }

        Chunked few(keys.columns, keys.sizes, nullptr, {.skips_rows = true, .asks_few_rows = true});
        for (size_t row = 0; row < keys.rows; row += 7)
            ASSERT_EQ(few.getKeyHolder(row, arena), whole.getKeyHolder(row, arena)) << "row " << row;
        ASSERT_EQ(few.prepared_keys.capacity(), 0);
    };

    const size_t rows = 3 * ColumnsHashing::maxBytesInKeyChunk() / sizeof(UInt128) + 100;
    check.template operator()<WholeBlockState, UInt128>({"UInt32, UInt64", {4, 8}, /*nullable=*/ false, rows});
    check.template operator()<WholeBlockState, UInt128>({"FixedString(3), UInt8", {3, 1}, /*nullable=*/ false, rows});
    check.template operator()<NullableWholeBlockState128, UInt128>({"Nullable(UInt32), UInt64", {4, 8}, /*nullable=*/ true, rows});

    static_assert(std::is_same_v<ColumnsHashing::ChunkedState<WholeBlockState64>, WholeBlockState64>);
    static_assert(std::is_same_v<ColumnsHashing::ChunkedState<WholeBlockState256>, WholeBlockState256>);
}

TEST(ColumnsHashingPreparedKeys, StateForAskedRows)
{
    const size_t large = getL2CacheSize() / sizeof(UInt128) + 1;
    ASSERT_TRUE(ColumnsHashing::keysOutgrowCache<WholeBlockState>(large));
    const size_t small = 1000;
    ASSERT_FALSE(ColumnsHashing::keysOutgrowCache<WholeBlockState>(small));

    const auto picked = [&]<typename State>(size_t rows, bool skips_rows, size_t asked_rows)
    {
        return ColumnsHashing::withStateForAskedRows<State>(
            rows,
            skips_rows,
            [&] { return asked_rows; },
            [&]<typename S>(bool asks_few_rows)
            {
                std::string name;
                if constexpr (std::is_same_v<S, State>)
                    name = "State";
                else if constexpr (std::is_same_v<S, ColumnsHashing::SparseState<State>>)
                    name = "SparseState";
                else if constexpr (std::is_same_v<S, ColumnsHashing::ChunkedState<State>>)
                    name = "ChunkedState";
                name += asks_few_rows ? ", few rows" : "";
                return name;
            });
    };

    EXPECT_EQ(picked.template operator()<WholeBlockState>(small, true, 0), "State");
    EXPECT_EQ(picked.template operator()<WholeBlockState>(large, false, 0), "ChunkedState");
    EXPECT_EQ(picked.template operator()<WholeBlockState>(large, true, large / 2), "ChunkedState");
    EXPECT_EQ(picked.template operator()<WholeBlockState>(large, true, large / 100), "ChunkedState, few rows");
    EXPECT_EQ(picked.template operator()<NullableWholeBlockState256>(small, true, small / 100), "SparseState, few rows");
    EXPECT_EQ(picked.template operator()<NullableWholeBlockState256>(small, true, small / 2), "State");
    EXPECT_EQ(picked.template operator()<NullableWholeBlockState256>(small, false, 0), "State");

    /// The asked rows are counted only for a state that reads the count.
    const auto counts = [&]<typename State>(size_t rows)
    {
        size_t calls = 0;
        ColumnsHashing::withStateForAskedRows<State>(
            rows, true, [&] { ++calls; return size_t{0}; }, [&]<typename S>(bool) {});
        return calls;
    };
    EXPECT_EQ(counts.template operator()<WholeBlockState>(small), 0);
    EXPECT_EQ(counts.template operator()<WholeBlockState>(large), 1);
    EXPECT_EQ(counts.template operator()<WholeBlockState64>(small), 0);
    EXPECT_EQ(counts.template operator()<NullableWholeBlockState256>(small), 1);
}

/// The sparse state of a state that packs in chunks is its sub-range variant; every other state is its own.
TEST(ColumnsHashingPreparedKeys, SparseStateTypes)
{
    using AggregationState256 = AggregationMethodKeysFixed<AggregatedDataWithKeys256>::State;
    using NullableAggregationState256 = AggregationMethodKeysFixed<AggregatedDataWithKeys256, true>::State;
    using NullableAggregationState128 = AggregationMethodKeysFixed<AggregatedDataWithKeys128, true>::State;
    using LowCardinalityState = AggregationMethodKeysFixed<AggregatedDataWithKeys256, false, true>::State;
    using HashedState = ColumnsHashing::HashMethodHashed<UInt128, void, true, false, true>;

    static_assert(std::is_same_v<ColumnsHashing::SparseState<WholeBlockState256>, ColumnsHashing::SubRangeState<WholeBlockState256>>);
    static_assert(std::is_same_v<ColumnsHashing::SparseState<AggregationState256>, ColumnsHashing::SubRangeState<AggregationState256>>);
    static_assert(std::is_same_v<ColumnsHashing::SparseState<WholeBlockState>, WholeBlockState>);
    static_assert(std::is_same_v<ColumnsHashing::SparseState<WholeBlockState64>, WholeBlockState64>);
    static_assert(
        std::is_same_v<ColumnsHashing::SparseState<NullableWholeBlockState256>, ColumnsHashing::SubRangeState<NullableWholeBlockState256>>);
    static_assert(std::is_same_v<
                  ColumnsHashing::SparseState<NullableAggregationState256>,
                  ColumnsHashing::SubRangeState<NullableAggregationState256>>);
    static_assert(std::is_same_v<ColumnsHashing::SparseState<NullableWholeBlockState128>, NullableWholeBlockState128>);
    static_assert(std::is_same_v<ColumnsHashing::SparseState<NullableAggregationState128>, NullableAggregationState128>);
    static_assert(std::is_same_v<ColumnsHashing::SparseState<LowCardinalityState>, LowCardinalityState>);
    static_assert(std::is_same_v<ColumnsHashing::SparseState<HashedState>, HashedState>);

    checkSparseState<WholeBlockState256, UInt256>({"UInt64, UInt64, UInt64", {8, 8, 8}, false, num_long_rows}, false);
    checkSparseState<WholeBlockState256, UInt256>({"FixedString(20), UInt16", {20, 2}, false, num_long_rows}, false);
    checkSparseState<NullableWholeBlockState256, UInt256>({"Nullable(FixedString(20)), UInt16", {20, 2}, true, num_long_rows}, false);
    checkSparseState<NullableWholeBlockState256, UInt256>({"Nullable(UInt32), UInt64, UInt64", {4, 8, 8}, true, num_long_rows}, true);
}

TEST(ColumnsHashingPreparedKeys, PreparedKeysForRange)
{
    const size_t rows = 2 * ColumnsHashing::maxBytesInKeyChunk() / sizeof(UInt256) + 500;
    const FixedWidthKeyColumns keys256("UInt32, UInt64, UInt64", {4, 8, 8}, /*nullable=*/false, rows);
    WholeBlockState256 chunked(keys256.columns, keys256.sizes, nullptr);
    ASSERT_EQ(chunked.prepared_keys.size(), 0);

    for (size_t first = 0; first < rows; first += 4089)
    {
        const size_t size = std::min<size_t>(4089, rows - first);
        const UInt256 * packed = chunked.preparedKeysForRange(first, size);
        ASSERT_NE(packed, nullptr);
        ASSERT_EQ(chunked.prepared_keys.size(), size);
        for (size_t i = 0; i < size; ++i)
            ASSERT_EQ(packed[i], keys256.expected<UInt256>(first + i)) << "row " << (first + i);
        if (size > 100)
            ASSERT_EQ(chunked.preparedKeysForRange(first + 50, 50), packed + 50);
    }
    ASSERT_EQ(chunked.preparedKeysForRange(rows - 1, 2), nullptr);

    WholeBlockState256 sparse256(keys256.columns, keys256.sizes, nullptr, {.skips_rows = true, .asks_few_rows = true});
    ASSERT_EQ(sparse256.preparedKeysForRange(0, 100), nullptr);
    ASSERT_EQ(sparse256.prepared_keys.capacity(), 0);
    for (size_t row = 0; row < rows; row += 17)
        ASSERT_EQ(sparse256.packRow(row), keys256.expected<UInt256>(row));

    const FixedWidthKeyColumns keys_other("FixedString(3), UInt8", {3, 1}, /*nullable=*/false, 1000);
    WholeBlockState whole_other(keys_other.columns, keys_other.sizes, nullptr);
    const UInt128 * packed_other = whole_other.preparedKeysForRange(100, 200);
    ASSERT_NE(packed_other, nullptr);
    for (size_t i = 0; i < 200; ++i)
        ASSERT_EQ(packed_other[i], keys_other.expected<UInt128>(100 + i));

    WholeBlockState skipped_other(keys_other.columns, keys_other.sizes, nullptr, {.skips_rows = true});
    ASSERT_EQ(skipped_other.preparedKeysForRange(0, 100), nullptr);
    for (size_t row = 0; row < 1000; row += 11)
        ASSERT_EQ(skipped_other.packRow(row), keys_other.expected<UInt128>(row));
}

namespace
{

using SplitMethod = AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128Split>;
using SplitState = SplitMethod::State;
using SplitRangeState = ColumnsHashing::SubRangeState<SplitState>;
using SplitKey = SplitMethod::Key;

static_assert(!std::is_same_v<SplitRangeState, SplitState>);

/// Columns of one key set of the split method, with the nested columns and the null maps that the 256-bit packer reads.
struct SplitKeyColumns
{
    Columns holders;
    ColumnRawPtrs columns;
    ColumnRawPtrs nested;
    std::vector<const UInt8 *> null_maps;
    Sizes sizes;

    /// Adds a key column of `rows` values `value(row)`, `Nullable` if `is_null` is given, NULL where it returns true.
    template <typename Column, typename Value, typename IsNull = std::nullptr_t>
    void add(size_t rows, Value && value, IsNull && is_null = nullptr)
    {
        auto column = Column::create();
        column->getData().resize(rows);
        for (size_t row = 0; row < rows; ++row)
            column->getData()[row] = static_cast<typename Column::ValueType>(value(row));
        nested.push_back(column.get());
        sizes.push_back(sizeof(typename Column::ValueType));

        if constexpr (std::is_same_v<std::decay_t<IsNull>, std::nullptr_t>)
        {
            null_maps.push_back(nullptr);
            holders.emplace_back(std::move(column));
        }
        else
        {
            auto nulls = ColumnUInt8::create();
            nulls->getData().resize(rows);
            for (size_t row = 0; row < rows; ++row)
                nulls->getData()[row] = is_null(row);
            auto nullable = ColumnNullable::create(std::move(column), std::move(nulls));
            null_maps.push_back(nullable->getNullMapData().data());
            holders.emplace_back(std::move(nullable));
        }
        columns.push_back(holders.back().get());
    }

    /// The `nullable_keys256` key of a row: the null bitmap in 4 bytes, then the values of the keys that are not NULL.
    [[nodiscard]] UInt256 packed(size_t row) const
    {
        KeysNullMap<UInt256> bitmap{};
        for (size_t key = 0; key < null_maps.size(); ++key)
            if (null_maps[key] && null_maps[key][row])
                bitmap[key / 8] |= static_cast<UInt8>(1u << (key % 8));
        return packFixed<UInt256>(row, sizes.size(), getFixedColumnsData<sizeof(UInt256)>(nested, sizes).data(), sizes, bitmap);
    }
};

constexpr size_t num_split_rows = 3 * min_batched_rows;

/// The key sets of the split method: values with high bits set, negative values and NULLs, a 15-byte set, a single
/// 16-byte key whose value 2^120 has the bytes of its NULL, and 8 keys whose null bitmap takes the whole last byte.
std::vector<SplitKeyColumns> splitKeySets()
{
    std::vector<SplitKeyColumns> sets(4);
    const size_t rows = num_split_rows;

    sets[0].add<ColumnInt64>(rows, [](size_t row) { return static_cast<Int64>(row % 50) - 25; }, [](size_t row) { return row % 3 == 0; });
    sets[0].add<ColumnInt64>(rows, [](size_t row) { return row % 2 ? -static_cast<Int64>(row) : static_cast<Int64>(row << 40) + 5; });

    sets[1].add<ColumnInt64>(rows, [](size_t row) { return static_cast<Int64>(row) << 33; }, [](size_t row) { return row % 4 == 1; });
    sets[1].add<ColumnInt32>(rows, [](size_t row) { return -static_cast<Int32>(row % 7); });
    sets[1].add<ColumnInt16>(rows, [](size_t row) { return static_cast<Int16>(row % 11); });
    sets[1].add<ColumnUInt8>(rows, [](size_t row) { return row % 256; });

    sets[2].add<ColumnInt128>(
        rows, [](size_t row) { return row % 5 == 0 ? Int128(1) << 120 : (Int128(row) << 64) - Int128(row % 3); }, [](size_t row) { return row % 5 == 1; });

    for (size_t key = 0; key < 8; ++key)
        sets[3].add<ColumnUInt16>(rows, [key](size_t row) { return row * (key + 1); }, [key](size_t row) { return (row >> key) % 4 == 1; });

    return sets;
}

}

/// The hash of every key of the split method is the `UInt256HashCRC32` of its `nullable_keys256` key, and two rows
/// have equal keys exactly when their `nullable_keys256` keys are equal, for the state of the whole block and for
/// sub-ranges on both sides of the threshold of `min_rows_to_batch_pack_sub_range`. So a two-level table of either
/// method stores a key in the same bucket, and servers of the two methods merge each other's two-level blocks.
TEST(ColumnsHashingPreparedKeys, NullableSplitKeysHashAndBucketAsPackedKeys)
{
    for (const auto & keys : splitKeySets())
    {
        SCOPED_TRACE(std::to_string(keys.sizes.size()) + " keys");
        Arena arena;

        std::vector<SplitKey> split_keys;
        std::vector<UInt256> packed_keys;
        size_t keys_with_null = 0;

        const SplitState whole_block(keys.columns, keys.sizes, nullptr);
        for (size_t row = 0; row < num_split_rows; ++row)
        {
            split_keys.push_back(whole_block.getKeyHolder(row, arena));
            packed_keys.push_back(keys.packed(row));
            keys_with_null += split_keys.back().has_null;

            const size_t hash = NullableKeys256CompatibleHash::hashOf(split_keys.back().narrow, split_keys.back().has_null);
            ASSERT_EQ(hash, UInt256HashCRC32{}(packed_keys.back())) << "row " << row;
            ASSERT_EQ(AggregatedDataWithNullableKeys128SplitTwoLevel::getBucketFromHash(hash),
                AggregatedDataWithKeys256TwoLevel::getBucketFromHash(UInt256HashCRC32{}(packed_keys.back()))) << "row " << row;
        }
        ASSERT_GT(keys_with_null, 0);
        ASSERT_LT(keys_with_null, num_split_rows);

        for (size_t lhs = 0; lhs < num_split_rows; ++lhs)
            for (size_t rhs = lhs + 1; rhs < num_split_rows; ++rhs)
                ASSERT_EQ(split_keys[lhs] == split_keys[rhs], packed_keys[lhs] == packed_keys[rhs]) << "rows " << lhs << ", " << rhs;

        for (const auto & [begin, end] : {std::pair<size_t, size_t>{10, 10 + min_batched_rows - 1}, std::pair<size_t, size_t>{100, 100 + 2 * min_batched_rows}})
        {
            const SplitRangeState ranged(keys.columns, keys.sizes, nullptr, {begin, end});
            for (size_t row : {size_t{0}, begin, (begin + end) / 2, end - 1, end, num_split_rows - 1})
                ASSERT_TRUE(ranged.getKeyHolder(row, arena) == split_keys[row]) << "range " << begin << ".." << end << " row " << row;
        }

        AggregatedDataWithNullableKeys128Split data;
        for (const auto & key : split_keys)
        {
            AggregatedDataWithNullableKeys128Split::LookupResult it;
            bool inserted = false;
            data.emplace(key, it, inserted);
        }
        ASSERT_GT(data.getBufferSizeInBytes(), 2 * AggregatedDataWithNullableKeys128Split::initial_buffer_bytes);

        const auto two_level = std::make_unique<AggregatedDataWithNullableKeys128SplitTwoLevel>(data);
        ASSERT_EQ(two_level->size(), data.size());
        for (size_t row = 0; row < num_split_rows; ++row)
        {
            const size_t bucket = AggregatedDataWithKeys256TwoLevel::getBucketFromHash(UInt256HashCRC32{}(packed_keys[row]));
            ASSERT_TRUE(two_level->impls[bucket].find(split_keys[row]) != nullptr) << "row " << row;
        }
    }
}

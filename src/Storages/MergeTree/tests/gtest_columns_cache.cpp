#include <gtest/gtest.h>

#include <algorithm>
#include <optional>
#include <thread>

#include "config.h"

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/IMemoryReleasableCache.h>
#include <Common/MemoryTracker.h>
#include <Storages/MergeTree/ColumnsCache.h>

namespace CurrentMetrics
{
    extern const Metric ColumnsCacheBytes;
    extern const Metric ColumnsCacheEntries;
}

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

constexpr size_t ROWS_PER_MARK = 100;

struct TestColumn
{
    UUID table_uuid;
    String part;
    String column;
    UInt128 identity;

    TestColumn(const UUID & table_uuid_, const String & part_, const String & column_, UInt64 schema_identity = 0)
        : table_uuid(table_uuid_), part(part_), column(column_)
        , identity(getColumnsCacheColumnIdentity(table_uuid_, part_, column_, schema_identity))
    {
    }
};

/// An entry of the granules [first_mark, end_mark) of a stripe, filled with the mark numbers.
ColumnsCache::MappedPtr makeEntry(const TestColumn & c, size_t stripe, size_t first_mark, size_t end_mark)
{
    auto column = ColumnUInt64::create();
    for (size_t mark = first_mark; mark < end_mark; ++mark)
        column->getData().resize_fill(column->size() + ROWS_PER_MARK, mark);

    auto entry = std::make_shared<ColumnsCacheEntry>();
    entry->column = std::move(column);
    entry->table_uuid = c.table_uuid;
    entry->part_name = c.part;
    entry->column_name = c.column;
    entry->first_mark = first_mark;
    entry->end_mark = end_mark;
    entry->row_begin = first_mark * ROWS_PER_MARK;
    entry->rows = (end_mark - first_mark) * ROWS_PER_MARK;
    entry->key = ColumnsCacheKey{c.identity, stripe};
    return entry;
}

/// The mark numbers in the rows of the granules [first_mark, end_mark) of an entry made of `makeEntry` entries, one per
/// granule. Nothing if the entry does not hold all the granules.
std::vector<size_t> marksOfRows(const ColumnsCacheEntry & entry, size_t first_mark, size_t end_mark)
{
    std::vector<size_t> marks;
    const bool held = entry.forEachPieceOfRows(first_mark * ROWS_PER_MARK, (end_mark - first_mark) * ROWS_PER_MARK,
        [&](const ColumnPtr & column, size_t offset, size_t count)
        {
            for (size_t row = offset + 1; row < offset + count; row += ROWS_PER_MARK)
                marks.push_back(column->getUInt(row));
        });
    return held ? marks : std::vector<size_t>{};
}

/// The same entry with its rows in a `ColumnSparse`, as a read of a sparsely serialized column
/// of the part produces. Mark 0 is filled with zeroes, so the sparse form is not degenerate.
ColumnsCache::MappedPtr makeSparseEntry(const TestColumn & c, size_t stripe, size_t first_mark, size_t end_mark)
{
    auto entry = makeEntry(c, stripe, first_mark, end_mark);
    auto sparse = ColumnSparse::create(entry->column->cloneEmpty());
    sparse->insertRangeFrom(*entry->column, 0, entry->column->size());
    entry->column = std::move(sparse);
    return entry;
}

/// Writes entries of one stripe, and checks that the budget of the query is charged with what the write has added
/// to the cache: a column that takes the place of pieces with the same rows adds nothing.
void setAndCheckTheCharge(ColumnsCache & cache, const std::vector<ColumnsCache::MappedPtr> & entries, UInt64 generation)
{
    const size_t size_before = cache.sizeInBytes();
    const size_t charged = cache.setMany(entries, generation);
    const size_t size_after = cache.sizeInBytes();
    EXPECT_EQ(charged, size_after > size_before ? size_after - size_before : 0);
}

ColumnsCache::MappedPtr getOne(ColumnsCache & cache, const TestColumn & c, size_t stripe)
{
    auto entries = cache.getMany(c.identity, stripe, stripe + 1);
    return entries.at(0);
}

size_t countPresent(ColumnsCache & cache, const TestColumn & c, size_t first_stripe, size_t end_stripe)
{
    auto entries = cache.getMany(c.identity, first_stripe, end_stripe);
    return std::count_if(entries.begin(), entries.end(), [](const auto & e) { return e != nullptr; });
}

ColumnsCache makeCache(size_t max_size_in_bytes = 1 << 24)
{
    return ColumnsCache("LRU", CurrentMetrics::ColumnsCacheBytes, CurrentMetrics::ColumnsCacheEntries, max_size_in_bytes, /*max_count=*/ 0, /*size_ratio=*/ 0.5);
}

/// One shard of `SLRU`, which protects up to half of it.
ColumnsCache makeSLRUCache(size_t max_size_in_bytes)
{
    return ColumnsCache("SLRU", CurrentMetrics::ColumnsCacheBytes, CurrentMetrics::ColumnsCacheEntries, max_size_in_bytes, /*max_count=*/ 0, /*size_ratio=*/ 0.5);
}

/// Lowers the hard limit of `total_memory_tracker` to 1 byte, so that every tracked allocation exceeds it,
/// and restores it on destruction. For a thread without a `ThreadStatus`, whose every allocation goes to
/// `total_memory_tracker` at once. What the tracker holds is taken off it for the time of the limit, so that
/// an amount below zero does not leave room under the limit, and given back on destruction: the memory that
/// is still allocated stays accounted for the tests that follow. The other limits are not touched.
struct GlobalMemoryLimitOfOneByte
{
    const Int64 saved_hard_limit = total_memory_tracker.getHardLimit();
    const UInt64 saved_min_allocation_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
    const Int64 saved_amount = total_memory_tracker.get();

    GlobalMemoryLimitOfOneByte()
    {
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        total_memory_tracker.adjustWithUntrackedMemory(-saved_amount);
        total_memory_tracker.setHardLimit(1);
    }

    ~GlobalMemoryLimitOfOneByte()
    {
        total_memory_tracker.setHardLimit(saved_hard_limit);
        total_memory_tracker.adjustWithUntrackedMemory(saved_amount);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_allocation_to_throw);
    }

    /// With a sanitizer, `operator new` is the one of the sanitizer and is not tracked.
    static bool allocationsFail()
    {
        try
        {
            ::operator delete(::operator new(64));
        }
        catch (const Exception &)
        {
            return true;
        }
        return false;
    }
};

}

TEST(ColumnsCache, Stripes)
{
    /// 100 rows per mark: a stripe is 655 marks; clamped to 256.
    EXPECT_EQ(ColumnsCacheStripes(100).stripe_marks, 256u);
    /// 8192 rows per mark: 8 marks per stripe.
    EXPECT_EQ(ColumnsCacheStripes(8192).stripe_marks, 8u);
    /// Huge granules: one mark per stripe.
    EXPECT_EQ(ColumnsCacheStripes(500000).stripe_marks, 1u);

    ColumnsCacheStripes stripes(8192);
    EXPECT_EQ(stripes.stripeOf(0), 0u);
    EXPECT_EQ(stripes.stripeOf(7), 0u);
    EXPECT_EQ(stripes.stripeOf(8), 1u);
    EXPECT_EQ(stripes.firstMark(3), 24u);
    EXPECT_EQ(stripes.endMark(12, 100), 100u);
}

TEST(ColumnsCache, SetAndGetMany)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    /// Stripes 0, 1 and 3 are written; 2 is not.
    std::vector<ColumnsCache::MappedPtr> entries;
    for (size_t stripe : {0, 1, 3})
        entries.push_back(makeEntry(c, stripe, stripe * 8, stripe * 8 + 8));
    EXPECT_GT(cache.setMany(entries, generation), 0u);

    auto found = cache.getMany(c.identity, 0, 5);
    ASSERT_EQ(found.size(), 5u);
    EXPECT_TRUE(found[0] && found[1] && found[3]);
    EXPECT_FALSE(found[2] || found[4]);
    EXPECT_EQ(found[3]->key.stripe, 3u);
    EXPECT_EQ(cache.count(), 3u);

    /// Another column of the same part does not find them.
    TestColumn other(c.table_uuid, "part_1", "other");
    EXPECT_EQ(countPresent(cache, other, 0, 5), 0u);
}

TEST(ColumnsCache, PartialStripesAreMerged)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    /// The first read touched granules [2, 5) of stripe 0.
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 2, 5)}, generation), 0u);
    auto entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    EXPECT_TRUE(entry->coversMarks(2, 5));
    EXPECT_FALSE(entry->coversMarks(1, 5));

    /// A read within it adds nothing and is not charged.
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 3, 4)}, generation), 0u);
    EXPECT_EQ(cache.count(), 1u);

    /// An adjacent read on the right extends it.
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 5, 8)}, generation), 0u);
    entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    EXPECT_EQ(entry->first_mark, 2u);
    EXPECT_EQ(entry->end_mark, 8u);
    EXPECT_EQ(entry->rows, 6 * ROWS_PER_MARK);
    EXPECT_TRUE(entry->coversMarks(2, 8));
    EXPECT_EQ(marksOfRows(*entry, 4, 6), std::vector<size_t>({4, 5}));

    /// An overlapping read on the left extends it too, and the rows come out in order.
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 3)}, generation), 0u);
    entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    EXPECT_EQ(entry->first_mark, 0u);
    EXPECT_EQ(entry->end_mark, 8u);
    EXPECT_EQ(entry->rows, 8 * ROWS_PER_MARK);
    EXPECT_TRUE(entry->coversMarks(0, 8));
    EXPECT_EQ(marksOfRows(*entry, 0, 8), std::vector<size_t>({0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(cache.count(), 1u);
}

TEST(ColumnsCache, RunsOfStripeAreKeptAsPieces)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    /// Granules [0, 2) and then [6, 8) of stripe 0: both are kept, and the granules between them are not held.
    /// The rows are not copied: the pieces of the entry are the entries that the reads wrote.
    auto first = makeEntry(c, 0, 0, 2);
    auto second = makeEntry(c, 0, 6, 8);
    EXPECT_GT(cache.setMany({first}, generation), 0u);
    EXPECT_EQ(getOne(cache, c, 0).get(), first.get());
    /// The budget of the query is charged with what the write adds to the entry of the stripe, not with what it had.
    const size_t added_by_second = cache.setMany({second}, generation);
    auto entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    EXPECT_EQ(added_by_second, ColumnsCacheWeightFunction{}(*entry) - ColumnsCacheWeightFunction{}(*first));
    EXPECT_GT(added_by_second, second->column->allocatedBytes());
    ASSERT_TRUE(entry);
    EXPECT_EQ(cache.count(), 1u);
    EXPECT_FALSE(entry->column);
    ASSERT_EQ(entry->pieces.size(), 2u);
    EXPECT_EQ(entry->pieces[0].get(), first.get());
    EXPECT_EQ(entry->pieces[1].get(), second.get());
    EXPECT_EQ(entry->numRuns(), 2u);
    EXPECT_TRUE(entry->coversMarks(0, 2));
    EXPECT_TRUE(entry->coversMarks(6, 8));
    EXPECT_FALSE(entry->coversMarks(2, 3));
    EXPECT_FALSE(entry->coversMarks(1, 7));
    EXPECT_EQ(entry->first_mark, 0u);
    EXPECT_EQ(entry->end_mark, 8u);
    EXPECT_EQ(entry->rows, 4 * ROWS_PER_MARK);

    /// The pieces are memory of the entry: they are in its weight, and so in the size of the cache.
    EXPECT_EQ(ColumnsCacheWeightFunction{}(*entry),
        first->column->allocatedBytes() + second->column->allocatedBytes() + 2 * ColumnsCacheWeightFunction::PIECE_OVERHEAD
            + entry->pieces.capacity() * sizeof(ColumnsCache::MappedPtr) + ColumnsCacheWeightFunction::COLUMNS_CACHE_OVERHEAD);
    EXPECT_EQ(cache.sizeInBytes(), ColumnsCacheWeightFunction{}(*entry));

    /// The rows of a piece are found by their numbers in the part; rows of granules that are not held are not.
    EXPECT_EQ(marksOfRows(*entry, 0, 2), std::vector<size_t>({0, 1}));
    EXPECT_EQ(marksOfRows(*entry, 6, 7), std::vector<size_t>({6}));
    EXPECT_EQ(marksOfRows(*entry, 7, 8), std::vector<size_t>({7}));
    EXPECT_TRUE(marksOfRows(*entry, 1, 3).empty());
    EXPECT_TRUE(marksOfRows(*entry, 3, 4).empty());

    /// A granule it holds adds nothing and is not charged.
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 6, 7)}, generation), 0u);
    EXPECT_EQ(getOne(cache, c, 0).get(), entry.get());

    /// Several runs in one write: [2, 3) follows the piece [0, 2) without a gap, and [4, 5) is apart from the others.
    /// Granules of pieces that follow one another are held together.
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 4, 5), makeEntry(c, 0, 2, 3)}, generation), 0u);
    entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    EXPECT_EQ(entry->numRuns(), 4u);
    EXPECT_EQ(entry->pieces[0].get(), first.get());
    EXPECT_EQ(entry->pieces[3].get(), second.get());
    EXPECT_TRUE(entry->coversMarks(0, 3));
    EXPECT_TRUE(entry->coversMarks(4, 5));
    EXPECT_TRUE(entry->coversMarks(6, 8));
    EXPECT_FALSE(entry->coversMarks(0, 4));
    EXPECT_FALSE(entry->coversMarks(3, 5));
    EXPECT_EQ(marksOfRows(*entry, 0, 3), std::vector<size_t>({0, 1, 2}));
    EXPECT_EQ(marksOfRows(*entry, 1, 3), std::vector<size_t>({1, 2}));
    EXPECT_TRUE(marksOfRows(*entry, 2, 5).empty());
    EXPECT_EQ(cache.sizeInBytes(), ColumnsCacheWeightFunction{}(*entry));

    /// A run that has granules of the pieces: it replaces the pieces that it holds whole, [2, 3) and [4, 5), and gives
    /// the granules that the piece it overlaps, [0, 2), does not have. They are a copy: the entry of the reader stays
    /// as it is, and so does the piece [0, 2), which readers can hold.
    auto overlapping = makeEntry(c, 0, 1, 5);
    setAndCheckTheCharge(cache, {overlapping}, generation);
    entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    ASSERT_EQ(entry->numRuns(), 3u);
    EXPECT_EQ(entry->pieces[0].get(), first.get());
    EXPECT_NE(entry->pieces[1].get(), overlapping.get());
    EXPECT_EQ(entry->pieces[1]->first_mark, 2u);
    EXPECT_EQ(entry->pieces[1]->end_mark, 5u);
    EXPECT_EQ(entry->pieces[1]->column->size(), 3 * ROWS_PER_MARK);
    EXPECT_EQ(overlapping->column->size(), 4 * ROWS_PER_MARK);
    EXPECT_EQ(marksOfRows(*entry, 0, 5), std::vector<size_t>({0, 1, 2, 3, 4}));
    EXPECT_FALSE(entry->coversMarks(0, 6));
    EXPECT_EQ(entry->rows, 7 * ROWS_PER_MARK);
    EXPECT_EQ(cache.sizeInBytes(), ColumnsCacheWeightFunction{}(*entry));

    /// The granule that was missing makes the pieces the whole stripe. They stay pieces: the cache copies no rows.
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 5, 6)}, generation), 0u);
    entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    EXPECT_EQ(entry->numRuns(), 4u);
    EXPECT_TRUE(entry->coversMarks(0, 8));
    EXPECT_EQ(marksOfRows(*entry, 0, 8), std::vector<size_t>({0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(cache.sizeInBytes(), ColumnsCacheWeightFunction{}(*entry));

    /// A reader that has copied the rows of several pieces into one column writes it: it takes the place of these
    /// pieces, though it adds no granule.
    auto three_pieces = makeEntry(c, 0, 0, 6);
    setAndCheckTheCharge(cache, {three_pieces}, generation);
    entry = getOne(cache, c, 0);
    ASSERT_TRUE(entry);
    ASSERT_EQ(entry->numRuns(), 2u);
    EXPECT_EQ(entry->pieces[0].get(), three_pieces.get());
    EXPECT_EQ(entry->pieces[1].get(), second.get());
    EXPECT_EQ(marksOfRows(*entry, 0, 8), std::vector<size_t>({0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(cache.sizeInBytes(), ColumnsCacheWeightFunction{}(*entry));

    /// A column with the granules of one piece, or of a part of the pieces, has nothing for the cache.
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 6)}, generation), 0u);
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 6, 8)}, generation), 0u);
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 1, 7)}, generation), 0u);
    EXPECT_EQ(getOne(cache, c, 0).get(), entry.get());

    /// The granules of the whole stripe in one column.
    auto one_column = makeEntry(c, 0, 0, 8);
    setAndCheckTheCharge(cache, {one_column}, generation);
    EXPECT_EQ(getOne(cache, c, 0).get(), one_column.get());
    EXPECT_EQ(cache.count(), 1u);
    EXPECT_EQ(cache.sizeInBytes(), ColumnsCacheWeightFunction{}(*one_column));
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);
    EXPECT_EQ(getOne(cache, c, 0).get(), one_column.get());

    /// A read of a whole stripe is stored as it is, also over an entry of several pieces.
    EXPECT_GT(cache.setMany({makeEntry(c, 1, 8, 9)}, generation), 0u);
    EXPECT_GT(cache.setMany({makeEntry(c, 1, 12, 13)}, generation), 0u);
    EXPECT_EQ(getOne(cache, c, 1)->numRuns(), 2u);
    auto whole = makeEntry(c, 1, 8, 16);
    EXPECT_GT(cache.setMany({whole}, generation), 0u);
    EXPECT_EQ(getOne(cache, c, 1).get(), whole.get());
}

TEST(ColumnsCache, ConcurrentWritesOfStripeKeepTheGranulesOfBoth)
{
    /// Readers of different granules of one stripe write it at the same time. Here the write of another reader
    /// lands between the merge of a write with the entry of the cache and its insertion, which `setMany` does
    /// outside the locks: the write is merged again, with what that reader has stored, and does not replace it.
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    size_t staged = 0;
    ColumnsCache::MappedPtr entry_of_another_reader;
    cache.on_entries_staged_for_test = [&]
    {
        /// In the first pass of the write of the test: not in the write made here, and not in its next pass.
        ++staged;
        if (staged == 1)
            cache.setMany({entry_of_another_reader}, generation);
    };

    const auto held_marks = [&]
    {
        std::vector<size_t> marks;
        auto entry = getOne(cache, c, 0);
        for (size_t mark = 0; entry && mark < 8; ++mark)
            if (marksOfRows(*entry, mark, mark + 1) == std::vector<size_t>({mark}))
                marks.push_back(mark);
        return marks;
    };

    /// The cache has nothing of stripe 0. The stripe of the batch that nobody else writes is stored in the first pass.
    entry_of_another_reader = makeEntry(c, 0, 6, 8);
    auto whole = makeEntry(c, 1, 8, 16);
    std::vector<bool> resident;
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 2), whole}, generation, &resident), 0u);
    EXPECT_EQ(staged, 3u);
    EXPECT_EQ(resident, std::vector<bool>({true, true}));
    EXPECT_EQ(cache.count(), 2u);
    EXPECT_EQ(getOne(cache, c, 0)->numRuns(), 2u);
    EXPECT_EQ(held_marks(), std::vector<size_t>({0, 1, 6, 7}));
    EXPECT_EQ(getOne(cache, c, 1).get(), whole.get());

    /// The cache has an entry of the stripe, and the granules of the two writes are next to each other.
    staged = 0;
    entry_of_another_reader = makeEntry(c, 0, 4, 5);
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 3, 4)}, generation, &resident), 0u);
    EXPECT_EQ(staged, 3u);
    EXPECT_EQ(resident, std::vector<bool>({true}));
    EXPECT_EQ(getOne(cache, c, 0)->numRuns(), 4u);
    EXPECT_TRUE(getOne(cache, c, 0)->coversMarks(3, 5));
    EXPECT_EQ(held_marks(), std::vector<size_t>({0, 1, 3, 4, 6, 7}));

    /// The other reader writes the same granule: the write adds nothing to it, and the cache holds its granule.
    staged = 0;
    entry_of_another_reader = makeEntry(c, 0, 2, 3);
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 2, 3)}, generation, &resident), 0u);
    EXPECT_EQ(staged, 2u);
    EXPECT_EQ(resident, std::vector<bool>({true}));
    EXPECT_EQ(getOne(cache, c, 0)->numRuns(), 5u);
    EXPECT_EQ(held_marks(), std::vector<size_t>({0, 1, 2, 3, 4, 6, 7}));

    /// A reader that has the rows of several pieces in one column, and the other reader adds the last granule
    /// of the stripe: the column takes the place of the pieces in the entry that has that granule.
    staged = 0;
    entry_of_another_reader = makeEntry(c, 0, 5, 6);
    auto four_pieces = makeEntry(c, 0, 0, 4);
    cache.setMany({four_pieces}, generation, &resident);
    EXPECT_EQ(staged, 3u);
    EXPECT_EQ(resident, std::vector<bool>({true}));
    ASSERT_EQ(getOne(cache, c, 0)->numRuns(), 4u);
    EXPECT_EQ(getOne(cache, c, 0)->pieces[0].get(), four_pieces.get());
    EXPECT_EQ(getOne(cache, c, 0)->pieces[2].get(), entry_of_another_reader.get());
    EXPECT_TRUE(getOne(cache, c, 0)->coversMarks(0, 8));
    EXPECT_EQ(held_marks(), std::vector<size_t>({0, 1, 2, 3, 4, 5, 6, 7}));

    /// Both readers have the rows of the whole stripe in one column: the one that is stored first stays.
    staged = 0;
    entry_of_another_reader = makeEntry(c, 0, 0, 8);
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation, &resident), 0u);
    EXPECT_EQ(staged, 2u);
    EXPECT_EQ(resident, std::vector<bool>({true}));
    EXPECT_EQ(getOne(cache, c, 0).get(), entry_of_another_reader.get());
    EXPECT_EQ(held_marks(), std::vector<size_t>({0, 1, 2, 3, 4, 5, 6, 7}));

    cache.on_entries_staged_for_test = nullptr;
    EXPECT_EQ(cache.count(), 2u);
    EXPECT_EQ(cache.sizeInBytes(), ColumnsCacheWeightFunction{}(*getOne(cache, c, 0)) + ColumnsCacheWeightFunction{}(*whole));
}

TEST(ColumnsCache, RemovePartDropsOnlyItsEntries)
{
    auto cache = makeCache();
    const UUID table_uuid = UUIDHelpers::generateV4();
    TestColumn a1(table_uuid, "part_1", "a");
    TestColumn b1(table_uuid, "part_1", "b");
    TestColumn a2(table_uuid, "part_2", "a");
    const auto generation = cache.getInvalidationGeneration(table_uuid);

    for (size_t stripe = 0; stripe < 3; ++stripe)
        for (const auto * c : {&a1, &b1, &a2})
            EXPECT_GT(cache.setMany({makeEntry(*c, stripe, stripe * 8, stripe * 8 + 8)}, generation), 0u);
    ASSERT_EQ(cache.count(), 9u);

    cache.removePart(table_uuid, "part_1");
    EXPECT_EQ(cache.count(), 3u);
    EXPECT_EQ(countPresent(cache, a1, 0, 3), 0u);
    EXPECT_EQ(countPresent(cache, b1, 0, 3), 0u);
    EXPECT_EQ(countPresent(cache, a2, 0, 3), 3u);

    /// The stamp of the table is not advanced by removing a part: a reader that started before
    /// still writes.
    EXPECT_EQ(cache.getInvalidationGeneration(table_uuid), generation);
}

TEST(ColumnsCache, EvictedEntriesLeaveNoIndexBehind)
{
    /// Room for a few entries of 800 rows of UInt64 in every shard.
    auto cache = makeCache(ColumnsCache::numberOfShards(20000) * 20000);
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    for (size_t stripe = 0; stripe < 100; ++stripe)
        cache.setMany({makeEntry(c, stripe, stripe * 8, stripe * 8 + 8)}, generation);

    const size_t resident = cache.count();
    EXPECT_GT(resident, 0u);
    EXPECT_LT(resident, 100u);
    EXPECT_EQ(countPresent(cache, c, 0, 100), resident);

    /// Removing the part removes exactly what is left and nothing breaks on the evicted keys.
    cache.removePart(c.table_uuid, "part_1");
    EXPECT_EQ(cache.count(), 0u);
}

TEST(ColumnsCache, ClearAllIsStickyAgainstInFlightReaders)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");

    /// A reader captures the generation when it starts reading.
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    /// `SYSTEM DROP COLUMNS CACHE` happens while that reader is still running.
    cache.clearAll();

    /// The reader's deferred write must not resurrect entries after the drop.
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);
    EXPECT_EQ(countPresent(cache, c, 0, 1), 0u);

    /// A reader that starts after the drop caches normally again.
    const auto new_generation = cache.getInvalidationGeneration(c.table_uuid);
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 8)}, new_generation), 0u);
    EXPECT_EQ(countPresent(cache, c, 0, 1), 1u);
}

TEST(ColumnsCache, ClearAllAndRemoveTableGenerationsDoNotCancelOut)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    /// Both kinds of invalidation happen while a reader is in flight. Every stamp comes from
    /// a single monotonically increasing counter and the token is the later of the two, so no
    /// combination of bumps can bring it back to a previously observed value.
    cache.clearAll();
    cache.removeTable(c.table_uuid);
    EXPECT_NE(cache.getInvalidationGeneration(c.table_uuid), generation);

    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);
    EXPECT_EQ(countPresent(cache, c, 0, 1), 0u);
}

TEST(ColumnsCache, OversizedEntryRejected)
{
    /// Every shard holds 2 KiB: one granule of 100 rows of UInt64 fits, eight do not.
    auto cache = makeCache(ColumnsCache::numberOfShards(2048) * 2048);
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);
    EXPECT_EQ(countPresent(cache, c, 0, 1), 0u);

    EXPECT_GT(cache.setMany({makeEntry(c, 1, 8, 9)}, generation), 0u);
    EXPECT_EQ(countPresent(cache, c, 0, 2), 1u);
}

TEST(ColumnsCache, AdmissionIsAdjustedByBytes)
{
    /// One shard of 1 MiB and entries of about 128 KiB: 125 granules of 100 numbers, in an allocation rounded up
    /// to a power of two. The cache holds seven of them.
    const size_t cache_size = 1 << 20;
    const size_t marks_per_entry = 125;
    ASSERT_EQ(ColumnsCache::numberOfShards(cache_size), 1u);

    auto count_admitted = [](ColumnsCache & cache)
    {
        size_t admitted = 0;
        for (size_t i = 0; i < 10000; ++i)
            admitted += cache.shouldAdmit();
        return admitted;
    };

    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    auto write = [&](ColumnsCache & cache, size_t stripe, bool read)
    {
        const auto generation = cache.getInvalidationGeneration(c.table_uuid);
        EXPECT_GT(cache.setMany({makeEntry(c, stripe, stripe * marks_per_entry, (stripe + 1) * marks_per_entry)}, generation), 0u);
        if (read)
            EXPECT_TRUE(getOne(cache, c, stripe));
    };

    /// Entries that are read before they are evicted: whatever is evicted was used, and everything is admitted.
    {
        auto cache = makeCache(cache_size);
        for (size_t stripe = 0; stripe < 64; ++stripe)
            write(cache, stripe, true);
        EXPECT_EQ(count_admitted(cache), 10000u);
    }

    /// Entries that nothing reads: all but the last seven are evicted unused. They are far fewer than a window of
    /// entries, but several times the cache in bytes, so the admission probability is lowered: to 1/64 here.
    auto cache = makeCache(cache_size);
    for (size_t stripe = 0; stripe < 64; ++stripe)
        write(cache, stripe, false);
    EXPECT_LT(count_admitted(cache), 5000u);

    /// And it comes back when what is admitted is used.
    for (size_t stripe = 64; stripe < 256; ++stripe)
        write(cache, stripe, true);
    EXPECT_EQ(count_admitted(cache), 10000u);
}

TEST(ColumnsCache, RemoveTableInvalidatesEntriesAndInFlightWrites)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    TestColumn other(UUIDHelpers::generateV4(), "part_1", "col");

    const auto generation = cache.getInvalidationGeneration(c.table_uuid);
    const auto other_generation = cache.getInvalidationGeneration(other.table_uuid);
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);
    EXPECT_GT(cache.setMany({makeEntry(other, 0, 0, 8)}, other_generation), 0u);

    cache.removeTable(c.table_uuid);

    EXPECT_EQ(countPresent(cache, c, 0, 1), 0u);
    EXPECT_EQ(countPresent(cache, other, 0, 1), 1u);

    /// The deferred write of a reader that started before the invalidation is dropped.
    EXPECT_EQ(cache.setMany({makeEntry(c, 1, 8, 16)}, generation), 0u);
    /// The other table is not affected.
    EXPECT_GT(cache.setMany({makeEntry(other, 1, 8, 16)}, other_generation), 0u);
}

TEST(ColumnsCache, InvalidationLandingMidInsertRemovesTheStaleWrite)
{
    /// The invalidation tests above all invalidate before `setMany` runs, so the write is rejected
    /// by the first generation check under `index_mutex` and they say nothing about the recheck
    /// after the insertion. Here the invalidation lands in exactly the window that recheck exists
    /// for: the entries have passed the first check and are recorded in the index, and are not in
    /// the shards yet.
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    size_t staged = 0;
    cache.on_entries_staged_for_test = [&]
    {
        ++staged;
        cache.removeTable(c.table_uuid);
    };

    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8), makeEntry(c, 1, 8, 16)}, generation), 0u);
    EXPECT_EQ(staged, 1u);
    cache.on_entries_staged_for_test = nullptr;

    /// Neither entry stays resident, and nothing of the part is left in the index.
    EXPECT_EQ(countPresent(cache, c, 0, 2), 0u);
    EXPECT_EQ(cache.count(), 0u);
    EXPECT_FALSE(cache.containsPart(c.table_uuid, "part_1"));

    /// A reader that starts after the invalidation writes normally again.
    const auto new_generation = cache.getInvalidationGeneration(c.table_uuid);
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 8)}, new_generation), 0u);
    EXPECT_EQ(countPresent(cache, c, 0, 1), 1u);
}

TEST(ColumnsCache, ClearAllLandingMidInsertRemovesTheStaleWrite)
{
    /// The same window, invalidated by `SYSTEM DROP COLUMNS CACHE` instead of a metadata change:
    /// `clearAll` clears the shards before these entries reach them, so only the recheck can.
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    cache.on_entries_staged_for_test = [&] { cache.clearAll(); };
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);
    cache.on_entries_staged_for_test = nullptr;

    EXPECT_EQ(countPresent(cache, c, 0, 1), 0u);
    EXPECT_EQ(cache.count(), 0u);
    EXPECT_FALSE(cache.containsPart(c.table_uuid, "part_1"));
}

TEST(ColumnsCache, StaleWriteLeavesAFreshWriteOfTheSameKeyAlone)
{
    /// The same window again, but with a reader that starts after the drop and writes the very
    /// same key while the stale write is still on its way out. That reader is exactly the one
    /// that should repopulate the cache after `SYSTEM DROP COLUMNS CACHE`, so the stale cleanup
    /// has to take out the entries it inserted itself and not everything under their keys.
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    ColumnsCache::MappedPtr fresh;
    bool fired = false;
    cache.on_entries_inserted_for_test = [&]
    {
        /// The write of the post-drop reader is an ordinary `setMany`; it must not re-enter here.
        /// A flag and not resetting the hook: assigning to the `std::function` from inside its own
        /// call destroys the closure whose captures the rest of this body still uses.
        if (fired)
            return;
        fired = true;

        cache.clearAll();
        fresh = makeEntry(c, 0, 0, 8);
        EXPECT_GT(cache.setMany({fresh}, cache.getInvalidationGeneration(c.table_uuid)), 0u);
    };

    /// The stale write is rejected and charges nothing.
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);
    EXPECT_TRUE(fired);
    cache.on_entries_inserted_for_test = nullptr;

    /// The fresh entry is still there, and the index still knows about it.
    ASSERT_TRUE(fresh);
    EXPECT_EQ(cache.count(), 1u);
    EXPECT_EQ(getOne(cache, c, 0), fresh);
    EXPECT_TRUE(cache.containsPart(c.table_uuid, "part_1"));

    /// And the index entry is the real one: removing the part takes the fresh entry with it.
    cache.removePart(c.table_uuid, "part_1");
    EXPECT_EQ(cache.count(), 0u);
    EXPECT_FALSE(cache.containsPart(c.table_uuid, "part_1"));
}

TEST(ColumnsCache, PiecesOfDifferentRepresentationsAreKept)
{
    /// The copy a read accumulates for the cache is a clone of the column the read produced, so
    /// the same column of the same part reaches the cache as a `ColumnSparse` under one set of
    /// settings and as a full column under another. Each is a piece of the entry of the stripe
    /// as it is, and so is the part of one that the other does not have; the reader that serves
    /// the rows brings them to the representation of its result, see
    /// `IMergeTreeReader::serveRowsFromColumnsCacheEntry`.
    auto cache = makeCache();
    const auto expect_whole_stripe = [](const ColumnsCache::MappedPtr & entry, const std::vector<bool> & sparse_pieces)
    {
        ASSERT_TRUE(entry);
        EXPECT_EQ(entry->first_mark, 0u);
        EXPECT_EQ(entry->end_mark, 8u);
        EXPECT_EQ(marksOfRows(*entry, 0, 8), std::vector<size_t>({0, 1, 2, 3, 4, 5, 6, 7}));
        ASSERT_EQ(entry->pieces.size(), sparse_pieces.size());
        for (size_t i = 0; i < sparse_pieces.size(); ++i)
            EXPECT_EQ(entry->pieces[i]->column->isSparse(), sparse_pieces[i]);
    };

    /// A full run extended by a sparse one.
    TestColumn full_first(UUIDHelpers::generateV4(), "part_1", "col");
    const auto full_first_generation = cache.getInvalidationGeneration(full_first.table_uuid);
    EXPECT_GT(cache.setMany({makeEntry(full_first, 0, 0, 4)}, full_first_generation), 0u);
    EXPECT_GT(cache.setMany({makeSparseEntry(full_first, 0, 4, 8)}, full_first_generation), 0u);
    expect_whole_stripe(getOne(cache, full_first, 0), {false, true});

    /// And a sparse run extended by a full one that has some of its granules: the others are a copy.
    TestColumn sparse_first(UUIDHelpers::generateV4(), "part_1", "col");
    const auto sparse_first_generation = cache.getInvalidationGeneration(sparse_first.table_uuid);
    EXPECT_GT(cache.setMany({makeSparseEntry(sparse_first, 0, 0, 4)}, sparse_first_generation), 0u);
    EXPECT_GT(cache.setMany({makeEntry(sparse_first, 0, 2, 8)}, sparse_first_generation), 0u);
    expect_whole_stripe(getOne(cache, sparse_first, 0), {true, false});

    /// The run on the left of the resident one, sparse, with some granules of the resident one.
    TestColumn on_the_left(UUIDHelpers::generateV4(), "part_1", "col");
    const auto on_the_left_generation = cache.getInvalidationGeneration(on_the_left.table_uuid);
    EXPECT_GT(cache.setMany({makeEntry(on_the_left, 0, 4, 8)}, on_the_left_generation), 0u);
    EXPECT_GT(cache.setMany({makeSparseEntry(on_the_left, 0, 0, 6)}, on_the_left_generation), 0u);
    expect_whole_stripe(getOne(cache, on_the_left, 0), {true, false});
}

TEST(ColumnsCache, IndexIsErasedForAPartWhoseEntriesAreAllGone)
{
    /// The index of a part must not retain memory for entries the cache no longer holds: a bitmap
    /// sized by the highest stripe ever cached would keep a large allocation resident after a
    /// single cached tail granule of a large part was evicted.
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    /// One entry of a very high stripe, as a read of the tail of a large part writes.
    EXPECT_GT(cache.setMany({makeEntry(c, 1000000, 8000000, 8000008)}, generation), 0u);
    EXPECT_TRUE(cache.containsPart(c.table_uuid, "part_1"));

    cache.removePart(c.table_uuid, "part_1");
    EXPECT_FALSE(cache.containsPart(c.table_uuid, "part_1"));

    /// The same through ordinary eviction rather than an explicit removal: a cache that holds one
    /// entry at a time, filled with entries of ever higher stripes.
    auto small = makeCache(ColumnsCache::numberOfShards(8192) * 8192);
    TestColumn tail(UUIDHelpers::generateV4(), "part_2", "col");
    const auto tail_generation = small.getInvalidationGeneration(tail.table_uuid);
    for (size_t i = 0; i < 64; ++i)
    {
        const size_t stripe = 1000000 + i * 1000;
        small.setMany({makeEntry(tail, stripe, stripe * 8, stripe * 8 + 8)}, tail_generation);
    }
    /// Whatever is resident is in the index, and the index of the part goes away with it.
    EXPECT_EQ(small.containsPart(tail.table_uuid, "part_2"), small.count() > 0);
    small.removePart(tail.table_uuid, "part_2");
    EXPECT_EQ(small.count(), 0u);
    EXPECT_FALSE(small.containsPart(tail.table_uuid, "part_2"));
}

TEST(ColumnsCache, EntriesAreNotVisibleAcrossSchemaIdentities)
{
    auto cache = makeCache();
    const UUID table_uuid = UUIDHelpers::generateV4();
    TestColumn before(table_uuid, "part_1", "col", /*schema_identity=*/ 7);
    TestColumn after(table_uuid, "part_1", "col", /*schema_identity=*/ 8);
    const auto generation = cache.getInvalidationGeneration(table_uuid);

    EXPECT_GT(cache.setMany({makeEntry(before, 0, 0, 8)}, generation), 0u);

    /// The same reader repeating the read finds its entry.
    EXPECT_EQ(countPresent(cache, before, 0, 1), 1u);
    /// A reader with another schema identity does not.
    EXPECT_EQ(countPresent(cache, after, 0, 1), 0u);
}

TEST(ColumnsCache, DisabledCacheStillInvalidatesInFlightReaders)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");

    /// A reader that started while the cache was enabled holds a token.
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    /// The cache is disabled by a config reload, the table is altered, and the cache is
    /// enabled again before the reader gets to its deferred write. The invalidation happened
    /// while the cache was disabled, but it still has to reject that write.
    cache.setConfiguredMaxSizeInBytes(0);
    cache.removeTable(c.table_uuid);
    cache.setConfiguredMaxSizeInBytes(1 << 24);

    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 8)}, generation), 0u);

    /// A reader that starts after all of it can write again.
    const auto fresh_generation = cache.getInvalidationGeneration(c.table_uuid);
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 8)}, fresh_generation), 0u);
}

TEST(ColumnsCache, DisabledCacheDoesNotAccumulatePerTableInvalidationMetadata)
{
    auto cache = makeCache(0);

    /// A cache that admits nothing must not accumulate invalidation metadata for every table
    /// of the server: the invalidations are folded into the single cache-wide stamp,
    /// so every table observes the same one and no per-table entry is kept.
    const UUID first_table = UUIDHelpers::generateV4();
    const UUID second_table = UUIDHelpers::generateV4();
    cache.removeTable(first_table);
    cache.removeTable(second_table);

    EXPECT_EQ(cache.getInvalidationGeneration(first_table), cache.getInvalidationGeneration(second_table));
}

TEST(ColumnsCache, AutoResizeYieldsMemoryAndGrowsBack)
{
    auto cache = makeCache();
    cache.setAutoResizeSettings(/*free_memory_ratio=*/ 0.0, /*history_window_ms=*/ 0);
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    for (size_t stripe = 0; stripe < 100; ++stripe)
        EXPECT_GT(cache.setMany({makeEntry(c, stripe, stripe * 8, stripe * 8 + 8)}, generation), 0u);
    const size_t full_size = cache.sizeInBytes();
    ASSERT_EQ(cache.count(), 100u);

    /// The rest of the server uses all but a quarter of the limit: the cache shrinks to that
    /// quarter, whatever its configured size, and reports that the usage then fits.
    const size_t limit = 4 * full_size;
    const size_t others = 3 * full_size;
    EXPECT_TRUE(cache.autoResize(static_cast<Int64>(others + full_size), limit));
    EXPECT_EQ(cache.maxSizeInBytes(), full_size);

    /// The usage of the rest grows past what the limit leaves: entries are evicted. Whether that covers
    /// the excess is not checked here: the resize reports what is actually deallocated, and the weight of
    /// an entry, which decides how many are evicted, estimates the memory of its objects.
    cache.autoResize(static_cast<Int64>(limit - full_size / 2 + cache.sizeInBytes()), limit);
    EXPECT_LE(cache.sizeInBytes(), full_size / 2 + ColumnsCache::MAX_SHARDS * 16);
    EXPECT_LT(cache.count(), 100u);
    EXPECT_GT(cache.count(), 0u);

    /// Nothing else uses memory any more: the cache may grow back, but not beyond its
    /// configured size.
    EXPECT_TRUE(cache.autoResize(static_cast<Int64>(cache.sizeInBytes()), 100 << 20));
    EXPECT_EQ(cache.maxSizeInBytes(), 1u << 24);

    /// The usage of the rest exceeds the limit by itself: the cache gives up everything and
    /// reports that it is not enough.
    EXPECT_FALSE(cache.autoResize(static_cast<Int64>(2 * limit), limit));
    EXPECT_EQ(cache.count(), 0u);
}

TEST(ColumnsCache, AutoResizeDoesNotCountEntriesStillHeldAsReleased)
{
    auto cache = makeCache();
    cache.setAutoResizeSettings(/*free_memory_ratio=*/ 0.0, /*history_window_ms=*/ 0);
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    for (size_t stripe = 0; stripe < 100; ++stripe)
        EXPECT_GT(cache.setMany({makeEntry(c, stripe, stripe * 8, stripe * 8 + 8)}, generation), 0u);
    const size_t full_size = cache.sizeInBytes();
    ASSERT_EQ(cache.count(), 100u);

    /// A reader holds every entry, as `MergeTreeReaderWide` holds the result of `getMany` for its range,
    /// and a query shares the column of one of them.
    auto held = cache.getMany(c.identity, 0, 100);
    ASSERT_EQ(std::count(held.begin(), held.end(), nullptr), 0);
    ColumnPtr shared_column = held.at(0)->column;

    /// The usage without the cache reaches the limit: the cache gives up all its entries. That would
    /// be enough if they were released, but they are held, so nothing is released and the allocation
    /// over the limit must not be accepted.
    const size_t limit = 4 * full_size;
    EXPECT_FALSE(cache.autoResize(static_cast<Int64>(limit + full_size), limit));
    EXPECT_EQ(cache.count(), 0u);

    /// Once the reader is done, the entries are released, all but the shared column, which is parked
    /// and released once the query drops it.
    const size_t shared_column_bytes = shared_column->allocatedBytes();
    held.clear();
    EXPECT_FALSE(cache.autoResize(static_cast<Int64>(limit + shared_column_bytes / 2), limit));
    shared_column.reset();
    const bool fits_after_release = cache.autoResize(static_cast<Int64>(limit + shared_column_bytes / 2), limit);
#if USE_JEMALLOC
    EXPECT_TRUE(fits_after_release);
#else
    EXPECT_FALSE(fits_after_release);
#endif
}

TEST(ColumnsCache, AutoResizeCountsADictionarySharedByEntriesOnce)
{
    auto cache = makeCache();
    /// Half of the limit is kept free of the cache, so that the resizes below give up every entry.
    cache.setAutoResizeSettings(/*free_memory_ratio=*/ 0.5, /*history_window_ms=*/ 0);
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);
    const size_t rows = 8 * ROWS_PER_MARK;

    /// Fills the cache with two entries whose `LowCardinality` columns share one large dictionary, as
    /// the entries of a part do when its granules need no additional keys. Returns the bytes of the dictionary.
    const auto fill = [&]
    {
        auto column = DataTypeLowCardinality(make_intrusive<DataTypeString>()).createColumn();
        for (size_t i = 0; i < 20000; ++i)
            column->insert(fmt::format("a value of the dictionary that is not short, number {}", i));
        ColumnPtr full = std::move(column);
        const size_t dictionary_bytes = typeid_cast<const ColumnLowCardinality &>(*full).getDictionary().allocatedBytes();

        for (size_t stripe = 0; stripe < 2; ++stripe)
        {
            auto entry = makeEntry(c, stripe, 0, 8);
            entry->column = full->cut(stripe * rows, rows);
            EXPECT_GT(cache.setMany({entry}, generation), 0u);
        }
        const auto first = getOne(cache, c, 0);
        const auto second = getOne(cache, c, 1);
        EXPECT_EQ(typeid_cast<const ColumnLowCardinality &>(*first->column).getDictionaryPtr(),
            typeid_cast<const ColumnLowCardinality &>(*second->column).getDictionaryPtr());
        return dictionary_bytes;
    };

    /// The weight of the cache has the dictionary twice, the memory only once: evicting both entries
    /// must not cover an excess of one and a half dictionaries.
    const size_t dictionary_bytes = fill();
    ASSERT_GT(cache.sizeInBytes(), 2 * dictionary_bytes);
    const size_t limit = 4 * cache.sizeInBytes();
    EXPECT_FALSE(cache.autoResize(static_cast<Int64>(limit + dictionary_bytes * 3 / 2), limit));
    EXPECT_EQ(cache.count(), 0u);

    /// The dictionary is released with the last entry, which covers half of it.
    cache.setConfiguredMaxSizeInBytes(1 << 24);
    fill();
    const bool fits = cache.autoResize(static_cast<Int64>(limit + dictionary_bytes / 2), limit);
    EXPECT_EQ(cache.count(), 0u);
#if USE_JEMALLOC
    EXPECT_TRUE(fits);
#else
    EXPECT_FALSE(fits);
#endif
}

TEST(ColumnsCache, AutoResizeDoesNotCountANullablePayloadStillHeldAsReleased)
{
    auto cache = makeCache();
    cache.setAutoResizeSettings(/*free_memory_ratio=*/ 0.0, /*history_window_ms=*/ 0);
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    auto entry = makeEntry(c, 0, 0, 8);
    entry->column = makeNullable(entry->column);
    EXPECT_GT(cache.setMany({entry}, generation), 0u);
    entry.reset();

    /// A query keeps the payload of the cached `Nullable` column, as `assumeNotNull` does, but not the column itself.
    ColumnPtr payload = typeid_cast<const ColumnNullable &>(*getOne(cache, c, 0)->column).getNestedColumnPtr();
    const size_t payload_bytes = payload->allocatedBytes();

    /// Evicting the entry releases only the null map and the column objects, not the payload.
    const size_t limit = 4 * cache.sizeInBytes();
    EXPECT_FALSE(cache.autoResize(static_cast<Int64>(limit + payload_bytes / 2), limit));
    EXPECT_EQ(cache.count(), 0u);
}

TEST(ColumnsCache, AllocationOverTheLimitUnderTheMutexOfAShardDoesNotDeadlock)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);
    for (size_t stripe = 0; stripe < 100; ++stripe)
        EXPECT_GT(cache.setMany({makeEntry(c, stripe, stripe * 8, stripe * 8 + 8)}, generation), 0u);

    auto * previous_cache = getMemoryReleasableCache();

    /// The snapshot of `getAllEntriesMetadata` is allocated under the mutex of a shard, which the
    /// resize takes as well: it must not run then, and the allocation fails instead.
    bool allocations_tracked = false;
    int error_code = 0;
    std::thread([&]
    {
        GlobalMemoryLimitOfOneByte limit;
        allocations_tracked = GlobalMemoryLimitOfOneByte::allocationsFail();
        if (allocations_tracked)
        {
            /// `MemoryTracker` calls `autoResize` of this cache when an allocation exceeds the limit.
            setMemoryReleasableCache(&cache);
            try
            {
                cache.getAllEntriesMetadata();
            }
            catch (const Exception & e)
            {
                error_code = e.code();
            }
            setMemoryReleasableCache(previous_cache);
        }
    }).join();

    if (!allocations_tracked)
        GTEST_SKIP() << "Allocations with operator new are not tracked in this build";

    EXPECT_EQ(error_code, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    /// Nothing was evicted: the resize did not run.
    EXPECT_EQ(cache.count(), 100u);
    EXPECT_EQ(cache.getAllEntriesMetadata().size(), 100u);
}

TEST(ColumnsCache, AllocationOverTheLimitWhileWithdrawingAnEntryDoesNotDeadlock)
{
    auto cache = makeCache();
    /// A path of a `Parquet` file longer than the inline buffer of a string, so that withdrawing the entry
    /// allocates under the mutex of its shard.
    TestColumn c(UUIDHelpers::generateV4(), "/var/lib/clickhouse/user_files/a/rather/long/path/to/a/file.parquet", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);
    auto withdrawn = makeEntry(c, 0, 0, 8);
    EXPECT_GT(cache.setMany({withdrawn}, generation), 0u);
    EXPECT_GT(cache.setMany({makeEntry(c, 1, 8, 16)}, generation), 0u);

    auto * previous_cache = getMemoryReleasableCache();
    /// Built before the limit is lowered: only the allocations of `removeEntries` are of interest.
    const std::vector<ColumnsCache::MappedPtr> to_withdraw{withdrawn};
    withdrawn.reset();

    /// The resize takes the mutex of the shard as well: it must not run then. The withdrawal completes,
    /// so that the index and the shards stay in step.
    bool allocations_tracked = false;
    std::thread([&]
    {
        GlobalMemoryLimitOfOneByte limit;
        allocations_tracked = GlobalMemoryLimitOfOneByte::allocationsFail();
        if (allocations_tracked)
        {
            /// `MemoryTracker` calls `autoResize` of this cache when an allocation exceeds the limit.
            setMemoryReleasableCache(&cache);
            cache.removeEntries(to_withdraw);
            setMemoryReleasableCache(previous_cache);
        }
    }).join();

    if (!allocations_tracked)
        GTEST_SKIP() << "Allocations with operator new are not tracked in this build";

    EXPECT_EQ(cache.count(), 1u);
    EXPECT_EQ(getOne(cache, c, 0), nullptr);
    EXPECT_NE(getOne(cache, c, 1), nullptr);
}

TEST(ColumnsCache, MemoryLimitDuringInsertionAndEvictionKeepsTheCacheConsistent)
{
    /// Part names longer than the inline buffer of a string, so that the eviction callback allocates.
    TestColumn first(UUIDHelpers::generateV4(), "20260101_1_1000000000_1000000000_1000000000", "col");
    TestColumn second(UUIDHelpers::generateV4(), "20260101_2_2000000000_2000000000_2000000000", "col");
    const size_t entry_weight = ColumnsCacheWeightFunction{}(*makeEntry(first, 0, 0, 8));
    auto cache = makeCache(100 * entry_weight);

    const auto first_generation = cache.getInvalidationGeneration(first.table_uuid);
    for (size_t stripe = 0; stripe < 100; ++stripe)
        cache.setMany({makeEntry(first, stripe, stripe * 8, stripe * 8 + 8)}, first_generation);
    const size_t count_before = cache.count();

    std::vector<ColumnsCache::MappedPtr> entries;
    for (size_t stripe = 0; stripe < 100; ++stripe)
        entries.push_back(makeEntry(second, stripe, stripe * 8, stripe * 8 + 8));
    const auto second_generation = cache.getInvalidationGeneration(second.table_uuid);

    /// The stripes are recorded in the index, then the entries are inserted and evict those of the
    /// first part, with every allocation over the limit.
    bool allocations_tracked = false;
    int error_code = 0;
    std::thread([&]
    {
        {
            GlobalMemoryLimitOfOneByte probe_limit;
            allocations_tracked = GlobalMemoryLimitOfOneByte::allocationsFail();
        }
        if (!allocations_tracked)
            return;

        std::optional<GlobalMemoryLimitOfOneByte> limit;
        cache.on_entries_staged_for_test = [&] { limit.emplace(); };
        try
        {
            cache.setMany(entries, second_generation);
        }
        catch (const Exception & e)
        {
            error_code = e.code();
        }
        limit.reset();
    }).join();
    cache.on_entries_staged_for_test = {};

    if (!allocations_tracked)
        GTEST_SKIP() << "Allocations with operator new are not tracked in this build";

    EXPECT_EQ(error_code, 0);
    EXPECT_LT(cache.count(), count_before + entries.size());

    /// The accounted size and count are those of the entries the cache holds, and the index knows
    /// the parts of exactly these entries.
    const auto metadata = cache.getAllEntriesMetadata();
    size_t bytes = 0;
    bool has_first = false;
    bool has_second = false;
    for (const auto & entry : metadata)
    {
        bytes += entry.bytes;
        has_first |= entry.part_name == first.part;
        has_second |= entry.part_name == second.part;
    }
    EXPECT_EQ(metadata.size(), cache.count());
    EXPECT_EQ(bytes, cache.sizeInBytes());
    EXPECT_LE(cache.sizeInBytes(), 100 * entry_weight);
    EXPECT_EQ(cache.containsPart(first.table_uuid, first.part), has_first);
    EXPECT_EQ(cache.containsPart(second.table_uuid, second.part), has_second);
    EXPECT_TRUE(has_second);
}

TEST(ColumnsCache, EvictionDuringTheResidencyCheckLeavesNoIndexBehind)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    const auto generation = cache.getInvalidationGeneration(c.table_uuid);

    std::vector<ColumnsCache::MappedPtr> entries;
    for (size_t stripe = 0; stripe < 4; ++stripe)
        entries.push_back(makeEntry(c, stripe, stripe * 8, stripe * 8 + 8));

    /// After the residency of the first entry is checked, the cache is shrunk to nothing, as a resize
    /// by another thread would do: every entry is evicted, also those that were found resident.
    bool shrunk = false;
    cache.on_residency_checked_for_test = [&]
    {
        if (shrunk)
            return;
        shrunk = true;
        cache.setConfiguredMaxSizeInBytes(0);
    };
    cache.setMany(entries, generation);
    cache.on_residency_checked_for_test = nullptr;

    EXPECT_TRUE(shrunk);
    EXPECT_EQ(cache.count(), 0u);
    EXPECT_EQ(cache.sizeInBytes(), 0u);
    /// No entry of the part is in the cache, so neither is the part in the index.
    EXPECT_FALSE(cache.containsPart(c.table_uuid, c.part));
}

TEST(ColumnsCache, WriteDuringClearAllLeavesNoIndexBehind)
{
    /// Large enough for several shards; nothing is allocated for the size.
    const size_t max_size = size_t(1) << 30;
    auto cache = makeCache(max_size);
    const size_t num_shards = ColumnsCache::numberOfShards(max_size);
    ASSERT_GT(num_shards, 1u);
    TestColumn old_column(UUIDHelpers::generateV4(), "part_1", "col");
    TestColumn kept(UUIDHelpers::generateV4(), "part_2", "col");
    TestColumn dropped(UUIDHelpers::generateV4(), "part_3", "col");

    const auto old_generation = cache.getInvalidationGeneration(old_column.table_uuid);
    for (size_t stripe = 0; stripe < 32; ++stripe)
        cache.setMany({makeEntry(old_column, stripe, stripe * 8, stripe * 8 + 8)}, old_generation);

    /// The stripes of a column that go to the given shard, or to the other shards.
    auto stripes = [&](const TestColumn & c, bool in_first_shard)
    {
        std::vector<ColumnsCache::MappedPtr> entries;
        for (size_t stripe = 0; entries.size() < 4; ++stripe)
            if ((ColumnsCacheKeyHash{}(ColumnsCacheKey{c.identity, stripe}) % num_shards == 0) == in_first_shard)
                entries.push_back(makeEntry(c, stripe, stripe * 8, stripe * 8 + 8));
        return entries;
    };

    /// A write that started after the drop lands after its first shard is cleared: its entries in that
    /// shard stay, the others are cleared with the rest of the shards, and so must be their stripes.
    cache.on_shard_cleared_for_test = [&](size_t shard_index)
    {
        if (shard_index != 0)
            return;
        EXPECT_GT(cache.setMany(stripes(kept, true), cache.getInvalidationGeneration(kept.table_uuid)), 0u);
        EXPECT_GT(cache.setMany(stripes(dropped, false), cache.getInvalidationGeneration(dropped.table_uuid)), 0u);
    };
    cache.clearAll();
    cache.on_shard_cleared_for_test = nullptr;

    EXPECT_EQ(cache.count(), 4u);
    EXPECT_FALSE(cache.containsPart(old_column.table_uuid, old_column.part));
    EXPECT_TRUE(cache.containsPart(kept.table_uuid, kept.part));
    EXPECT_FALSE(cache.containsPart(dropped.table_uuid, dropped.part));
}

TEST(ColumnsCache, WriteDuringRemoveTableLeavesNoIndexBehind)
{
    auto cache = makeCache();
    TestColumn c(UUIDHelpers::generateV4(), "part_1", "col");
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 4)}, cache.getInvalidationGeneration(c.table_uuid)), 0u);

    /// A reader that started after the invalidation extends the stripe between the erasing of the index
    /// and the removal from the shards: the removal takes its entry, and must take its stripe too.
    cache.on_removal_staged_for_test = [&]
    {
        EXPECT_GT(cache.setMany({makeEntry(c, 0, 4, 8)}, cache.getInvalidationGeneration(c.table_uuid)), 0u);
        EXPECT_TRUE(cache.containsPart(c.table_uuid, c.part));
    };
    cache.removeTable(c.table_uuid);
    cache.on_removal_staged_for_test = nullptr;

    cache.setConfiguredMaxSizeInBytes(0);
    EXPECT_EQ(cache.count(), 0u);
    EXPECT_EQ(cache.sizeInBytes(), 0u);
    EXPECT_FALSE(cache.containsPart(c.table_uuid, c.part));
}

TEST(ColumnsCache, AnEntryGrownBeyondTheRoomOfItsShardLeavesTheShardAsItWas)
{
    TestColumn a(UUIDHelpers::generateV4(), "part_1", "a");
    TestColumn b(a.table_uuid, "part_1", "b");
    TestColumn c(a.table_uuid, "part_1", "c");

    /// The whole stripe of `c` is heavier than the protected limit, half of the shard, and misses the room next to the
    /// protected `a` by one byte.
    const size_t weight_a = ColumnsCacheWeightFunction{}(*makeEntry(a, 0, 0, 16));
    const size_t weight_whole_c = ColumnsCacheWeightFunction{}(*makeEntry(c, 0, 0, 64));
    auto cache = makeSLRUCache(weight_a + weight_whole_c - 1);
    const auto generation = cache.getInvalidationGeneration(a.table_uuid);

    EXPECT_GT(cache.setMany({makeEntry(a, 0, 0, 16)}, generation), 0u);
    ASSERT_TRUE(getOne(cache, a, 0));
    EXPECT_GT(cache.setMany({makeEntry(b, 0, 0, 1)}, generation), 0u);
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 1)}, generation), 0u);

    /// Inserted, it would evict `b`, then itself. The cache keeps the first granule of `c` instead, and `b`.
    EXPECT_EQ(cache.setMany({makeEntry(c, 0, 0, 64)}, generation), 0u);
    auto entry_c = getOne(cache, c, 0);
    ASSERT_TRUE(entry_c);
    EXPECT_TRUE(entry_c->coversMarks(0, 1));
    EXPECT_FALSE(entry_c->coversMarks(0, 2));
    EXPECT_TRUE(getOne(cache, b, 0));
    EXPECT_TRUE(getOne(cache, a, 0));
    EXPECT_EQ(cache.count(), 3u);
}

TEST(ColumnsCache, AnEntryThatReplacesAProtectedOneHasItsRoom)
{
    TestColumn a(UUIDHelpers::generateV4(), "part_1", "a");
    TestColumn c(a.table_uuid, "part_1", "c");

    /// `a` and the first 16 granules of `c` are protected. The whole stripe of `c` does not fit next to both, but fits
    /// next to `a`: the entry it replaces leaves the protected segment.
    const size_t weight_a = ColumnsCacheWeightFunction{}(*makeEntry(a, 0, 0, 16));
    const size_t weight_whole_c = ColumnsCacheWeightFunction{}(*makeEntry(c, 0, 0, 64));
    auto cache = makeSLRUCache(weight_a + weight_whole_c);
    const auto generation = cache.getInvalidationGeneration(a.table_uuid);

    EXPECT_GT(cache.setMany({makeEntry(a, 0, 0, 16)}, generation), 0u);
    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 16)}, generation), 0u);
    ASSERT_TRUE(getOne(cache, a, 0));
    ASSERT_TRUE(getOne(cache, c, 0));

    EXPECT_GT(cache.setMany({makeEntry(c, 0, 0, 64)}, generation), 0u);
    auto entry_c = getOne(cache, c, 0);
    ASSERT_TRUE(entry_c);
    EXPECT_TRUE(entry_c->coversMarks(0, 64));
    EXPECT_TRUE(getOne(cache, a, 0));
}

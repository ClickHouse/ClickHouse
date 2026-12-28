#include <gtest/gtest.h>

#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Names.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Chunk.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Transforms/LimitByGroupFilter.h>
#include <Processors/Transforms/LimitByTransform.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/scope_guard.h>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

/// `transform(Chunk &)` is `protected` in the concrete transform but `public` in the
/// abstract `ISimpleTransform` base, so the test drives it through the base reference,
/// which virtual-dispatches to the override (exactly what the pipeline executor does).
void runTransform(ISimpleTransform & transform, Chunk & chunk)
{
    transform.transform(chunk);
}

SharedHeader makeHeader(const DataTypePtr & key_type = make_intrusive<DataTypeUInt64>())
{
    Block header{
        ColumnWithTypeAndName(key_type, "key"),
        ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), "value"),
    };
    return std::make_shared<const Block>(std::move(header));
}

/// One chunk with `count` rows where every row has a distinct grouping key starting at
/// `first_key`. Distinct keys force a new run (and therefore a pushed output slice) on
/// every row boundary, so `output_slices` is non-empty well before the chunk is fully
/// consumed.
Chunk makeDistinctKeyChunk(UInt64 first_key, UInt64 count)
{
    auto key_column = ColumnUInt64::create();
    auto value_column = ColumnUInt64::create();
    for (UInt64 i = 0; i < count; ++i)
    {
        key_column->insertValue(first_key + i);
        value_column->insertValue(i);
    }
    return Chunk(Columns{std::move(key_column), std::move(value_column)}, count);
}

/// One chunk with the given grouping keys; the value of a row is its position in the chunk.
Chunk makeKeyChunk(std::initializer_list<UInt64> keys)
{
    auto key_column = ColumnUInt64::create();
    auto value_column = ColumnUInt64::create();
    for (UInt64 key : keys)
    {
        value_column->insertValue(key_column->size());
        key_column->insertValue(key);
    }
    const UInt64 count = key_column->size();
    return Chunk(Columns{std::move(key_column), std::move(value_column)}, count);
}

/// The same with grouping keys of type `key_type`.
Chunk makeKeyChunk(const DataTypePtr & key_type, std::initializer_list<Field> keys)
{
    auto key_column = key_type->createColumn();
    auto value_column = ColumnUInt64::create();
    for (const Field & key : keys)
    {
        value_column->insertValue(key_column->size());
        key_column->insert(key);
    }
    const UInt64 count = key_column->size();
    return Chunk(Columns{std::move(key_column), std::move(value_column)}, count);
}

/// One sorted chunk of `num_groups` contiguous groups, each `group_size` rows, with ascending
/// keys `first_key, first_key + 1, ...`. This is valid sorted-stream input. Under `LIMIT 1 BY
/// key` only the first row of each group survives, so the kept rows are sparse across a large
/// chunk: `LimitBySortedStreamTransform::transform` populates all slices in the run loop and
/// then reaches `materializeSlicesIntoChunk`, whose mask allocation (sized to the whole chunk)
/// is the after-slice throw point. Keep `num_groups` small so `output_slices` itself never
/// trips the limit during the loop; keep `group_size` large so the mask allocation does.
Chunk makeSortedGroupedChunk(UInt64 first_key, UInt64 num_groups, UInt64 group_size)
{
    auto key_column = ColumnUInt64::create();
    auto value_column = ColumnUInt64::create();
    for (UInt64 g = 0; g < num_groups; ++g)
        for (UInt64 i = 0; i < group_size; ++i)
        {
            key_column->insertValue(first_key + g);
            value_column->insertValue(i);
        }
    const UInt64 count = num_groups * group_size;
    return Chunk(Columns{std::move(key_column), std::move(value_column)}, count);
}

}

TEST(LimitByGroupFilter, CheckedReplicatedPrefix)
{
    const auto header = makeHeader();
    const Names keys{"key"};
    LimitByTransform owner(header, 2, 0, keys);
    LimitByGroupFilter filter(*header, keys, 0, 2, owner);
    auto values = ColumnUInt64::create();
    values->insertValue(42);
    values->insertValue(11);
    auto indexes = ColumnUInt8::create();
    indexes->getData() = {1, 1, 1, 0, 0};
    ColumnPtr dictionary = std::move(values);
    Chunk chunk(Columns{ColumnReplicated::create(dictionary, std::move(indexes)), ColumnUInt64::create(5, 0)}, 5);
    filter.prepareForInsert(chunk);
    size_t checks = 0;
    auto result = filter.filterWithInsertionCheck(std::move(chunk), [&](size_t)
    {
        ++checks;
        return checks == 1;
    });
    EXPECT_EQ(result.processed_rows, 3);
    ASSERT_EQ(result.chunk.getNumRows(), 2);
    EXPECT_EQ(result.chunk.getColumns()[0]->getUInt(1), 11);
}

/// `output_slices` is a scratch buffer of `LimitByGroupFilter` reused across chunks. When filtering
/// throws after populating it (for example MEMORY_LIMIT_EXCEEDED while the grouping hash table grows),
/// `ISimpleTransform::work` keeps the transform alive and can call `transform` again on the next
/// chunk, so filtering starts every chunk from an empty buffer; stale slices would corrupt the next
/// result and trip a `chassert`.
TEST(LimitByTransform, ClearsOutputSlicesWhenTransformThrows)
{
    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 prev_hard_limit = thread_tracker.getHardLimit();

    CurrentThread::flushUntrackedMemory();
    SCOPE_EXIT({
        thread_tracker.setHardLimit(prev_hard_limit);
        CurrentThread::flushUntrackedMemory();
    });

    /// `LIMIT 1 BY key` over the non-constant "key" column -> hash-map variant.
    LimitByTransform transform(makeHeader(), /*group_length_=*/ 1, /*group_offset_=*/ 0, Names{"key"});

    /// First chunk: many distinct groups. Clamp the hard limit just above the current
    /// usage so that growing the grouping hash table overshoots and throws part way
    /// through, after at least one output slice has already been pushed.
    Chunk first_chunk = makeDistinctKeyChunk(/*first_key=*/ 0, /*count=*/ 500000);

    CurrentThread::flushUntrackedMemory();
    thread_tracker.setHardLimit(thread_tracker.get() + 64 * 1024);

    bool threw = false;
    try
    {
        runTransform(transform, first_chunk);
    }
    catch (const Exception & e)
    {
        threw = (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    }

    /// Lift the limit before doing anything else so cleanup and the second chunk run freely.
    thread_tracker.setHardLimit(prev_hard_limit);
    CurrentThread::flushUntrackedMemory();

    ASSERT_TRUE(threw) << "expected the first chunk to hit the memory limit mid-transform";

    /// Re-enter `transform` exactly as the pipeline executor would after catching the
    /// exception. Slices left from the first chunk would corrupt this call (out-of-range
    /// reuse, tripping a `chassert` in debug builds). Use keys outside the first chunk's
    /// range so the result is independent of how far the first chunk got.
    Chunk second_chunk = makeDistinctKeyChunk(/*first_key=*/ 1000000000, /*count=*/ 4);
    ASSERT_NO_THROW(runTransform(transform, second_chunk));

    /// Every distinct key survives `LIMIT 1 BY key`, and the output columns must agree on
    /// the row count (a leaked slice would corrupt this).
    EXPECT_EQ(second_chunk.getNumRows(), 4u);
    for (const auto & column : second_chunk.getColumns())
        EXPECT_EQ(column->size(), second_chunk.getNumRows());
}

/// A new grouping key enters the hash table before `group_counts` grows for it, and that growth is memory tracked, so it
/// can throw. Whichever allocation throws, every key in the table must count its rows against a group of its own in later
/// chunks: not one past the end of `group_counts`, and not the group of a key inserted after it.
TEST(LimitByTransform, KeepsAGroupForEveryKeyWhenGroupStorageGrowthThrows)
{
    MainThreadStatus::getInstance();
    auto & thread_status = CurrentThread::get();
    auto & thread_tracker = thread_status.memory_tracker;
    const Int64 prev_hard_limit = thread_tracker.getHardLimit();
    const Int64 prev_untracked_memory_limit = thread_status.untracked_memory_limit;
    auto restore_limits = [&]
    {
        thread_tracker.setHardLimit(prev_hard_limit);
        thread_status.untracked_memory_limit = prev_untracked_memory_limit;
        CurrentThread::flushUntrackedMemory();
    };
    CurrentThread::flushUntrackedMemory();
    SCOPE_EXIT({ restore_limits(); });

    /// `LIMIT 2 BY key` over the non-constant "key" column -> hash-map variant.
    LimitByTransform transform(makeHeader(), /*group_length_=*/ 2, /*group_offset_=*/ 0, Names{"key"});

    auto throws_memory_limit_exceeded = [&](Chunk chunk)
    {
        try
        {
            runTransform(transform, chunk);
        }
        catch (const Exception & e)
        {
            return e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED;
        }
        return false;
    };

    /// 1023 distinct keys, one row each: `group_counts` holds 1023 groups and has room for 1024.
    Chunk first_chunk = makeDistinctKeyChunk(/*first_key=*/ 0, /*count=*/ 1023);
    runTransform(transform, first_chunk);
    ASSERT_EQ(first_chunk.getNumRows(), 1023u);

    /// Two new keys: `group_counts` has to grow for one of them.
    Chunk second_chunk = makeKeyChunk({5000, 6000});
    Chunk third_chunk = makeKeyChunk({6000});

    /// From here every allocation is checked against a hard limit at the current usage, so growing `group_counts` throws.
    CurrentThread::flushUntrackedMemory();
    thread_status.untracked_memory_limit = 0;
    thread_tracker.setHardLimit(thread_tracker.get() + 1);

    ASSERT_TRUE(throws_memory_limit_exceeded(std::move(second_chunk)));
    /// Still under the limit, and `group_counts` still has no count for key 6000.
    ASSERT_TRUE(throws_memory_limit_exceeded(std::move(third_chunk)));

    restore_limits();

    /// Both new keys again, then key 7, which kept one of its two rows in the first chunk.
    Chunk last_chunk = makeKeyChunk({5000, 5000, 5000, 6000, 6000, 6000, 7, 7, 7});
    ASSERT_NO_THROW(runTransform(transform, last_chunk));
    ASSERT_EQ(last_chunk.getNumRows(), 5u);
    const auto & columns = last_chunk.getColumns();
    const std::vector<UInt64> expected_keys{5000, 5000, 6000, 6000, 7};
    const std::vector<UInt64> expected_values{0, 1, 3, 4, 6};
    for (size_t row = 0; row < expected_keys.size(); ++row)
    {
        EXPECT_EQ(columns[0]->getUInt(row), expected_keys[row]) << "row " << row;
        EXPECT_EQ(columns[1]->getUInt(row), expected_values[row]) << "row " << row;
    }
}

/// For a `LowCardinality` key `emplaceKey` does bookkeeping of its own, which allocates, after the hash table lookup. Whichever
/// allocation throws while a chunk adds a key, the key must count its rows against a group of its own in later chunks. The NULL
/// key is stored apart from the other keys, so it is checked too.
TEST(LimitByTransform, KeepsAGroupForEveryLowCardinalityKeyWhenAnAllocationThrows)
{
    MainThreadStatus::getInstance();
    auto & thread_status = CurrentThread::get();
    auto & thread_tracker = thread_status.memory_tracker;
    const Int64 prev_hard_limit = thread_tracker.getHardLimit();
    const Int64 prev_untracked_memory_limit = thread_status.untracked_memory_limit;
    auto restore_limits = [&]
    {
        thread_tracker.setHardLimit(prev_hard_limit);
        thread_status.untracked_memory_limit = prev_untracked_memory_limit;
        CurrentThread::flushUntrackedMemory();
    };
    CurrentThread::flushUntrackedMemory();
    SCOPE_EXIT({ restore_limits(); });

    for (const bool nullable : {false, true})
    {
        DataTypePtr key_type = make_intrusive<DataTypeString>();
        if (nullable)
            key_type = makeNullable(key_type);
        key_type = make_intrusive<DataTypeLowCardinality>(key_type);
        const SharedHeader header = makeHeader(key_type);
        const Field new_key = nullable ? Field() : Field("b");

        /// The second chunk may allocate `allowance` bytes, more in every iteration until it succeeds, so each of its
        /// allocations throws in some iteration.
        size_t throwing_iterations = 0;
        for (Int64 allowance = 0;; allowance += 64)
        {
            ASSERT_LT(allowance, 1 << 20) << "the second chunk does not succeed, nullable " << nullable;

            /// `LIMIT 2 BY key` over the non-constant "key" column -> hash-map variant.
            LimitByTransform transform(header, /*group_length_=*/ 2, /*group_offset_=*/ 0, Names{"key"});

            Chunk first_chunk = makeKeyChunk(key_type, {"a"});
            runTransform(transform, first_chunk);
            ASSERT_EQ(first_chunk.getNumRows(), 1u);

            Chunk second_chunk = makeKeyChunk(key_type, {new_key, new_key, new_key});
            CurrentThread::flushUntrackedMemory();
            thread_status.untracked_memory_limit = 0;
            thread_tracker.setHardLimit(thread_tracker.get() + allowance);
            bool threw = false;
            try
            {
                runTransform(transform, second_chunk);
            }
            catch (const Exception & e)
            {
                threw = true;
                ASSERT_EQ(e.code(), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
            }
            restore_limits();

            /// The new key has two rows left if the second chunk did not count its rows, and none if it did; "a" has one.
            Chunk last_chunk = makeKeyChunk(key_type, {new_key, new_key, new_key, "a", "a"});
            ASSERT_NO_THROW(runTransform(transform, last_chunk));
            std::vector<UInt64> values;
            for (size_t row = 0; row < last_chunk.getNumRows(); ++row)
                values.push_back(last_chunk.getColumns()[1]->getUInt(row));
            const bool counted = values == std::vector<UInt64>{3};
            ASSERT_TRUE(counted || (threw && values == std::vector<UInt64>{0, 1, 3}))
                << "nullable " << nullable << ", allowance " << allowance << ", " << values.size() << " rows";

            if (!threw)
                break;
            ++throwing_iterations;
        }
        EXPECT_GT(throwing_iterations, 0u);
    }
}

/// A filter that keeps fingerprints keeps room for the fingerprint of the next group, so its fingerprints grow one group
/// earlier than on demand. The growth estimate of a new key, which decides whether external `LIMIT BY` spills before
/// inserting it, must cover that growth.
TEST(LimitByGroupFilter, GrowthEstimateCoversFingerprints)
{
    const DataTypePtr key_type = make_intrusive<DataTypeDynamic>();
    const SharedHeader header = makeHeader(key_type);
    LimitByTransform owner(header, /*group_length_=*/ 1, /*group_offset_=*/ 0, Names{"key"});
    LimitByGroupFilter filter(*header, Names{"key"}, /*group_offset_=*/ 0, /*group_limit_end_=*/ 1, owner, /*keep_fingerprints_=*/ true);
    ASSERT_EQ(filter.getKeyRepresentation(), SpillKeyRepresentation::Hash128);

    /// The first chunk also allocates the initial fingerprints.
    filter.filter(makeKeyChunk(key_type, {Field(UInt64(0))}));
    for (UInt64 key = 1; key < 1000; ++key)
    {
        Chunk chunk = makeKeyChunk(key_type, {Field(key)});
        filter.prepareForInsert(chunk);
        const size_t estimate = filter.estimateGrowthMemory(chunk);
        const size_t bytes_before = filter.getTotalByteCount();
        filter.filter(std::move(chunk));
        ASSERT_LE(filter.getTotalByteCount() - bytes_before, estimate) << "key " << key;
    }
}

/// Same regression but for the sorted-stream variant `LimitBySortedStreamTransform`, which
/// has its own `output_slices` scratch buffer and its own after-slice throw point: the
/// chunk-sized filter mask allocated inside `materializeSlicesIntoChunk` once the slices are
/// populated. Without the matching clear in `LimitBySortedStreamTransform::transform`,
/// re-entry on the next chunk reuses the stale slices.
TEST(LimitBySortedStreamTransform, ClearsOutputSlicesWhenTransformThrows)
{
    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 prev_hard_limit = thread_tracker.getHardLimit();

    CurrentThread::flushUntrackedMemory();
    SCOPE_EXIT({
        thread_tracker.setHardLimit(prev_hard_limit);
        CurrentThread::flushUntrackedMemory();
    });

    /// Sorted-stream `LIMIT 1 BY key` over the non-constant "key" column.
    SortDescription sort_description;
    sort_description.push_back(SortColumnDescription("key"));
    LimitBySortedStreamTransform transform(makeHeader(), /*group_length_=*/ 1, /*group_offset_=*/ 0, sort_description);

    /// First chunk: a few large contiguous groups (already sorted by key). The sorted-stream
    /// variant has no grouping hash table, so its after-slice throw point is the chunk-sized
    /// filter mask inside `materializeSlicesIntoChunk`. `LIMIT 1 BY key` keeps only each
    /// group's first row, so survival is sparse and that mask (one byte per source row) is
    /// allocated after every slice has been pushed. Clamp the hard limit just above current
    /// usage so that mask allocation overshoots and throws.
    Chunk first_chunk = makeSortedGroupedChunk(/*first_key=*/ 0, /*num_groups=*/ 4, /*group_size=*/ 2000000);

    CurrentThread::flushUntrackedMemory();
    thread_tracker.setHardLimit(thread_tracker.get() + 64 * 1024);

    bool threw = false;
    try
    {
        runTransform(transform, first_chunk);
    }
    catch (const Exception & e)
    {
        threw = (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    }

    /// Lift the limit before doing anything else so cleanup and the second chunk run freely.
    thread_tracker.setHardLimit(prev_hard_limit);
    CurrentThread::flushUntrackedMemory();

    ASSERT_TRUE(threw) << "expected the first chunk to hit the memory limit mid-transform";

    /// Re-enter `transform` exactly as the pipeline executor would after catching the
    /// exception. Before the fix the leaked slices from the first chunk corrupted this call
    /// (out-of-range reuse, tripping a `chassert` in debug builds). Keys ascend past the
    /// first chunk's range so the second chunk stays valid sorted-stream input.
    Chunk second_chunk = makeDistinctKeyChunk(/*first_key=*/ 1000000000, /*count=*/ 4);
    ASSERT_NO_THROW(runTransform(transform, second_chunk));

    /// Every distinct key survives `LIMIT 1 BY key`, and the output columns must agree on
    /// the row count (a leaked slice would corrupt this).
    EXPECT_EQ(second_chunk.getNumRows(), 4u);
    for (const auto & column : second_chunk.getColumns())
        EXPECT_EQ(column->size(), second_chunk.getNumRows());
}

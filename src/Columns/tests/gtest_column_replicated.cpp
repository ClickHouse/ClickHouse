#include <Columns/ColumnBatch.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IndexedBlockView.h>
#include <Common/Exception.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Squashing.h>
#include <Processors/Chunk.h>
#include <gtest/gtest.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
}

static MutableColumnPtr createNestedColumn(const VectorWithMemoryTracking<String> & values)
{
    MutableColumnPtr nested_column = ColumnString::create();
    for (const auto & value : values)
        nested_column->insert(value);
    return nested_column;
}

static ColumnReplicated::MutablePtr createColumn(const VectorWithMemoryTracking<String> & values, const VectorWithMemoryTracking<size_t> & indexes)
{
    MutableColumnPtr nested_column = createNestedColumn(values);
    MutableColumnPtr indexes_column = ColumnUInt8::create();
    for (const auto & index : indexes)
        indexes_column->insert(index);

    return ColumnReplicated::create(std::move(nested_column), std::move(indexes_column));
}

static void checkColumn(const ColumnReplicated & column, const VectorWithMemoryTracking<String> & expected_values, const VectorWithMemoryTracking<size_t> & expected_indexes)
{
    const auto & nested_column = column.getNestedColumn();
    ASSERT_EQ(nested_column->size(), expected_values.size());
    for (size_t i = 0; i < expected_values.size(); ++i)
        ASSERT_EQ((*nested_column)[i], Field(expected_values[i]));

    const auto & indexes = column.getIndexes().getIndexes();
    ASSERT_EQ(indexes->size(), expected_indexes.size());
    for (size_t i = 0; i < expected_indexes.size(); ++i)
        ASSERT_EQ((*indexes)[i], Field(expected_indexes[i]));
}

static void checkColumn(const IColumn & column, const VectorWithMemoryTracking<String> & expected_values, const VectorWithMemoryTracking<size_t> & expected_indexes)
{
    checkColumn(assert_cast<const ColumnReplicated &>(column), expected_values, expected_indexes);
}

TEST(ColumnReplicated, SharedValuesAndShuffledIndexes)
{
    auto strings = ColumnString::create();
    strings->insert("first");
    strings->insertManyDefaults(8190);
    strings->insert("last");
    ColumnPtr dictionary = std::move(strings);
    const size_t positions[] = {0};

    for (UInt16 first : {UInt16{0}, UInt16{8191}})
    {
        auto indexes = ColumnUInt16::create();
        for (size_t i = 0; i < dictionary->size(); ++i)
            indexes->insertValue(i % 2 ? 8191 - first : first);
        const Columns columns{ColumnReplicated::create(dictionary, std::move(indexes))};
        const auto & column = assert_cast<const ColumnReplicated &>(*columns.front());
        EXPECT_TRUE(column.referencesAtMost(2));
        EXPECT_FALSE(column.referencesAtMost(1));

        IndexedBlockView view(columns);
        const auto original = view.findValues(positions);
        ASSERT_TRUE(original);
        EXPECT_EQ(dictionary, original->values.front());
        EXPECT_EQ(column.getIndexesColumn(), original->indexes.getIndexes());

        const auto selected = view.findReferencedValuesOnly(0, 1);
        ASSERT_TRUE(selected);
        const auto compact = view.findReferencedValues(0, 1);
        ASSERT_TRUE(compact);
        EXPECT_EQ(selected->front(), compact->values.front());
        EXPECT_EQ(compact->values.front()->size(), 2);
        for (size_t row = 0; row < 2; ++row)
            EXPECT_EQ((*compact->values.front())[compact->indexes.getIndexAt(row)], column[row]);
        EXPECT_EQ(view.findValues(positions)->values.front(), dictionary);

        /// A short slice gathers just its referenced positions, still in dictionary order.
        Columns slice{column.cut(0, 4)};
        const auto short_selection = IndexedBlockView(slice).findReferencedValuesOnly(0, 1);
        ASSERT_TRUE(short_selection);
        ASSERT_EQ(short_selection->front()->size(), 2);
        EXPECT_EQ(short_selection->front()->getDataAt(0), "first");
        EXPECT_EQ(short_selection->front()->getDataAt(1), "last");
        ColumnBatch(slice).compactReplicatedColumns();
        const auto & compact_slice = assert_cast<const ColumnReplicated &>(*slice.front());
        const size_t start = first != 0;
        checkColumn(compact_slice, {"first", "last"}, {start, 1 - start, start, 1 - start});
        EXPECT_EQ(column.getNestedColumn(), dictionary);
        EXPECT_EQ(dictionary->size(), 8192);
    }
}

TEST(ColumnReplicated, BatchPreservesSharedIndexesAndSharedValues)
{
    const ColumnPtr values = createNestedColumn({"a", "b", "c"});
    const ColumnPtr other_values = createNestedColumn({"A", "B", "C"});
    const auto shared = ColumnIndex::createFromOffsets(IColumn::Offsets{2, 3, 5});
    const auto independent = ColumnIndex::createFromOffsets(IColumn::Offsets{1, 4, 5});
    const auto type = DB::make_intrusive<DataTypeString>();
    const Block block{
        {ColumnReplicated::create(values, shared), type, "first"},
        {ColumnReplicated::create(other_values, shared), type, "second"},
        {ColumnReplicated::create(values, independent), type, "third"},
        {ColumnConst::create(createNestedColumn({"constant"}), 5), type, "constant"}};

    const auto check = [&](const Columns & columns)
    {
        const auto & first = assert_cast<const ColumnReplicated &>(*columns[0]);
        const auto & second = assert_cast<const ColumnReplicated &>(*columns[1]);
        const auto & third = assert_cast<const ColumnReplicated &>(*columns[2]);
        EXPECT_EQ(first.getNestedColumn(), values);
        EXPECT_EQ(second.getNestedColumn(), other_values);
        EXPECT_EQ(third.getNestedColumn(), values);
        EXPECT_EQ(first.getIndexesColumn(), second.getIndexesColumn());
        EXPECT_NE(first.getIndexesColumn(), third.getIndexesColumn());
        EXPECT_TRUE(columns[3]->isConst());
        EXPECT_EQ(columns[3]->size(), first.size());
    };

    auto piece = block.cloneWithCutColumns(1, 4);
    check(piece.getColumns());
    piece.permute(IColumn::Permutation{2, 1, 0, 3}, 0);
    check(piece.getColumns());
    Chunk chunk(piece.getColumns(), 4);
    chunk.cut(0, 3);
    chunk.filter(IColumn::Filter{1, 0, 1}, 2);
    check(chunk.getColumns());

    auto columns = chunk.detachColumns();
    const auto gather = ColumnIndex::createFromOffsets(IColumn::Offsets{1, 3});
    ColumnBatch(columns).index(*gather);
    check(columns);
    chunk.setColumns(std::move(columns), 3);
    const auto parts = chunk.scatter(2, IColumn::Selector{0, 1, 0});
    ASSERT_EQ(parts.size(), 2);
    for (const auto & part : parts)
        check(part.getColumns());
    checkColumn(*parts[0].getColumns()[0], {"a", "b", "c"}, {2, 0});
    checkColumn(*parts[0].getColumns()[2], {"a", "b", "c"}, {1, 1});
    EXPECT_EQ(block.getByPosition(0).column->size(), 5);
}

TEST(ColumnReplicated, ColumnlessSelectionsPreserveRowCounts)
{
    Block block;
    block.setRowsWithoutColumns(6);
    block.cut(2, 4);
    block.permute(IColumn::Permutation{2, 1, 0}, 3);
    ASSERT_EQ(block.rows(), 3);
    Chunk chunk(Columns{}, block.rows());
    chunk.cut(1, 2);
    chunk.filter(IColumn::Filter{0, 1}, 1);
    ASSERT_EQ(chunk.getNumRows(), 1);
    const auto parts = chunk.scatter(2, IColumn::Selector{1});
    ASSERT_EQ(parts.size(), 2);
    EXPECT_EQ(parts[0].getNumRows(), 0);
    EXPECT_EQ(parts[1].getNumRows(), 1);
}

TEST(ColumnReplicated, EqualValuesAtDifferentPositions)
{
    const auto column = createColumn({"Paris", "Paris", "London"}, {0, 1, 0});
    EXPECT_TRUE(column->hasEqualValues());

    auto constant = ColumnConst::create(createNestedColumn({"London"}), 3);
    constant->setValue(column->cut(1, 1));
    EXPECT_FALSE(constant->getDataColumn().isReplicated());
    EXPECT_EQ((*constant)[2], Field("Paris"));
}

TEST(ColumnReplicated, RestoresOnlyCompatibleIndexes)
{
    const ColumnPtr small = createNestedColumn({"a", "b"});
    const ColumnPtr large = createNestedColumn({"x", "y", "unused"});
    const auto indexes = [] { return ColumnIndex::createFromOffsets(IColumn::Offsets{2, 4}); };

    /// Even a single index buffer can select from dictionaries of different sizes.
    const auto shared = indexes();
    Columns same_buffer{ColumnReplicated::create(small, shared), ColumnReplicated::create(large, shared)};
    EXPECT_FALSE(IndexedBlockView(same_buffer).readSameRows(0, 1));
    ColumnBatch(same_buffer).compactReplicatedColumns();
    checkColumn(*same_buffer[1], {"x", "y"}, {0, 0, 1, 1});

    const auto type = DB::make_intrusive<DataTypeString>();
    Block block{
        {ColumnReplicated::create(small, indexes()), type, "a"},
        {ColumnReplicated::create(small, indexes()), type, "b"},
        {ColumnReplicated::create(large, indexes()), type, "c"}};

    const auto index_of = [&](const String & name)
    {
        return assert_cast<const ColumnReplicated &>(*block.getByName(name).column).getIndexesColumn();
    };
    EXPECT_NE(index_of("a"), index_of("b"));
    ColumnBatch(block).shareEqualIndexes();
    EXPECT_EQ(index_of("a"), index_of("b"));
    EXPECT_NE(index_of("a"), index_of("c"));
    block.compactReplicatedColumns();
    checkColumn(*block.getByName("c").column, {"x", "y"}, {0, 0, 1, 1});
}

TEST(ColumnReplicated, ScatterOwnsMutableValues)
{
    auto source = createColumn({"a", "b"}, {1, 0, 1});
    const IColumn::Selector selector{0, 1, 0};
    const IColumn & input = *source;
    auto parts = input.scatter(2, selector);
    const auto checkpoint = parts[0]->getCheckpoint();
    parts[0]->insertDefault();
    parts[1]->insert("c");
    parts[0]->rollback(*checkpoint);
    EXPECT_EQ(parts[0]->size(), 2);
    EXPECT_EQ((*parts[1])[1], Field("c"));
    checkColumn(*source, {"a", "b"}, {1, 0, 1});
}

TEST(ColumnReplicated, SerializedSizesAfterFilteringDynamic)
{
    auto values = ColumnDynamic::create();
    values->insert(Field("kept"));
    values->insertDefault();
    const auto column = ColumnReplicated::create(MutableColumnPtr(std::move(values)), ColumnUInt8::create(1, UInt8{0}));
    PaddedPODArray<UInt64> sizes;
    column->collectSerializedValueSizes(sizes, nullptr, nullptr);
    ASSERT_EQ(sizes.size(), 1);
    EXPECT_EQ(sizes[0], column->byteSizeAt(0));
}

TEST(ColumnReplicated, SquashingCountsExpandedValues)
{
    auto repeated = createColumn({"Paris", "Rome"}, {1, 1, 0, 0});
    auto constant = ColumnConst::create(ColumnUInt64::create(1, 42), repeated->size());
    const size_t expanded = repeated->byteSizeOfFull();
    const size_t stored_constant = constant->byteSize();
    Squashing::Input input(Chunk(Columns{std::move(repeated), std::move(constant)}, 4));
    EXPECT_EQ(input.bytes, expanded + stored_constant);
    EXPECT_EQ(input.output_bytes, expanded + 4 * sizeof(UInt64));
}

TEST(ColumnReplicated, PeriodicValueSizes)
{
    constexpr size_t rows = 1024;
    VectorWithMemoryTracking<size_t> indexes(rows);
    for (size_t row = 0; row < rows; ++row)
        indexes[row] = (row / 2) % 2;

    auto column = createColumn({"", String(1024, 'x')}, indexes);
    const auto expanded = column->byteSizeOfFull();
    const size_t estimate = column->estimateByteSizeOfFull();
    EXPECT_GT(estimate, expanded * 9 / 10);
    EXPECT_LT(estimate, expanded * 11 / 10);

    auto header = std::make_shared<Block>();
    header->insert({DB::make_intrusive<DataTypeString>(), "s"});
    Squashing squashing(header, rows, 0, rows, expanded / 8, /*squash_with_strict_limits_=*/ true);
    squashing.add(Chunk(Columns{std::move(column)}, rows));
    ASSERT_TRUE(squashing.canGenerate());
    EXPECT_EQ(Squashing::squash(squashing.generate(), header).getNumRows(), rows / 8);
}

TEST(ColumnReplicated, SquashingDropsLargeUnusedValues)
{
    const auto make_column = [] { return createColumn({"a", String(1024, 'b')}, {0, 0}); };

    /// The queue must release the unused value before buffering more chunks.
    Squashing::Input input(Chunk(Columns{make_column()}, 2));
    checkColumn(*input.chunk.getColumns().front(), {"a"}, {0, 0});

    /// Callers that already own their chunks can also concatenate them directly.
    Chunks chunks;
    chunks.emplace_back(Columns{make_column()}, 2);
    chunks.emplace_back(Columns{make_column()}, 2);
    auto result = Squashing::squashWithoutChunkInfo(std::move(chunks));
    checkColumn(*result.getColumns().front(), {"a", "a"}, {0, 0, 1, 1});
}

TEST(ColumnReplicated, ConcatenateSharedAndIndependentValues)
{
    const ColumnPtr cities = createNestedColumn({"Paris", "Rome", "London"});
    VectorWithMemoryTracking<ColumnBatch::Slice> slices;
    auto add_slice = [&](ColumnPtr indexes, const String & prefix, size_t offset)
    {
        Columns columns{ColumnReplicated::create(cities, indexes)};
        for (const auto & suffix : {"x", "y"})
        {
            const ColumnPtr values = createNestedColumn({prefix + "0" + suffix, prefix + "1" + suffix, "unused"});
            columns.push_back(ColumnReplicated::create(values, indexes));
        }
        slices.push_back({std::move(columns), offset, 3});
    };

    auto first = ColumnUInt8::create();
    auto second = ColumnUInt16::create();
    for (UInt8 i = 0; i < 4; ++i)
    {
        first->insertValue(i % 2);
        second->insertValue(i % 2);
    }
    add_slice(std::move(first), "a", 1);
    add_slice(std::move(second), "b", 0);

    const auto result = ColumnBatch::concatenate(std::move(slices));
    ASSERT_EQ(result.size(), 3);
    const auto & city = assert_cast<const ColumnReplicated &>(*result[0]);
    const auto & x = assert_cast<const ColumnReplicated &>(*result[1]);
    const auto & y = assert_cast<const ColumnReplicated &>(*result[2]);
    EXPECT_EQ(city.getNestedColumn(), cities);
    EXPECT_EQ(x.getIndexesColumn(), y.getIndexesColumn());
    checkColumn(city, {"Paris", "Rome", "London"}, {1, 0, 1, 0, 1, 0});
    checkColumn(x, {"a0x", "a1x", "b0x", "b1x"}, {1, 0, 1, 2, 3, 2});
    checkColumn(y, {"a0y", "a1y", "b0y", "b1y"}, {1, 0, 1, 2, 3, 2});
}

TEST(ColumnReplicated, MixedSparseTupleFieldsAcrossChunks)
{
    auto sparse = ColumnSparse::create(ColumnString::create());
    sparse->insert("b");
    const auto first = ColumnReplicated::create(ColumnTuple::create(Columns{createNestedColumn({"a"})}));
    const auto second = ColumnReplicated::create(ColumnTuple::create(Columns{std::move(sparse)}));
    EXPECT_LT(first->compareAtWithDifferentRepresentations(0, 0, *second, 1), 0);
    EXPECT_GT(second->compareAtWithDifferentRepresentations(0, 0, *first, 1), 0);
    EXPECT_FALSE(recursiveHasSparse(second->getFullRow(0)));

    const auto check_squash = [](const ColumnPtr & lhs, const ColumnPtr & rhs)
    {
        Chunks chunks;
        chunks.emplace_back(Columns{lhs}, 1);
        chunks.emplace_back(Columns{rhs}, 1);
        auto result = Squashing::squashWithoutChunkInfo(std::move(chunks));
        ASSERT_EQ(result.getNumRows(), 2);
        EXPECT_EQ((*result.getColumns().front())[0], (*lhs)[0]);
        EXPECT_EQ((*result.getColumns().front())[1], (*rhs)[0]);
    };
    check_squash(first, second);
    check_squash(second, first);
}

TEST(ColumnReplicated, CloneResized)
{
    auto column = createColumn({"s1", "s2", "s3"}, {0, 1, 1, 2, 0, 0, 1, 2, 0});
    auto resized_column = column->cloneResized(6);
    checkColumn(assert_cast<const ColumnReplicated &>(*resized_column), {"s1", "s2", "s3"}, {0, 1, 1, 2, 0, 0});
    resized_column = resized_column->cloneResized(3);
    checkColumn(assert_cast<const ColumnReplicated &>(*resized_column), {"s1", "s2"}, {0, 1, 1});
    resized_column = resized_column->cloneResized(1);
    checkColumn(assert_cast<const ColumnReplicated &>(*resized_column), {"s1"}, {0});
    resized_column = resized_column->cloneResized(3);
    checkColumn(assert_cast<const ColumnReplicated &>(*resized_column), {"s1", ""}, {0, 1, 1});
}


TEST(ColumnReplicated, PopBack)
{
    auto column = createColumn({"s1", "s2", "s3"}, {2, 1, 1, 2, 0, 0, 1, 2, 0});
    column->popBack(3);
    checkColumn(*column, {"s1", "s2", "s3"}, {2, 1, 1, 2, 0, 0});
    column->popBack(3);
    checkColumn(*column, {"s1", "s2", "s3"}, {2, 1, 1});
    column->popBack(2);
    checkColumn(*column, {"s1", "s2", "s3"}, {2});
}

TEST(ColumnReplicated, Filter)
{
    auto column = createColumn({"s1", "s2", "s3"}, {2, 1, 1, 2, 0, 0, 1, 2, 0});
    IColumnFilter filter = {0, 0, 0, 1, 1, 0, 0, 0, 0};
    auto filtered_column = column->filter(filter, 2);
    checkColumn(*filtered_column, {"s1", "s2", "s3"}, {{2, 0}});
}

TEST(ColumnReplicated, Index)
{
    auto column = createColumn({"s1", "s2", "s3"}, {2, 1, 1, 2, 0, 0, 1, 2, 0});
    auto index_column = ColumnUInt64::create();
    index_column->getData() = {3, 4};
    auto filtered_column = column->index(*index_column, 0);
    checkColumn(*filtered_column, {"s1", "s2", "s3"}, {2, 0});
}

TEST(ColumnReplicated, Permute)
{
    auto column = createColumn({"s1", "s2", "s3"}, {2, 1, 1, 2, 0, 0, 1, 2, 0});
    IColumnPermutation permutation = {3, 4, 0, 1, 2, 5, 6, 7, 8};
    auto filtered_column = column->permute(permutation, 2);
    checkColumn(*filtered_column, {"s1", "s2", "s3"}, {2, 0});
}

TEST(ColumnReplicated, PermuteShorterThanColumnWithLimit)
{
    /// Relaxed contract: a permutation shorter than the column is legal when limit == perm.size()
    /// (see IColumn::permute / getLimitForPermutation). This is the case ORDER BY ... LIMIT
    /// produces for a replicated payload column. permute must succeed and take the first
    /// `limit` rows.
    auto column = createColumn({"s1", "s2", "s3"}, {2, 1, 1, 2, 0, 0, 1, 2, 0});
    IColumnPermutation permutation = {3, 4};
    auto permuted_column = column->permute(permutation, 2);
    checkColumn(*permuted_column, {"s1", "s2", "s3"}, {2, 0});
}

TEST(ColumnReplicated, PermuteTooShortForLimitThrows)
{
    /// Kept negative contract: perm.size() < min(size(), limit) is invalid and must throw.
    auto column = createColumn({"s1", "s2", "s3"}, {2, 1, 1, 2, 0, 0, 1, 2, 0});
    IColumnPermutation permutation = {3, 4};
    EXPECT_THROW(column->permute(permutation, 5), DB::Exception);
}

TEST(ColumnReplicated, InsertRangeFrom)
{
    auto column_to = createColumn({"s0", "s1"}, {0, 1});
    auto column_from = createColumn({"s2", "s3", "s4"}, {0, 1, 1, 2, 0, 0, 1, 2, 0});
    column_to->insertRangeFrom(*column_from, 3, 4);
    checkColumn(*column_to, {"s0", "s1", "s4", "s2", "s3"}, {0, 1, 2, 3, 3, 4});
}

TEST(ColumnReplicated, RollbackClearsInsertionCache)
{
    /// insertion_cache memoizes absolute indexes into nested_column keyed by the source id.
    /// rollback() shrinks nested_column and indexes, so it must invalidate the cache (like filter() does);
    /// otherwise a re-insert from the same source hits a stale entry, skips the real insert and stores a
    /// dangling index >= nested_column->size().
    MutableColumnPtr src_nested = ColumnUInt64::create();
    src_nested->insert(10);
    src_nested->insert(11);
    src_nested->insert(12);
    MutableColumnPtr src_indexes = ColumnUInt8::create();
    src_indexes->insert(0);
    src_indexes->insert(1);
    src_indexes->insert(2);
    auto src = ColumnReplicated::create(std::move(src_nested), std::move(src_indexes));

    MutableColumnPtr dest_nested = ColumnUInt64::create();
    auto dest = ColumnReplicated::create(std::move(dest_nested));
    auto checkpoint = dest->getCheckpoint();

    dest->insertFrom(*src, 0);
    dest->insertFrom(*src, 1);
    dest->insertFrom(*src, 2);
    ASSERT_EQ(dest->size(), 3);
    ASSERT_EQ(dest->getNestedColumn()->size(), 3);

    dest->rollback(*checkpoint);
    ASSERT_EQ(dest->size(), 0);
    ASSERT_EQ(dest->getNestedColumn()->size(), 0);

    /// Re-insert the source value that was cached before the rollback.
    dest->insertFrom(*src, 2);
    ASSERT_EQ(dest->size(), 1);
    /// The value must have been re-inserted into nested_column (cache miss), not skipped via a stale entry.
    ASSERT_EQ(dest->getNestedColumn()->size(), 1)
        << "rollback() left a stale insertion_cache; the re-insert was skipped and the stored index is dangling";
    ASSERT_LT(assert_cast<const ColumnReplicated &>(*dest).getIndexes().getIndexAt(0), dest->getNestedColumn()->size());
    auto full = assert_cast<const ColumnReplicated &>(*dest).convertToFullColumnIfReplicated();
    ASSERT_EQ(full->size(), 1u);
    ASSERT_EQ(full->getUInt(0), 12u);
}

TEST(ColumnReplicated, DeduplicationIsDecidedPerSource)
{
    /// A source with small values inserted first must not stop a source with large values from sharing them.
    auto narrow = createColumn({"a", "b"}, {0, 1, 0, 1});
    const String wide_a(2000, 'x');
    const String wide_b(2000, 'y');
    auto wide = createColumn({wide_a, wide_b}, {0, 1, 0, 1});

    auto dest = ColumnReplicated::create(MutableColumnPtr(ColumnString::create()));
    for (size_t row = 0; row != narrow->size(); ++row)
        dest->insertFrom(*narrow, row);
    for (size_t row = 0; row != wide->size(); ++row)
        dest->insertFrom(*wide, row);

    /// Small values are copied unless repeated consecutively, large values are stored once.
    checkColumn(*dest, {"a", "b", "a", "b", wide_a, wide_b}, {0, 1, 2, 3, 4, 5, 4, 5});
}

TEST(ColumnReplicated, IndicesOfNonDefaultRows)
{
    auto column = createColumn({"s1", "s2", "", "s3", ""}, {0, 1, 1, 3, 2, 0, 0, 3, 1, 2, 0, 3, 4});
    IColumn::Offsets offsets;
    column->getIndicesOfNonDefaultRows(offsets, 0, column->size());
    ASSERT_EQ(offsets.size(), 10);
    ASSERT_EQ(offsets, IColumn::Offsets({0, 1, 2, 3, 5, 6, 7, 8, 10, 11}));
}

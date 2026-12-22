#include <gtest/gtest.h>
#include <config.h>

#include <Storages/MergeTree/PostingListCursor.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/IPostingListCodec.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Storages/MergeTree/TextIndexPostingsRankCursor.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <IO/VarInt.h>
#include <Disks/DiskLocal.h>
#include <Disks/SingleDiskVolume.h>

#include <absl/container/flat_hash_set.h>

#include <IO/WriteBufferFromString.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <random>
#include <set>
#include <vector>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

using namespace DB;
namespace fs = std::filesystem;

namespace
{

/// Helper: build a TokenPostingsInfo with an embedded Roaring bitmap from a sorted vector of doc IDs.
TokenPostingsInfo makeEmbeddedInfo(const std::vector<uint32_t> & doc_ids)
{
    TokenPostingsInfo info;
    info.cardinality = static_cast<UInt32>(doc_ids.size());

    info.embedded_postings.assign(doc_ids.begin(), doc_ids.end());

    if (!doc_ids.empty())
    {
        info.ranges.emplace_back(doc_ids.front(), doc_ids.back());
        info.offsets.emplace_back(); // dummy, not used for embedded
    }

    return info;
}

/// Helper: build TokenPostingsInfo for a materialized raw single-block posting list.
/// This matches how lazy mode wraps `RawPostings | SingleBlock` tokens after the reader fix:
/// the original on-disk format is raw, but the granule already materialized it into a bitmap.
TokenPostingsInfo makeMaterializedSingleBlockInfo(const std::vector<uint32_t> & doc_ids)
{
    TokenPostingsInfo info = makeEmbeddedInfo(doc_ids);
    info.header = PostingsSerialization::Flags::RawPostings | PostingsSerialization::Flags::SingleBlock;
    return info;
}

/// Helper: create a PostingListCursor for an embedded posting list by flattening the embedded
/// Roaring bitmap into a shared sorted array — mirroring how callers feed already-decoded postings
/// to the shared-array cursor.
PostingListCursorPtr makeEmbeddedCursor(const TokenPostingsInfo & info)
{
    auto flat = std::make_shared<PaddedPODArray<UInt32>>(info.cardinality);
    std::copy(info.embedded_postings.begin(), info.embedded_postings.end(), flat->begin());
    return std::make_shared<PostingListCursor>(PaddedPODArrayPtr(std::move(flat)));
}

/// Helper: generate a sequence of doc IDs: {start, start+step, start+2*step, ...}
std::vector<uint32_t> generateRange(uint32_t start, uint32_t count, uint32_t step = 1)
{
    std::vector<uint32_t> result;
    result.reserve(count);
    for (uint32_t i = 0; i < count; ++i)
        result.push_back(start + i * step);
    return result;
}

/// Helper: collect all remaining doc IDs from a cursor using next().
/// For non-embedded cursors, advance() must be called first to decode the first packed block.
std::vector<uint32_t> drainCursor(PostingListCursorPtr cursor)
{
    std::vector<uint32_t> result;
    while (cursor->valid())
    {
        result.push_back(cursor->value());
        cursor->next();
    }
    return result;
}

/// Helper: advance to the first doc, then drain.
/// Used for multi-block (non-embedded) cursors where construction only loads the
/// Index Section but does not decode any packed block.
std::vector<uint32_t> advanceAndDrainCursor(PostingListCursorPtr cursor, uint32_t first_doc)
{
    cursor->advance(first_doc);
    return drainCursor(cursor);
}

/// Helper: do linearOr into a buffer and return the set bits as doc IDs.
std::vector<uint32_t> linearOrToDocIds(PostingListCursorPtr cursor, size_t row_offset, size_t num_rows)
{
    std::vector<UInt8> buf(num_rows, 0);
    cursor->linearOr(buf.data(), row_offset, num_rows);
    std::vector<uint32_t> result;
    for (size_t i = 0; i < num_rows; ++i)
        if (buf[i])
            result.push_back(static_cast<uint32_t>(row_offset + i));
    return result;
}

/// Helper: resolve tokens to a deduped cursor vector via `postings`.
std::vector<PostingListCursorPtr> resolveTokenCursors(
    const PostingListCursorMap & postings,
    const VectorWithMemoryTracking<String> & tokens)
{
    std::vector<PostingListCursorPtr> cursors;
    cursors.reserve(tokens.size());

    absl::flat_hash_set<const PostingListCursor *> seen;
    seen.reserve(tokens.size());

    for (const auto & token : tokens)
    {
        auto it = postings.find(token);
        if (it != postings.end() && seen.insert(it->second.get()).second)
            cursors.push_back(it->second);
    }

    return cursors;
}

/// Helper: convert the cursors to raw pointers.
std::vector<PostingListCursor *> rawCursors(const std::vector<PostingListCursorPtr> & cursors)
{
    std::vector<PostingListCursor *> raw;
    raw.reserve(cursors.size());
    for (const auto & cursor : cursors)
        raw.push_back(cursor.get());
    return raw;
}

/// Helper: sort the cursors and perform union, as the reader does.
void unionSorted(IColumn & column, const std::vector<PostingListCursorPtr> & cursors, size_t column_offset, size_t row_offset, size_t num_rows)
{
    auto sorted = rawCursors(cursors);
    sortCursorsForUnion(sorted);
    lazyUnionPostingLists(column, sorted, column_offset, row_offset, num_rows);
}

/// Helper: sort the cursors, resolve the algorithm and perform intersection, as the reader does.
void intersectSorted(
    IColumn & column,
    const std::vector<PostingListCursorPtr> & cursors,
    size_t column_offset,
    size_t row_offset,
    size_t num_rows,
    TextIndexPostingsIntersectionAlgorithm algorithm)
{
    auto sorted = rawCursors(cursors);
    sortCursorsForIntersection(sorted);
    LazyPostingsStats stats;
    lazyIntersectPostingLists(column, sorted, column_offset, row_offset, num_rows, chooseIntersectionAlgorithm(sorted, algorithm), stats);
}

/// Helper: perform intersection using lazyIntersectPostingLists and return doc IDs.
std::vector<uint32_t> intersectAndCollect(
    PostingListCursorMap & postings,
    const VectorWithMemoryTracking<String> & tokens,
    size_t row_offset,
    size_t num_rows,
    bool brute_force)
{
    auto algorithm = brute_force
        ? TextIndexPostingsIntersectionAlgorithm::BruteForce
        : TextIndexPostingsIntersectionAlgorithm::Leapfrog;
    auto col = ColumnUInt8::create(num_rows, UInt8(0));
    auto cursors = resolveTokenCursors(postings, tokens);
    intersectSorted(*col, cursors, 0, row_offset, num_rows, algorithm);
    const auto & data = col->getData();
    std::vector<uint32_t> result;
    for (size_t i = 0; i < num_rows; ++i)
        if (data[i])
            result.push_back(static_cast<uint32_t>(row_offset + i));
    return result;
}

/// Helper: perform union using lazyUnionPostingLists and return doc IDs.
std::vector<uint32_t> unionAndCollect(
    PostingListCursorMap & postings,
    const VectorWithMemoryTracking<String> & tokens,
    size_t row_offset,
    size_t num_rows)
{
    auto col = ColumnUInt8::create(num_rows, UInt8(0));
    auto cursors = resolveTokenCursors(postings, tokens);
    unionSorted(*col, cursors, 0, row_offset, num_rows);
    const auto & data = col->getData();
    std::vector<uint32_t> result;
    for (size_t i = 0; i < num_rows; ++i)
        if (data[i])
            result.push_back(static_cast<uint32_t>(row_offset + i));
    return result;
}

/// Result of building multi-block test data.
struct MultiBlockTestData
{
    std::vector<char> buffer;       /// The contiguous .pst-like data buffer
    TokenPostingsInfo info;         /// Populated TokenPostingsInfo
    std::vector<uint32_t> all_docs; /// All doc IDs in order (for verification)

    /// Resources kept alive for cursor (populated by makeMultiBlockCursor).
    mutable std::shared_ptr<DiskLocal> disk;
    mutable std::shared_ptr<SingleDiskVolume> volume;
    mutable std::shared_ptr<DataPartStorageOnDiskFull> storage_holder;
    mutable std::unique_ptr<MergeTreeReaderStreamSingleColumnWholePart> stream;
    /// Fresh per-test segment cache (compressed cursors require one).
    mutable std::shared_ptr<TextIndexPostingsCache> cache;
};

/// Build a multi-segment TokenPostingsInfo and data buffer for testing.
///
/// @param blocks  Vector of sorted doc ID vectors, one per segment.
///                Each segment is encoded independently using SegmentedPostingListCodec.
///
/// Returns a MultiBlockTestData with the binary buffer, TokenPostingsInfo, and flattened doc list.
MultiBlockTestData makeMultiBlockData(
    const std::vector<std::vector<uint32_t>> & blocks,
    IPostingListCodec::Type block_codec_type = IPostingListCodec::Type::Bitpacking)
{
    MultiBlockTestData result;
    auto & info = result.info;

    if (blocks.empty())
        return result;

    /// Flatten all doc IDs for verification
    for (const auto & block_docs : blocks)
        result.all_docs.insert(result.all_docs.end(), block_docs.begin(), block_docs.end());

    info.cardinality = static_cast<UInt32>(result.all_docs.size());
    info.header = PostingsSerialization::Flags::IsCompressed
                | PostingsSerialization::Flags::HasBlockIndex;

    /// Encode each segment using the production codec.
    /// Each block becomes one segment in the .pst stream.
    /// A segment size large enough to hold all docs in one segment.
    const auto codec_for_context = PostingListCodecFactory::createPostingListCodec(block_codec_type);
    const PostingListBuildContext context
    {
        *codec_for_context,
        1 << 20,
        /*enable_positions=*/false,
        TextIndexScoringKind::None,
        nullptr,
    };

    WriteBufferFromOwnString out;
    for (const auto & block_docs : blocks)
    {
        SegmentedPostingListCodec codec(block_codec_type, 1 << 20, TextIndexScoringKind::None);
        codec.append(block_docs, /*weights=*/{}, context);
        codec.serializeTo(out, info);
    }

    auto str = out.str();
    result.buffer.assign(str.begin(), str.end());
    return result;
}

/// Helper: create a PostingListCursor for multi-block test data.
/// Writes the binary buffer to a temporary .pst file, constructs a real
/// MergeTreeReaderStreamSingleColumn via DiskLocal + DataPartStorageOnDiskFull,
/// and uses the production PostingListCursor constructor.
PostingListCursorPtr makeMultiBlockCursor(const MultiBlockTestData & data)
{
    /// Create a unique temp directory for this test invocation
    auto tmp_dir = fs::temp_directory_path() / ("gtest_plc_" + std::to_string(reinterpret_cast<uintptr_t>(&data)));
    fs::create_directories(tmp_dir / "part");

    /// Write the binary buffer to a .pst file
    {
        auto out_path = tmp_dir / "part" / "stream.pst";
        std::ofstream ofs(out_path, std::ios::binary);
        ofs.write(data.buffer.data(), static_cast<std::streamsize>(data.buffer.size()));
    }

    /// Construct the stream infrastructure — resources stored in `data` (mutable)
    /// to keep them alive as long as the test holds `data`.
    data.disk = std::make_shared<DiskLocal>("test_disk", tmp_dir.string() + "/");
    data.volume = std::make_shared<SingleDiskVolume>("test_vol", data.disk);
    data.storage_holder = std::make_shared<DataPartStorageOnDiskFull>(data.volume, "", "part");

    auto settings = MergeTreeReaderSettings::createFromSettings();
    settings.is_compressed = false;

    static constexpr size_t marks_count = 1;
    data.stream = std::make_unique<MergeTreeReaderStreamSingleColumnWholePart>(
        data.storage_holder,
        "stream",
        ".pst",
        marks_count,
        MarkRanges{{0, marks_count}},
        settings,
        /*uncompressed_cache=*/nullptr,
        data.buffer.size(),
        /*marks_loader=*/nullptr,
        ReadBufferFromFileBase::ProfileCallback{},
        CLOCK_MONOTONIC_COARSE);

    /// Force stream initialization so that plain_file_buffer is ready
    /// before the cursor calls advanceToMark.
    data.stream->getDataBuffer();

    if (!data.cache)
        data.cache = std::make_shared<TextIndexPostingsCache>("SLRU", 1ULL << 30, 0, 0.5);

    return std::make_shared<PostingListCursor>(*data.stream, data.info, TextIndexScoringKind::None, data.cache.get());
}

} // anonymous namespace


// ===========================================================================================
// Section 1: Basic cursor operations (embedded path)
// ===========================================================================================

TEST(PostingListCursorTest, EmptyEmbeddedCursor)
{
    auto info = makeEmbeddedInfo({});
    auto cursor = makeEmbeddedCursor(info);
    /// Empty embedded bitmap should still create a cursor, but it should be invalid
    /// because there are no doc_ids to iterate.
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, SingleDocEmbedded)
{
    auto info = makeEmbeddedInfo({42});
    auto cursor = makeEmbeddedCursor(info);

    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 42u);
    EXPECT_EQ(cursor->cardinality(), 1u);

    cursor->next();
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, MultipleDocsSequentialIteration)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto drained = drainCursor(cursor);
    EXPECT_EQ(drained, docs);
}

TEST(PostingListCursorTest, LargeEmbeddedCursor)
{
    auto docs = generateRange(0, 6);
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto drained = drainCursor(cursor);
    EXPECT_EQ(drained, docs);
}

TEST(PostingListCursorTest, OversizedEmbeddedCursorExceedsBlockSize)
{
    constexpr uint32_t count = 500; // > BLOCK_SIZE, so the posting list spans multiple packed blocks
    auto docs = generateRange(1, count, 3);
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    EXPECT_EQ(cursor->cardinality(), count);
    auto drained = drainCursor(cursor);
    EXPECT_EQ(drained, docs);
}

TEST(PostingListCursorTest, OversizedEmbeddedCursorAdvance)
{
    auto docs = generateRange(0, 300, 2); // 0, 2, 4, ..., 598
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    /// Advance into the middle of an oversized embedded list and drain.
    cursor->advance(200);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 200U);

    std::vector<uint32_t> remaining;
    while (cursor->valid())
    {
        remaining.push_back(cursor->value());
        cursor->next();
    }

    std::vector<uint32_t> expected(docs.begin() + 100, docs.end());
    EXPECT_EQ(remaining, expected);
}

TEST(PostingListCursorTest, SparseEmbeddedCursor)
{
    auto docs = generateRange(100, 5, 100); // 100,200,300,400,500
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto drained = drainCursor(cursor);
    EXPECT_EQ(drained, docs);
}

TEST(PostingListCursorTest, NextAfterInvalidIsNoop)
{
    auto info = makeEmbeddedInfo({5});
    auto cursor = makeEmbeddedCursor(info);
    cursor->next();
    EXPECT_FALSE(cursor->valid());
    cursor->next(); // Should not crash
    EXPECT_FALSE(cursor->valid());
    cursor->next(); // Multiple calls after invalid
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, EmbeddedCursorsOverSameInfoAreIndependent)
{
    auto info = makeEmbeddedInfo({10, 20, 30, 40});

    auto cursor1 = makeEmbeddedCursor(info);
    cursor1->advance(30);
    ASSERT_TRUE(cursor1->valid());
    EXPECT_EQ(cursor1->value(), 30U);
    cursor1->next();
    ASSERT_TRUE(cursor1->valid());
    EXPECT_EQ(cursor1->value(), 40U);

    auto cursor2 = makeEmbeddedCursor(info);
    cursor2->advance(10);
    ASSERT_TRUE(cursor2->valid());
    EXPECT_EQ(cursor2->value(), 10U);
}


// ===========================================================================================
// Section 2: Seek operations
// ===========================================================================================

TEST(PostingListCursorTest, SeekToExactValue)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(30);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 30u);
}

TEST(PostingListCursorTest, SeekToNonExistentGoesToNext)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(25);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 30u);
}

TEST(PostingListCursorTest, SeekBeyondLastInvalidates)
{
    std::vector<uint32_t> docs = {10, 20, 30};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(31);
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, SeekToFirstDoc)
{
    std::vector<uint32_t> docs = {10, 20, 30};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(10);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 10u);
}

TEST(PostingListCursorTest, MultiBlockCursorsOverSameStreamAreIndependent)
{
    auto data = makeMultiBlockData({
        generateRange(100, 64, 2),
        generateRange(400, 64, 2),
    });

    /// `makeMultiBlockCursor` lazily writes the `.pst` file and builds `data.stream`
    /// as a side effect — use it for `cursor1` so the stream is initialised, then
    /// construct `cursor2` directly to verify that two cursors over the same stream
    /// hold independent iteration state.
    auto cursor1 = makeMultiBlockCursor(data);
    cursor1->advance(420);
    ASSERT_TRUE(cursor1->valid());
    EXPECT_EQ(cursor1->value(), 420u);
    cursor1->next();
    ASSERT_TRUE(cursor1->valid());
    EXPECT_EQ(cursor1->value(), 422u);

    auto cursor2 = std::make_shared<PostingListCursor>(*data.stream, data.info, TextIndexScoringKind::None, data.cache.get());
    cursor2->advance(100);
    ASSERT_TRUE(cursor2->valid());
    EXPECT_EQ(cursor2->value(), 100u);
}

TEST(PostingListCursorTest, SeekToLastDoc)
{
    std::vector<uint32_t> docs = {10, 20, 30};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(30);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 30u);

    cursor->next();
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, SeekToZero)
{
    std::vector<uint32_t> docs = {0, 5, 10};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(0);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 0u);
}

TEST(PostingListCursorTest, SeekBeforeFirst)
{
    std::vector<uint32_t> docs = {100, 200, 300};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(50);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 100u);
}

TEST(PostingListCursorTest, SeekProgressivelyForward)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50, 60};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(25);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 30u);

    cursor->advance(55);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 60u);

    cursor->advance(61);
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, SeekThenNext)
{
    std::vector<uint32_t> docs = {5, 10, 15, 20, 25, 30};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(15);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 15u);

    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 20u);

    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 25u);
}


// ===========================================================================================
// Section 3: Density and cardinality
// ===========================================================================================

TEST(PostingListCursorTest, CardinalityReflectsDocCount)
{
    auto info = makeEmbeddedInfo({1, 2, 3, 4, 5});
    auto cursor = makeEmbeddedCursor(info);
    EXPECT_EQ(cursor->cardinality(), 5u);
}

TEST(PostingListCursorTest, DensityPerfectlyDense)
{
    auto docs = generateRange(0, 5);
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);
    EXPECT_DOUBLE_EQ(cursor->density(), 1.0);
}

TEST(PostingListCursorTest, DensitySparse)
{
    std::vector<uint32_t> docs = {0, 100};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);
    EXPECT_NEAR(cursor->density(), 2.0 / 101.0, 1e-6);
}

TEST(PostingListCursorTest, DensitySingleDoc)
{
    auto info = makeEmbeddedInfo({42});
    auto cursor = makeEmbeddedCursor(info);
    EXPECT_DOUBLE_EQ(cursor->density(), 1.0);
}


// ===========================================================================================
// Section 4: linearOr (set bits for all doc IDs in range)
// ===========================================================================================

TEST(PostingListCursorTest, LinearOrFullRange)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto result = linearOrToDocIds(cursor, 0, 60);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, LinearOrPartialRange)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto result = linearOrToDocIds(cursor, 15, 30); // rows [15, 45)
    std::vector<uint32_t> expected = {20, 30, 40};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, LinearOrNoOverlap)
{
    std::vector<uint32_t> docs = {10, 20, 30};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto result = linearOrToDocIds(cursor, 100, 50);
    EXPECT_TRUE(result.empty());
}

TEST(PostingListCursorTest, LinearOrSingleRowMatch)
{
    std::vector<uint32_t> docs = {42};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto result = linearOrToDocIds(cursor, 42, 1);
    EXPECT_EQ(result, std::vector<uint32_t>{42});
}

TEST(PostingListCursorTest, LinearOrDenseRange)
{
    auto docs = generateRange(100, 6);
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto result = linearOrToDocIds(cursor, 0, 110);
    EXPECT_EQ(result, docs);
}


// ===========================================================================================
// Section 5: linearAnd (increment counts for matching rows)
// ===========================================================================================

TEST(PostingListCursorTest, LinearAndFullRange)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    std::vector<UInt8> buf(60, 0);
    cursor->linearAnd(buf.data(), 0, 60, 0);

    for (auto d : docs)
        EXPECT_EQ(buf[d], 1u) << "Expected buf[" << d << "] == 1";
    EXPECT_EQ(buf[0], 0u);
    EXPECT_EQ(buf[15], 0u);
}

TEST(PostingListCursorTest, LinearAndIncrementsExisting)
{
    std::vector<uint32_t> docs = {10, 20, 30};
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    std::vector<UInt8> buf(40, 1);
    cursor->linearAnd(buf.data(), 0, 40, 1);

    EXPECT_EQ(buf[10], 2u);
    EXPECT_EQ(buf[20], 2u);
    EXPECT_EQ(buf[30], 2u);
    EXPECT_EQ(buf[0], 1u);
    EXPECT_EQ(buf[5], 1u);
}


// ===========================================================================================
// Section 6: Two-cursor intersection
// ===========================================================================================

TEST(PostingListCursorTest, IntersectTwoIdentical)
{
    std::vector<uint32_t> docs = {10, 20, 30, 40, 50};
    auto info1 = makeEmbeddedInfo(docs);
    auto info2 = makeEmbeddedInfo(docs);
    auto c1 = makeEmbeddedCursor(info1);
    auto c2 = makeEmbeddedCursor(info2);

    PostingListCursorMap postings;
    postings["a"] = c1;
    postings["b"] = c2;

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 60, false);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, IntersectTwoDisjoint)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30});
    auto info2 = makeEmbeddedInfo({15, 25, 35});
    auto c1 = makeEmbeddedCursor(info1);
    auto c2 = makeEmbeddedCursor(info2);

    PostingListCursorMap postings;
    postings["a"] = c1;
    postings["b"] = c2;

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 50, false);
    EXPECT_TRUE(result.empty());
}

TEST(PostingListCursorTest, IntersectTwoPartialOverlap)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30, 40, 50});
    auto info2 = makeEmbeddedInfo({20, 30, 60, 70});
    auto c1 = makeEmbeddedCursor(info1);
    auto c2 = makeEmbeddedCursor(info2);

    PostingListCursorMap postings;
    postings["a"] = c1;
    postings["b"] = c2;

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 80, false);
    std::vector<uint32_t> expected = {20, 30};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, IntersectTwoDenseVsSparse)
{
    auto dense_docs = generateRange(0, 1000);
    auto sparse_docs = generateRange(0, 100, 10); // 0,10,20,...,990

    auto data_dense = makeMultiBlockData({dense_docs});
    auto data_sparse = makeMultiBlockData({sparse_docs});

    PostingListCursorMap postings;
    postings["dense"] = makeMultiBlockCursor(data_dense);
    postings["sparse"] = makeMultiBlockCursor(data_sparse);

    auto result = intersectAndCollect(postings, {"dense", "sparse"}, 0, 1000, false);
    EXPECT_EQ(result, sparse_docs);
}

TEST(PostingListCursorTest, IntersectTwoSingleCommon)
{
    auto info1 = makeEmbeddedInfo({1, 50, 100});
    auto info2 = makeEmbeddedInfo({49, 50, 51});
    auto c1 = makeEmbeddedCursor(info1);
    auto c2 = makeEmbeddedCursor(info2);

    PostingListCursorMap postings;
    postings["a"] = c1;
    postings["b"] = c2;

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 150, false);
    EXPECT_EQ(result, std::vector<uint32_t>{50});
}


// ===========================================================================================
// Section 7: Three-cursor intersection
// ===========================================================================================

TEST(PostingListCursorTest, IntersectThreeAllMatch)
{
    auto docs = generateRange(0, 5, 10); // 0,10,20,30,40
    auto info1 = makeEmbeddedInfo(docs);
    auto info2 = makeEmbeddedInfo(docs);
    auto info3 = makeEmbeddedInfo(docs);

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);
    postings["c"] = makeEmbeddedCursor(info3);

    auto result = intersectAndCollect(postings, {"a", "b", "c"}, 0, 50, false);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, IntersectThreePartialOverlap)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30, 40, 50, 60});
    auto info2 = makeEmbeddedInfo({15, 20, 30, 45, 60});
    auto info3 = makeEmbeddedInfo({20, 25, 30, 55, 60});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);
    postings["c"] = makeEmbeddedCursor(info3);

    auto result = intersectAndCollect(postings, {"a", "b", "c"}, 0, 70, false);
    std::vector<uint32_t> expected = {20, 30, 60};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, IntersectThreeNoCommon)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30});
    auto info2 = makeEmbeddedInfo({11, 21, 31});
    auto info3 = makeEmbeddedInfo({12, 22, 32});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);
    postings["c"] = makeEmbeddedCursor(info3);

    auto result = intersectAndCollect(postings, {"a", "b", "c"}, 0, 50, false);
    EXPECT_TRUE(result.empty());
}


// ===========================================================================================
// Section 8: Four-cursor intersection
// ===========================================================================================

TEST(PostingListCursorTest, IntersectFourAllOverlap)
{
    auto docs = generateRange(0, 5, 10); // 0,10,20,30,40
    auto info1 = makeEmbeddedInfo(docs);
    auto info2 = makeEmbeddedInfo(docs);
    auto info3 = makeEmbeddedInfo(docs);
    auto info4 = makeEmbeddedInfo(docs);

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);
    postings["c"] = makeEmbeddedCursor(info3);
    postings["d"] = makeEmbeddedCursor(info4);

    auto result = intersectAndCollect(postings, {"a", "b", "c", "d"}, 0, 50, false);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, IntersectFourMixedSelectivity)
{
    // Dense: every 2nd
    auto docs1 = generateRange(0, 500, 2);
    // Sparse: every 3rd
    auto docs2 = generateRange(0, 334, 3);
    // Sparser: every 5th
    auto docs3 = generateRange(0, 200, 5);
    // Sparsest: every 7th
    auto docs4 = generateRange(0, 143, 7);

    auto data1 = makeMultiBlockData({docs1});
    auto data2 = makeMultiBlockData({docs2});
    auto data3 = makeMultiBlockData({docs3});
    auto data4 = makeMultiBlockData({docs4});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data1);
    postings["b"] = makeMultiBlockCursor(data2);
    postings["c"] = makeMultiBlockCursor(data3);
    postings["d"] = makeMultiBlockCursor(data4);

    auto result = intersectAndCollect(postings, {"a", "b", "c", "d"}, 0, 1000, false);

    // LCM(2,3,5,7) = 210
    std::vector<uint32_t> expected;
    for (uint32_t i = 0; i < 1000; i += 210)
        expected.push_back(i);
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 9: Five to eight cursor intersection
// ===========================================================================================

TEST(PostingListCursorTest, IntersectFiveCursors)
{
    // Every i-th prime: 2,3,5,7,11 -> LCM=2310
    auto docs1 = generateRange(0, 500, 2);
    auto docs2 = generateRange(0, 334, 3);
    auto docs3 = generateRange(0, 200, 5);
    auto docs4 = generateRange(0, 143, 7);
    auto docs5 = generateRange(0, 91, 11);

    auto data1 = makeMultiBlockData({docs1});
    auto data2 = makeMultiBlockData({docs2});
    auto data3 = makeMultiBlockData({docs3});
    auto data4 = makeMultiBlockData({docs4});
    auto data5 = makeMultiBlockData({docs5});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data1);
    postings["b"] = makeMultiBlockCursor(data2);
    postings["c"] = makeMultiBlockCursor(data3);
    postings["d"] = makeMultiBlockCursor(data4);
    postings["e"] = makeMultiBlockCursor(data5);

    auto result = intersectAndCollect(postings, {"a", "b", "c", "d", "e"}, 0, 1000, false);
    // Only 0 is common (LCM=2310, next would be 2310 which is >= 1000)
    EXPECT_EQ(result, std::vector<uint32_t>{0});
}

TEST(PostingListCursorTest, IntersectEightCursors)
{
    auto docs = generateRange(0, 6, 10); // 0,10,20,30,40,50
    std::vector<MultiBlockTestData> data(8);
    PostingListCursorMap postings;
    VectorWithMemoryTracking<String> tokens;

    for (int i = 0; i < 8; ++i)
    {
        data[i] = makeMultiBlockData({docs});
        String name = "t" + std::to_string(i);
        tokens.push_back(name);
    }
    for (int i = 0; i < 8; ++i)
        postings[tokens[i]] = makeMultiBlockCursor(data[i]);

    auto result = intersectAndCollect(postings, tokens, 0, 60, false);
    EXPECT_EQ(result, docs);
}


// ===========================================================================================
// Section 10: Nine+ cursor intersection
// ===========================================================================================

TEST(PostingListCursorTest, IntersectNineCursors)
{
    auto docs = generateRange(0, 3, 20); // 0,20,40
    std::vector<TokenPostingsInfo> infos(9);
    PostingListCursorMap postings;
    VectorWithMemoryTracking<String> tokens;

    for (int i = 0; i < 9; ++i)
    {
        infos[i] = makeEmbeddedInfo(docs);
        String name = "t" + std::to_string(i);
        tokens.push_back(name);
    }
    for (int i = 0; i < 9; ++i)
        postings[tokens[i]] = makeEmbeddedCursor(infos[i]);

    auto result = intersectAndCollect(postings, tokens, 0, 50, false);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, IntersectTenCursorsWithVaryingDocs)
{
    std::vector<MultiBlockTestData> data(10);
    PostingListCursorMap postings;
    VectorWithMemoryTracking<String> tokens;

    for (int i = 0; i < 10; ++i)
    {
        String name = "t" + std::to_string(i);
        tokens.push_back(name);
    }

    for (int i = 0; i < 10; ++i)
    {
        std::vector<uint32_t> docs;
        for (uint32_t d = 0; d < 1000; d += (i + 1))
            docs.push_back(d);
        data[i] = makeMultiBlockData({docs});
        postings[tokens[i]] = makeMultiBlockCursor(data[i]);
    }

    auto result = intersectAndCollect(postings, tokens, 0, 1000, false);
    // LCM(1,2,...,10) = 2520, so only 0 within [0,1000)
    EXPECT_EQ(result, std::vector<uint32_t>{0});
}


// ===========================================================================================
// Section 11: Brute-force intersection (intersectBruteForce)
// ===========================================================================================

TEST(PostingListCursorTest, BruteForceIntersectTwo)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30, 40, 50});
    auto info2 = makeEmbeddedInfo({20, 30, 60});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 70, true);
    std::vector<uint32_t> expected = {20, 30};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, BruteForceIntersectThree)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30, 40, 50});
    auto info2 = makeEmbeddedInfo({20, 30, 50, 60});
    auto info3 = makeEmbeddedInfo({5, 20, 30, 45, 50, 70});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);
    postings["c"] = makeEmbeddedCursor(info3);

    auto result = intersectAndCollect(postings, {"a", "b", "c"}, 0, 80, true);
    std::vector<uint32_t> expected = {20, 30, 50};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, BruteForceVsLeapfrogConsistency)
{
    std::mt19937 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    std::uniform_int_distribution<uint32_t> dist(0, 999);

    for (int trial = 0; trial < 10; ++trial)
    {
        std::vector<MultiBlockTestData> data(3);
        std::vector<std::vector<uint32_t>> all_docs(3);

        for (int i = 0; i < 3; ++i)
        {
            std::set<uint32_t> s;
            size_t count = 50 + trial * 20;
            while (s.size() < count)
                s.insert(dist(rng));
            all_docs[i].assign(s.begin(), s.end());
            data[i] = makeMultiBlockData({all_docs[i]});
        }

        // Brute force
        PostingListCursorMap postings_bf;
        postings_bf["a"] = makeMultiBlockCursor(data[0]);
        postings_bf["b"] = makeMultiBlockCursor(data[1]);
        postings_bf["c"] = makeMultiBlockCursor(data[2]);
        auto bf_result = intersectAndCollect(postings_bf, {"a", "b", "c"}, 0, 1000, true);

        // Leapfrog (low density threshold to force leapfrog)
        PostingListCursorMap postings_lf;
        postings_lf["a"] = makeMultiBlockCursor(data[0]);
        postings_lf["b"] = makeMultiBlockCursor(data[1]);
        postings_lf["c"] = makeMultiBlockCursor(data[2]);
        auto lf_result = intersectAndCollect(postings_lf, {"a", "b", "c"}, 0, 1000, false);

        EXPECT_EQ(bf_result, lf_result) << "Brute-force vs leapfrog mismatch at trial " << trial;
    }
}


// ===========================================================================================
// Section 12: Union (lazyUnionPostingLists)
// ===========================================================================================

TEST(PostingListCursorTest, UnionSingleCursor)
{
    std::vector<uint32_t> docs = {5, 15, 25};
    auto info = makeEmbeddedInfo(docs);

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info);

    auto result = unionAndCollect(postings, {"a"}, 0, 30);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, UnionTwoCursorsNoOverlap)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30});
    auto info2 = makeEmbeddedInfo({15, 25, 35});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    auto result = unionAndCollect(postings, {"a", "b"}, 0, 40);
    std::vector<uint32_t> expected = {10, 15, 20, 25, 30, 35};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, UnionTwoCursorsWithOverlap)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30, 40});
    auto info2 = makeEmbeddedInfo({20, 30, 50});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    auto result = unionAndCollect(postings, {"a", "b"}, 0, 60);
    std::vector<uint32_t> expected = {10, 20, 30, 40, 50};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, UnionMultipleCursors)
{
    auto info1 = makeEmbeddedInfo({1, 4, 7});
    auto info2 = makeEmbeddedInfo({2, 5, 8});
    auto info3 = makeEmbeddedInfo({3, 6, 9});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);
    postings["c"] = makeEmbeddedCursor(info3);

    auto result = unionAndCollect(postings, {"a", "b", "c"}, 0, 10);
    std::vector<uint32_t> expected = {1, 2, 3, 4, 5, 6, 7, 8, 9};
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 13: Intersection with row_offset (windowed intersection)
// ===========================================================================================

TEST(PostingListCursorTest, IntersectWithRowOffset)
{
    auto info1 = makeEmbeddedInfo({100, 200, 300, 400, 500});
    auto info2 = makeEmbeddedInfo({100, 200, 300, 400, 500});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    // Only look at rows [200, 400)
    auto result = intersectAndCollect(postings, {"a", "b"}, 200, 200, false);
    std::vector<uint32_t> expected = {200, 300};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, IntersectWindowExcludesAll)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30});
    auto info2 = makeEmbeddedInfo({10, 20, 30});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    auto result = intersectAndCollect(postings, {"a", "b"}, 100, 50, false);
    EXPECT_TRUE(result.empty());
}


// ===========================================================================================
// Section 14: Union with row_offset (windowed union)
// ===========================================================================================

TEST(PostingListCursorTest, UnionWithRowOffset)
{
    auto info1 = makeEmbeddedInfo({50, 100, 150, 200});
    auto info2 = makeEmbeddedInfo({75, 125, 175});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    // Look at rows [100, 200) -> 100 rows
    auto result = unionAndCollect(postings, {"a", "b"}, 100, 100);
    std::vector<uint32_t> expected = {100, 125, 150, 175};
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 15: Single cursor intersection (degenerate case, acts like OR)
// ===========================================================================================

TEST(PostingListCursorTest, IntersectSingleCursor)
{
    auto info = makeEmbeddedInfo({5, 10, 15, 20, 25});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info);

    auto result = intersectAndCollect(postings, {"a"}, 0, 30, false);
    std::vector<uint32_t> expected = {5, 10, 15, 20, 25};
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 16: Missing tokens in postings map
// ===========================================================================================

TEST(PostingListCursorTest, IntersectMissingToken)
{
    auto info = makeEmbeddedInfo({1, 2, 3});

    PostingListCursorMap postings;
    postings["exists"] = makeEmbeddedCursor(info);

    // "missing" token doesn't exist in map → should act as if 0 cursors intersect
    auto result = intersectAndCollect(postings, {"exists", "missing"}, 0, 10, false);
    // Only "exists" cursor is used, intersect with nothing → depends on implementation
    // Since only 1 cursor found, it should just do linearOr
    // But actually if only 1 cursor found out of 2 tokens, n=1 path is taken
    std::vector<uint32_t> expected = {1, 2, 3};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, UnionMissingToken)
{
    auto info = makeEmbeddedInfo({10, 20, 30});

    PostingListCursorMap postings;
    postings["exists"] = makeEmbeddedCursor(info);

    auto result = unionAndCollect(postings, {"exists", "missing"}, 0, 40);
    std::vector<uint32_t> expected = {10, 20, 30};
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 17: Empty intersection/union
// ===========================================================================================

TEST(PostingListCursorTest, IntersectZeroCursors)
{
    PostingListCursorMap postings;
    auto result = intersectAndCollect(postings, {}, 0, 100, false);
    EXPECT_TRUE(result.empty());
}

TEST(PostingListCursorTest, UnionZeroCursors)
{
    PostingListCursorMap postings;
    auto result = unionAndCollect(postings, {}, 0, 100);
    EXPECT_TRUE(result.empty());
}


// ===========================================================================================
// Section 18: Stress tests — large random intersections
// ===========================================================================================

TEST(PostingListCursorTest, StressRandomIntersectTwo)
{
    std::mt19937 rng(12345); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)

    for (int trial = 0; trial < 20; ++trial)
    {
        std::uniform_int_distribution<uint32_t> dist(0, 9999);
        std::set<uint32_t> s1; // NOLINT(readability-isolate-declaration)
        std::set<uint32_t> s2;

        size_t sz1 = 200 + trial * 50;
        size_t sz2 = 100 + trial * 30;
        while (s1.size() < sz1) s1.insert(dist(rng));
        while (s2.size() < sz2) s2.insert(dist(rng));

        std::vector<uint32_t> v1(s1.begin(), s1.end());
        std::vector<uint32_t> v2(s2.begin(), s2.end());

        // Compute expected intersection
        std::vector<uint32_t> expected;
        std::set_intersection(s1.begin(), s1.end(), s2.begin(), s2.end(), std::back_inserter(expected));

        auto data1 = makeMultiBlockData({v1});
        auto data2 = makeMultiBlockData({v2});

        PostingListCursorMap postings;
        postings["a"] = makeMultiBlockCursor(data1);
        postings["b"] = makeMultiBlockCursor(data2);

        auto result = intersectAndCollect(postings, {"a", "b"}, 0, 10000, false);
        EXPECT_EQ(result, expected) << "Mismatch at trial " << trial;
    }
}

TEST(PostingListCursorTest, StressRandomIntersectFour)
{
    std::mt19937 rng(54321); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)

    for (int trial = 0; trial < 10; ++trial)
    {
        std::uniform_int_distribution<uint32_t> dist(0, 4999);

        std::vector<std::set<uint32_t>> sets(4);
        std::vector<MultiBlockTestData> data(4);
        PostingListCursorMap postings;
        VectorWithMemoryTracking<String> tokens;

        for (int i = 0; i < 4; ++i)
        {
            size_t sz = 100 + trial * 30 + i * 20;
            while (sets[i].size() < sz) sets[i].insert(dist(rng));

            std::vector<uint32_t> v(sets[i].begin(), sets[i].end());
            data[i] = makeMultiBlockData({v});

            String name = "t" + std::to_string(i);
            tokens.push_back(name);
        }
        for (int i = 0; i < 4; ++i)
            postings[tokens[i]] = makeMultiBlockCursor(data[i]);

        // Compute expected 4-way intersection
        std::vector<uint32_t> tmp1; // NOLINT(readability-isolate-declaration)
        std::vector<uint32_t> tmp2;
        std::vector<uint32_t> expected;
        std::set_intersection(sets[0].begin(), sets[0].end(), sets[1].begin(), sets[1].end(), std::back_inserter(tmp1));
        std::set_intersection(sets[2].begin(), sets[2].end(), sets[3].begin(), sets[3].end(), std::back_inserter(tmp2));
        std::set_intersection(tmp1.begin(), tmp1.end(), tmp2.begin(), tmp2.end(), std::back_inserter(expected));

        auto result = intersectAndCollect(postings, tokens, 0, 5000, false);
        EXPECT_EQ(result, expected) << "Mismatch at trial " << trial;
    }
}

TEST(PostingListCursorTest, StressRandomUnion)
{
    std::mt19937 rng(99999); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)

    for (int trial = 0; trial < 10; ++trial)
    {
        std::uniform_int_distribution<uint32_t> dist(0, 999);

        std::set<uint32_t> all;
        std::vector<MultiBlockTestData> data(3);
        PostingListCursorMap postings;
        VectorWithMemoryTracking<String> tokens;

        for (int i = 0; i < 3; ++i)
        {
            std::set<uint32_t> s;
            size_t sz = 50 + trial * 10;
            while (s.size() < sz) s.insert(dist(rng));
            all.insert(s.begin(), s.end());

            std::vector<uint32_t> v(s.begin(), s.end());
            data[i] = makeMultiBlockData({v});

            String name = "t" + std::to_string(i);
            tokens.push_back(name);
        }
        for (int i = 0; i < 3; ++i)
            postings[tokens[i]] = makeMultiBlockCursor(data[i]);

        std::vector<uint32_t> expected(all.begin(), all.end());
        auto result = unionAndCollect(postings, tokens, 0, 1000);
        EXPECT_EQ(result, expected) << "Mismatch at trial " << trial;
    }
}


// ===========================================================================================
// Section 19: Edge cases for intersection algorithms
// ===========================================================================================

TEST(PostingListCursorTest, IntersectOneCursorEndsEarly)
{
    auto info1 = makeEmbeddedInfo({10, 20, 30});
    auto docs2 = generateRange(10, 6, 10); // 10,20,30,40,50,60
    auto info2 = makeEmbeddedInfo(docs2);

    PostingListCursorMap postings;
    postings["short"] = makeEmbeddedCursor(info1);
    postings["long"] = makeEmbeddedCursor(info2);

    auto result = intersectAndCollect(postings, {"short", "long"}, 0, 70, false);
    std::vector<uint32_t> expected = {10, 20, 30};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, IntersectAllDocsAtMaxValue)
{
    uint32_t big = 1000000;
    auto info1 = makeEmbeddedInfo({big - 2, big - 1, big});
    auto info2 = makeEmbeddedInfo({big - 2, big - 1, big});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    auto result = intersectAndCollect(postings, {"a", "b"}, big - 2, 3, false);
    std::vector<uint32_t> expected = {big - 2, big - 1, big};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, IntersectLargeGapBetweenMatches)
{
    auto info1 = makeEmbeddedInfo({0, 10000, 20000});
    auto info2 = makeEmbeddedInfo({0, 10000, 20000});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 30000, false);
    std::vector<uint32_t> expected = {0, 10000, 20000};
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 20: Brute-force with high cardinality
// ===========================================================================================

TEST(PostingListCursorTest, BruteForceDenseLargeRange)
{
    auto docs1 = generateRange(0, 5000);
    auto docs2 = generateRange(0, 2500, 2); // 0,2,4,...,4998

    auto data1 = makeMultiBlockData({docs1});
    auto data2 = makeMultiBlockData({docs2});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data1);
    postings["b"] = makeMultiBlockCursor(data2);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 5000, true);
    EXPECT_EQ(result, docs2);
}


// ===========================================================================================
// Section 21: Cursor-level advance+next interleaving
// ===========================================================================================

TEST(PostingListCursorTest, AlternatingSeekAndNext)
{
    auto docs = generateRange(0, 6, 3); // 0,3,6,9,12,15
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    // Start: value should be 0
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 0u);

    // Seek to 2 -> should land on 3 (first multiple of 3 >= 2)
    cursor->advance(2);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 3u);

    // next() -> 6
    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 6u);

    // Seek to 10 -> should land on 12
    cursor->advance(10);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 12u);

    // next() -> 15
    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 15u);

    // next() -> invalid
    cursor->next();
    EXPECT_FALSE(cursor->valid());
}


// ===========================================================================================
// Section 22: Regression test for the two bugs that were fixed
// ===========================================================================================

/// The next() bug: when a cursor exhausts all packed blocks in one large block,
/// it should advance to the next large block (not just invalidate).
/// For embedded cursors, all data is in one "block", so this is implicitly tested
/// through the draining tests above. This test verifies the cursor properly exhausts
/// all elements.
TEST(PostingListCursorTest, NextExhaustsAllElementsProperly)
{
    auto docs = generateRange(0, 6);
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    size_t count = 0;
    while (cursor->valid())
    {
        EXPECT_EQ(cursor->value(), static_cast<uint32_t>(count));
        cursor->next();
        ++count;
    }
    EXPECT_EQ(count, 6u);
}

/// The advance() bug: advance on the slow path should start from the next large block,
/// not retry the current one. For embedded cursors, this manifests as: after advance
/// fails (target beyond all data), cursor should be invalid.
TEST(PostingListCursorTest, SeekBeyondEndMakesInvalid)
{
    auto info = makeEmbeddedInfo({10, 20, 30});
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(31);
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, SeekExactLastThenNextInvalidates)
{
    auto info = makeEmbeddedInfo({10, 20, 30});
    auto cursor = makeEmbeddedCursor(info);

    cursor->advance(30);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 30u);

    cursor->next();
    EXPECT_FALSE(cursor->valid());
}


// ===========================================================================================
// Section 23: Mixed algorithm paths — brute-force threshold switching
// ===========================================================================================

TEST(PostingListCursorTest, IntersectionAlgorithmSwitchesPath)
{
    // Two dense cursors: density ~= 1.0
    auto docs1 = generateRange(0, 100);
    auto docs2 = generateRange(0, 100);
    auto data1 = makeMultiBlockData({docs1});
    auto data2 = makeMultiBlockData({docs2});

    // Forced leapfrog
    {
        PostingListCursorMap postings;
        postings["a"] = makeMultiBlockCursor(data1);
        postings["b"] = makeMultiBlockCursor(data2);
        auto result = intersectAndCollect(postings, {"a", "b"}, 0, 100, false);
        EXPECT_EQ(result, docs1);
    }

    // Forced brute force
    {
        PostingListCursorMap postings;
        postings["a"] = makeMultiBlockCursor(data1);
        postings["b"] = makeMultiBlockCursor(data2);
        auto result = intersectAndCollect(postings, {"a", "b"}, 0, 100, true);
        EXPECT_EQ(result, docs1);
    }
}


// ===========================================================================================
// Section 24: Interleaving of cursors with very different cardinalities
// ===========================================================================================

TEST(PostingListCursorTest, HighlyAsymmetricCardinalities)
{
    // Cursor A: single doc at 500
    auto info1 = makeEmbeddedInfo({500});
    // Cursor B: 5000 docs
    auto docs2 = generateRange(0, 5000);
    auto data2 = makeMultiBlockData({docs2});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeMultiBlockCursor(data2);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 5000, false);
    EXPECT_EQ(result, std::vector<uint32_t>{500});
}

TEST(PostingListCursorTest, OneEmptyOneFullIntersection)
{
    auto info1 = makeEmbeddedInfo({});
    auto docs2 = generateRange(0, 100);
    auto data2 = makeMultiBlockData({docs2});

    PostingListCursorMap postings;
    postings["empty"] = makeEmbeddedCursor(info1);
    postings["full"] = makeMultiBlockCursor(data2);

    // The empty cursor is invalid from the start, so intersect should return empty.
    // But since the cursor is invalid after advance(0), intersect returns immediately.
    auto result = intersectAndCollect(postings, {"empty", "full"}, 0, 100, false);
    EXPECT_TRUE(result.empty());
}


// ===========================================================================================
// Section 25: Consecutive doc IDs
// ===========================================================================================

TEST(PostingListCursorTest, ConsecutiveDocIds)
{
    auto docs = generateRange(1000, 6);
    auto info = makeEmbeddedInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    auto result = drainCursor(cursor);
    EXPECT_EQ(result.size(), 6u);
    EXPECT_EQ(result.front(), 1000u);
    EXPECT_EQ(result.back(), 1005u);
}


// ===========================================================================================
// Section 26: Intersection with window at exactly the boundary of matching docs
// ===========================================================================================

TEST(PostingListCursorTest, WindowExactlyOnFirstMatch)
{
    auto info1 = makeEmbeddedInfo({50, 100, 150});
    auto info2 = makeEmbeddedInfo({50, 100, 150});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    // Window [50, 51) — exactly covers only doc 50
    auto result = intersectAndCollect(postings, {"a", "b"}, 50, 1, false);
    EXPECT_EQ(result, std::vector<uint32_t>{50});
}

TEST(PostingListCursorTest, WindowJustMissesMatch)
{
    auto info1 = makeEmbeddedInfo({50, 100, 150});
    auto info2 = makeEmbeddedInfo({50, 100, 150});

    PostingListCursorMap postings;
    postings["a"] = makeEmbeddedCursor(info1);
    postings["b"] = makeEmbeddedCursor(info2);

    // Window [51, 100) — misses 50, captures nothing (100 is at end boundary)
    auto result = intersectAndCollect(postings, {"a", "b"}, 51, 49, false);
    EXPECT_TRUE(result.empty());
}


// ===========================================================================================
// Section 27: Multi-large-block — basic next() iteration
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockSingleBlockSmall)
{
    /// Single large block with fewer than 128 docs (tail block only).
    std::vector<uint32_t> docs = generateRange(0, 50); // 0..49
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, MultiBlockSingleBlockExact128)
{
    /// Single large block with exactly 128+1 = 129 docs total.
    /// first_doc_id (doc 0) is stored separately, 128 docs encoded in one full packed block.
    std::vector<uint32_t> docs = generateRange(0, 129); // 0..128
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, MultiBlockSingleBlockWithTail)
{
    /// 200 docs total: first_doc_id + 199 encoded = 1 full block (128) + tail (71).
    std::vector<uint32_t> docs = generateRange(0, 200);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, MultiBlockTwoBlocks)
{
    /// Two large blocks.
    /// Block 0: docs 0..199 (first_doc_id=0, 199 encoded)
    /// Block 1: docs 300..499 (200 docs encoded)
    std::vector<uint32_t> block0 = generateRange(0, 200);
    std::vector<uint32_t> block1 = generateRange(300, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, data.all_docs);
}

TEST(PostingListCursorTest, MultiBlockThreeBlocks)
{
    /// Three large blocks with gaps.
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    std::vector<uint32_t> block2 = generateRange(1000, 100);
    auto data = makeMultiBlockData({block0, block1, block2});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, data.all_docs);
}

TEST(PostingListCursorTest, MultiBlockSparseDocsInBlocks)
{
    /// Sparse doc IDs within each block.
    std::vector<uint32_t> block0 = generateRange(0, 150, 3); // 0,3,6,...,447
    std::vector<uint32_t> block1 = generateRange(1000, 150, 5); // 1000,1005,...,1745
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, data.all_docs);
}


// ===========================================================================================
// Section 28: Multi-large-block — advance operations
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockSeekWithinFirstBlock)
{
    std::vector<uint32_t> block0 = generateRange(0, 200);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(100);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 100u);
}

TEST(PostingListCursorTest, MultiBlockSeekToSecondBlock)
{
    std::vector<uint32_t> block0 = generateRange(0, 200);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(500);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 500u);
}

TEST(PostingListCursorTest, MultiBlockSeekToGapBetweenBlocks)
{
    std::vector<uint32_t> block0 = generateRange(0, 200); // 0..199
    std::vector<uint32_t> block1 = generateRange(500, 200); // 500..699
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to 300 — beyond block 0, should land on block 1's first doc (500)
    cursor->advance(300);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 500u);
}

TEST(PostingListCursorTest, MultiBlockSeekBeyondAll)
{
    std::vector<uint32_t> block0 = generateRange(0, 200);
    std::vector<uint32_t> block1 = generateRange(500, 200); // ..699
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(700);
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, MultiBlockSeekProgressivelyAcrossBlocks)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    std::vector<uint32_t> block2 = generateRange(1000, 100);
    auto data = makeMultiBlockData({block0, block1, block2});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(50);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 50u);

    cursor->advance(600);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 600u);

    cursor->advance(1050);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 1050u);

    cursor->advance(1100);
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, MultiBlockSeekThenNext)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(148);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 148u);

    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 149u);

    /// next() should cross to block 1
    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 500u);

    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 501u);
}


// ===========================================================================================
// Section 29: Multi-large-block — linearOr
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockLinearOrFullRange)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 700);
    EXPECT_EQ(result, data.all_docs);
}

TEST(PostingListCursorTest, MultiBlockLinearOrPartialFirstBlock)
{
    std::vector<uint32_t> block0 = generateRange(0, 200);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 50, 100); // [50, 150)
    auto expected = generateRange(50, 100); // 50..149
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockLinearOrSecondBlockOnly)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 500, 200); // [500, 700)
    auto expected = generateRange(500, 200);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockLinearOrSpansBothBlocks)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 100, 550); // [100, 650)
    std::vector<uint32_t> expected;
    for (uint32_t d = 100; d < 150; ++d)
        expected.push_back(d);
    for (uint32_t d = 500; d < 650; ++d)
        expected.push_back(d);
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 30: Multi-large-block — linearAnd
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockLinearAndFullRange)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    /// linearAnd is designed to be called after linearOr (buffer already non-zero).
    /// Initialize to 1 to simulate prior linearOr pass.
    std::vector<UInt8> buf(700, 1);
    cursor->linearAnd(buf.data(), 0, 700, 1);

    for (auto d : data.all_docs)
        EXPECT_EQ(buf[d], 2u) << "Expected buf[" << d << "] == 2";

    /// Check some docs in the gap remain 1 (not incremented)
    EXPECT_EQ(buf[200], 1u);
    EXPECT_EQ(buf[400], 1u);
}

TEST(PostingListCursorTest, MultiBlockLinearAndIncrementsExisting)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    std::vector<UInt8> buf(700, 1);
    cursor->linearAnd(buf.data(), 0, 700, 1);

    for (auto d : data.all_docs)
        EXPECT_EQ(buf[d], 2u) << "Expected buf[" << d << "] == 2";
    EXPECT_EQ(buf[200], 1u);
}


// ===========================================================================================
// Section 31: Multi-large-block — packed block index binary search (advanceImpl)
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockSeekToMiddleOfPackedBlocks)
{
    /// Large block with 400 docs → 399 encoded → 3 full packed blocks + tail of 15.
    /// Seek should binary-search packed_block_last_doc_ids to find the right block.
    std::vector<uint32_t> docs = generateRange(0, 400);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to doc 200 → should be in packed block 1 (docs 129..256)
    cursor->advance(200);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 200u);

    /// Seek forward to 350 → should be in packed block 2
    cursor->advance(350);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 350u);
}

TEST(PostingListCursorTest, MultiBlockSeekExactPackedBlockBoundary)
{
    /// 257 docs → first_doc_id + 256 encoded → 2 full packed blocks.
    /// packed_block_last_doc_ids should be [128, 256].
    std::vector<uint32_t> docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to exactly doc 128 (last doc of first packed block)
    cursor->advance(128);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 128u);

    /// Seek to doc 129 (first doc of second packed block)
    cursor->advance(129);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 129u);
}


// ===========================================================================================
// Section 32: Multi-large-block — next() crossing packed block and large block boundaries
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockNextCrossesPackedBlockBoundary)
{
    /// 260 docs → first_doc_id + 259 encoded → 2 full blocks + tail of 3.
    std::vector<uint32_t> docs = generateRange(0, 260);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to last element in first packed block (doc 128)
    cursor->advance(128);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 128u);

    /// next() should cross to second packed block
    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 129u);
}

TEST(PostingListCursorTest, MultiBlockNextCrossesLargeBlockBoundary)
{
    std::vector<uint32_t> block0 = generateRange(0, 130); // 0..129
    std::vector<uint32_t> block1 = generateRange(500, 130); // 500..629
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    /// Drain to end of block 0
    cursor->advance(129);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 129u);

    /// next() should cross to block 1
    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 500u);
}


// ===========================================================================================
// Section 33: Multi-large-block — tail block handling
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockTailBlockOnly)
{
    /// 10 docs: first_doc_id + 9 encoded → single tail block (9 docs).
    std::vector<uint32_t> docs = generateRange(100, 10);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, MultiBlockExactlyOneFullBlock)
{
    /// 129 docs: first_doc_id + 128 encoded → exactly one full packed block (128).
    std::vector<uint32_t> docs = generateRange(0, 129);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, MultiBlockTailInSecondLargeBlock)
{
    /// Block 0: 129 docs (1 full packed block)
    /// Block 1: 50 docs (tail block only)
    std::vector<uint32_t> block0 = generateRange(0, 129);
    std::vector<uint32_t> block1 = generateRange(500, 50);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, data.all_docs);
}


// ===========================================================================================
// Section 34: Multi-large-block — intersection with multi-block cursors
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockIntersectTwoMultiBlockCursors)
{
    /// Cursor A: block0=[0..149], block1=[500..699]
    /// Cursor B: block0=[100..299], block1=[600..799]
    /// Intersection: [100..149] ∪ [600..699]
    auto data_a = makeMultiBlockData({generateRange(0, 150), generateRange(500, 200)});
    auto data_b = makeMultiBlockData({generateRange(100, 200), generateRange(600, 200)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 800, false);

    std::vector<uint32_t> expected;
    for (uint32_t d = 100; d < 150; ++d)
        expected.push_back(d);
    for (uint32_t d = 600; d < 700; ++d)
        expected.push_back(d);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockIntersectMultiBlockWithEmbedded)
{
    /// Multi-block cursor A: [0..199], [500..699]
    /// Embedded cursor B: {50, 150, 550, 650, 800}
    /// Intersection: {50, 150, 550, 650}
    auto data_a = makeMultiBlockData({generateRange(0, 200), generateRange(500, 200)});
    auto info_b = makeEmbeddedInfo({50, 150, 550, 650, 800});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeEmbeddedCursor(info_b);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 1000, false);
    std::vector<uint32_t> expected = {50, 150, 550, 650};
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockIntersectDisjoint)
{
    auto data_a = makeMultiBlockData({generateRange(0, 150)});
    auto data_b = makeMultiBlockData({generateRange(500, 150)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 700, false);
    EXPECT_TRUE(result.empty());
}


// ===========================================================================================
// Section 35: Multi-large-block — union with multi-block cursors
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockUnionTwoCursors)
{
    auto data_a = makeMultiBlockData({generateRange(0, 150)});
    auto data_b = makeMultiBlockData({generateRange(500, 150)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);

    auto result = unionAndCollect(postings, {"a", "b"}, 0, 700);
    std::vector<uint32_t> expected;
    for (uint32_t d = 0; d < 150; ++d) expected.push_back(d);
    for (uint32_t d = 500; d < 650; ++d) expected.push_back(d);
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 36: Multi-large-block — brute-force intersection
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockBruteForceIntersect)
{
    auto data_a = makeMultiBlockData({generateRange(0, 200), generateRange(500, 200)});
    auto data_b = makeMultiBlockData({generateRange(100, 200), generateRange(600, 200)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 800, true);

    std::vector<uint32_t> expected;
    for (uint32_t d = 100; d < 200; ++d)
        expected.push_back(d);
    for (uint32_t d = 600; d < 700; ++d)
        expected.push_back(d);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockBruteForceVsLeapfrogConsistency)
{
    auto data_a = makeMultiBlockData({generateRange(0, 200), generateRange(500, 200)});
    auto data_b = makeMultiBlockData({generateRange(50, 250), generateRange(550, 250)});

    // Brute force
    {
        PostingListCursorMap postings;
        postings["a"] = makeMultiBlockCursor(data_a);
        postings["b"] = makeMultiBlockCursor(data_b);
        auto bf = intersectAndCollect(postings, {"a", "b"}, 0, 800, true);

        PostingListCursorMap postings2;
        postings2["a"] = makeMultiBlockCursor(data_a);
        postings2["b"] = makeMultiBlockCursor(data_b);
        auto lf = intersectAndCollect(postings2, {"a", "b"}, 0, 800, false);

        EXPECT_EQ(bf, lf);
    }
}


// ===========================================================================================
// Section 37: Multi-large-block — large doc count stress test
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockLargeDocCount)
{
    /// 1000 docs in one block: first_doc_id + 999 encoded.
    /// 999 / 128 = 7 full blocks + tail of 103.
    std::vector<uint32_t> docs = generateRange(0, 1000);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, MultiBlockManyLargeBlocks)
{
    /// 5 large blocks of 130 docs each, with gaps.
    std::vector<std::vector<uint32_t>> blocks;
    for (int i = 0; i < 5; ++i)
        blocks.push_back(generateRange(static_cast<uint32_t>(i * 500), 130));

    auto data = makeMultiBlockData(blocks);
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, data.all_docs);
}

TEST(PostingListCursorTest, MultiBlockSeekAcrossManyBlocks)
{
    std::vector<std::vector<uint32_t>> blocks;
    for (int i = 0; i < 5; ++i)
        blocks.push_back(generateRange(static_cast<uint32_t>(i * 500), 130));

    auto data = makeMultiBlockData(blocks);
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to each block's midpoint
    for (int i = 0; i < 5; ++i)
    {
        uint32_t target = static_cast<uint32_t>(i * 500 + 65);
        cursor->advance(target);
        ASSERT_TRUE(cursor->valid()) << "Block " << i << " advance failed";
        EXPECT_EQ(cursor->value(), target) << "Block " << i;
    }

    /// Seek beyond last block
    cursor->advance(5000);
    EXPECT_FALSE(cursor->valid());
}


// ===========================================================================================
// Section 38: Multi-large-block — cardinality and density
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockCardinality)
{
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    EXPECT_EQ(cursor->cardinality(), 350u);
}


// ===========================================================================================
// Section 39: Multi-block — advance to middle packed block, then next() across large block boundary
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockSeekToMiddlePackedBlockThenDrainAcrossLargeBlock)
{
    /// Block 0: 400 docs (0..399) → first_doc_id + 399 encoded → 3 full packed blocks + tail.
    /// Block 1: 200 docs (1000..1199).
    /// Seek to doc 200 (middle of packed block 1), then next() all the way through
    /// block 0 and across into block 1.
    std::vector<uint32_t> block0 = generateRange(0, 400);
    std::vector<uint32_t> block1 = generateRange(1000, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(200);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 200u);

    /// Drain the rest and verify
    std::vector<uint32_t> result;
    while (cursor->valid())
    {
        result.push_back(cursor->value());
        cursor->next();
    }

    std::vector<uint32_t> expected;
    for (uint32_t d = 200; d < 400; ++d)
        expected.push_back(d);
    for (uint32_t d = 1000; d < 1200; ++d)
        expected.push_back(d);
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 40: Multi-block — advance on sparse doc IDs (gap values)
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockSparseSeekToGapValue)
{
    /// Sparse docs: 0,3,6,...,447 in block 0; 1000,1005,...,1745 in block 1.
    /// Seek to values that fall in gaps between actual doc IDs.
    std::vector<uint32_t> block0 = generateRange(0, 150, 3);  // 0,3,6,...,447
    std::vector<uint32_t> block1 = generateRange(1000, 150, 5); // 1000,1005,...,1745
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to 4 (between 3 and 6) → should land on 6
    cursor->advance(4);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 6u);

    /// Seek to 100 (between 99 and 102) → should land on 102
    cursor->advance(100);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 102u);

    /// Seek to 500 (in gap between blocks) → should land on 1000
    cursor->advance(500);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 1000u);

    /// Seek to 1001 (between 1000 and 1005) → should land on 1005
    cursor->advance(1001);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 1005u);

    /// Seek to 1746 (beyond last doc) → invalid
    cursor->advance(1746);
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, MultiBlockSparseSeekToFirstDocOfEachBlock)
{
    std::vector<uint32_t> block0 = generateRange(10, 150, 3);  // 10,13,...,457
    std::vector<uint32_t> block1 = generateRange(1000, 150, 5); // 1000,1005,...,1745
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to exact first doc of block 0
    cursor->advance(10);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 10u);

    /// Seek to exact first doc of block 1
    cursor->advance(1000);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 1000u);
}


// ===========================================================================================
// Section 41: Multi-block — linearOr/linearAnd when range misses all large blocks
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockLinearOrRangeBeforeAllBlocks)
{
    /// Block 0: 500..649, Block 1: 1000..1149
    /// Range [0, 100) is entirely before block 0.
    std::vector<uint32_t> block0 = generateRange(500, 150);
    std::vector<uint32_t> block1 = generateRange(1000, 150);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 100);
    EXPECT_TRUE(result.empty());
}

TEST(PostingListCursorTest, MultiBlockLinearOrRangeAfterAllBlocks)
{
    /// Block 0: 0..149, Block 1: 500..699
    /// Range [2000, 100) is entirely after all blocks.
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 2000, 100);
    EXPECT_TRUE(result.empty());
}

TEST(PostingListCursorTest, MultiBlockLinearOrRangeInGapBetweenBlocks)
{
    /// Block 0: 0..149, Block 1: 500..699
    /// Range [200, 200) = [200, 400) is in the gap.
    std::vector<uint32_t> block0 = generateRange(0, 150);
    std::vector<uint32_t> block1 = generateRange(500, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 200, 200);
    EXPECT_TRUE(result.empty());
}

TEST(PostingListCursorTest, MultiBlockLinearAndRangeBeforeAllBlocks)
{
    std::vector<uint32_t> block0 = generateRange(500, 150);
    std::vector<uint32_t> block1 = generateRange(1000, 150);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    std::vector<UInt8> buf(100, 1);
    cursor->linearAnd(buf.data(), 0, 100, 1);

    /// All values should remain 1 (no increments)
    for (size_t i = 0; i < 100; ++i)
        EXPECT_EQ(buf[i], 1u) << "Unexpected increment at offset " << i;
}


// ===========================================================================================
// Section 42: Multi-block — density computation verification
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockDensityPerfectlyDenseBlock0)
{
    /// Block 0: consecutive docs 0..199 → 200 total docs.
    /// large_block_doc_count = 199 (first_doc_id excluded from count).
    /// range = (0, 199), range_span = 200.
    /// density = (199 + 1) / 200 = 1.0
    std::vector<uint32_t> docs = generateRange(0, 200);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    EXPECT_DOUBLE_EQ(cursor->density(), 1.0);
}

TEST(PostingListCursorTest, MultiBlockDensitySparseBlock0)
{
    /// Block 0: sparse docs 0,3,6,...,447 → 150 docs total.
    /// large_block_doc_count = 149.
    /// range = (0, 447), range_span = 448.
    /// density = (149 + 1) / 448 = 150/448
    std::vector<uint32_t> docs = generateRange(0, 150, 3);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    double expected_density = 150.0 / 448.0;
    EXPECT_NEAR(cursor->density(), expected_density, 1e-6);
}

TEST(PostingListCursorTest, MultiBlockDensityAfterSeekToSecondLargeBlock)
{
    /// Block 0: 0..199 (dense, 200 docs).
    /// Block 1: 500,502,504,...,698 → 100 docs, step 2.
    /// Global density = cardinality / (global_end - global_begin + 1) = 300 / 699.
    /// Density is computed once at construction and does not change after advance.
    std::vector<uint32_t> block0 = generateRange(0, 200);
    std::vector<uint32_t> block1 = generateRange(500, 100, 2); // 500,502,...,698
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    double expected_density = 300.0 / 699.0;
    EXPECT_NEAR(cursor->density(), expected_density, 1e-6);

    /// Seek to block 1 — density stays the same (global).
    cursor->advance(500);
    ASSERT_TRUE(cursor->valid());
    EXPECT_NEAR(cursor->density(), expected_density, 1e-6);
}


// ===========================================================================================
// Section 43: Multi-block — 3-way and 4-way intersection with multi-block cursors
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockIntersectThreeMultiBlockCursors)
{
    /// Cursor A: [0..199], [500..699]
    /// Cursor B: [50..249], [550..749]
    /// Cursor C: [100..299], [600..799]
    /// Intersection: [100..199] ∪ [600..699]
    auto data_a = makeMultiBlockData({generateRange(0, 200), generateRange(500, 200)});
    auto data_b = makeMultiBlockData({generateRange(50, 200), generateRange(550, 200)});
    auto data_c = makeMultiBlockData({generateRange(100, 200), generateRange(600, 200)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    postings["c"] = makeMultiBlockCursor(data_c);

    auto result = intersectAndCollect(postings, {"a", "b", "c"}, 0, 800, false);

    std::vector<uint32_t> expected;
    for (uint32_t d = 100; d < 200; ++d) expected.push_back(d);
    for (uint32_t d = 600; d < 700; ++d) expected.push_back(d);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockIntersectFourMultiBlockCursors)
{
    /// Cursor A: [0..199]
    /// Cursor B: [50..249]
    /// Cursor C: [100..299]
    /// Cursor D: [150..349]
    /// Intersection: [150..199]
    auto data_a = makeMultiBlockData({generateRange(0, 200)});
    auto data_b = makeMultiBlockData({generateRange(50, 200)});
    auto data_c = makeMultiBlockData({generateRange(100, 200)});
    auto data_d = makeMultiBlockData({generateRange(150, 200)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    postings["c"] = makeMultiBlockCursor(data_c);
    postings["d"] = makeMultiBlockCursor(data_d);

    auto result = intersectAndCollect(postings, {"a", "b", "c", "d"}, 0, 400, false);

    std::vector<uint32_t> expected;
    for (uint32_t d = 150; d < 200; ++d) expected.push_back(d);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockIntersectFiveMultiBlock)
{
    /// All share [100..149].
    auto data_a = makeMultiBlockData({generateRange(0, 200)});
    auto data_b = makeMultiBlockData({generateRange(50, 200)});
    auto data_c = makeMultiBlockData({generateRange(100, 200)});
    auto data_d = makeMultiBlockData({generateRange(100, 150)});
    auto data_e = makeMultiBlockData({generateRange(100, 130)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    postings["c"] = makeMultiBlockCursor(data_c);
    postings["d"] = makeMultiBlockCursor(data_d);
    postings["e"] = makeMultiBlockCursor(data_e);

    auto result = intersectAndCollect(postings, {"a", "b", "c", "d", "e"}, 0, 400, false);

    /// Intersection is [100..229] ∩ each cursor. Cursor E is [100..229] (130 docs).
    /// Cursor D is [100..249]. Cursor C is [100..299]. Cursor B is [50..249]. Cursor A is [0..199].
    /// So intersection = [100..199] ∩ [100..229] = [100..199]
    std::vector<uint32_t> expected;
    for (uint32_t d = 100; d < 200; ++d) expected.push_back(d);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockIntersectThreeDisjoint)
{
    auto data_a = makeMultiBlockData({generateRange(0, 150)});
    auto data_b = makeMultiBlockData({generateRange(200, 150)});
    auto data_c = makeMultiBlockData({generateRange(400, 150)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    postings["c"] = makeMultiBlockCursor(data_c);

    auto result = intersectAndCollect(postings, {"a", "b", "c"}, 0, 600, false);
    EXPECT_TRUE(result.empty());
}


// ===========================================================================================
// Section 44: Multi-block — advance to first_doc_id with non-zero start
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockSeekToFirstDocIdNonZero)
{
    /// first_doc_id = 1000 (ranges[0].begin), stored separately.
    /// Seek to exactly 1000 should find it via the prepend_first_doc_id logic.
    std::vector<uint32_t> docs = generateRange(1000, 200); // 1000..1199
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(1000);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 1000u);

    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 1001u);
}

TEST(PostingListCursorTest, MultiBlockSeekBeforeFirstDocIdNonZero)
{
    /// first_doc_id = 500. Seek to 400 (before range) should land on 500.
    std::vector<uint32_t> docs = generateRange(500, 200); // 500..699
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(400);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 500u);
}

TEST(PostingListCursorTest, MultiBlockDrainFromFirstDocIdNonZero)
{
    /// Verify all docs including first_doc_id are returned when draining.
    std::vector<uint32_t> docs = generateRange(5000, 300); // 5000..5299
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, 5000);
    EXPECT_EQ(result, docs);
}


// ===========================================================================================
// Section 45: Multi-block — need_advance_before_decode state transitions
//   Seek sets need_advance=true, decodeNextBlock clears it, subsequent next()
//   should do sequential reads (no redundant advance).
//   We verify indirectly: advance to a packed block, then next() through
//   the remaining packed blocks and into the next large block.
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockSeekThenSequentialNextThroughMultiplePackedBlocks)
{
    /// 500 docs in block 0 → first_doc_id + 499 encoded → 3 full blocks + tail.
    /// 200 docs in block 1.
    /// Seek to doc 200 (packed block 1), then next() all the way.
    std::vector<uint32_t> block0 = generateRange(0, 500);
    std::vector<uint32_t> block1 = generateRange(1000, 200);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(200);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 200u);

    /// Walk through remaining packed blocks in block 0
    uint32_t prev = 200;
    while (cursor->valid() && cursor->value() < 500)
    {
        EXPECT_GE(cursor->value(), prev);
        prev = cursor->value();
        cursor->next();
    }

    /// Should now be at block 1
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 1000u);

    /// Walk through block 1
    prev = 1000;
    while (cursor->valid())
    {
        EXPECT_GE(cursor->value(), prev);
        prev = cursor->value();
        cursor->next();
    }
    EXPECT_EQ(prev, 1199u);
}


// ===========================================================================================
// Section 46: Multi-block — single doc in block (doc_count == 1 equivalent)
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockMinimalBlock)
{
    /// Block 0 with only 2 docs: first_doc_id + 1 encoded doc.
    /// This is the minimum for the large block path (1 doc would be embedded).
    std::vector<uint32_t> docs = {100, 200};
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, 100);
    EXPECT_EQ(result, docs);
}


// ===========================================================================================
// Section 47: Multi-block — many large blocks (10+) advance stress test
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockTenLargeBlocksSeekStress)
{
    /// 10 large blocks, each 130 docs, spaced 500 apart.
    std::vector<std::vector<uint32_t>> blocks;
    for (int i = 0; i < 10; ++i)
        blocks.push_back(generateRange(static_cast<uint32_t>(i * 500), 130));

    auto data = makeMultiBlockData(blocks);
    auto cursor = makeMultiBlockCursor(data);

    /// Forward advance to every block's last doc
    for (int i = 0; i < 10; ++i)
    {
        uint32_t last_doc = static_cast<uint32_t>(i * 500 + 129);
        cursor->advance(last_doc);
        ASSERT_TRUE(cursor->valid()) << "Block " << i << " last doc advance failed";
        EXPECT_EQ(cursor->value(), last_doc) << "Block " << i;
    }

    /// Seek beyond all
    cursor->advance(5000);
    EXPECT_FALSE(cursor->valid());
}

TEST(PostingListCursorTest, MultiBlockTenLargeBlocksFullDrain)
{
    std::vector<std::vector<uint32_t>> blocks;
    for (int i = 0; i < 10; ++i)
        blocks.push_back(generateRange(static_cast<uint32_t>(i * 500), 130));

    auto data = makeMultiBlockData(blocks);
    auto cursor = makeMultiBlockCursor(data);

    auto result = advanceAndDrainCursor(cursor, data.all_docs.front());
    EXPECT_EQ(result, data.all_docs);
}

TEST(PostingListCursorTest, MultiBlockTwentyLargeBlocksSeekSkip)
{
    /// 20 blocks — advance to every other block to test skipping.
    std::vector<std::vector<uint32_t>> blocks;
    for (int i = 0; i < 20; ++i)
        blocks.push_back(generateRange(static_cast<uint32_t>(i * 300), 130));

    auto data = makeMultiBlockData(blocks);
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to every even-numbered block
    for (int i = 0; i < 20; i += 2)
    {
        uint32_t target = static_cast<uint32_t>(i * 300 + 50);
        cursor->advance(target);
        ASSERT_TRUE(cursor->valid()) << "Block " << i;
        EXPECT_EQ(cursor->value(), target) << "Block " << i;
    }
}


// ===========================================================================================
// Section 48: Multi-block + Embedded mixed — brute-force path
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockWithEmbeddedBruteForceIntersect)
{
    /// Multi-block cursor A: [0..199], [500..699]
    /// Embedded cursor B: all even numbers 0,2,4,...,698
    /// Brute-force intersection: even numbers in [0..199] ∪ even numbers in [500..699]
    auto data_a = makeMultiBlockData({generateRange(0, 200), generateRange(500, 200)});
    auto data_b = makeMultiBlockData({generateRange(0, 350, 2)}); // 0,2,4,...,698

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);

    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 700, true);

    std::vector<uint32_t> expected;
    for (uint32_t d = 0; d < 200; d += 2) expected.push_back(d);
    for (uint32_t d = 500; d < 700; d += 2) expected.push_back(d);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockWithEmbeddedBruteForceThreeWay)
{
    /// 3-way brute-force: multi-block A, multi-block B, embedded C.
    auto data_a = makeMultiBlockData({generateRange(0, 300)});
    auto data_b = makeMultiBlockData({generateRange(100, 300)});
    auto data_c = makeMultiBlockData({generateRange(150, 50)}); // 150..199

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    postings["c"] = makeMultiBlockCursor(data_c);

    auto result = intersectAndCollect(postings, {"a", "b", "c"}, 0, 500, true);

    /// A=[0..299], B=[100..399], C=[150..199]
    /// Intersection = [150..199]
    std::vector<uint32_t> expected = generateRange(150, 50);
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 49: Multi-block — linearOrImpl/linearAndImpl packed block skip/early-return branches
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockLinearOrPackedBlockSkipBeforeRange)
{
    /// 400 docs: first_doc_id=0, docs 0..399. Packed blocks:
    ///   block 0: docs 0..128, block 1: docs 129..256, block 2: docs 257..384, tail: 385..399
    /// linearOr with row_offset=300 should skip blocks 0 and 1 (back() < 300),
    /// then process blocks 2 and tail.
    std::vector<uint32_t> docs = generateRange(0, 400);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 300, 100); // [300, 400)
    std::vector<uint32_t> expected = generateRange(300, 100);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockLinearOrPackedBlockEarlyReturnAfterRange)
{
    /// Same 400 docs. linearOr with range [50, 150) should process block 0 and
    /// part of block 1, then early-return when block 2's front > 150.
    std::vector<uint32_t> docs = generateRange(0, 400);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 50, 100); // [50, 150)
    std::vector<uint32_t> expected = generateRange(50, 100);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockLinearAndPackedBlockSkipAndEarlyReturn)
{
    /// Verify that linearAnd also correctly skips blocks before range and
    /// stops early after range.
    std::vector<uint32_t> docs = generateRange(0, 500);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// linearAnd expects non-zero buffer (simulating prior linearOr pass).
    std::vector<UInt8> buf(100, 1);
    cursor->linearAnd(buf.data(), 200, 100, 1); // [200, 300)

    for (size_t i = 0; i < 100; ++i)
        EXPECT_EQ(buf[i], 2u) << "Expected buf[" << i << "] == 2 (doc " << (200 + i) << ")";
}


// ===========================================================================================
// Section 50: Multi-block — union with multiple multi-block cursors
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockUnionThreeMultiBlockCursors)
{
    auto data_a = makeMultiBlockData({generateRange(0, 150)});   // 0..149
    auto data_b = makeMultiBlockData({generateRange(200, 150)});  // 200..349
    auto data_c = makeMultiBlockData({generateRange(400, 150)});  // 400..549

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    postings["c"] = makeMultiBlockCursor(data_c);

    auto result = unionAndCollect(postings, {"a", "b", "c"}, 0, 600);

    std::vector<uint32_t> expected;
    for (uint32_t d = 0; d < 150; ++d) expected.push_back(d);
    for (uint32_t d = 200; d < 350; ++d) expected.push_back(d);
    for (uint32_t d = 400; d < 550; ++d) expected.push_back(d);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockUnionOverlapping)
{
    /// Two multi-block cursors with overlapping doc ranges.
    auto data_a = makeMultiBlockData({generateRange(0, 200)});   // 0..199
    auto data_b = makeMultiBlockData({generateRange(100, 200)});  // 100..299

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);

    auto result = unionAndCollect(postings, {"a", "b"}, 0, 300);

    /// Union should be 0..299
    std::vector<uint32_t> expected = generateRange(0, 300);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiBlockUnionWithWindow)
{
    auto data_a = makeMultiBlockData({generateRange(0, 200), generateRange(500, 200)});
    auto data_b = makeMultiBlockData({generateRange(300, 200)});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);

    /// Window [250, 600) should capture: A's [500..599], B's [300..499]
    auto result = unionAndCollect(postings, {"a", "b"}, 250, 350);

    std::vector<uint32_t> expected;
    for (uint32_t d = 300; d < 500; ++d) expected.push_back(d);
    for (uint32_t d = 500; d < 600; ++d) expected.push_back(d);
    EXPECT_EQ(result, expected);
}


// ===========================================================================================
// Section 51: Multi-block intersection — brute-force vs leapfrog consistency (3+ cursors)
// ===========================================================================================

TEST(PostingListCursorTest, MultiBlockBruteForceVsLeapfrogThreeWay)
{
    auto data_a = makeMultiBlockData({generateRange(0, 300), generateRange(500, 200)});
    auto data_b = makeMultiBlockData({generateRange(50, 300), generateRange(550, 200)});
    auto data_c = makeMultiBlockData({generateRange(100, 200), generateRange(600, 150)});

    // Brute force
    PostingListCursorMap postings_bf;
    postings_bf["a"] = makeMultiBlockCursor(data_a);
    postings_bf["b"] = makeMultiBlockCursor(data_b);
    postings_bf["c"] = makeMultiBlockCursor(data_c);
    auto bf = intersectAndCollect(postings_bf, {"a", "b", "c"}, 0, 800, true);

    // Leapfrog
    PostingListCursorMap postings_lf;
    postings_lf["a"] = makeMultiBlockCursor(data_a);
    postings_lf["b"] = makeMultiBlockCursor(data_b);
    postings_lf["c"] = makeMultiBlockCursor(data_c);
    auto lf = intersectAndCollect(postings_lf, {"a", "b", "c"}, 0, 800, false);

    EXPECT_EQ(bf, lf);

    /// Also verify expected result:
    /// A∩B∩C block0: [100..299] ∩ [50..349] ∩ [0..299] = [100..299]
    /// A∩B∩C block1: [500..699] ∩ [550..749] ∩ [600..749] = [600..699]
    std::vector<uint32_t> expected;
    for (uint32_t d = 100; d < 300; ++d) expected.push_back(d);
    for (uint32_t d = 600; d < 700; ++d) expected.push_back(d);
    EXPECT_EQ(bf, expected);
}

TEST(PostingListCursorTest, MultiBlockBruteForceVsLeapfrogFourWay)
{
    auto data_a = makeMultiBlockData({generateRange(0, 250)});
    auto data_b = makeMultiBlockData({generateRange(50, 250)});
    auto data_c = makeMultiBlockData({generateRange(100, 250)});
    auto data_d = makeMultiBlockData({generateRange(150, 250)});

    PostingListCursorMap postings_bf;
    postings_bf["a"] = makeMultiBlockCursor(data_a);
    postings_bf["b"] = makeMultiBlockCursor(data_b);
    postings_bf["c"] = makeMultiBlockCursor(data_c);
    postings_bf["d"] = makeMultiBlockCursor(data_d);
    auto bf = intersectAndCollect(postings_bf, {"a", "b", "c", "d"}, 0, 500, true);

    PostingListCursorMap postings_lf;
    postings_lf["a"] = makeMultiBlockCursor(data_a);
    postings_lf["b"] = makeMultiBlockCursor(data_b);
    postings_lf["c"] = makeMultiBlockCursor(data_c);
    postings_lf["d"] = makeMultiBlockCursor(data_d);
    auto lf = intersectAndCollect(postings_lf, {"a", "b", "c", "d"}, 0, 500, false);

    EXPECT_EQ(bf, lf);

    std::vector<uint32_t> expected;
    for (uint32_t d = 150; d < 250; ++d) expected.push_back(d);
    EXPECT_EQ(bf, expected);
}


// ===========================================================================================
// Section: Arithmetic block skip optimization tests
//
// These tests verify that the TurboPFor constant/zero-delta block fast-skip
// optimization produces identical results to full decompression.  Key scenarios:
//   - Zero-delta blocks (consecutive doc_ids, step=1)
//   - Constant-delta blocks (uniform step > 1)
//   - Mixed blocks (some arithmetic, some not)
//   - advance/next/linearOr/linearAnd/intersection through arithmetic blocks
//   - Tail blocks (< 128 elements) that are arithmetic
//   - Large block 0 packed block 0 is excluded (prepend_first_doc_id)
//   - Transitions between arithmetic and non-arithmetic blocks
// ===========================================================================================

/// Zero-delta block: 257 consecutive docs → packed block 0 (128, prepend, not arithmetic),
/// packed block 1 (128, zero-delta → arithmetic).  Seek into the arithmetic block.
TEST(PostingListCursorTest, ArithmeticZeroDeltaSeekDrain)
{
    auto docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to a doc_id in the second packed block (block 1, which is arithmetic).
    cursor->advance(200);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 200u);

    /// Drain the rest and verify.
    auto remaining = drainCursor(cursor);
    std::vector<uint32_t> expected;
    for (uint32_t d = 200; d <= 256; ++d)
        expected.push_back(d);
    EXPECT_EQ(remaining, expected);
}

/// Zero-delta: full drain via advance(0) + next.
TEST(PostingListCursorTest, ArithmeticZeroDeltaFullDrain)
{
    auto docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto all = advanceAndDrainCursor(cursor, 0);
    EXPECT_EQ(all, docs);
}

/// Zero-delta: linearOr over the full range.
TEST(PostingListCursorTest, ArithmeticZeroDeltaLinearOr)
{
    auto docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 260);
    EXPECT_EQ(result, docs);
}

/// Zero-delta: linearOr with a partial range that clips into the arithmetic block.
TEST(PostingListCursorTest, ArithmeticZeroDeltaLinearOrPartialRange)
{
    auto docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Request range [150, 230) — starts in packed block 1 (arithmetic).
    auto result = linearOrToDocIds(cursor, 150, 80);
    std::vector<uint32_t> expected;
    for (uint32_t d = 150; d < 230; ++d)
        expected.push_back(d);
    EXPECT_EQ(result, expected);
}

/// Zero-delta: linearAnd over full range.
TEST(PostingListCursorTest, ArithmeticZeroDeltaLinearAnd)
{
    auto docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// linearAnd expects non-zero buffer (simulating prior linearOr pass).
    std::vector<UInt8> buf(260, 1);
    cursor->linearAnd(buf.data(), 0, 260, 1);
    /// linearAnd increments counters; check that the arithmetic block docs are counted.
    for (uint32_t d = 0; d <= 256; ++d)
        EXPECT_EQ(buf[d], 2u) << "at doc_id " << d;
    /// Positions beyond the posting list remain at 1 (not incremented).
    for (uint32_t d = 257; d < 260; ++d)
        EXPECT_EQ(buf[d], 1u);
}

/// Constant-delta block: step=3 (constant_value=2).
/// 257 docs with step 3: block 1 is constant-delta arithmetic.
TEST(PostingListCursorTest, ArithmeticConstantDeltaSeekDrain)
{
    auto docs = generateRange(0, 257, 3);  // 0, 3, 6, 9, ..., 768
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to something in the second packed block (arithmetic, step=3).
    /// Block 1 starts at docs[129] = 129*3 = 387.
    cursor->advance(400);
    ASSERT_TRUE(cursor->valid());
    /// 400 is not a multiple of 3 from 0, so we expect the next multiple: ceil((400-387)/3)*3 + 387
    /// docs in block 1: 387, 390, 393, ...; first >= 400 is 402.
    EXPECT_EQ(cursor->value(), 402u);

    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 405u);
}

/// Constant-delta: full drain.
TEST(PostingListCursorTest, ArithmeticConstantDeltaFullDrain)
{
    auto docs = generateRange(0, 257, 3);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto all = advanceAndDrainCursor(cursor, 0);
    EXPECT_EQ(all, docs);
}

/// Constant-delta: linearOr.
TEST(PostingListCursorTest, ArithmeticConstantDeltaLinearOr)
{
    auto docs = generateRange(0, 257, 3);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 770);
    EXPECT_EQ(result, docs);
}

/// Constant-delta: advance to exact arithmetic value.
TEST(PostingListCursorTest, ArithmeticConstantDeltaSeekExact)
{
    auto docs = generateRange(10, 257, 5);  // 10, 15, 20, ..., 10 + 256*5 = 1290
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to 650 (which is 10 + 128*5 = 650, first doc of block 1).
    cursor->advance(650);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 650u);
}

/// Constant-delta: advance to first and last doc of arithmetic block.
TEST(PostingListCursorTest, ArithmeticSeekFirstAndLastOfBlock)
{
    auto docs = generateRange(0, 257, 2);  // 0, 2, 4, ..., 512
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Block 1 (arithmetic): docs[129]=258 to docs[256]=512.
    cursor->advance(258);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 258u);

    /// Re-create cursor, advance to last doc of block 1.
    auto cursor2 = makeMultiBlockCursor(data);
    cursor2->advance(512);
    ASSERT_TRUE(cursor2->valid());
    EXPECT_EQ(cursor2->value(), 512u);

    cursor2->next();
    EXPECT_FALSE(cursor2->valid());
}

/// Seek within arithmetic block then next() transitions to next block.
TEST(PostingListCursorTest, ArithmeticNextTransitionsToNextBlock)
{
    /// 385 consecutive docs → docs_to_encode = 384 → 3 packed blocks of 128.
    /// Blocks 1 and 2 are zero-delta arithmetic.
    auto docs = generateRange(0, 385);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek to last element of block 1: docs[256]=256.
    cursor->advance(256);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 256u);

    /// next() should transition to block 2 (also arithmetic).
    cursor->next();
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 257u);
}

/// Mixed: first block is non-arithmetic, second block is arithmetic.
TEST(PostingListCursorTest, ArithmeticMixedNonArithThenArith)
{
    std::vector<uint32_t> docs;
    docs.push_back(0);  // first_doc_id

    /// Block 0: 128 docs with variable gaps (non-constant delta).
    uint32_t prev = 0;
    std::mt19937 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (int i = 0; i < 128; ++i)
    {
        prev += 1 + (rng() % 5);  // gap 1-5 (variable → non-constant delta)
        docs.push_back(prev);
    }

    /// Block 1: 128 consecutive docs after prev (step=1 → zero-delta).
    for (int i = 0; i < 128; ++i)
    {
        ++prev;
        docs.push_back(prev);
    }

    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto all = advanceAndDrainCursor(cursor, 0);
    EXPECT_EQ(all, docs);
}

/// Seek across a mixed sequence: advance from non-arithmetic block into arithmetic block.
TEST(PostingListCursorTest, ArithmeticSeekFromNonArithToArith)
{
    std::vector<uint32_t> docs;
    docs.push_back(0);

    uint32_t prev = 0;
    std::mt19937 rng(123); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (int i = 0; i < 128; ++i)
    {
        prev += 1 + (rng() % 10);
        docs.push_back(prev);
    }

    /// Block 1: 128 docs with step=1 starting from prev+1.
    uint32_t block1_start = prev + 1;
    for (int i = 0; i < 128; ++i)
        docs.push_back(block1_start + static_cast<uint32_t>(i));

    auto data = makeMultiBlockData({docs});

    /// Seek from block 0 into block 1.
    auto cursor = makeMultiBlockCursor(data);
    cursor->advance(block1_start + 50);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), block1_start + 50);
}

/// Tail block (< 128 elements) that is arithmetic.
TEST(PostingListCursorTest, ArithmeticTailBlock)
{
    /// 179 docs consecutive → docs_to_encode=178 → packed block 0 (128) + tail block (50, zero-delta arithmetic).
    auto docs = generateRange(0, 179);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek into the tail block.
    cursor->advance(140);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 140u);

    auto remaining = drainCursor(cursor);
    std::vector<uint32_t> expected;
    for (uint32_t d = 140; d <= 178; ++d)
        expected.push_back(d);
    EXPECT_EQ(remaining, expected);
}

/// Tail block with constant delta > 1.
TEST(PostingListCursorTest, ArithmeticTailBlockConstantDelta)
{
    /// 179 docs with step 4.
    auto docs = generateRange(0, 179, 4);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Tail block starts at docs[129] = 129 * 4 = 516.
    cursor->advance(516);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 516u);

    /// Seek to non-exact value in tail.
    auto cursor2 = makeMultiBlockCursor(data);
    cursor2->advance(520);
    ASSERT_TRUE(cursor2->valid());
    EXPECT_EQ(cursor2->value(), 520u);

    auto cursor3 = makeMultiBlockCursor(data);
    cursor3->advance(519);
    ASSERT_TRUE(cursor3->valid());
    EXPECT_EQ(cursor3->value(), 520u);
}

/// Block 0 of large block 0 is NOT arithmetic (prepend_first_doc_id).
/// Verify that the optimization does not apply to it.
TEST(PostingListCursorTest, ArithmeticBlock0NotOptimized)
{
    /// 129 consecutive docs: docs_to_encode has 128 (one full packed block).
    /// This packed block 0 has prepend_first_doc_id, so it should NOT be arithmetic.
    auto docs = generateRange(0, 129);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Should still work correctly — full decode path.
    auto all = advanceAndDrainCursor(cursor, 0);
    EXPECT_EQ(all, docs);
}

/// Intersection (leapfrog) with arithmetic blocks.
TEST(PostingListCursorTest, ArithmeticIntersectTwoLeapfrog)
{
    /// Cursor A: 257 consecutive docs [0..256], block 1 is arithmetic.
    auto docs_a = generateRange(0, 257);
    auto data_a = makeMultiBlockData({docs_a});

    /// Cursor B: 257 docs with step 2 [0, 2, 4, ..., 512], block 1 is arithmetic.
    auto docs_b = generateRange(0, 257, 2);
    auto data_b = makeMultiBlockData({docs_b});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 520, false);

    /// Intersection: even numbers from 0 to 256.
    std::vector<uint32_t> expected;
    for (uint32_t d = 0; d <= 256; d += 2)
        expected.push_back(d);
    EXPECT_EQ(result, expected);
}

/// Intersection (brute force) with arithmetic blocks.
TEST(PostingListCursorTest, ArithmeticIntersectTwoBruteForce)
{
    auto docs_a = generateRange(0, 257);
    auto data_a = makeMultiBlockData({docs_a});

    auto docs_b = generateRange(0, 257, 2);
    auto data_b = makeMultiBlockData({docs_b});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    auto result = intersectAndCollect(postings, {"a", "b"}, 0, 520, true);

    std::vector<uint32_t> expected;
    for (uint32_t d = 0; d <= 256; d += 2)
        expected.push_back(d);
    EXPECT_EQ(result, expected);
}

/// Union with arithmetic blocks.
TEST(PostingListCursorTest, ArithmeticUnionTwo)
{
    auto docs_a = generateRange(0, 257);
    auto data_a = makeMultiBlockData({docs_a});

    auto docs_b = generateRange(300, 130, 2);  // 300, 302, ..., 558
    auto data_b = makeMultiBlockData({docs_b});

    PostingListCursorMap postings;
    postings["a"] = makeMultiBlockCursor(data_a);
    postings["b"] = makeMultiBlockCursor(data_b);
    auto result = unionAndCollect(postings, {"a", "b"}, 0, 600);

    /// Build expected: union of both sets.
    std::set<uint32_t> expected_set(docs_a.begin(), docs_a.end());
    expected_set.insert(docs_b.begin(), docs_b.end());
    std::vector<uint32_t> expected(expected_set.begin(), expected_set.end());
    EXPECT_EQ(result, expected);
}

/// Multiple packed blocks, all arithmetic (zero-delta), drain through all.
TEST(PostingListCursorTest, ArithmeticMultipleBlocksAllZeroDelta)
{
    /// 513 consecutive docs → docs_to_encode has 512 → 4 packed blocks of 128,
    /// blocks 1,2,3 are all zero-delta arithmetic.
    auto docs = generateRange(0, 513);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto all = advanceAndDrainCursor(cursor, 0);
    EXPECT_EQ(all, docs);
}

/// Multiple packed blocks, all arithmetic, linearOr.
TEST(PostingListCursorTest, ArithmeticMultipleBlocksLinearOr)
{
    auto docs = generateRange(0, 513);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 520);
    EXPECT_EQ(result, docs);
}

/// Seek to every doc_id in an arithmetic block to verify correctness.
TEST(PostingListCursorTest, ArithmeticSeekEveryDocInBlock)
{
    auto docs = generateRange(0, 257, 3);
    auto data = makeMultiBlockData({docs});

    /// Block 1 contains docs[129]=387 to docs[256]=768.
    for (uint32_t target = 387; target <= 768; target += 3)
    {
        auto cursor = makeMultiBlockCursor(data);
        cursor->advance(target);
        ASSERT_TRUE(cursor->valid()) << "target=" << target;
        EXPECT_EQ(cursor->value(), target) << "target=" << target;
    }
}

/// Seek to values between arithmetic doc_ids (non-exact).
TEST(PostingListCursorTest, ArithmeticSeekBetweenDocs)
{
    auto docs = generateRange(0, 257, 5);  // 0, 5, 10, ..., 1280
    auto data = makeMultiBlockData({docs});

    /// Block 1 starts at docs[129] = 645.
    for (uint32_t target = 646; target <= 660; ++target)
    {
        if (target % 5 == 0) continue;  // skip exact matches
        auto cursor = makeMultiBlockCursor(data);
        cursor->advance(target);
        ASSERT_TRUE(cursor->valid()) << "target=" << target;
        /// Should land on the next multiple of 5 >= target.
        uint32_t expected_val = ((target + 4) / 5) * 5;
        EXPECT_EQ(cursor->value(), expected_val) << "target=" << target;
    }
}

/// Seek beyond the last doc of an arithmetic block.
TEST(PostingListCursorTest, ArithmeticSeekBeyondBlock)
{
    auto docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    cursor->advance(300);
    EXPECT_FALSE(cursor->valid());
}

/// Brute force vs leapfrog consistency with arithmetic blocks.
TEST(PostingListCursorTest, ArithmeticBruteForceVsLeapfrogConsistency)
{
    auto docs_a = generateRange(0, 385);
    auto data_a = makeMultiBlockData({docs_a});

    auto docs_b = generateRange(0, 257, 2);
    auto data_b = makeMultiBlockData({docs_b});

    auto docs_c = generateRange(100, 200);
    auto data_c = makeMultiBlockData({docs_c});

    PostingListCursorMap postings_bf;
    postings_bf["a"] = makeMultiBlockCursor(data_a);
    postings_bf["b"] = makeMultiBlockCursor(data_b);
    postings_bf["c"] = makeMultiBlockCursor(data_c);
    auto bf = intersectAndCollect(postings_bf, {"a", "b", "c"}, 0, 520, true);

    PostingListCursorMap postings_lf;
    postings_lf["a"] = makeMultiBlockCursor(data_a);
    postings_lf["b"] = makeMultiBlockCursor(data_b);
    postings_lf["c"] = makeMultiBlockCursor(data_c);
    auto lf = intersectAndCollect(postings_lf, {"a", "b", "c"}, 0, 520, false);

    EXPECT_EQ(bf, lf);
}

/// Two large blocks where the second large block has arithmetic blocks.
TEST(PostingListCursorTest, ArithmeticSecondLargeBlock)
{
    auto block0 = generateRange(0, 150);     // 1 packed block + 22 tail
    auto block1 = generateRange(200, 257);   // 2 packed blocks, block 1 is arithmetic

    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek into the arithmetic block of the second large block.
    /// block1 docs_to_encode starts from docs[0]=200 with delta_base=199.
    /// Packed block 0 of large block 1: docs[0..127] = 200..327.
    /// Packed block 1 of large block 1: docs[128..256] = 328..456 — arithmetic.
    cursor->advance(350);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 350u);

    auto remaining = drainCursor(cursor);
    std::vector<uint32_t> expected;
    for (uint32_t d = 350; d <= 456; ++d)
        expected.push_back(d);
    EXPECT_EQ(remaining, expected);
}

/// linearOr spanning two large blocks, second has arithmetic blocks.
TEST(PostingListCursorTest, ArithmeticSecondLargeBlockLinearOr)
{
    auto block0 = generateRange(0, 150);
    auto block1 = generateRange(200, 257);

    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 460);

    std::set<uint32_t> expected_set;
    for (auto d : block0) expected_set.insert(d);
    for (auto d : block1) expected_set.insert(d);
    std::vector<uint32_t> expected(expected_set.begin(), expected_set.end());
    EXPECT_EQ(result, expected);
}

/// Large constant-delta value (step=100).
TEST(PostingListCursorTest, ArithmeticLargeStep)
{
    auto docs = generateRange(0, 257, 100);  // 0, 100, 200, ..., 25600
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto all = advanceAndDrainCursor(cursor, 0);
    EXPECT_EQ(all, docs);

    /// linearOr
    auto cursor2 = makeMultiBlockCursor(data);
    auto result = linearOrToDocIds(cursor2, 0, 25700);
    EXPECT_EQ(result, docs);
}

/// Seek repeatedly within the same arithmetic block (cache hit path).
TEST(PostingListCursorTest, ArithmeticRepeatedSeekSameBlock)
{
    auto docs = generateRange(0, 257);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    /// Seek multiple times within block 1 (arithmetic).
    cursor->advance(130);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 130u);

    cursor->advance(150);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 150u);

    cursor->advance(200);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 200u);

    cursor->advance(256);
    ASSERT_TRUE(cursor->valid());
    EXPECT_EQ(cursor->value(), 256u);
}


// ===========================================================================================
// Section: linearOr block-level coverage skip optimizations
// ===========================================================================================

TEST(PostingListCursorTest, DenseLargeBlockFullCoverage)
{
    /// Single dense large block (step=1) should trigger Level 1 memset path.
    /// 300 docs: 0..299, all consecutive.
    auto docs = generateRange(0, 300);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 300);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, DenseLargeBlockWithRowClipping)
{
    /// Dense block 0..299, but only query rows 50..249.
    auto docs = generateRange(0, 300);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 50, 200);
    auto expected = generateRange(50, 200);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, DenseTwoLargeBlocks)
{
    /// Two dense large blocks: block 0 = 0..299, block 1 = 300..599.
    auto block0 = generateRange(0, 300);
    auto block1 = generateRange(300, 300);
    auto data = makeMultiBlockData({block0, block1});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 600);
    auto expected = generateRange(0, 600);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, SparseLargeBlockNoFalseSkip)
{
    /// Sparse block (step=2): 0,2,4,...,598.  300 docs spanning range [0,598].
    /// range_span=599, doc_count=300 (or 299+1) != 599, so Level 1 must NOT trigger.
    auto docs = generateRange(0, 300, 2);
    auto data = makeMultiBlockData({docs});
    auto cursor = makeMultiBlockCursor(data);

    auto result = linearOrToDocIds(cursor, 0, 599);
    EXPECT_EQ(result, docs);
}

TEST(PostingListCursorTest, MultiCursorUnionIdenticalDense)
{
    /// Two cursors with the same dense range.  The second cursor should hit
    /// the Level 2 (already-covered) skip path at either the large block or
    /// packed block level.
    auto docs = generateRange(0, 300);
    auto data1 = makeMultiBlockData({docs});
    auto data2 = makeMultiBlockData({docs});
    auto cursor1 = makeMultiBlockCursor(data1);
    auto cursor2 = makeMultiBlockCursor(data2);

    PostingListCursorMap postings;
    postings["t1"] = cursor1;
    postings["t2"] = cursor2;

    auto result = unionAndCollect(postings, {"t1", "t2"}, 0, 300);
    auto expected = generateRange(0, 300);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiCursorUnionFirstCoversAll)
{
    /// First cursor is dense (0..299), second is sparse (0,2,4,...).
    /// The second cursor should skip everything via Level 2 coverage checks.
    auto dense_docs = generateRange(0, 300);
    auto sparse_docs = generateRange(0, 150, 2);  /// 0,2,4,...,298
    auto data1 = makeMultiBlockData({dense_docs});
    auto data2 = makeMultiBlockData({sparse_docs});
    auto cursor1 = makeMultiBlockCursor(data1);
    auto cursor2 = makeMultiBlockCursor(data2);

    PostingListCursorMap postings;
    postings["dense"] = cursor1;
    postings["sparse"] = cursor2;

    auto result = unionAndCollect(postings, {"dense", "sparse"}, 0, 300);
    auto expected = generateRange(0, 300);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, MultiCursorPartialOverlap)
{
    /// First cursor covers 0..199 (dense), second covers 100..399 (dense).
    /// Packed-block-level skip should handle the overlapping region 100..199.
    auto docs1 = generateRange(0, 200);
    auto docs2 = generateRange(100, 300);
    auto data1 = makeMultiBlockData({docs1});
    auto data2 = makeMultiBlockData({docs2});
    auto cursor1 = makeMultiBlockCursor(data1);
    auto cursor2 = makeMultiBlockCursor(data2);

    PostingListCursorMap postings;
    postings["t1"] = cursor1;
    postings["t2"] = cursor2;

    auto result = unionAndCollect(postings, {"t1", "t2"}, 0, 400);
    auto expected = generateRange(0, 400);
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, RawSingleBlockMaterializedCursorDrain)
{
    const std::vector<uint32_t> docs = {3, 10, 17, 24, 31, 38};
    auto info = makeMaterializedSingleBlockInfo(docs);
    auto cursor = makeEmbeddedCursor(info);

    EXPECT_EQ(drainCursor(cursor), docs);
}

TEST(PostingListCursorTest, RawSingleBlockMaterializedIntersectWithCompressed)
{
    const std::vector<uint32_t> raw_docs = {3, 10, 17, 24, 31, 38};
    auto raw_info = makeMaterializedSingleBlockInfo(raw_docs);

    auto compressed = makeMultiBlockData({generateRange(0, 20)});

    PostingListCursorMap postings;
    postings["raw"] = makeEmbeddedCursor(raw_info);
    postings["compressed"] = makeMultiBlockCursor(compressed);

    auto result = intersectAndCollect(postings, {"compressed", "raw"}, 0, 100, false);
    EXPECT_EQ(result, std::vector<uint32_t>({3, 10, 17}));
}

TEST(PostingListCursorTest, RawSingleBlockMaterializedUnionWithCompressed)
{
    const std::vector<uint32_t> raw_docs = {3, 10, 17, 24, 31, 38};
    auto raw_info = makeMaterializedSingleBlockInfo(raw_docs);

    auto compressed = makeMultiBlockData({generateRange(0, 20)});

    PostingListCursorMap postings;
    postings["compressed"] = makeMultiBlockCursor(compressed);
    postings["raw"] = makeEmbeddedCursor(raw_info);

    auto result = unionAndCollect(postings, {"compressed", "raw"}, 0, 50);

    std::vector<uint32_t> expected = generateRange(0, 20);
    expected.insert(expected.end(), {24, 31, 38});
    EXPECT_EQ(result, expected);
}

TEST(PostingListCursorTest, TextIndexHeaderPersistsCodecType)
{
    auto tokens = ColumnString::create();
    tokens->insert("alpha");

    auto offsets = ColumnUInt64::create();
    offsets->insertValue(42);

    TextIndexHeader header;
    header.version = MergeTreeTextIndexSerializationVersion::V1_WithCodec;
    header.codec_type = IPostingListCodec::Type::Bitpacking;
    header.sparse_index = DictionarySparseIndex(tokens->getPtr(), offsets->getPtr());

    WriteBufferFromOwnString out;
    TextIndexSerialization::serializeHeader(header, out);

    ReadBufferFromString in(out.str());
    auto sparse_index_data = TextIndexSerialization::deserializeHeader(in);

    EXPECT_EQ(sparse_index_data.version, MergeTreeTextIndexSerializationVersion::V1_WithCodec);
    EXPECT_EQ(sparse_index_data.codec_type, IPostingListCodec::Type::Bitpacking);
    EXPECT_EQ(sparse_index_data.sparse_index.size(), 1u);
    EXPECT_EQ(sparse_index_data.sparse_index.getToken(0), "alpha");
    EXPECT_EQ(sparse_index_data.sparse_index.getOffsetInFile(0), 42u);
}

TEST(PostingListCursorTest, TextIndexHeaderInitialVersionDefaultsToNoneCodec)
{
    WriteBufferFromOwnString out;
    writeVarUInt(static_cast<UInt64>(MergeTreeTextIndexSerializationVersion::V0_Initial), out);
    writeVarUInt(1u, out);

    auto tokens = ColumnString::create();
    tokens->insert("beta");
    SerializationString::create()->serializeBinaryBulk(*tokens, out, 0, tokens->size());

    auto offsets = ColumnUInt64::create();
    offsets->insertValue(7);
    SerializationNumber<UInt64>::create()->serializeBinaryBulk(*offsets, out, 0, offsets->size());

    ReadBufferFromString in(out.str());
    auto sparse_index_data = TextIndexSerialization::deserializeHeader(in);

    EXPECT_EQ(sparse_index_data.version, MergeTreeTextIndexSerializationVersion::V0_Initial);
    EXPECT_EQ(sparse_index_data.codec_type, IPostingListCodec::Type::None);
    EXPECT_EQ(sparse_index_data.sparse_index.size(), 1u);
    EXPECT_EQ(sparse_index_data.sparse_index.getToken(0), "beta");
    EXPECT_EQ(sparse_index_data.sparse_index.getOffsetInFile(0), 7u);
}

TEST(PostingListCursorTest, TextIndexHeaderWriteInitialVersionOmitsCodec)
{
    auto tokens = ColumnString::create();
    tokens->insert("gamma");

    auto offsets = ColumnUInt64::create();
    offsets->insertValue(13);

    TextIndexHeader header_initial;
    header_initial.version = MergeTreeTextIndexSerializationVersion::V0_Initial;
    header_initial.codec_type = IPostingListCodec::Type::None;
    header_initial.sparse_index = DictionarySparseIndex(tokens->getPtr(), offsets->getPtr());

    WriteBufferFromOwnString out_initial;
    TextIndexSerialization::serializeHeader(header_initial, out_initial);

    TextIndexHeader header_with_codec;
    header_with_codec.version = MergeTreeTextIndexSerializationVersion::V1_WithCodec;
    header_with_codec.codec_type = IPostingListCodec::Type::None;
    header_with_codec.sparse_index = DictionarySparseIndex(tokens->getPtr(), offsets->getPtr());

    WriteBufferFromOwnString out_with_codec;
    TextIndexSerialization::serializeHeader(header_with_codec, out_with_codec);

    /// The `Initial` header omits the single-byte codec type, so it is exactly one byte shorter.
    EXPECT_EQ(out_initial.str().size() + 1, out_with_codec.str().size());

    TextIndexHeader header_with_positions
    {
        .version = MergeTreeTextIndexSerializationVersion::V2_WithPositions,
        .codec_type = IPostingListCodec::Type::None,
        .has_positions = true,
        .positions_codec = static_cast<UInt8>(TextIndexPositionCodec::Encoding::BlockedPfor),
        .position_increment_gap = 63,
        .sparse_index = DictionarySparseIndex(tokens->getPtr(), offsets->getPtr()),
        .scoring_stats = {},
    };

    WriteBufferFromOwnString out_with_positions;
    TextIndexSerialization::serializeHeader(header_with_positions, out_with_positions);

    /// Positions add the flag, codec and gap bytes and the block size.
    EXPECT_EQ(
        out_with_codec.str().size() + 3 + getLengthOfVarUInt(TextIndexBlockedPositionsCodec::BLOCK_SIZE),
        out_with_positions.str().size());

    /// Without positions the codec byte is omitted, so the header costs only the flag. This keeps a
    /// non-positional part the same size as before positions existed.
    TextIndexHeader header_no_positions;
    header_no_positions.version = MergeTreeTextIndexSerializationVersion::V2_WithPositions;
    header_no_positions.codec_type = IPostingListCodec::Type::None;
    header_no_positions.sparse_index = DictionarySparseIndex(tokens->getPtr(), offsets->getPtr());

    WriteBufferFromOwnString out_no_positions;
    TextIndexSerialization::serializeHeader(header_no_positions, out_no_positions);
    EXPECT_EQ(out_with_codec.str().size() + 1, out_no_positions.str().size());

    ReadBufferFromString in_no_positions(out_no_positions.str());
    auto no_positions_data = TextIndexSerialization::deserializeHeader(in_no_positions);
    EXPECT_FALSE(no_positions_data.has_positions);

    ReadBufferFromString in(out_initial.str());
    auto sparse_index_data = TextIndexSerialization::deserializeHeader(in);

    EXPECT_EQ(sparse_index_data.version, MergeTreeTextIndexSerializationVersion::V0_Initial);
    EXPECT_EQ(sparse_index_data.codec_type, IPostingListCodec::Type::None);
    EXPECT_EQ(sparse_index_data.sparse_index.size(), 1u);
    EXPECT_EQ(sparse_index_data.sparse_index.getToken(0), "gamma");
    EXPECT_EQ(sparse_index_data.sparse_index.getOffsetInFile(0), 13u);

    ReadBufferFromString in_with_positions(out_with_positions.str());
    auto with_positions_data = TextIndexSerialization::deserializeHeader(in_with_positions);

    EXPECT_EQ(with_positions_data.version, MergeTreeTextIndexSerializationVersion::V2_WithPositions);
    EXPECT_TRUE(with_positions_data.has_positions);
    EXPECT_EQ(with_positions_data.positions_codec, static_cast<UInt8>(TextIndexPositionCodec::Encoding::BlockedPfor));
    EXPECT_EQ(static_cast<UInt64>(with_positions_data.position_increment_gap), 63u);
    EXPECT_EQ(with_positions_data.positions_block_size, TextIndexBlockedPositionsCodec::BLOCK_SIZE);
}

TEST(PostingListCursorTest, TextIndexHeaderPersistsTextIndexScoringKind)
{
    auto tokens = ColumnString::create();
    tokens->insert("delta");

    auto offsets = ColumnUInt64::create();
    offsets->insertValue(5);

    /// `DictionarySparseIndex` is not copyable, so build a fresh header for every case under test.
    auto make_header = [&](TextIndexScoringKind scoring)
    {
        TextIndexHeader header;
        header.version = MergeTreeTextIndexSerializationVersion::V3_WithScoring;
        header.scoring = scoring;
        header.sparse_index = DictionarySparseIndex(tokens->getPtr(), offsets->getPtr());
        header.scoring_stats.num_docs = 100;
        header.scoring_stats.sum_doc_length = 4000;
        return header;
    };

    WriteBufferFromOwnString out_scoring;
    TextIndexSerialization::serializeHeader(make_header(TextIndexScoringKind::BM25), out_scoring);

    ReadBufferFromString in_scoring(out_scoring.str());
    auto scoring_data = TextIndexSerialization::deserializeHeader(in_scoring);

    EXPECT_EQ(scoring_data.version, MergeTreeTextIndexSerializationVersion::V3_WithScoring);
    EXPECT_EQ(scoring_data.scoring, TextIndexScoringKind::BM25);
    EXPECT_EQ(scoring_data.scoring_stats.num_docs, 100u);
    EXPECT_EQ(scoring_data.scoring_stats.sum_doc_length, 4000u);
    EXPECT_EQ(scoring_data.sparse_index.getToken(0), "delta");

    /// Without scoring the statistics are not written at all, so they read back at their defaults.
    WriteBufferFromOwnString out_no_scoring;
    TextIndexSerialization::serializeHeader(make_header(TextIndexScoringKind::None), out_no_scoring);

    EXPECT_LT(out_no_scoring.str().size(), out_scoring.str().size());

    ReadBufferFromString in_no_scoring(out_no_scoring.str());
    auto no_scoring_data = TextIndexSerialization::deserializeHeader(in_no_scoring);

    EXPECT_EQ(no_scoring_data.version, MergeTreeTextIndexSerializationVersion::V3_WithScoring);
    EXPECT_EQ(no_scoring_data.scoring, TextIndexScoringKind::None);
    EXPECT_EQ(no_scoring_data.scoring_stats.num_docs, 0u);
    EXPECT_EQ(no_scoring_data.scoring_stats.sum_doc_length, 0u);
    EXPECT_EQ(no_scoring_data.sparse_index.getToken(0), "delta");

    /// An unknown scoring kind is corrupted data. The layout is: version, codec, positions flag, scoring kind.
    std::string corrupted = out_no_scoring.str();
    const auto known_prefix = std::string("\x03\x00\x00\x00", 4);
    ASSERT_EQ(corrupted.substr(0, 4), known_prefix) << "the header layout changed, adjust the test";
    corrupted[3] = static_cast<char>(static_cast<UInt8>(TextIndexScoringKind::BM25) + 1);

    ReadBufferFromString in_corrupted(corrupted);
    EXPECT_THROW(TextIndexSerialization::deserializeHeader(in_corrupted), Exception);
}

// Section: row_offset beyond UInt32::max must throw — doc IDs are 32-bit, and
// `values[i] - row_offset` would otherwise underflow `size_t` and write OOB.
// Skipped under debug/sanitizers: `LOGICAL_ERROR` aborts there, so `EXPECT_THROW`
// can't catch it.
#ifndef DEBUG_OR_SANITIZER_BUILD

TEST(PostingListCursorTest, LinearOrRowOffsetAboveUInt32MaxThrows)
{
    auto info = makeEmbeddedInfo({1, 2, 3, 4, 5});
    auto cursor = makeEmbeddedCursor(info);

    std::vector<UInt8> buf(64, 0);
    const size_t huge_offset = static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1;
    EXPECT_THROW(cursor->linearOr(buf.data(), huge_offset, buf.size()), Exception);
}

TEST(PostingListCursorTest, LinearAndRowOffsetAboveUInt32MaxThrows)
{
    auto info = makeEmbeddedInfo({1, 2, 3, 4, 5});
    auto cursor = makeEmbeddedCursor(info);

    std::vector<UInt8> buf(64, 7);
    const size_t huge_offset = static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1;
    EXPECT_THROW(cursor->linearAnd(buf.data(), huge_offset, buf.size(), 7), Exception);
}

TEST(PostingListCursorTest, LazyUnionRowOffsetAboveUInt32MaxThrows)
{
    auto info_a = makeEmbeddedInfo({1, 2, 3});
    auto info_b = makeEmbeddedInfo({3, 4, 5});
    std::vector<PostingListCursorPtr> cursors{makeEmbeddedCursor(info_a), makeEmbeddedCursor(info_b)};

    const size_t huge_offset = static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1;
    auto col = ColumnUInt8::create(64, UInt8(0));
    EXPECT_THROW(
        unionSorted(*col, cursors, 0, huge_offset, 64),
        Exception);
}

TEST(PostingListCursorTest, LazyIntersectRowOffsetAboveUInt32MaxThrows)
{
    auto info_a = makeEmbeddedInfo({1, 2, 3});
    auto info_b = makeEmbeddedInfo({2, 3, 4});
    std::vector<PostingListCursorPtr> cursors{makeEmbeddedCursor(info_a), makeEmbeddedCursor(info_b)};

    const size_t huge_offset = static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1;

    // Leapfrog path.
    {
        auto col = ColumnUInt8::create(64, UInt8(0));
        EXPECT_THROW(
            intersectSorted(*col, cursors, 0, huge_offset, 64, TextIndexPostingsIntersectionAlgorithm::Leapfrog),
            Exception);
    }

    // Brute-force path.
    {
        auto col = ColumnUInt8::create(64, UInt8(0));
        EXPECT_THROW(
            intersectSorted(*col, cursors, 0, huge_offset, 64, TextIndexPostingsIntersectionAlgorithm::BruteForce),
            Exception);
    }
}

#endif

// Regression guard for an off-by-one in `findRowRangeEnd` at the `UInt32::max`
// boundary. Fixtures are sparse to dodge the dense-memset fast path.

TEST(PostingListCursorTest, LinearOrIncludesRowAtUInt32Max)
{
    const uint32_t m = std::numeric_limits<uint32_t>::max();
    auto info = makeEmbeddedInfo({m - 4, m - 2, m});
    auto cursor = makeEmbeddedCursor(info);

    std::vector<UInt8> buf(5, 0);
    cursor->linearOr(buf.data(), static_cast<size_t>(m) - 4, 5);

    EXPECT_EQ(buf[0], 1u);  // m - 4
    EXPECT_EQ(buf[1], 0u);
    EXPECT_EQ(buf[2], 1u);  // m - 2
    EXPECT_EQ(buf[3], 0u);
    EXPECT_EQ(buf[4], 1u);  // m: previously dropped by the off-by-one
}

TEST(PostingListCursorTest, LinearAndIncrementsRowAtUInt32Max)
{
    const uint32_t m = std::numeric_limits<uint32_t>::max();
    auto info = makeEmbeddedInfo({m - 4, m - 2, m});
    auto cursor = makeEmbeddedCursor(info);

    /// linearAnd increments; start from 1 to simulate a prior linearOr pass.
    std::vector<UInt8> buf(5, 1);
    cursor->linearAnd(buf.data(), static_cast<size_t>(m) - 4, 5, 1);

    EXPECT_EQ(buf[0], 2u);  // m - 4
    EXPECT_EQ(buf[1], 1u);
    EXPECT_EQ(buf[2], 2u);  // m - 2
    EXPECT_EQ(buf[3], 1u);
    EXPECT_EQ(buf[4], 2u);  // m
}

TEST(PostingListCursorTest, LazyIntersectIncludesRowAtUInt32Max)
{
    const uint32_t m = std::numeric_limits<uint32_t>::max();
    /// "a" is sparse (cardinality 2 in span 4) so `linearOr` / `linearAnd` bypass the
    /// dense-memset path and exercise `findRowRangeEnd`.
    auto info_a = makeEmbeddedInfo({m - 3, m});
    auto info_b = makeEmbeddedInfo({m - 2, m});

    // Brute-force path (forced via the `bruteforce` algorithm). This is the path that goes
    // through `linearOr` + `linearAnd` and was affected by the off-by-one.
    {
        std::vector<PostingListCursorPtr> cursors{makeEmbeddedCursor(info_a), makeEmbeddedCursor(info_b)};
        auto col = ColumnUInt8::create(4, UInt8(0));
        intersectSorted(*col, cursors, 0, static_cast<size_t>(m) - 3, 4, TextIndexPostingsIntersectionAlgorithm::BruteForce);
        const auto & data = col->getData();
        EXPECT_EQ(data[0], 0u);  // m - 3: only in a
        EXPECT_EQ(data[1], 0u);  // m - 2: only in b
        EXPECT_EQ(data[2], 0u);  // m - 1
        EXPECT_EQ(data[3], 1u);  // m: in both
    }

    // Leapfrog path (forced via the `leapfrog` algorithm). Uses direct size_t arithmetic so the bug
    // didn't manifest here; included for completeness as a regression guard.
    {
        std::vector<PostingListCursorPtr> cursors{makeEmbeddedCursor(info_a), makeEmbeddedCursor(info_b)};
        auto col = ColumnUInt8::create(4, UInt8(0));
        intersectSorted(*col, cursors, 0, static_cast<size_t>(m) - 3, 4, TextIndexPostingsIntersectionAlgorithm::Leapfrog);
        const auto & data = col->getData();
        EXPECT_EQ(data[0], 0u);
        EXPECT_EQ(data[1], 0u);
        EXPECT_EQ(data[2], 0u);
        EXPECT_EQ(data[3], 1u);
    }
}

/// Corrupted token metadata may declare a compressed posting list with no documents and no segments.
TEST(PostingListCursorTest, RankCursorRejectsEmptyPostingList)
{
    MultiBlockTestData data;
    data.buffer = {0};
    data.info.header = PostingsSerialization::Flags::IsCompressed | PostingsSerialization::Flags::HasBlockIndex;
    data.info.cardinality = 0;
    makeMultiBlockCursor(data);

    try
    {
        TextIndexPostingsRankCursor cursor(std::make_shared<PostingListCursor>(*data.stream, data.info, TextIndexScoringKind::None), data.info);
        FAIL() << "Expected CORRUPTED_DATA";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
    }
}

// ===========================================================================================
// Coarse posting lists: the stored values are ids of blocks of `1 << coarse_shift` rows.
// ===========================================================================================

namespace
{

/// Rows of the blocks with ids `block_ids`.
std::vector<uint32_t> expandCoarseBlocks(const std::vector<uint32_t> & block_ids, UInt8 coarse_shift)
{
    std::vector<uint32_t> rows;
    for (const uint32_t block_id : block_ids)
        for (uint32_t row = 0; row < (1u << coarse_shift); ++row)
            rows.push_back((block_id << coarse_shift) + row);
    return rows;
}

/// Sorted unique block ids: runs of adjacent blocks separated by gaps of random length.
std::vector<uint32_t> generateCoarseBlocks(std::mt19937 & rng, size_t count, uint32_t max_gap)
{
    std::uniform_int_distribution<uint32_t> run_length(1, 20);
    std::uniform_int_distribution<uint32_t> gap(2, max_gap);
    std::vector<uint32_t> block_ids;
    uint32_t next = gap(rng);
    while (block_ids.size() < count)
    {
        for (uint32_t i = run_length(rng); i > 0 && block_ids.size() < count; --i)
            block_ids.push_back(next++);
        next += gap(rng);
    }
    return block_ids;
}

/// Splits sorted block ids into segments of the given sizes (the rest goes into the last segment).
std::vector<std::vector<uint32_t>> splitIntoSegments(const std::vector<uint32_t> & values, const std::vector<size_t> & sizes)
{
    std::vector<std::vector<uint32_t>> segments;
    size_t pos = 0;
    for (size_t i = 0; pos < values.size(); ++i)
    {
        const size_t size = i < sizes.size() ? std::min(sizes[i], values.size() - pos) : values.size() - pos;
        segments.emplace_back(values.begin() + pos, values.begin() + pos + size);
        pos += size;
    }
    return segments;
}

/// Multi-segment data of a coarse posting list, with the ranges converted to rows as `deserializeTokenInfo` does.
/// `all_docs` holds the rows of all blocks.
MultiBlockTestData makeCoarseMultiBlockData(
    const std::vector<std::vector<uint32_t>> & segments, UInt8 coarse_shift, IPostingListCodec::Type type = IPostingListCodec::Type::PFor)
{
    auto data = makeMultiBlockData(segments, type);
    data.info.coarse_shift = coarse_shift;
    for (auto & range : data.info.ranges)
        range = RowsRange(range.begin << coarse_shift, ((range.end + 1) << coarse_shift) - 1);
    data.all_docs = expandCoarseBlocks(data.all_docs, coarse_shift);
    return data;
}

const std::vector<UInt8> coarse_shifts_to_test = {1, 3, 4, 7, 10};

/// The cursor of the reader over the block ids folded by the analyzer.
PostingListCursorPtr makeCoarseSharedArrayCursor(const std::vector<uint32_t> & block_ids, UInt8 coarse_shift)
{
    auto flat = std::make_shared<PaddedPODArray<UInt32>>();
    flat->insert(block_ids.begin(), block_ids.end());
    return std::make_shared<PostingListCursor>(PaddedPODArrayPtr(std::move(flat)), coarse_shift);
}

/// Advances the cursor to increasing targets, mixed with `next` steps as in a leapfrog, and checks it against `expected` rows.
void checkCoarseAdvanceMatchesLowerBound(PostingListCursorPtr cursor, const std::vector<uint32_t> & expected, UInt8 shift, std::mt19937 & rng)
{
    const uint32_t max_target = expected.back() + 100;
    std::uniform_int_distribution<uint32_t> step(1, 3u << shift);
    uint32_t target = 0;
    while (cursor->valid() && target < max_target)
    {
        cursor->advance(target);
        auto it = std::lower_bound(expected.begin(), expected.end(), target);
        if (it == expected.end())
        {
            EXPECT_FALSE(cursor->valid());
            break;
        }

        ASSERT_TRUE(cursor->valid());
        ASSERT_EQ(cursor->value(), *it) << "shift " << int(shift) << " target " << target;

        if (step(rng) % 2 == 0)
        {
            cursor->next();
            ++it;
            ASSERT_EQ(cursor->valid(), it != expected.end());
            if (it != expected.end())
                ASSERT_EQ(cursor->value(), *it);
        }

        target = std::max(target, cursor->valid() ? cursor->value() : target) + step(rng);
    }
}

/// The rows the cursor sets by `linearOr` over consecutive windows of `window` rows.
std::vector<uint32_t> linearOrConsecutiveWindows(PostingListCursorPtr cursor, size_t total_rows, size_t window)
{
    std::vector<uint32_t> result;
    for (size_t offset = 0; offset < total_rows; offset += window)
    {
        auto rows = linearOrToDocIds(cursor, offset, window);
        result.insert(result.end(), rows.begin(), rows.end());
    }
    return result;
}

}

TEST(PostingListCursorTest, CoarseIterationAndCardinality)
{
    std::mt19937 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const UInt8 shift : coarse_shifts_to_test)
    {
        auto block_ids = generateCoarseBlocks(rng, 700, 30);
        auto data = makeCoarseMultiBlockData(splitIntoSegments(block_ids, {300, 129, 1}), shift);

        auto cursor = makeMultiBlockCursor(data);
        EXPECT_EQ(advanceAndDrainCursor(cursor, 0), data.all_docs) << "shift " << int(shift);
        EXPECT_EQ(cursor->cardinality(), data.all_docs.size());
    }
}

TEST(PostingListCursorTest, CoarseAdvanceMatchesLowerBound)
{
    std::mt19937 rng(7); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const UInt8 shift : coarse_shifts_to_test)
    {
        auto block_ids = generateCoarseBlocks(rng, 900, 50);
        auto data = makeCoarseMultiBlockData(splitIntoSegments(block_ids, {256, 300}), shift);
        checkCoarseAdvanceMatchesLowerBound(makeMultiBlockCursor(data), data.all_docs, shift, rng);
    }
}

TEST(PostingListCursorTest, CoarseLinearOrConsecutiveWindows)
{
    std::mt19937 rng(123); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const UInt8 shift : coarse_shifts_to_test)
    {
        auto block_ids = generateCoarseBlocks(rng, 1000, 40);
        for (const auto type : {IPostingListCodec::Type::PFor, IPostingListCodec::Type::Bitpacking})
        {
            auto data = makeCoarseMultiBlockData(splitIntoSegments(block_ids, {128, 500}), shift, type);
            const size_t total_rows = data.all_docs.back() + 1000;

            for (const size_t window : {size_t(1), size_t(7), size_t(100), size_t(1000), size_t(8192)})
                EXPECT_EQ(linearOrConsecutiveWindows(makeMultiBlockCursor(data), total_rows, window), data.all_docs)
                    << "shift " << int(shift) << " window " << window;
        }
    }
}

TEST(PostingListCursorTest, CoarseSharedArrayIterationAndAdvance)
{
    std::mt19937 rng(17); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const UInt8 shift : coarse_shifts_to_test)
    {
        const auto block_ids = generateCoarseBlocks(rng, 700, 30);
        const auto rows = expandCoarseBlocks(block_ids, shift);

        auto cursor = makeCoarseSharedArrayCursor(block_ids, shift);
        EXPECT_EQ(cursor->cardinality(), rows.size()) << "shift " << int(shift);
        EXPECT_EQ(drainCursor(cursor), rows) << "shift " << int(shift);

        checkCoarseAdvanceMatchesLowerBound(makeCoarseSharedArrayCursor(block_ids, shift), rows, shift, rng);
    }
}

TEST(PostingListCursorTest, CoarseSharedArrayLinearOrConsecutiveWindows)
{
    std::mt19937 rng(31); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const UInt8 shift : coarse_shifts_to_test)
    {
        /// Sparse blocks, and consecutive blocks for the dense shortcut.
        std::vector<uint32_t> dense_block_ids(100);
        std::iota(dense_block_ids.begin(), dense_block_ids.end(), 50);

        for (const auto & block_ids : {generateCoarseBlocks(rng, 1000, 40), dense_block_ids})
        {
            const auto rows = expandCoarseBlocks(block_ids, shift);
            const size_t total_rows = rows.back() + 1000;

            for (const size_t window : {size_t(1), size_t(7), size_t(100), size_t(1000), size_t(8192)})
                EXPECT_EQ(linearOrConsecutiveWindows(makeCoarseSharedArrayCursor(block_ids, shift), total_rows, window), rows)
                    << "shift " << int(shift) << " window " << window;
        }
    }
}

TEST(PostingListCursorTest, CoarseIntersectAndUnionWithSharedArray)
{
    std::mt19937 rng(99); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const UInt8 shift : coarse_shifts_to_test)
    {
        auto coarse_a = makeCoarseMultiBlockData(splitIntoSegments(generateCoarseBlocks(rng, 600, 10), {200}), shift);
        auto coarse_b = makeCoarseMultiBlockData(splitIntoSegments(generateCoarseBlocks(rng, 500, 12), {128, 128}), shift);

        /// The block ids folded by the analyzer, e.g. of the tokens with single-segment posting lists.
        const auto folded_block_ids = generateCoarseBlocks(rng, 400, 3);
        const auto folded_rows = expandCoarseBlocks(folded_block_ids, shift);

        std::vector<uint32_t> expected_intersection;
        std::ranges::set_intersection(coarse_a.all_docs, coarse_b.all_docs, std::back_inserter(expected_intersection));
        std::vector<uint32_t> expected_all;
        std::ranges::set_intersection(expected_intersection, folded_rows, std::back_inserter(expected_all));
        std::vector<uint32_t> expected_union;
        std::ranges::set_union(coarse_a.all_docs, folded_rows, std::back_inserter(expected_union));

        const size_t total_rows = std::max({coarse_a.all_docs.back(), coarse_b.all_docs.back(), folded_rows.back()}) + 100;
        for (const size_t window : {size_t(100), size_t(8192), total_rows})
        {
            for (const auto algorithm : {TextIndexPostingsIntersectionAlgorithm::BruteForce, TextIndexPostingsIntersectionAlgorithm::Leapfrog})
            {
                std::vector<PostingListCursorPtr> cursors{
                    makeMultiBlockCursor(coarse_a), makeMultiBlockCursor(coarse_b), makeCoarseSharedArrayCursor(folded_block_ids, shift)};
                std::vector<uint32_t> result;
                for (size_t offset = 0; offset < total_rows; offset += window)
                {
                    const size_t num_rows = std::min(window, total_rows - offset);
                    auto col = ColumnUInt8::create(num_rows, UInt8(0));
                    intersectSorted(*col, cursors, 0, offset, num_rows, algorithm);
                    for (size_t i = 0; i < num_rows; ++i)
                        if (col->getData()[i])
                            result.push_back(static_cast<uint32_t>(offset + i));
                }
                EXPECT_EQ(result, expected_all) << "shift " << int(shift) << " window " << window << " algorithm " << static_cast<int>(algorithm);
            }

            std::vector<PostingListCursorPtr> cursors{makeMultiBlockCursor(coarse_a), makeCoarseSharedArrayCursor(folded_block_ids, shift)};
            std::vector<uint32_t> result;
            for (size_t offset = 0; offset < total_rows; offset += window)
            {
                const size_t num_rows = std::min(window, total_rows - offset);
                auto col = ColumnUInt8::create(num_rows, UInt8(0));
                unionSorted(*col, cursors, 0, offset, num_rows);
                for (size_t i = 0; i < num_rows; ++i)
                    if (col->getData()[i])
                        result.push_back(static_cast<uint32_t>(offset + i));
            }
            EXPECT_EQ(result, expected_union) << "shift " << int(shift) << " window " << window;
        }
    }
}

/// The analyzer folds the postings of a coarse index as block ids: a segment is read without expanding them into rows.
TEST(PostingListCursorTest, CoarseSegmentDeserializesToBlockIds)
{
    std::mt19937 rng(5); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const UInt8 shift : {UInt8(1), UInt8(4), UInt8(7), UInt8(16)})
    {
        const auto segments = splitIntoSegments(generateCoarseBlocks(rng, 1000, 9), {300, 400});
        for (const auto type : {IPostingListCodec::Type::PFor, IPostingListCodec::Type::Bitpacking})
        {
            auto data = makeCoarseMultiBlockData(segments, shift, type);
            PostingsSerialization serialization(
                PostingListCodecFactory::createPostingListCodec(type), MergeTreeTextIndexSerializationVersion::V4_WithCoarsePostings, TextIndexScoringKind::None);

            for (size_t i = 0; i < segments.size(); ++i)
            {
                const size_t offset = data.info.offsets[i];
                ReadBufferFromMemory in(data.buffer.data() + offset, data.buffer.size() - offset);
                auto postings = serialization.deserializeToBitmap(in, data.info, i);

                std::vector<uint32_t> decoded(postings->cardinality());
                postings->toUint32Array(decoded.data());
                EXPECT_EQ(decoded, segments[i]) << "shift " << int(shift) << " segment " << i;
            }

            /// A segment that ends one block before its range is rejected.
            data.info.ranges[0].end += size_t(1) << shift;
            ReadBufferFromMemory in(data.buffer.data(), data.buffer.size());
            try
            {
                serialization.deserializeToBitmap(in, data.info, 0);
                FAIL() << "Expected CORRUPTED_DATA";
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
            }
        }
    }
}

TEST(PostingListCursorTest, CoarseLinearOrRejectsBlockIdsNotIncreasing)
{
    /// The encoder takes the deltas modulo 2^32, so the middle block id 5 is stored as the wrapped delta from 20.
    /// The block still ends at the block id of its Index Section entry, but `decodeBlock` checks the order inside the block too.
    const UInt8 shift = 4;
    for (const auto type : {IPostingListCodec::Type::PFor, IPostingListCodec::Type::Bitpacking})
    {
        auto data = makeCoarseMultiBlockData({{20, 5, 1000}}, shift, type);
        auto cursor = makeMultiBlockCursor(data);

        /// The rows of the block id 5 end before the window.
        const size_t row_offset = 10 << shift;
        std::vector<UInt8> buf(16000, 0);
        try
        {
            cursor->linearOr(buf.data(), row_offset, buf.size());
            FAIL() << "Expected CORRUPTED_DATA";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
        }
    }
}

/// A packed block whose decoded row ids do not strictly increase is rejected on decode, although it ends at the row id
/// of its Index Section entry. The encoder stores whatever deltas it gets, so it produces such blocks from unordered input.
/// The row ids are not consecutive, so the dense shortcuts do not skip decoding.
TEST(PostingListCursorTest, UnorderedBlockRejected)
{
    const auto sorted = generateRange(1000, 300, 3);

    auto beyond_block = sorted;
    beyond_block[10] = sorted.back() + 10;

    auto swapped = sorted;
    std::swap(swapped[10], swapped[11]);

    auto duplicate_inside_block = sorted;
    duplicate_inside_block[50] = duplicate_inside_block[49];

    auto duplicate_across_blocks = sorted;
    duplicate_across_blocks[128] = duplicate_across_blocks[127];

    for (auto codec_type : {IPostingListCodec::Type::Bitpacking, IPostingListCodec::Type::PFor})
    {
        {
            auto data = makeMultiBlockData({sorted}, codec_type);
            EXPECT_EQ(linearOrToDocIds(makeMultiBlockCursor(data), 1000, 1000), sorted);
        }

        for (const auto & unordered : {beyond_block, swapped, duplicate_inside_block, duplicate_across_blocks})
        {
            auto data = makeMultiBlockData({unordered}, codec_type);
            std::vector<UInt8> buf(1000, 0);
            EXPECT_THROW(makeMultiBlockCursor(data)->linearOr(buf.data(), 1000, buf.size()), Exception);
            EXPECT_THROW(advanceAndDrainCursor(makeMultiBlockCursor(data), 1000), Exception);
        }
    }
}

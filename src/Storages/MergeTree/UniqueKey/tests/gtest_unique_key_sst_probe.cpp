#include <gtest/gtest.h>

#include "config.h"

#if USE_ROCKSDB

#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyEncoding.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTProbe.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>

#include <Disks/DiskLocal.h>
#include <Disks/SingleDiskVolume.h>
#include <IO/HashingReadBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Context.h>
#include <Core/Block.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>

#include <fmt/format.h>

#include <rocksdb/filter_policy.h>
#include <rocksdb/iterator.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>
#include <rocksdb/sst_file_reader.h>
#include <rocksdb/status.h>
#include <rocksdb/table.h>

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <string>
#include <vector>

using namespace DB;

namespace ProfileEvents
{
    extern const Event UniqueKeyLoadTimeSSTRebuildCount;
    extern const Event UniqueKeyLoadTimeSSTRebuildMicroseconds;
}

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{
    struct SSTFixture : public ::testing::Test
    {
        std::filesystem::path tmp_path;
        std::shared_ptr<DiskLocal> disk;
        std::shared_ptr<SingleDiskVolume> volume;
        std::shared_ptr<DataPartStorageOnDiskFull> storage;
        /// Filled by the write path with the `unique_key_index.sst` entry.
        MergeTreeDataPartChecksums checksums;

        void SetUp() override
        {
            tmp_path = std::filesystem::temp_directory_path()
                / ("gtest_unique_key_sst_"
                   + std::to_string(::testing::UnitTest::GetInstance()->random_seed())
                   + "_"
                   + std::to_string(reinterpret_cast<uintptr_t>(this)));
            std::filesystem::remove_all(tmp_path);
            std::filesystem::create_directories(tmp_path / "part");
            disk = std::make_shared<DiskLocal>("test_disk", tmp_path.string());
            volume = std::make_shared<SingleDiskVolume>("test_volume", disk);
            storage = std::make_shared<DataPartStorageOnDiskFull>(volume, "", "part");
        }

        void TearDown() override
        {
            storage.reset();
            volume.reset();
            disk.reset();
            std::filesystem::remove_all(tmp_path);
        }

        [[nodiscard]] std::string finalPath() const
        {
            return storage->getFullPath() + "/" + SSTIndexWriter::FILE_NAME;
        }

    };

    /// The static writers write and commit the SST in one step (recording the
    /// checksum in `checksums`), so tests can read the file right after the
    /// call. Returns the entry count (0 on empty input - no file).

    Columns makeUInt64Columns(const std::vector<UInt64> & keys)
    {
        auto col = ColumnUInt64::create();
        for (UInt64 k : keys)
            col->insertValue(k);
        Columns cols;
        cols.push_back(std::move(col));
        return cols;
    }

    /// Wrap a UInt64 key vector in a single-column Block named "k", for
    /// `writeFromBlock` callers. Keys are inserted in input order.
    Block makeUInt64Block(const std::vector<UInt64> & keys)
    {
        auto type_u64 = make_intrusive<DataTypeUInt64>();
        auto col = type_u64->createColumn();
        auto * typed = typeid_cast<ColumnUInt64 *>(col.get());
        for (UInt64 k : keys)
            typed->insertValue(k);
        Block block;
        block.insert({std::move(col), type_u64, "k"});
        return block;
    }

    rocksdb::Options makeReaderOptions()
    {
        rocksdb::Options options;
        rocksdb::BlockBasedTableOptions table_options;
        table_options.filter_policy.reset(
            rocksdb::NewBloomFilterPolicy(SSTIndexWriter::BLOOM_BITS_PER_KEY));
        options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));
        return options;
    }

    bool sstIteratorContains(
        rocksdb::SstFileReader & reader,
        const std::string & key,
        std::string * out_value = nullptr)
    {
        std::unique_ptr<rocksdb::Iterator> iter(reader.NewIterator(rocksdb::ReadOptions{}));
        iter->Seek(rocksdb::Slice(key));
        if (!iter->Valid())
            return false;
        if (iter->key().compare(rocksdb::Slice(key)) != 0)
            return false;
        if (out_value)
            *out_value = iter->value().ToString();
        return true;
    }

    UInt32 decodeRowNumberBE(const std::string & value)
    {
        EXPECT_EQ(value.size(), 4u);
        return (static_cast<UInt32>(static_cast<UInt8>(value[0])) << 24)
             | (static_cast<UInt32>(static_cast<UInt8>(value[1])) << 16)
             | (static_cast<UInt32>(static_cast<UInt8>(value[2])) << 8)
             |  static_cast<UInt32>(static_cast<UInt8>(value[3]));
    }
}

/// Smoke: write 10K sorted UInt64 keys, read back via `SstFileReader`,
/// every key resolves to its expected row_number. One smoke test gates
/// the wrapper layer end-to-end; the rest of this file pins our own
/// SST-write contracts (empty short-circuit, value encoding,
/// unsorted-path sort, corruption rebuild).
TEST_F(SSTFixture, RoundTrip10K)
{
    constexpr size_t N = 10'000;
    std::vector<UInt64> keys;
    keys.reserve(N);
    for (size_t i = 0; i < N; ++i)
        keys.push_back(static_cast<UInt64>(i) * 7 + 13);

    auto cols = makeUInt64Columns(keys);
    auto block = makeUInt64Block(keys);

    UInt64 written = SSTIndexWriter::writeFromBlock(
        *storage, block, Names{"k"}, /*permutation=*/nullptr, /*max_encoded_size=*/256,
        checksums, /*fsync=*/false, getContext().context);
    ASSERT_EQ(written, N);
    ASSERT_TRUE(std::filesystem::exists(finalPath()));

    rocksdb::SstFileReader reader(makeReaderOptions());
    auto status = reader.Open(finalPath());
    ASSERT_TRUE(status.ok()) << status.ToString();

    VectorWithMemoryTracking<String> encoded;
    UniqueKeyEncoding::encodeBlock(cols, /*permutation=*/nullptr, /*max_size=*/256, encoded);
    for (size_t i = 0; i < N; ++i)
    {
        std::string value;
        ASSERT_TRUE(sstIteratorContains(reader, encoded[i], &value))
            << "missing key at row " << i;
        EXPECT_EQ(decodeRowNumberBE(value), static_cast<UInt32>(i));
    }

    /// Link-time guard for the load-time rebuild instrumentation
    /// (`ensureValidDenseIndex`): the ProfileEvent slots must exist and increment.
    const size_t count_before
        = ProfileEvents::global_counters[ProfileEvents::UniqueKeyLoadTimeSSTRebuildCount];
    ProfileEvents::increment(ProfileEvents::UniqueKeyLoadTimeSSTRebuildCount);
    ProfileEvents::increment(ProfileEvents::UniqueKeyLoadTimeSSTRebuildMicroseconds, 1);
    EXPECT_EQ(
        ProfileEvents::global_counters[ProfileEvents::UniqueKeyLoadTimeSSTRebuildCount],
        count_before + 1u);
}

/// Corruption detection + rebuild: write an SST, truncate it past the
/// RocksDB footer, reopen → !ok. Rebuild via `writeFromBlock` on the
/// same key set → open succeeds.
TEST_F(SSTFixture, CorruptionRebuild)
{
    std::vector<UInt64> keys;
    for (UInt64 i = 0; i < 500; ++i)
        keys.push_back(i * 3);
    auto block = makeUInt64Block(keys);

    ASSERT_EQ(SSTIndexWriter::writeFromBlock(
                  *storage, block, Names{"k"}, /*permutation=*/nullptr, 256,
                  checksums, /*fsync=*/false, getContext().context),
              keys.size());

    {
        std::error_code ec;
        auto sz = std::filesystem::file_size(finalPath(), ec);
        ASSERT_FALSE(ec);
        ASSERT_GT(sz, 64u);
        std::filesystem::resize_file(finalPath(), 64);
    }

    {
        rocksdb::SstFileReader reader(makeReaderOptions());
        auto status = reader.Open(finalPath());
        EXPECT_FALSE(status.ok())
            << "Expected corruption detection to fail Open; got: " << status.ToString();
    }

    /// Rebuild from the same input -> open succeeds.
    ASSERT_EQ(SSTIndexWriter::writeFromBlock(
                  *storage, block, Names{"k"}, /*permutation=*/nullptr, 256,
                  checksums, /*fsync=*/false, getContext().context),
              keys.size());

    rocksdb::SstFileReader reader(makeReaderOptions());
    ASSERT_TRUE(reader.Open(finalPath()).ok());
    auto one_col = makeUInt64Columns({keys[42]});
    VectorWithMemoryTracking<String> encoded;
    UniqueKeyEncoding::encodeBlock(one_col, /*permutation=*/nullptr, 256, encoded);
    EXPECT_TRUE(sstIteratorContains(reader, encoded[0]));
}

/// A valid SST whose entry count does not match the part's `rows_count` (a
/// stale/wrong-count index) opens and verifies its block checksums cleanly, so
/// neither `Open` nor `VerifyChecksum` flags it. `num_entries` (read from the
/// SST's table properties) is the only signal that discriminates it, and it is
/// exactly what load-time validation compares against `rows_count`. Pins that
/// `num_entries` is exposed and equals the entries actually written, so the
/// wrong-count case is detectable. (The load-time policy that acts on the
/// mismatch lives in `classifyDenseIndexSST`.)
TEST_F(SSTFixture, NumEntriesDiscriminatesWrongCountSST)
{
    /// Write a valid 1-entry SST (stands in for a stale index swapped onto a
    /// part whose real `rows_count` is larger).
    auto block = makeUInt64Block({99});
    ASSERT_EQ(SSTIndexWriter::writeFromBlock(
       *storage, block, Names{"k"}, /*permutation=*/nullptr, 256,
              checksums, /*fsync=*/false, getContext().context),
              1u);

    auto reader = openSSTReaderFromStorage(storage, SSTIndexWriter::FILE_NAME);
    /// Opens and every block checksum verifies - the damage is size-preserving.
    ASSERT_TRUE(reader->verifyChecksum().ok());

    auto props = reader->getProperties();
    ASSERT_NE(props, nullptr);
    /// The entry count is exposed and truthful; comparing it against a part's
    /// `rows_count` (1 != 3, say) is what catches a stale/wrong-count index.
    EXPECT_EQ(props->num_entries, 1u);
}

/// Empty-input short-circuit: zero keys → the output stream is never
/// opened, so no `.sst` is produced. Pins `finish`'s empty-input contract.
TEST_F(SSTFixture, EmptyInputProducesNoFile)
{
    auto block = makeUInt64Block({});
    UInt64 written = SSTIndexWriter::writeFromBlock(
        *storage, block, Names{"k"}, /*permutation=*/nullptr, 256,
        checksums, /*fsync=*/false, getContext().context);
    EXPECT_EQ(written, 0u);
    EXPECT_FALSE(std::filesystem::exists(finalPath()));
    /// No file → no checksum entry, so the part never claims one that cannot be read.
    EXPECT_FALSE(checksums.files.contains(SSTIndexWriter::FILE_NAME));
}

/// The write path records the SST under its own file name in `out_checksums`,
/// describing the bytes actually on disk - that is what makes the
/// `checksums.txt` entry (and so `CHECK TABLE`) meaningful. The hash is
/// recomputed here independently via `HashingReadBuffer`.
TEST_F(SSTFixture, RecordsChecksumMatchingFileOnDisk)
{
    std::vector<UInt64> keys;
    for (UInt64 i = 0; i < 200; ++i)
        keys.push_back(i * 5);
    auto block = makeUInt64Block(keys);

    ASSERT_EQ(SSTIndexWriter::writeFromBlock(
                  *storage, block, Names{"k"}, /*permutation=*/nullptr, 256,
                  checksums, /*fsync=*/false, getContext().context),
              keys.size());

    ASSERT_TRUE(checksums.files.contains(SSTIndexWriter::FILE_NAME));
    const auto & recorded = checksums.files.at(SSTIndexWriter::FILE_NAME);

    std::error_code ec;
    auto file_size = std::filesystem::file_size(finalPath(), ec);
    ASSERT_FALSE(ec) << ec.message();
    EXPECT_EQ(recorded.file_size, file_size);

    ReadBufferFromFile in(finalPath());
    HashingReadBuffer hashing_in(in);
    hashing_in.ignoreAll();
    EXPECT_EQ(hashing_in.count(), recorded.file_size);
    EXPECT_EQ(hashing_in.getHash(), recorded.file_hash);
}

/// Row-number value encoding: SST values are UInt32 BE. End-to-end scan
/// of a 100-row SST exposes the contract directly.
TEST_F(SSTFixture, RowNumbersMonotonic)
{
    constexpr size_t N = 100;
    std::vector<UInt64> keys;
    for (UInt64 i = 0; i < N; ++i)
        keys.push_back(1'000'000 + i);
    auto block = makeUInt64Block(keys);

    ASSERT_EQ(SSTIndexWriter::writeFromBlock(
                  *storage, block, Names{"k"}, /*permutation=*/nullptr, 256,
                  checksums, /*fsync=*/false, getContext().context), N);

    rocksdb::SstFileReader reader(makeReaderOptions());
    ASSERT_TRUE(reader.Open(finalPath()).ok());

    std::unique_ptr<rocksdb::Iterator> it(reader.NewIterator(rocksdb::ReadOptions{}));
    std::vector<UInt32> observed;
    for (it->SeekToFirst(); it->Valid(); it->Next())
        observed.push_back(decodeRowNumberBE(it->value().ToString()));

    ASSERT_EQ(observed.size(), N);
    for (size_t i = 0; i < N; ++i)
        EXPECT_EQ(observed[i], static_cast<UInt32>(i));
}

/// Non-prefix-UK pre-sort: `writeFromBlockUnsorted` accepts keys in
/// ORDER-BY order and produces a correctly sorted SST. Pins the in-
/// memory sort + `_part_offset` row_number derivation.
TEST_F(SSTFixture, UnsortedBlockSortedBeforeWrite)
{
    auto type_u64 = make_intrusive<DataTypeUInt64>();
    auto col = type_u64->createColumn();
    auto * typed = typeid_cast<ColumnUInt64 *>(col.get());
    std::vector<UInt64> values{500, 100, 900, 200, 300, 800, 400, 700, 600, 1000};
    for (auto v : values)
        typed->insertValue(v);

    Block block;
    block.insert({std::move(col), type_u64, "k"});

    UInt64 written = SSTIndexWriter::writeFromBlockUnsorted(
        *storage, block, Names{"k"}, /*permutation=*/nullptr,
        /*max_encoded_size=*/256, checksums, /*fsync=*/false, getContext().context);
    ASSERT_EQ(written, values.size());

    rocksdb::SstFileReader reader(makeReaderOptions());
    ASSERT_TRUE(reader.Open(finalPath()).ok());
    std::unique_ptr<rocksdb::Iterator> it(reader.NewIterator(rocksdb::ReadOptions{}));

    std::vector<UInt64> observed_keys_order;
    std::vector<UInt32> observed_row_numbers;
    for (it->SeekToFirst(); it->Valid(); it->Next())
    {
        auto k = it->key();
        ASSERT_EQ(k.size(), 8u);
        UInt64 decoded = 0;
        for (size_t i = 0; i < 8; ++i)
            decoded = (decoded << 8) | static_cast<unsigned char>(k.data()[i]);
        observed_keys_order.push_back(decoded);
        observed_row_numbers.push_back(decodeRowNumberBE(it->value().ToString()));
    }

    auto sorted_values = values;
    std::sort(sorted_values.begin(), sorted_values.end());
    ASSERT_EQ(observed_keys_order, sorted_values);

    /// row_number = position of the value in the original input block.
    for (size_t i = 0; i < sorted_values.size(); ++i)
    {
        UInt64 v = sorted_values[i];
        auto it_orig = std::find(values.begin(), values.end(), v);
        ASSERT_NE(it_orig, values.end());
        size_t original_index = std::distance(values.begin(), it_orig);
        EXPECT_EQ(observed_row_numbers[i], static_cast<UInt32>(original_index))
            << "value=" << v;
    }
}

/// `writeFromBlockUnsorted` over a `Nullable(UInt64)` mix: pins that
/// `stableGetPermutation`'s `nulls_direction=1` and the encoder's
/// null-flag convention agree (encoded NULL sorts AFTER non-NULL). If
/// the encoder put NULL before non-NULL but the sort put it after (or
/// vice versa), the key stream would be out of order and RocksDB
/// `SstFileWriter::Put` would reject it.
TEST_F(SSTFixture, UnsortedNullableSortsConsistently)
{
    auto type_nullable_u64 = makeNullable(make_intrusive<DataTypeUInt64>());
    auto col = type_nullable_u64->createColumn();

    /// Mix: non-null 50, NULL, non-null 10, non-null 30. Insert order
    /// is intentionally unsorted by both UK value and null-flag.
    /// Production dedups duplicate UKs upstream, so each distinct UK
    /// (including a single NULL) reaches the writer at most once —
    /// matched here by using a single NULL.
    col->insert(Field(UInt64(50)));
    col->insert(Null());
    col->insert(Field(UInt64(10)));
    col->insert(Field(UInt64(30)));

    Block block;
    block.insert({std::move(col), type_nullable_u64, "k"});

    UInt64 written = SSTIndexWriter::writeFromBlockUnsorted(
        *storage, block, Names{"k"}, /*permutation=*/nullptr,
        /*max_encoded_size=*/256, checksums, /*fsync=*/false, getContext().context);
    ASSERT_EQ(written, 4u);

    rocksdb::SstFileReader reader(makeReaderOptions());
    ASSERT_TRUE(reader.Open(finalPath()).ok());
    std::unique_ptr<rocksdb::Iterator> it(reader.NewIterator(rocksdb::ReadOptions{}));

    std::vector<UInt32> observed_row_numbers;
    std::string prev_key;
    bool first = true;
    for (it->SeekToFirst(); it->Valid(); it->Next())
    {
        std::string cur = it->key().ToString();
        if (!first)
            ASSERT_LT(prev_key, cur) << "SST keys not strictly ascending — encoder/sort direction mismatch";
        prev_key = cur;
        first = false;
        observed_row_numbers.push_back(decodeRowNumberBE(it->value().ToString()));
    }
    /// Expected order by encoded bytes: 10, 30, 50, NULL → row_numbers = 2, 3, 0, 1.
    EXPECT_EQ(observed_row_numbers, (std::vector<UInt32>{2, 3, 0, 1}));
}

/// `writeFromBlockUnsorted` with a non-null caller permutation: SST
/// row_number must be the row's part_offset (after applying the
/// permutation), not the source-row index.
TEST_F(SSTFixture, UnsortedWithCallerPermutationStoresPartOffset)
{
    auto type_u64 = make_intrusive<DataTypeUInt64>();
    auto col = type_u64->createColumn();
    auto * typed = typeid_cast<ColumnUInt64 *>(col.get());
    /// Source-order UKs: 500, 100, 900, 200, 300.
    std::vector<UInt64> values{500, 100, 900, 200, 300};
    for (auto v : values)
        typed->insertValue(v);

    Block block;
    block.insert({std::move(col), type_u64, "k"});

    /// PK perm = part_offset → source_row. Pick {2, 0, 4, 3, 1} so the
    /// part is laid out as UK descending: 900, 500, 300, 200, 100.
    IColumn::Permutation pk_perm{2, 0, 4, 3, 1};

    UInt64 written = SSTIndexWriter::writeFromBlockUnsorted(
        *storage, block, Names{"k"}, &pk_perm,
        /*max_encoded_size=*/256, checksums, /*fsync=*/false, getContext().context);
    ASSERT_EQ(written, values.size());

    rocksdb::SstFileReader reader(makeReaderOptions());
    ASSERT_TRUE(reader.Open(finalPath()).ok());
    std::unique_ptr<rocksdb::Iterator> it(reader.NewIterator(rocksdb::ReadOptions{}));

    std::vector<UInt64> keys_in_order;
    std::vector<UInt32> row_numbers_in_order;
    for (it->SeekToFirst(); it->Valid(); it->Next())
    {
        auto k = it->key();
        ASSERT_EQ(k.size(), 8u);
        UInt64 decoded = 0;
        for (size_t i = 0; i < 8; ++i)
            decoded = (decoded << 8) | static_cast<unsigned char>(k.data()[i]);
        keys_in_order.push_back(decoded);
        row_numbers_in_order.push_back(decodeRowNumberBE(it->value().ToString()));
    }

    /// UK-ascending: 100, 200, 300, 500, 900 → source rows 1, 3, 4, 0, 2.
    /// Inverting pk_perm: source 1→part_offset 4, 3→3, 4→2, 0→1, 2→0.
    EXPECT_EQ(keys_in_order, (std::vector<UInt64>{100, 200, 300, 500, 900}));
    EXPECT_EQ(row_numbers_in_order, (std::vector<UInt32>{4, 3, 2, 1, 0}));
}

/// `writeFromBlock` (prefix-UK path) accepts a sorted Block and produces
/// the expected SST shape (sorted keys + monotonic row_numbers).
TEST_F(SSTFixture, WriteFromBlockProducesSortedSST)
{
    auto type_u64 = make_intrusive<DataTypeUInt64>();
    auto col = type_u64->createColumn();
    auto * typed = typeid_cast<ColumnUInt64 *>(col.get());
    constexpr size_t N = 64;
    for (UInt64 i = 0; i < N; ++i)
        typed->insertValue(i * 11 + 3);

    Block block;
    block.insert({std::move(col), type_u64, "k"});

    UInt64 written = SSTIndexWriter::writeFromBlock(
        *storage, block, Names{"k"}, /*permutation=*/nullptr, /*max_encoded_size=*/256,
        checksums, /*fsync=*/false, getContext().context);
    ASSERT_EQ(written, N);
    ASSERT_TRUE(std::filesystem::exists(finalPath()));

    rocksdb::SstFileReader reader(makeReaderOptions());
    ASSERT_TRUE(reader.Open(finalPath()).ok());
    std::unique_ptr<rocksdb::Iterator> it(reader.NewIterator(rocksdb::ReadOptions{}));

    UInt32 expected_row = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next())
    {
        EXPECT_EQ(decodeRowNumberBE(it->value().ToString()), expected_row);
        ++expected_row;
    }
    EXPECT_EQ(expected_row, static_cast<UInt32>(N));
}

/// ColumnConst UK columns must be materialized before encoder dispatch
/// (encoder static_casts based on getDataType(), UB on ColumnConst).
TEST_F(SSTFixture, WriteFromBlockConstUKColumnAccepted)
{
    auto type_u64 = make_intrusive<DataTypeUInt64>();
    auto inner = type_u64->createColumn();
    typeid_cast<ColumnUInt64 *>(inner.get())->insertValue(42);
    ColumnPtr const_col = ColumnConst::create(std::move(inner), 1);

    Block block;
    block.insert({const_col, type_u64, "k"});

    UInt64 written = SSTIndexWriter::writeFromBlock(
        *storage, block, Names{"k"}, /*permutation=*/nullptr, /*max_encoded_size=*/256,
        checksums, /*fsync=*/false, getContext().context);
    EXPECT_EQ(written, 1u);
    EXPECT_TRUE(std::filesystem::exists(finalPath()));
}

/// A key repeated in the input is rejected by a writer given no way to choose a row for it. Covers the
/// sorted writer directly and the unsorted writer via `write` with a non-UK sort key.
TEST_F(SSTFixture, DuplicateKeyInBlockRejected)
{
    auto block = makeUInt64Block({7, 7});
    try
    {
        SSTIndexWriter::writeFromBlock(
            *storage, block, Names{"k"}, /*permutation=*/nullptr, /*max_encoded_size=*/256,
            checksums, /*fsync=*/false, getContext().context);
        FAIL() << "expected CORRUPTED_DATA for a repeated key";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA);
        EXPECT_NE(e.message().find("repeats a key"), std::string::npos) << e.message();
    }
    EXPECT_FALSE(std::filesystem::exists(finalPath()));

    /// Unsorted path: duplicates not adjacent in the input; the writer's UK sort
    /// makes them adjacent before the check.
    auto block_unsorted = makeUInt64Block({9, 3, 9});
    try
    {
        SSTIndexWriter::write(
            *storage, block_unsorted, /*uk_names=*/Names{"k"}, /*sort_names=*/Names{"other"},
            /*sort_reverse_flags=*/{}, /*permutation=*/nullptr, /*max_encoded_size=*/256,
            checksums, /*fsync=*/false, getContext().context);
        FAIL() << "expected CORRUPTED_DATA for a repeated key (unsorted path)";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA);
    }
    EXPECT_FALSE(std::filesystem::exists(finalPath()));
}

namespace
{

/// Runs the INSERT step on a block `(k, v)` with UNIQUE KEY (k), ordered by `sort_names` into part order
/// `permutation`, and checks the block's rows left (by `v`) and each key's part offset.
void expectOneRowPerKey(
    const std::vector<UInt64> & k, const std::vector<UInt64> & v, const Names & sort_names, IColumn::Permutation permutation,
    UniqueKeyConflictAction action, const std::vector<UInt64> & expected_v, const std::vector<UInt32> & expected_part_offsets)
{
    Block block = makeUInt64Block(k);
    block.insert({makeUInt64Columns(v).front(), make_intrusive<DataTypeUInt64>(), "v"});
    auto metadata = std::make_shared<StorageInMemoryMetadata>();
    metadata->unique_key.column_names = {"k"};
    metadata->sorting_key.column_names = sort_names;

    IColumn::Permutation * permutation_ptr = &permutation;
    const auto keys = SSTIndexWriter::sortKeysOnInsert(block, permutation_ptr, metadata, /*max_encoded_size=*/256, action);

    std::vector<UInt64> kept_v;
    for (size_t row = 0; row < block.rows(); ++row)
        kept_v.push_back(block.getByName("v").column->getUInt(row));
    EXPECT_EQ(kept_v, expected_v);
    EXPECT_EQ(keys.part_offsets, expected_part_offsets);
    if (block.rows() < k.size())
        EXPECT_EQ(permutation_ptr, nullptr);
    else
        EXPECT_EQ(permutation_ptr, &permutation);
}

}

/// A key the INSERT block repeats keeps the row block order picks, not sort order: `overwrite` the last, `ignore` the
/// first. The other rows leave the block, which is then in part order.
TEST(UniqueKeyInsertRepeatedKeys, TheKeptRowFollowsBlockOrder)
{
    using enum UniqueKeyConflictAction;
    /// ORDER BY (k, v), the sorted path: the sort puts block row 2 (1, 1) before block row 0 (1, 2).
    expectOneRowPerKey({1, 2, 1}, {2, 9, 1}, {"k", "v"}, {2, 0, 1}, Overwrite, {1, 9}, {0, 1});
    expectOneRowPerKey({1, 2, 1}, {2, 9, 1}, {"k", "v"}, {2, 0, 1}, Ignore, {2, 9}, {0, 1});
    /// ORDER BY v, the unsorted path: key order differs from part order.
    expectOneRowPerKey({5, 3, 5}, {3, 2, 1}, {"v"}, {2, 1, 0}, Overwrite, {1, 2}, {1, 0});
    expectOneRowPerKey({5, 3, 5}, {3, 2, 1}, {"v"}, {2, 1, 0}, Ignore, {2, 3}, {0, 1});
    /// No repeat: the block keeps its rows and its permutation.
    expectOneRowPerKey({5, 3, 4}, {3, 2, 1}, {"v"}, {2, 1, 0}, Overwrite, {3, 2, 1}, {1, 0, 2});
}

/// DESC UK prefix: `SSTIndexWriter::write` must fall back to the unsorted
/// writer when the UK prefix column is descending (the sorted writer would feed
/// RocksDB decreasing keys and `Put` would reject them). The input block is
/// laid out DESC; the resulting SST is still strictly ascending by encoded key
/// and every key round-trips.
TEST_F(SSTFixture, WriteDenseIndexDescPrefixFallsBackToUnsorted)
{
    auto type_u64 = make_intrusive<DataTypeUInt64>();
    auto col = type_u64->createColumn();
    auto * typed = typeid_cast<ColumnUInt64 *>(col.get());
    /// DESC physical layout, as a part ordered by `k DESC` would store it.
    std::vector<UInt64> values{900, 700, 500, 300, 100};
    for (auto v : values)
        typed->insertValue(v);

    Block block;
    block.insert({std::move(col), type_u64, "k"});

    UInt64 written = SSTIndexWriter::write(
        *storage,
        block,
        /*uk_names=*/Names{"k"},
        /*sort_names=*/Names{"k"},
        /*sort_reverse_flags=*/std::vector<bool>{true},
        /*permutation=*/nullptr,
        /*max_encoded_size=*/256,
        checksums,
        /*fsync=*/false,
        getContext().context);
    ASSERT_EQ(written, values.size());
    ASSERT_TRUE(std::filesystem::exists(finalPath()));

    rocksdb::SstFileReader reader(makeReaderOptions());
    ASSERT_TRUE(reader.Open(finalPath()).ok());
    std::unique_ptr<rocksdb::Iterator> it(reader.NewIterator(rocksdb::ReadOptions{}));

    std::vector<UInt64> observed_keys;
    std::string prev;
    bool first = true;
    for (it->SeekToFirst(); it->Valid(); it->Next())
    {
        std::string cur = it->key().ToString();
        if (!first)
            ASSERT_LT(prev, cur) << "SST keys not strictly ascending — unsorted fallback did not re-sort";
        prev = cur;
        first = false;
        auto k = it->key();
        ASSERT_EQ(k.size(), 8u);
        UInt64 decoded = 0;
        for (size_t i = 0; i < 8; ++i)
            decoded = (decoded << 8) | static_cast<unsigned char>(k.data()[i]);
        observed_keys.push_back(decoded);
    }

    auto sorted = values;
    std::sort(sorted.begin(), sorted.end());
    EXPECT_EQ(observed_keys, sorted);
}

/// Mid-stream failure: out-of-order keys make the second `SstFileWriter::Put`
/// return an error. The exception must propagate cleanly, and the writer
/// destructor — run during stack unwinding with a partially-written
/// `WriteBuffer` — must not abort.
TEST_F(SSTFixture, MidStreamFailurePropagatesCleanly)
{
    /// Descending keys: second Put violates the strictly-increasing invariant.
    auto cols = makeUInt64Columns({10, 5});
    VectorWithMemoryTracking<String> encoded;
    UniqueKeyEncoding::encodeBlock(cols, /*permutation=*/nullptr, 256, encoded);
    ASSERT_EQ(encoded.size(), 2u);

    EXPECT_THROW(
    {
        SSTIndexWriter writer(*storage, getContext().context);
        writer.addEncoded(encoded[0], 0);
        writer.addEncoded(encoded[1], 1); /// out-of-order → throws
    }, DB::Exception);

    /// The destructor must have removed the abandoned partial SST file.
    EXPECT_FALSE(std::filesystem::exists(finalPath()));
}

/// Red if a build whose Bloom filter exceeds the memory limit allocates it anyway instead of failing with
/// `MEMORY_LIMIT_EXCEEDED`: in `finish` without `expected_keys`, on the first key with it.
TEST_F(SSTFixture, BuildRefusesBloomFilterPastMemoryLimit)
{
    constexpr UInt32 num_keys = 1'000'000;
    /// Half its filter, about 6 MB, is more than the writer's 1 MB output buffer, so only the filter's reservation throws.
    constexpr UInt32 expected_keys = 10'000'000;

    std::string key(sizeof(UInt64), '\0');
    auto add_key = [&](SSTIndexWriter & writer, UInt32 i)
    {
        const UInt64 big_endian = __builtin_bswap64(i);
        std::memcpy(key.data(), &big_endian, sizeof(big_endian));
        writer.addEncoded(key, i);
    };
    SSTIndexWriter writer(*storage, getContext().context);
    for (UInt32 i = 0; i < num_keys; ++i)
        add_key(writer, i);
    SSTIndexWriter writer_with_expected_keys(*storage, getContext().context, expected_keys);

    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_hard_limit = thread_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
    auto lift_limits = [&]
    {
        thread_tracker.setHardLimit(saved_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    };
    SCOPE_EXIT_SAFE(lift_limits());

    auto code_under_limit = [&](UInt32 filter_keys, auto && step)
    {
        /// Track every allocation, never refuse one in `operator new` (the production default), and set a limit
        /// that fits only half the filter for `filter_keys`.
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(0);
        CurrentThread::get().untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
        thread_tracker.resetCounters();
        thread_tracker.setHardLimit(static_cast<Int64>(filter_keys * SSTIndexWriter::BLOOM_BITS_PER_KEY / 8) / 2);

        int code = 0;
        try
        {
            step();
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        /// Lift the limits before the assertions, which allocate.
        lift_limits();
        return code;
    };

    EXPECT_EQ(code_under_limit(num_keys, [&] { writer.finish(checksums, /*fsync=*/false); }), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_EQ(code_under_limit(expected_keys, [&] { add_key(writer_with_expected_keys, 0); }), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_FALSE(checksums.files.contains(SSTIndexWriter::FILE_NAME));
}

/// With `expected_keys`, the filter answers like one without: at the exact count, the same size and absent-key answers.
/// Red if the last keys added never get their bits set, or if `expected_keys` does not size the filter.
/// 10K keys at the exact count, 4x and 1/4 of it; 1, 8 and 9 keys, either side of the 8-key prefetch ring.
TEST_F(SSTFixture, FilterWithExpectedKeysAnswersLikeWithout)
{
    constexpr size_t N = 10'000;
    std::vector<UInt64> present;
    std::vector<UInt64> absent;
    for (size_t i = 0; i < N; ++i)
    {
        present.push_back(i * 2);
        absent.push_back(i * 2 + 1);
    }
    VectorWithMemoryTracking<String> present_encoded;
    VectorWithMemoryTracking<String> absent_encoded;
    UniqueKeyEncoding::encodeBlock(makeUInt64Columns(present), /*permutation=*/nullptr, 256, present_encoded);
    UniqueKeyEncoding::encodeBlock(makeUInt64Columns(absent), /*permutation=*/nullptr, 256, absent_encoded);
    std::vector<rocksdb::Slice> present_slices(present_encoded.begin(), present_encoded.end());
    std::vector<rocksdb::Slice> absent_slices(absent_encoded.begin(), absent_encoded.end());

    struct Result
    {
        UInt64 filter_size = 0;
        std::vector<char> absent_pass;
        size_t absent_pass_count = 0;
    };

    auto write_and_probe = [&](size_t num_keys, size_t expected_keys)
    {
        SCOPED_TRACE(fmt::format("{} keys, {} expected", num_keys, expected_keys));
        std::filesystem::remove(finalPath());
        {
            SSTIndexWriter writer(*storage, getContext().context, expected_keys);
            for (size_t i = 0; i < num_keys; ++i)
                writer.addEncoded(present_encoded[i], static_cast<UInt32>(i));
            writer.finish(checksums, /*fsync=*/false);
        }

        rocksdb::SstFileReader reader(makeReaderOptions());
        auto status = reader.Open(finalPath());
        EXPECT_TRUE(status.ok()) << status.ToString();

        Result result;
        result.filter_size = reader.GetTableProperties()->filter_size;
        auto pass = std::make_unique<bool[]>(N);
        reader.MayMatch(rocksdb::ReadOptions{}, present_slices.data(), num_keys, pass.get());
        EXPECT_EQ(std::count(pass.get(), pass.get() + num_keys, true), static_cast<ptrdiff_t>(num_keys));
        reader.MayMatch(rocksdb::ReadOptions{}, absent_slices.data(), N, pass.get());
        result.absent_pass.assign(pass.get(), pass.get() + N);
        result.absent_pass_count = static_cast<size_t>(std::count(result.absent_pass.begin(), result.absent_pass.end(), 1));
        return result;
    };

    const Result without = write_and_probe(N, 0);
    const Result exact = write_and_probe(N, N);
    const Result over = write_and_probe(N, 4 * N);
    const Result under = write_and_probe(N, N / 4);

    ASSERT_GT(without.filter_size, 0u);
    /// About 1% of absent keys pass the filter, not all.
    ASSERT_LT(without.absent_pass_count, N / 20);
    EXPECT_EQ(exact.filter_size, without.filter_size);
    EXPECT_EQ(exact.absent_pass, without.absent_pass);

    EXPECT_GT(over.filter_size, 3 * without.filter_size);

    EXPECT_LT(2 * under.filter_size, without.filter_size);

    for (size_t num_keys : {1, 8, 9})
        write_and_probe(num_keys, num_keys);
}

/// With `expected_keys`, the build keeps no hash per key: its peak stays below 8 bytes per key; without, it does not.
/// Red if the writer stages a hash per key until the filter is written, as RocksDB's builder does without it.
/// Skipped under ASan, MSan and TSan: they replace the tracking `operator new`, so the tracker misses the allocations.
TEST_F(SSTFixture, BuildWithExpectedKeysKeepsNoHashPerKey)
{
#if defined(ADDRESS_SANITIZER) || defined(MEMORY_SANITIZER) || defined(THREAD_SANITIZER)
    GTEST_SKIP() << "Build-peak accounting needs the tracking `operator new`, which ASan, MSan and TSan replace";
#else
    MainThreadStatus::getInstance();
    constexpr size_t N = 1'000'000;
    std::vector<UInt64> keys(N);
    for (size_t i = 0; i < N; ++i)
        keys[i] = i * 2;
    VectorWithMemoryTracking<String> encoded;
    UniqueKeyEncoding::encodeBlock(makeUInt64Columns(keys), /*permutation=*/nullptr, 256, encoded);

    auto build_peak = [&](size_t expected_keys)
    {
        std::filesystem::remove(finalPath());
        MemoryTracker build_tracker(&total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/false);
        {
            /// Every allocation reaches the tracker.
            const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
            SCOPE_EXIT_SAFE(CurrentThread::get().untracked_memory_limit = saved_untracked_limit);
            CurrentThread::get().untracked_memory_limit = 0;
            MemoryTrackerSwitcher charged(&build_tracker);
            SSTIndexWriter writer(*storage, getContext().context, expected_keys);
            for (size_t i = 0; i < N; ++i)
                writer.addEncoded(encoded[i], static_cast<UInt32>(i));
            writer.finish(checksums, /*fsync=*/false);
        }
        return build_tracker.getPeak();
    };

    const Int64 without_peak = build_peak(0);
    const Int64 exact_peak = build_peak(N);
    EXPECT_GE(without_peak, static_cast<Int64>(8 * N));
    EXPECT_LT(exact_peak, static_cast<Int64>(8 * N));
#endif
}

#endif  // USE_ROCKSDB

/// ---------------------------------------------------------------------------
/// USE_ROCKSDB=OFF stub-contract tests. UK on RocksDB-disabled builds
/// is unsupported; these pin the static-writer / ctor stub behaviour.
/// ---------------------------------------------------------------------------

#if !USE_ROCKSDB

#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyEncoding.h>

#include <Disks/DiskLocal.h>
#include <Disks/SingleDiskVolume.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/Names.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

#include <filesystem>
#include <string>

using namespace DB;

TEST(UniqueKeyNoRocksDB, StaticWritersThrowSupportIsDisabled)
{
    auto tmp_path = std::filesystem::temp_directory_path()
        / ("gtest_unique_key_no_rocksdb_"
           + std::to_string(::testing::UnitTest::GetInstance()->random_seed()));
    std::filesystem::remove_all(tmp_path);
    std::filesystem::create_directories(tmp_path / "part");
    auto disk = std::make_shared<DiskLocal>("test_disk", tmp_path.string());
    auto volume = std::make_shared<SingleDiskVolume>("test_volume", disk);
    auto storage = std::make_shared<DataPartStorageOnDiskFull>(volume, "", "part");

    auto col = ColumnUInt64::create();
    col->insert(Field(UInt64(1)));
    col->insert(Field(UInt64(2)));
    Block block{
        {col->getPtr(), make_intrusive<DataTypeUInt64>(), "a"}
    };

    Names uk_names{"a"};
    MergeTreeDataPartChecksums checksums;

    /// Both static entry points must fail loudly on USE_ROCKSDB=0; a silent
    /// success would let the merge-write path skip index creation without the
    /// caller noticing.
    EXPECT_THROW(
        SSTIndexWriter::writeFromBlock(
            *storage, block, uk_names, /*permutation=*/nullptr, /*max_encoded_size=*/256,
            checksums, /*fsync=*/false, getContext().context),
        DB::Exception);

    EXPECT_THROW(
        SSTIndexWriter::writeFromBlockUnsorted(
            *storage, block, uk_names, /*permutation=*/nullptr, /*max_encoded_size=*/256,
            checksums, /*fsync=*/false, getContext().context),
        DB::Exception);

    EXPECT_FALSE(storage->existsFile(SSTIndexWriter::FILE_NAME));

    std::filesystem::remove_all(tmp_path);
}

TEST(UniqueKeyNoRocksDB, ConstructorThrowsSupportIsDisabled)
{
    auto tmp_path = std::filesystem::temp_directory_path()
        / ("gtest_unique_key_no_rocksdb_ctor_"
           + std::to_string(::testing::UnitTest::GetInstance()->random_seed()));
    std::filesystem::remove_all(tmp_path);
    std::filesystem::create_directories(tmp_path / "part");
    auto disk = std::make_shared<DiskLocal>("test_disk", tmp_path.string());
    auto volume = std::make_shared<SingleDiskVolume>("test_volume", disk);
    auto storage = std::make_shared<DataPartStorageOnDiskFull>(volume, "", "part");

    EXPECT_THROW({
        SSTIndexWriter writer(*storage, getContext().context);
    }, DB::Exception);

    std::filesystem::remove_all(tmp_path);
}

/// The INSERT entry point must also fail loudly without RocksDB: a UNIQUE KEY
/// INSERT that cannot build the dense index must not silently publish a part
/// with no `unique_key_index.sst`. Compiles only on USE_ROCKSDB=0; runs in the
/// CI fast-test lane.
TEST(UniqueKeyNoRocksDB, SortKeysOnInsertThrowsSupportIsDisabled)
{
    auto col = ColumnUInt64::create();
    col->insert(Field(UInt64(1)));
    col->insert(Field(UInt64(2)));
    Block block{
        {col->getPtr(), make_intrusive<DataTypeUInt64>(), "a"}
    };

    auto metadata = std::make_shared<StorageInMemoryMetadata>();
    metadata->unique_key.column_names = {"a"};
    IColumn::Permutation * permutation = nullptr;

    EXPECT_THROW(
        SSTIndexWriter::sortKeysOnInsert(block, permutation, metadata, /*max_encoded_size=*/256, UniqueKeyConflictAction{}),
        DB::Exception);
}

#endif  // !USE_ROCKSDB

#include <Common/HashTable/Hash.h>
#include <Common/HashTable/PartitionedHashSet.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <vector>

namespace
{

/// The hash of a key below 2^32 is the key in the top 32 bits. So a test chooses the home cell of every key (see
/// `keyAt`), and narrow cells of 4 bytes hold the keys too.
struct ShiftedHashes
{
    static UInt64 hash(UInt64 key) { return key << 32; }
};

/// 4 buckets of 1,024 home cells. Each bucket is filled in 2 regions of 512 cells, as the buckets of a set of
/// millions of keys are.
constexpr size_t bucket_bits = 2;
constexpr size_t num_buckets = 1 << bucket_bits;
constexpr size_t bucket_cells = 1024;
constexpr PartitionedHashSetLayout layout{.num_regions = 8, .region_cells = 512, .bucket_bits = bucket_bits};

/// Returns a key whose home cell among the home cells of all buckets is `home`, the top 12 bits of its hash. The
/// `offset`, below 2^20, orders the hashes of the keys of one home cell.
UInt64 keyAt(size_t home, UInt64 offset)
{
    return (UInt64(home) << 20) + offset;
}

/// Fills a set with `keys`, which may repeat, bucket by bucket as a build does. Checks that the fill reports every
/// distinct key once and that the set holds each of them once.
template <typename Cell>
std::unique_ptr<PartitionedHashSet<UInt64, Cell, ShiftedHashes>> fill(const std::vector<UInt64> & keys)
{
    auto set = std::make_unique<PartitionedHashSet<UInt64, Cell, ShiftedHashes>>(
        layout, std::ranges::min(keys), std::ranges::max(keys));
    std::vector<std::vector<UInt64>> bucket_keys(num_buckets);
    for (const UInt64 key : keys)
        bucket_keys[topHashBits(ShiftedHashes::hash(key), bucket_bits)].push_back(key);

    std::vector<UInt64> new_keys;
    for (size_t bucket = 0; bucket < bucket_keys.size(); ++bucket)
    {
        const std::vector<UInt64> & keys_of_bucket = bucket_keys[bucket];
        set->fillBucket(
            bucket,
            keys_of_bucket.size(),
            [&](auto && consume)
            { consume(reinterpret_cast<const char *>(keys_of_bucket.data()), keys_of_bucket.size()); },
            [] {},
            [&](UInt64 key) { new_keys.push_back(key); });
    }
    set->finishFill();

    std::vector<UInt64> distinct_keys = keys;
    std::ranges::sort(distinct_keys);
    distinct_keys.erase(std::ranges::unique(distinct_keys).begin(), distinct_keys.end());
    std::vector<UInt64> held_keys;
    set->forEachValue([&](UInt64 key) { held_keys.push_back(key); });
    std::ranges::sort(new_keys);
    std::ranges::sort(held_keys);
    EXPECT_EQ(new_keys, distinct_keys);
    EXPECT_EQ(held_keys, distinct_keys);
    EXPECT_EQ(set->size(), distinct_keys.size());
    return set;
}

/// Checks that `set` has every key of `present` and none of `absent`.
template <typename Set>
void expectLookups(const Set & set, const std::vector<UInt64> & present, const std::vector<UInt64> & absent)
{
    std::vector<UInt64> probes = present;
    probes.insert(probes.end(), absent.begin(), absent.end());
    std::vector<UInt8> found(probes.size());
    set.containsBatch(probes, found);
    for (size_t i = 0; i < probes.size(); ++i)
        EXPECT_EQ(found[i] != 0, i < present.size()) << "key " << probes[i];
}

template <typename Cell>
class PartitionedHashSetTest : public ::testing::Test
{
};

/// Cells as wide as the keys, and narrow cells.
using CellTypes = ::testing::Types<UInt64, UInt32>;

}

TYPED_TEST_SUITE(PartitionedHashSetTest, CellTypes);

/// The keys of the last home cell of bucket 0 come in this order: the second takes the cell from the first, which
/// passes the last home cell; the third passes it too; and the fourth repeats the first. The keys that passed take
/// the spare cells behind the home cells. The chain at the last cell of the first region of the bucket goes on
/// into its second region.
TYPED_TEST(PartitionedHashSetTest, KeysPastLastHomeCellTakeSpareCells)
{
    const std::vector<UInt64> keys{
        keyAt(511, 1), keyAt(511, 2), keyAt(512, 1),
        keyAt(1023, 3), keyAt(1023, 2), keyAt(1023, 4), keyAt(1023, 3),
        keyAt(1024, 1), keyAt(1024, 3)};

    const auto set = fill<TypeParam>(keys);
    expectLookups(*set, keys, {keyAt(511, 3), keyAt(1023, 1), keyAt(1023, 5), keyAt(1024, 2)});
}

/// More keys pass the last home cell of bucket 0 than the bucket has spare cells, so its array grows.
TYPED_TEST(PartitionedHashSetTest, ManyKeysPastLastHomeCellGrowSpareCells)
{
    std::vector<UInt64> keys;
    for (UInt64 offset = 1; offset <= 100; ++offset)
        keys.push_back(keyAt(1023, offset));
    keys.push_back(keyAt(1024, 2));

    const auto set = fill<TypeParam>(keys);
    expectLookups(*set, keys, {keyAt(1023, 101), keyAt(1024, 1)});
}

/// Every bucket gets keys for 98% of its home cells, more than `max_bucket_fill_percent`, so the keys that find no
/// cell wait, and `finishFill` moves the keys of every bucket into a new array with more home cells. The keys of
/// the odd home cells come last, so the waiting keys fall between keys in the cells.
TYPED_TEST(PartitionedHashSetTest, BucketOutOfCellsMovesKeysToNewArrays)
{
    std::vector<UInt64> keys;
    for (size_t bucket = 0; bucket < num_buckets; ++bucket)
        for (size_t first_home = 0; first_home < 2; ++first_home)
            for (size_t home = first_home; home < 1000; home += 2)
                keys.push_back(keyAt(bucket * bucket_cells + home, 1));

    const auto set = fill<TypeParam>(keys);
    expectLookups(*set, keys, {keyAt(999, 2), keyAt(3 * bucket_cells + 500, 2)});
}

/// The keys fill 81% of the home cells, more than `max_fill_percent`, but no bucket runs out of cells, so
/// `finishFill` moves them into new arrays. Bucket 0 has 100 keys of its last home cell, 99 of them in its spare
/// cells. In the new array of the bucket they pass the spare cells too, so the array grows.
TYPED_TEST(PartitionedHashSetTest, FullTableMovesKeysToNewArrays)
{
    std::vector<UInt64> keys;
    for (size_t bucket = 0; bucket < num_buckets; ++bucket)
        for (size_t home = 0; home < 800; ++home)
            keys.push_back(keyAt(bucket * bucket_cells + home, 1));
    for (UInt64 offset = 1; offset <= 100; ++offset)
        keys.push_back(keyAt(1023, offset));

    const auto set = fill<TypeParam>(keys);
    expectLookups(*set, keys, {keyAt(1023, 101), keyAt(800, 1)});
}

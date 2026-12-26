#include <gtest/gtest.h>

#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapCache.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/iota.h>

#include <algorithm>
#include <random>
#include <string>
#include <vector>

namespace CurrentMetrics
{
    extern const Metric DeleteBitmapCacheBytes;
    extern const Metric DeleteBitmapCacheEntries;
}

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace
{
    /// Helper: round-trip serialize+deserialize and return the output bitmap.
    std::unique_ptr<DeleteBitmap> roundtrip(const DeleteBitmap & in)
    {
        String buf;
        {
            WriteBufferFromString out(buf);
            in.serialize(out);
        }
        ReadBufferFromString rb(buf);
        return DeleteBitmap::deserialize(rb);
    }
}

/// ---------- primitive ----------
///
/// One smoke test gates the wrapper layer; the rest of the suite exercises
/// our own logic: `clearInFilter`, `rangeCardinality`, the dynamic-width
/// upgrade, serialize/deserialize invariants, and filename helpers.

TEST(DeleteBitmapTest, WrapperSmoke)
{
    DeleteBitmap a;
    EXPECT_TRUE(a.empty());
    EXPECT_EQ(a.cardinality(), 0u);
    EXPECT_GT(a.memoryUsage(), 0u);

    a.add(10);
    a.add(20);
    a.add(10); /// idempotent
    a.addMany({30, 40});
    EXPECT_FALSE(a.empty());
    EXPECT_EQ(a.cardinality(), 4u);
    EXPECT_TRUE(a.contains(10));
    EXPECT_FALSE(a.contains(15));

    DeleteBitmap b;
    b.add(20);
    b.add(50);
    a.merge(b);
    EXPECT_EQ(a.cardinality(), 5u);
    EXPECT_TRUE(a.contains(50));

    auto v = a.toVector();
    EXPECT_EQ(v, (std::vector<UInt64>{10, 20, 30, 40, 50}));
}

TEST(DeleteBitmapTest, RangeCardinality)
{
    DeleteBitmap bm;
    bm.add(0);
    bm.add(5);
    bm.add(10);
    bm.add(99);

    /// Empty bitmap → 0 over any range.
    DeleteBitmap empty;
    EXPECT_EQ(empty.rangeCardinality(0, 1000), 0u);

    /// Inverted / zero-length ranges.
    EXPECT_EQ(bm.rangeCardinality(10, 10), 0u);
    EXPECT_EQ(bm.rangeCardinality(20, 5), 0u);

    /// Half-open semantics.
    EXPECT_EQ(bm.rangeCardinality(0, 1), 1u);   /// contains 0
    EXPECT_EQ(bm.rangeCardinality(0, 6), 2u);   /// contains 0, 5
    EXPECT_EQ(bm.rangeCardinality(5, 11), 2u);  /// contains 5, 10
    EXPECT_EQ(bm.rangeCardinality(6, 10), 0u);  /// nothing
    EXPECT_EQ(bm.rangeCardinality(6, 11), 1u);  /// contains 10
    EXPECT_EQ(bm.rangeCardinality(0, 100), 4u); /// all

    /// Range that extends past set elements.
    EXPECT_EQ(bm.rangeCardinality(50, 1000), 1u); /// contains 99
}

TEST(DeleteBitmapTest, RangeCardinalityRangeAboveUInt32MaxIsZeroInNarrowMode)
{
    /// In narrow mode, any range portion above `UInt32::max` cannot intersect.
    DeleteBitmap bm;
    bm.add(std::numeric_limits<UInt32>::max());
    EXPECT_EQ(bm.cardinality(), 1u);

    constexpr UInt64 kMax = std::numeric_limits<UInt32>::max();
    EXPECT_EQ(bm.rangeCardinality(kMax + 1, kMax + 2), 0u);
    EXPECT_EQ(bm.rangeCardinality(kMax + 100, kMax + 200), 0u);

    /// Range straddling the ceiling still includes row `UInt32::max`.
    EXPECT_EQ(bm.rangeCardinality(kMax, kMax + 100), 1u);
}

TEST(DeleteBitmapTest, RangeCardinalityAcrossContainers)
{
    /// One container each: sparse, dense, empty, then a contiguous stretch.
    constexpr UInt64 span = 1 << 16; /// Rows per roaring container.
    DeleteBitmap bm;
    for (UInt64 row = 0; row < span; row += 1000)
        bm.add(row);
    for (UInt64 row = span; row < 2 * span; row += 2)
        bm.add(row);
    for (UInt64 row = 3 * span + 100; row < 3 * span + 5000; ++row)
        bm.add(row);
    const auto rows = bm.toVector();

    const auto expected = [&](UInt64 begin, UInt64 end)
    {
        return static_cast<size_t>(std::lower_bound(rows.begin(), rows.end(), end) - std::lower_bound(rows.begin(), rows.end(), begin));
    };

    EXPECT_EQ(bm.rangeCardinality(span - 1, span + 1), 1u);
    EXPECT_EQ(bm.rangeCardinality(2 * span, 3 * span), 0u);
    EXPECT_EQ(bm.rangeCardinality(0, 4 * span), rows.size());

    std::mt19937_64 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    std::uniform_int_distribution<UInt64> pick(0, 4 * span);
    for (size_t i = 0; i < 10000; ++i)
    {
        UInt64 begin = pick(rng);
        UInt64 end = pick(rng);
        if (begin > end)
            std::swap(begin, end);
        ASSERT_EQ(bm.rangeCardinality(begin, end), expected(begin, end)) << "[" << begin << ", " << end << ")";
    }
}

/// ---------- 32 → 64-bit auto-upgrade ----------

TEST(DeleteBitmapTest, AutoUpgradeOnAdd)
{
    DeleteBitmap bm;
    bm.add(7);
    bm.add(std::numeric_limits<UInt32>::max());

    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 1;
    bm.add(kAboveU32);

    /// `contains(kAboveU32)` is the upgrade-trigger lock: if `add` failed to
    /// upgrade, the 32-bit path would truncate to `add(0)` and this would be
    /// false (while `contains(0)` would be unexpectedly true).
    EXPECT_TRUE(bm.contains(7));
    EXPECT_TRUE(bm.contains(std::numeric_limits<UInt32>::max()));
    EXPECT_TRUE(bm.contains(kAboveU32));
    EXPECT_FALSE(bm.contains(0));
    EXPECT_EQ(bm.cardinality(), 3u);

    /// Range query crosses the UInt32 ceiling without clamping after upgrade.
    EXPECT_EQ(bm.rangeCardinality(0, kAboveU32 + 1), 3u);
    EXPECT_EQ(bm.rangeCardinality(kAboveU32, kAboveU32 + 1), 1u);
}

/// `subtract` is `merge`'s counterpart, and its four width combinations are dispatched
/// separately, so each is covered here. Width is not asserted directly -- `is64Bit` is private,
/// and a widened bitmap is indistinguishable for every value it can hold -- so each case is
/// pinned by WHICH rows survive, which is what a mis-dispatch would get wrong.
TEST(DeleteBitmapTest, SubtractNarrowFromNarrow)
{
    DeleteBitmap a;
    a.addMany({1, 2, 3, 10});
    DeleteBitmap b;
    b.addMany({2, 10, 99});   /// 99 is absent from `a`; removing it must be a no-op

    a.subtract(b);
    EXPECT_EQ(a.toVector(), (std::vector<UInt64>{1, 3}));
}

TEST(DeleteBitmapTest, SubtractWideFromWide)
{
    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 5;

    DeleteBitmap a;
    a.addMany({1, kAboveU32, kAboveU32 + 1});
    ASSERT_TRUE(a.contains(kAboveU32));   /// upgraded, per AutoUpgradeOnAddMany

    DeleteBitmap b;
    b.addMany({kAboveU32});
    ASSERT_TRUE(b.contains(kAboveU32));

    a.subtract(b);
    EXPECT_EQ(a.toVector(), (std::vector<UInt64>{1, kAboveU32 + 1}));
}

TEST(DeleteBitmapTest, SubtractNarrowFromWide)
{
    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 5;

    DeleteBitmap a;
    a.addMany({1, 2, kAboveU32});
    ASSERT_TRUE(a.contains(kAboveU32));

    DeleteBitmap b;   /// nothing above the ceiling, so it stays narrow
    b.addMany({2});

    a.subtract(b);
    EXPECT_EQ(a.toVector(), (std::vector<UInt64>{1, kAboveU32}));
}

/// The combination `merge` deliberately does not have: it would widen `dst` first, while
/// difference must not -- a value above the ceiling is not in `dst`, so it has nothing to remove.
///
/// `kAboveU32` truncates to 4 in 32 bits, and `a` holds 4. Casting the wide
/// operand down instead of skipping it deletes row 4, which is in neither operand's intersection.
TEST(DeleteBitmapTest, SubtractWideFromNarrowSkipsUnaddressableRows)
{
    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 5;
    static_assert(static_cast<UInt32>(kAboveU32) == 4, "the truncation this test detects");

    DeleteBitmap a;   /// narrow
    a.addMany({1, 2, 3, 4});

    DeleteBitmap b;
    b.addMany({2, kAboveU32});
    ASSERT_TRUE(b.contains(kAboveU32));

    a.subtract(b);
    EXPECT_EQ(a.toVector(), (std::vector<UInt64>{1, 3, 4}));
}

TEST(DeleteBitmapTest, SubtractEverythingLeavesEmpty)
{
    DeleteBitmap a;
    a.addMany({4, 5, 6});
    DeleteBitmap b;
    b.addMany({4, 5, 6});

    a.subtract(b);
    EXPECT_TRUE(a.empty());
    EXPECT_EQ(a.cardinality(), 0u);
}

TEST(DeleteBitmapTest, AutoUpgradeOnAddMany)
{
    DeleteBitmap bm;
    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 5;
    bm.addMany({1, 2, 3, kAboveU32});
    EXPECT_EQ(bm.cardinality(), 4u);
    /// Locks the upgrade: without it, addMany would narrow-cast kAboveU32
    /// to a small UInt32 value, leaving `contains(kAboveU32)` false.
    EXPECT_TRUE(bm.contains(kAboveU32));
    EXPECT_FALSE(bm.contains(static_cast<UInt64>(kAboveU32) & 0xFFFF'FFFFu));

    /// All-narrow input still works.
    DeleteBitmap narrow;
    narrow.addMany({10, 20, 30});
    EXPECT_EQ(narrow.cardinality(), 3u);
    EXPECT_TRUE(narrow.contains(20));
}

TEST(DeleteBitmapTest, MergeNarrowInto64BitUpgrades)
{
    constexpr UInt64 kWideValue = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 10;

    DeleteBitmap b64;
    b64.add(kWideValue);

    DeleteBitmap narrow;
    narrow.add(5);

    narrow.merge(b64);
    EXPECT_TRUE(narrow.contains(5));
    /// Locks the merge-upgrade: if narrow stayed 32-bit, the wide value
    /// could not be represented and `contains` would return false.
    EXPECT_TRUE(narrow.contains(kWideValue));
}

TEST(DeleteBitmapTest, ToVectorReturnsUInt64)
{
    DeleteBitmap bm;
    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 1;
    bm.addMany({1, kAboveU32, 7});

    auto v = bm.toVector();
    /// Element ordering + UInt64-typed result locks the 64-bit path: a
    /// 32-bit `toUint32Array` could not produce `kAboveU32` at all.
    EXPECT_EQ(v, (std::vector<UInt64>{1, 7, kAboveU32}));
}

/// Red if visiting the set rows skips, repeats or reorders one, in either width, or swallows the visitor's exception.
TEST(DeleteBitmapTest, ForEachVisitsSetRowsInOrder)
{
    const auto rows_of = [](const DeleteBitmap & bm)
    {
        std::vector<UInt64> rows;
        bm.forEach([&](UInt64 row) { rows.push_back(row); });
        return rows;
    };

    constexpr UInt64 span = 1 << 16; /// Rows per roaring container.
    constexpr UInt64 kU32Max = std::numeric_limits<UInt32>::max();
    DeleteBitmap bm;
    bm.addMany({span + 3, 0, 7, 2 * span, kU32Max});
    EXPECT_EQ(rows_of(bm), (std::vector<UInt64>{0, 7, span + 3, 2 * span, kU32Max}));

    constexpr UInt64 kAboveU32 = kU32Max + 1;
    bm.add(kAboveU32);
    EXPECT_EQ(rows_of(bm), (std::vector<UInt64>{0, 7, span + 3, 2 * span, kU32Max, kAboveU32}));

    EXPECT_THROW(bm.forEach([](UInt64) { throw Exception(ErrorCodes::CORRUPTED_DATA, "stop"); }), Exception);
}

/// Red if the set rows counted before a row differ from a direct range count at a container edge, inside a
/// container, past the last set row, on an empty bitmap, or above `UInt32` max.
TEST(DeleteBitmapTest, PrefixCountsMatchRangeCardinality)
{
    constexpr UInt64 span = 1 << 16; /// Rows per roaring container.
    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 1;
    DeleteBitmap bm;
    EXPECT_EQ(DeleteBitmapPrefixCounts(bm, 4 * span).countBefore(3 * span + 7), 0u);

    for (UInt64 row = 0; row < span; row += 1000)
        bm.add(row);
    for (UInt64 row = span - 2; row < 2 * span + 2; row += 2)
        bm.add(row);
    bm.add(3 * span + 5);

    const auto expect_counts = [&](UInt64 rows_count, const std::vector<UInt64> & probes)
    {
        const DeleteBitmapPrefixCounts counts(bm, rows_count);
        for (const UInt64 row : probes)
            EXPECT_EQ(counts.countBefore(row), bm.rangeCardinality(0, row)) << "row " << row;
    };

    const std::vector<UInt64> narrow_probes
        = {0, 1, 999, 1000, 1001, span - 1, span, span + 1, span + 777, 2 * span - 1, 2 * span, 2 * span + 1, 2 * span + 3, 3 * span + 5, 3 * span + 6, 4 * span - 1};
    expect_counts(4 * span, narrow_probes);

    bm.add(kAboveU32 + 3);
    std::vector<UInt64> wide_probes = narrow_probes;
    wide_probes.insert(wide_probes.end(), {kAboveU32 - 1, kAboveU32, kAboveU32 + 3, kAboveU32 + 4, kAboveU32 + span - 1});
    expect_counts(kAboveU32 + span, wide_probes);
}

/// ---------- serialization ----------

TEST(DeleteBitmapTest, RoundtripEmpty)
{
    DeleteBitmap in;
    auto out = roundtrip(in);
    ASSERT_NE(out, nullptr);
    EXPECT_TRUE(out->empty());
    EXPECT_EQ(out->cardinality(), 0u);
}

TEST(DeleteBitmapTest, RoundtripSingleRow)
{
    DeleteBitmap in;
    in.add(12345);
    auto out = roundtrip(in);
    EXPECT_EQ(out->cardinality(), 1u);
    EXPECT_TRUE(out->contains(12345));
    EXPECT_FALSE(out->contains(12346));
}

TEST(DeleteBitmapTest, RoundtripSparse1M)
{
    DeleteBitmap in;
    std::mt19937 rng(12345); // NOLINT(bugprone-random-generator-seed,cert-msc32-c, cert-msc51-cpp)
    std::uniform_int_distribution<UInt32> dist(0, 100'000'000);
    std::vector<UInt64> samples;
    samples.reserve(1'000'000);
    for (size_t i = 0; i < 1'000'000; ++i)
        samples.push_back(dist(rng));
    in.addMany(samples);

    auto out = roundtrip(in);
    EXPECT_EQ(out->cardinality(), in.cardinality());
    /// Spot-check 1000 random samples.
    std::mt19937 rng2(9999); // NOLINT(bugprone-random-generator-seed,cert-msc32-c, cert-msc51-cpp)
    std::uniform_int_distribution<size_t> idx_dist(0, samples.size() - 1);
    for (size_t i = 0; i < 1000; ++i)
    {
        UInt64 v = samples[idx_dist(rng2)];
        EXPECT_TRUE(out->contains(v));
    }
}

TEST(DeleteBitmapTest, RoundtripDense1M)
{
    DeleteBitmap in;
    /// A contiguous dense range — roaring uses its run-length container here.
    std::vector<UInt64> samples;
    samples.reserve(1'000'000);
    for (UInt32 i = 0; i < 1'000'000; ++i)
        samples.push_back(i);
    in.addMany(samples);
    auto out = roundtrip(in);
    EXPECT_EQ(out->cardinality(), 1'000'000u);
    EXPECT_TRUE(out->contains(0));
    EXPECT_TRUE(out->contains(999'999));
    EXPECT_FALSE(out->contains(1'000'000));
}

TEST(DeleteBitmapTest, Roundtrip64Bit)
{
    /// Auto-upgraded 64-bit bitmap must survive a round-trip.
    DeleteBitmap in;
    constexpr UInt64 base = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 1;
    in.addMany({0, 1, base, base + 100, base + 1'000'000});

    auto out = roundtrip(in);
    EXPECT_EQ(out->cardinality(), 5u);
    EXPECT_TRUE(out->contains(0));
    /// Containment of a value above UInt32::max can only be true if the
    /// round-trip preserved the 64-bit representation (32-bit deserialize
    /// would have either truncated or rejected the payload).
    EXPECT_TRUE(out->contains(base));
    EXPECT_TRUE(out->contains(base + 1'000'000));
    EXPECT_FALSE(out->contains(base + 1));
}

TEST(DeleteBitmapTest, CRCMismatchRejected)
{
    DeleteBitmap in;
    for (UInt32 i = 0; i < 10; ++i)
        in.add(i);

    String buf;
    {
        WriteBufferFromString out(buf);
        in.serialize(out);
    }
    /// Flip a byte in the middle (inside the roaring body).
    ASSERT_GT(buf.size(), 16u);
    buf[buf.size() / 2] ^= 0x5A;

    ReadBufferFromString rb(buf);
    EXPECT_ANY_THROW({ auto _ = DeleteBitmap::deserialize(rb); });
}

TEST(DeleteBitmapTest, TrailingCRCTamperingRejected)
{
    DeleteBitmap in;
    in.add(42);
    String buf;
    {
        WriteBufferFromString out(buf);
        in.serialize(out);
    }
    /// Flip a bit in the stored CRC (final 4 bytes).
    buf[buf.size() - 1] ^= 0x01;
    ReadBufferFromString rb(buf);
    EXPECT_ANY_THROW({ auto _ = DeleteBitmap::deserialize(rb); });
}

TEST(DeleteBitmapTest, VersionMismatchRejected)
{
    DeleteBitmap in;
    in.add(5);
    String buf;
    {
        WriteBufferFromString out(buf);
        in.serialize(out);
    }
    /// Bump the LE-encoded version field (bytes [4..8]) to a value outside
    /// {VERSION_R32, VERSION_R64}. Use explicit LE byte writes — host-native
    /// memcpy would poke the wrong byte on big-endian builds (e.g. s390x).
    buf[sizeof(UInt32) + 0] = 99;
    buf[sizeof(UInt32) + 1] = 0;
    buf[sizeof(UInt32) + 2] = 0;
    buf[sizeof(UInt32) + 3] = 0;
    /// CRC will also mismatch now, but the version check fires first — either
    /// exception is acceptable; we just require that deserialization doesn't
    /// silently succeed with a bitmap we never wrote.
    ReadBufferFromString rb(buf);
    EXPECT_ANY_THROW({ auto _ = DeleteBitmap::deserialize(rb); });
}

TEST(DeleteBitmapTest, MagicMismatchRejected)
{
    DeleteBitmap in;
    String buf;
    {
        WriteBufferFromString out(buf);
        in.serialize(out);
    }
    buf[0] = 'X';
    ReadBufferFromString rb(buf);
    EXPECT_ANY_THROW({ auto _ = DeleteBitmap::deserialize(rb); });
}

TEST(DeleteBitmapTest, OversizedDeclaredBodyRejectedBeforeAllocation)
{
    DeleteBitmap in;
    String buf;
    {
        WriteBufferFromString out(buf);
        in.serialize(out);
    }

    /// `body_size` is the third LE-encoded field. All-0xFF is endian-symmetric
    /// (every byte 0xFF) so an explicit byte poke is portable.
    buf[sizeof(UInt32) * 2 + 0] = static_cast<char>(0xFF);
    buf[sizeof(UInt32) * 2 + 1] = static_cast<char>(0xFF);
    buf[sizeof(UInt32) * 2 + 2] = static_cast<char>(0xFF);
    buf[sizeof(UInt32) * 2 + 3] = static_cast<char>(0xFF);

    ReadBufferFromString rb(buf);
    try
    {
        auto _ = DeleteBitmap::deserialize(rb);
        FAIL() << "Expected oversized DeleteBitmap payload to be rejected";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
    }
}

TEST(DeleteBitmapTest, TrailingBytesAfterCRCRejected)
{
    DeleteBitmap in;
    in.add(7);
    String buf;
    {
        WriteBufferFromString out(buf);
        in.serialize(out);
    }
    /// Appending junk bytes after the CRC must be rejected via the
    /// `!in.eof()` check; otherwise torn copies / accidental appends look valid.
    buf.append("\xDE\xAD\xBE\xEF", 4);
    ReadBufferFromString rb(buf);
    try
    {
        auto _ = DeleteBitmap::deserialize(rb);
        FAIL() << "Expected trailing bytes after CRC to be rejected";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
    }
}

TEST(DeleteBitmapTest, CarriedFileNameRoundtrip)
{
    EXPECT_EQ(DeleteBitmap::fileNameForCarriedTarget(19, "all_1_5_1"), "delete_bitmap_19_for_all_1_5_1.rbm");

    EXPECT_TRUE(DeleteBitmap::isCarriedBitmapFile("delete_bitmap_19_for_all_1_5_1.rbm"));
    EXPECT_EQ(DeleteBitmap::parseCarriedFromFileName("delete_bitmap_19_for_all_1_5_1.rbm").csn, 19U);
    EXPECT_EQ(DeleteBitmap::parseCarriedFromFileName("delete_bitmap_19_for_all_1_5_1.rbm").target_part_name,
        "all_1_5_1");

    /// DISCRIMINATING: put the csn after the target instead and this pair collapses -- a trailing
    /// number is indistinguishable from the mutation component of a part name.
    EXPECT_EQ(DeleteBitmap::parseCarriedFromFileName("delete_bitmap_19_for_all_1_5_1_19.rbm").target_part_name,
        "all_1_5_1_19");

    /// A partition id may contain the infix; the csn may not, so the FIRST one splits.
    EXPECT_EQ(DeleteBitmap::parseCarriedFromFileName("delete_bitmap_7_for_a_for_b_1_1_0.rbm").target_part_name,
        "a_for_b_1_1_0");

    /// The two forms are disjoint, which is what lets `enumerateFiles` classify by name alone.
    EXPECT_FALSE(DeleteBitmap::isStagedBitmapFile("delete_bitmap_19_for_all_1_5_1.rbm"));
    EXPECT_FALSE(DeleteBitmap::isCarriedBitmapFile("delete_bitmap_for_all_1_5_1.rbm"));
    EXPECT_FALSE(DeleteBitmap::isCarriedBitmapFile("delete_bitmap_19.rbm"));

    EXPECT_FALSE(DeleteBitmap::isCarriedBitmapFile("delete_bitmap_19_for_.rbm"));
    EXPECT_FALSE(DeleteBitmap::isCarriedBitmapFile("delete_bitmap__for_all_1_1_0.rbm"));
    EXPECT_FALSE(DeleteBitmap::isCarriedBitmapFile("delete_bitmap_007_for_all_1_1_0.rbm"));
    EXPECT_FALSE(DeleteBitmap::isCarriedBitmapFile("delete_bitmap_19_for_all_1_5_1.rbm.tmp"));
}

/// ---------- cache ----------
///
/// `DeleteBitmapCache` is a `CacheBase` wrapper plus our own `makeKey`.
/// Wrapper-only tests (raw `set` / `get` / capacity eviction) live in
/// `CacheBase`'s own gtest; here we exercise the parts that are ours.

TEST(DeleteBitmapCacheTest, GetOrSetLoadsOnceAndIsKeyDeterministic)
{
    DeleteBitmapCache cache(
        "LRU",
        CurrentMetrics::DeleteBitmapCacheBytes,
        CurrentMetrics::DeleteBitmapCacheEntries,
        /*max_size_in_bytes=*/8 * 1024 * 1024,
        /*size_ratio=*/0.5);

    size_t load_calls = 0;
    auto key = DeleteBitmapCache::makeKey("part-b", 7);
    auto load = [&]() -> DeleteBitmapPtr
    {
        ++load_calls;
        auto bm = std::make_shared<DeleteBitmap>();
        bm->add(42);
        return bm;
    };

    auto [p1, inserted1] = cache.getOrSet(key, load);
    auto [p2, inserted2] = cache.getOrSet(key, load);

    EXPECT_EQ(load_calls, 1u);
    EXPECT_TRUE(inserted1);
    EXPECT_FALSE(inserted2);
    EXPECT_EQ(p1.get(), p2.get());
    EXPECT_TRUE(p1->contains(42));

    /// Same input -> same key. Different part_id or version -> different key.
    EXPECT_EQ(key, DeleteBitmapCache::makeKey("part-b", 7));
    EXPECT_NE(key, DeleteBitmapCache::makeKey("part-b", 8));
    EXPECT_NE(key, DeleteBitmapCache::makeKey("part-c", 7));
}

/// ---------- tolerant inspect helper (inspectDeleteBitmap) ----------
/// Round-trips a real `serialize`d bitmap; corruption cases assert it flags
/// rather than throws.

namespace
{
    String serializeToString(const DeleteBitmap & bm)
    {
        String buf;
        WriteBufferFromString out(buf);
        bm.serialize(out);
        out.finalize();
        return buf;
    }
}

TEST(DeleteBitmapInspectTest, ValidRoundtripReportsStats)
{
    /// Same bitmap as the read-bitmap functional fixture — kept in lockstep.
    DeleteBitmap in;
    in.addMany({3, 7, 42, 12345, 1'000'000});
    String buf = serializeToString(in);

    ReadBufferFromString rb(buf);
    auto info = inspectDeleteBitmap(rb, /*collect_values=*/true);

    EXPECT_TRUE(info.header_read);
    EXPECT_TRUE(info.magic_ok);
    EXPECT_EQ(info.version, DeleteBitmap::VERSION_R32);
    EXPECT_TRUE(info.body_read);
    EXPECT_TRUE(info.crc_ok);
    EXPECT_TRUE(info.decoded);
    EXPECT_EQ(info.cardinality, 5u);
    EXPECT_TRUE(info.has_minmax);
    EXPECT_EQ(info.min_row, 3u);
    EXPECT_EQ(info.max_row, 1'000'000u);
    EXPECT_EQ(info.sample, (std::vector<UInt64>{3, 7, 42, 12345, 1'000'000}));
}

TEST(DeleteBitmapInspectTest, FlippedBodyByteIsCorruptNotThrowing)
{
    DeleteBitmap in;
    in.addMany({3, 7, 42, 12345, 1'000'000});
    String buf = serializeToString(in);

    /// Flip a byte inside the roaring body (just past the 12-byte header).
    ASSERT_GT(buf.size(), DeleteBitmap::HEADER_SIZE + 1);
    buf[DeleteBitmap::HEADER_SIZE + 1] ^= static_cast<char>(0xFF);

    ReadBufferFromString rb(buf);
    DeleteBitmapInspection info;
    /// Must not throw on a CRC-failing body — the inspector reports, never aborts.
    ASSERT_NO_THROW({ info = inspectDeleteBitmap(rb, /*collect_values=*/false); });

    EXPECT_TRUE(info.header_read);
    EXPECT_TRUE(info.magic_ok);
    EXPECT_FALSE(info.crc_ok);
    EXPECT_NE(info.crc_stored, info.crc_computed);
}

/// ---------- clearInFilter ----------

TEST(DeleteBitmapTest, ClearInFilterOverSparseRows)
{
    DeleteBitmap bm;
    bm.addMany({3, 11, 13, 16, 50});

    /// Rows [11, 16): starts on a set row, 16 is one past the end and stays, 3 and 50 are outside.
    /// Row 13 is set and already filtered out: it stays out and still counts. Rows 12 and 15 are not set.
    std::vector<UInt8> filter{1, 0, 0, 1, 0};
    EXPECT_EQ(bm.clearInFilter(/*begin=*/11, filter.size(), filter.data()), 2u);
    EXPECT_EQ(filter, (std::vector<UInt8>{0, 0, 0, 1, 0}));
}

TEST(DeleteBitmapTest, ClearInFilterOverDenseRows)
{
    DeleteBitmap bm;
    std::vector<UInt64> rows(10'000);
    iota(rows.data(), rows.size(), UInt64{0});
    bm.addMany(rows);

    std::vector<UInt8> whole(rows.size(), 1);
    EXPECT_EQ(bm.clearInFilter(/*begin=*/0, whole.size(), whole.data()), rows.size());
    EXPECT_EQ(std::ranges::count(whole, 0), static_cast<ptrdiff_t>(rows.size()));

    std::vector<UInt8> window(100, 1);
    EXPECT_EQ(bm.clearInFilter(/*begin=*/5'000, window.size(), window.data()), 100u);
    EXPECT_EQ(std::ranges::count(window, 0), 100);
}

TEST(DeleteBitmapTest, ClearInFilterOnWideRepresentation)
{
    constexpr UInt64 kAboveU32 = static_cast<UInt64>(std::numeric_limits<UInt32>::max()) + 5;
    DeleteBitmap wide;
    wide.addMany({7, kAboveU32, kAboveU32 + 2});

    std::vector<UInt8> filter(4, 1);
    EXPECT_EQ(wide.clearInFilter(kAboveU32, filter.size(), filter.data()), 2u);
    EXPECT_EQ(filter, (std::vector<UInt8>{0, 1, 0, 1}));

    /// The truncated row numbers are not set, so a low window clears only the low row.
    std::vector<UInt8> narrow(8, 1);
    EXPECT_EQ(wide.clearInFilter(/*begin=*/5, narrow.size(), narrow.data()), 1u);
    EXPECT_EQ(narrow, (std::vector<UInt8>{1, 1, 0, 1, 1, 1, 1, 1}));

    /// A 32-bit bitmap holds nothing above `UInt32`.
    DeleteBitmap narrow_bitmap;
    narrow_bitmap.add(5);
    std::vector<UInt8> high(4, 1);
    EXPECT_EQ(narrow_bitmap.clearInFilter(kAboveU32, high.size(), high.data()), 0u);
    EXPECT_EQ(high, (std::vector<UInt8>{1, 1, 1, 1}));
}

TEST(DeleteBitmapCacheTest, RemoveEntriesForPartTakesEveryVersionOfThatPartOnly)
{
    DeleteBitmapCache cache(
        "LRU",
        CurrentMetrics::DeleteBitmapCacheBytes,
        CurrentMetrics::DeleteBitmapCacheEntries,
        /*max_size_in_bytes=*/8 * 1024 * 1024,
        /*size_ratio=*/0.5);

    auto bitmap = [](UInt64 row)
    {
        return [row]() -> DeleteBitmapPtr
        {
            auto bm = std::make_shared<DeleteBitmap>();
            bm->add(row);
            return bm;
        };
    };

    /// Two versions of the part being dropped, one of a part that stays.
    cache.getOrSet(DeleteBitmapCache::makeKey("dropped", 7), bitmap(1));
    cache.getOrSet(DeleteBitmapCache::makeKey("dropped", 12), bitmap(2));
    cache.getOrSet(DeleteBitmapCache::makeKey("survivor", 7), bitmap(3));

    cache.removeEntriesForPart("dropped");

    EXPECT_EQ(cache.get(DeleteBitmapCache::makeKey("dropped", 7)), nullptr);
    EXPECT_EQ(cache.get(DeleteBitmapCache::makeKey("dropped", 12)), nullptr);

    /// Same version number, different part: the version is not what identifies an entry.
    const auto survivor = cache.get(DeleteBitmapCache::makeKey("survivor", 7));
    ASSERT_NE(survivor, nullptr);
    EXPECT_TRUE(survivor->contains(3));
}

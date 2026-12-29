#include <gtest/gtest.h>

#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageParallelListingIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ParallelListingGlobPredicate.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/parseGlobs.h>
#include <Common/re2.h>
#include <base/defines.h>

#include <atomic>
#include <algorithm>
#include <cstdint>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <fmt/format.h>

using namespace DB;

namespace CurrentMetrics
{
    extern const Metric ObjectStorageParallelListingThreadsScheduled;
}

namespace
{

/// The splitmix64 mixing function. As any hash function, it wraps around modulo 2^64 on purpose.
NO_SANITIZE_UNSIGNED_OVERFLOW uint64_t splitMix64(uint64_t i)
{
    uint64_t z = i + 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

/// A well-distributed `digits`-hex-digit name derived from `i` (splitmix64). A plain LCG sampled at its
/// low bits (`hex[x & 0xf]`) is unusable here: the low nibble of an LCG cycles with a tiny period that does
/// not depend on the seed's high bits, so all `i` sharing `i mod 16` collapse to one name (~16 distinct
/// keys total) and a flat directory is never actually split. This yields ~`n` distinct keys with a uniform
/// first byte, so keyspace splitting is genuinely exercised. `digits` must be <= 16.
std::string hexName(uint64_t i, size_t digits = 16)
{
    const uint64_t z = splitMix64(i);
    static constexpr char hex[] = "0123456789abcdef";
    std::string s;
    s.reserve(digits);
    for (size_t c = 0; c < digits; ++c)
        s.push_back(hex[(z >> (c * 4)) & 0xf]);
    return s;
}

/// A faithful in-memory emulation of S3 `ListObjectsV2`: holds a sorted, unique set of keys and
/// answers one page at a time honoring Prefix, Delimiter (common-prefix grouping), StartAfter,
/// ContinuationToken and MaxKeys, reporting truncation. Used to drive the parallel iterator without a
/// real object storage and to assert that every key is produced exactly once.
struct FakeS3
{
    std::vector<std::string> keys; /// sorted, unique
    size_t page_size = 1000;
    mutable std::atomic<size_t> requests{0};
    /// Requests that used a non-empty `StartAfter`: the keyspace split issues these to tile the keyspace,
    /// and `StartAfter` is unsupported by S3 Express / directory buckets, so the gated (no-keyspace-split)
    /// path must avoid it. `requests_with_empty_delimiter` tracks requests that dropped the '/' delimiter:
    /// the split stays '/'-delimited (so sub-directories are discovered and pruned), so this must stay zero.
    mutable std::atomic<size_t> requests_with_start_after{0};
    mutable std::atomic<size_t> requests_with_empty_delimiter{0};
    /// Real S3 applies `StartAfter` to the grouped listing: a `CommonPrefixes` entry is returned only if it
    /// is lexicographically greater than `StartAfter`, so a `StartAfter` equal to a group (`root/dir/`) or
    /// inside one (`root/dir/x`) skips that whole group. Some S3-compatible services instead treat
    /// `StartAfter` as a plain key filter on the underlying keys and re-emit such a group afresh. The
    /// iterator must be correct against both, so tests of the `StartAfter`-based resume paths run under
    /// both modes; the default models real S3.
    bool start_after_excludes_common_prefixes = true;

    /// S3 Express / directory buckets reject `StartAfter` outright (not only its empty-delimiter variant).
    /// With this set, the fake models such an endpoint: any request carrying a `StartAfter` fails, so a test
    /// listing must complete using the '/' delimiter and continuation tokens only.
    bool reject_start_after = false;

    /// S3 Express / directory buckets do not return `ListObjectsV2` results in lexicographic order. With this
    /// set, the fake lists the entries under a prefix in a fixed pseudo-random order across all pages (each
    /// common prefix appears once, at the position of its first key), paginating by position. Requires
    /// `reject_start_after`, as on those endpoints.
    bool unordered = false;

    /// MinIO had a defect (https://github.com/minio/minio/issues/21463): the continuation token of a page
    /// that was requested with a `StartAfter` naming no existing key skipped the entry that follows the
    /// page. With this set, the fake does the same, so a listing that follows such a token loses a key.
    bool token_after_missing_start_after_skips_entry = false;

    /// Optional `ObjectMetadata` payload attached to every listed object. Real S3 listings buffer an
    /// `etag` per object and a `_tags` scan fills `metadata.tags`, so tests of the buffered-object byte
    /// accounting need objects whose metadata dwarfs the path.
    std::string object_etag;
    ObjectAttributes object_tags;
    /// If set, only the objects whose key it accepts carry the payload above (to model listings whose
    /// later pages are much bigger than the earlier ones).
    std::function<bool(const std::string & key)> has_metadata;

    void add(std::string key) { keys.push_back(std::move(key)); }

    void finalize()
    {
        std::sort(keys.begin(), keys.end());
        keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    }

    ObjectStorageListResult list(
        const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & token) const
    {
        requests.fetch_add(1, std::memory_order_relaxed);
        if (!start_after.empty())
        {
            requests_with_start_after.fetch_add(1, std::memory_order_relaxed);
            if (reject_start_after)
                throw std::logic_error("FakeS3: this bucket does not support StartAfter: " + start_after);
        }
        if (delimiter.empty())
            requests_with_empty_delimiter.fetch_add(1, std::memory_order_relaxed);
        if (unordered)
            return listUnordered(prefix, delimiter, token);

        auto res = listOrdered(prefix, delimiter, start_after, token, page_size, nullptr);
        if (token_after_missing_start_after_skips_entry && res.is_truncated && token.empty() && !start_after.empty()
            && !std::binary_search(keys.begin(), keys.end(), start_after))
        {
            /// The token of a page that is one entry longer.
            std::string token_of_longer_page;
            listOrdered(prefix, delimiter, start_after, token, page_size + 1, &token_of_longer_page);
            res.next_continuation_token = token_of_longer_page;
        }
        return res;
    }

    /// One page of at most `limit` entries. `last_entry_token`, if set, gets the token that continues the
    /// listing after the last entry of the page, whether the page is truncated or not.
    ObjectStorageListResult listOrdered(
        const std::string & prefix,
        const std::string & delimiter,
        const std::string & start_after,
        const std::string & token,
        size_t limit,
        std::string * last_entry_token) const
    {
        /// The continuation token is opaque in real `ListObjectsV2`, so its meaning cannot be recovered
        /// from the marker text: a real object key can itself end with the delimiter (a directory-marker
        /// object like `root/dir/`). The fake therefore encodes the kind in the token it mints below —
        /// "P:<prefix>" = the page ended on a `CommonPrefixes` entry (resume after the whole group),
        /// "O:<key>" = it ended on a `Contents` key (resume right after that single key, keeping the
        /// keys below a same-named directory marker).
        std::string marker;
        bool marker_is_group = false;
        bool marker_excludes_groups = false;
        if (!token.empty())
        {
            if (token.starts_with("P:"))
                marker_is_group = true;
            else if (!token.starts_with("O:"))
                throw std::logic_error("FakeS3: unknown continuation token: " + token);
            marker = token.substr(2);
        }
        else
        {
            /// Real S3 additionally drops `CommonPrefixes` entries that are not lexicographically greater
            /// than `StartAfter` (skipping such a group whole); the lenient mode treats `StartAfter` as a
            /// plain key filter and emits that group afresh. See `start_after_excludes_common_prefixes`.
            marker = start_after;
            marker_excludes_groups = start_after_excludes_common_prefixes;
        }

        ObjectStorageListResult res;
        size_t count = 0;
        std::string last_group;
        std::string last_token;

        for (const auto & key : keys)
        {
            if (!key.starts_with(prefix))
                continue;
            if (!marker.empty())
            {
                if (key <= marker)
                    continue;
                if (marker_is_group && key.starts_with(marker))
                    continue; /// already covered by the previously emitted common prefix
            }

            if (!delimiter.empty())
            {
                const size_t dpos = key.find(delimiter, prefix.size());
                if (dpos != std::string::npos)
                {
                    std::string cp = key.substr(0, dpos + delimiter.size());
                    if (marker_excludes_groups && !marker.empty() && cp <= marker)
                        continue; /// real S3: `CommonPrefixes` must be greater than `StartAfter`
                    if (cp == last_group)
                        continue;
                    if (count >= limit)
                    {
                        res.is_truncated = true;
                        res.next_continuation_token = last_token;
                        if (last_entry_token)
                            *last_entry_token = last_token;
                        return res;
                    }
                    res.common_prefixes.push_back(cp);
                    last_group = cp;
                    last_token = "P:" + std::move(cp);
                    ++count;
                    continue;
                }
            }

            if (count >= limit)
            {
                res.is_truncated = true;
                res.next_continuation_token = last_token;
                if (last_entry_token)
                    *last_entry_token = last_token;
                return res;
            }
            std::optional<ObjectMetadata> metadata;
            if ((!object_etag.empty() || !object_tags.empty()) && (!has_metadata || has_metadata(key)))
            {
                metadata.emplace();
                metadata->etag = object_etag;
                metadata->tags = object_tags;
            }
            res.objects.push_back(std::make_shared<RelativePathWithMetadata>(key, std::move(metadata)));
            last_token = "O:" + key;
            ++count;
        }
        if (last_entry_token)
            *last_entry_token = last_token;
        return res;
    }

    ObjectStorageListResult listUnordered(const std::string & prefix, const std::string & delimiter, const std::string & token) const
    {
        if (!reject_start_after)
            throw std::logic_error("FakeS3: an unordered bucket must reject StartAfter");

        std::vector<std::string> matching;
        for (const auto & key : keys)
            if (key.starts_with(prefix))
                matching.push_back(key);
        auto order = [](const std::string & key) { return std::make_pair(hexName(std::hash<std::string>{}(key)), key); };
        std::sort(matching.begin(), matching.end(), [&](const auto & a, const auto & b) { return order(a) < order(b); });

        /// (entry, is common prefix) in listing order.
        std::vector<std::pair<std::string, bool>> entries;
        std::unordered_set<std::string> groups;
        for (const auto & key : matching)
        {
            const size_t dpos = delimiter.empty() ? std::string::npos : key.find(delimiter, prefix.size());
            if (dpos == std::string::npos)
                entries.emplace_back(key, false);
            else if (std::string cp = key.substr(0, dpos + delimiter.size()); groups.insert(cp).second)
                entries.emplace_back(std::move(cp), true);
        }

        size_t begin = 0;
        if (!token.empty())
        {
            if (!token.starts_with("I:"))
                throw std::logic_error("FakeS3: unknown continuation token: " + token);
            begin = std::stoull(token.substr(2));
        }

        ObjectStorageListResult res;
        const size_t end = std::min(entries.size(), begin + page_size);
        for (size_t i = begin; i < end; ++i)
        {
            if (entries[i].second)
                res.common_prefixes.push_back(entries[i].first);
            else
                res.objects.push_back(std::make_shared<RelativePathWithMetadata>(entries[i].first));
        }
        if (end < entries.size())
        {
            res.is_truncated = true;
            res.next_continuation_token = fmt::format("I:{}", end);
        }
        return res;
    }
};

ObjectStorageParallelListingIterator::ListLevelFunction makeListLevel(const FakeS3 & s3)
{
    return [&s3](const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & token)
    { return s3.list(prefix, delimiter, start_after, token); };
}

/// The lightweight existence probe the flat keyspace split uses (what production wires as `with_tags=false`,
/// `MaxKeys=1`). Emulating `MaxKeys=1` here — returning only the single globally smallest entry — also
/// asserts that one key is enough for the probe to drive a correct, complete flat split.
ObjectStorageParallelListingIterator::ProbeLevelFunction makeProbeLevel(const FakeS3 & s3)
{
    return [&s3](const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & token)
    {
        auto res = s3.list(prefix, delimiter, start_after, token);
        const bool has_object = !res.objects.empty();
        const bool has_prefix = !res.common_prefixes.empty();
        /// Keep the single smallest entry (object vs. common prefix), like `ListObjectsV2` with MaxKeys=1.
        if (has_object && (!has_prefix || res.objects.front()->getPath() <= res.common_prefixes.front()))
            res.common_prefixes.clear();
        else if (has_prefix)
            res.objects.clear();
        if (res.objects.size() > 1)
            res.objects.resize(1);
        if (res.common_prefixes.size() > 1)
            res.common_prefixes.resize(1);
        return res;
    };
}

/// The `list_widened_level_sample` callback of `chooseDelimitedListingStartPrefix` over the fake, wired
/// exactly as `GlobIterator` does against a real storage: every entry (`Contents` and `CommonPrefixes`) on
/// the first delimited page under `widened_prefix`.
std::function<std::vector<std::string>(const std::string &)> makeWidenedLevelSample(const FakeS3 & s3)
{
    return [&s3](const std::string & widened_prefix)
    {
        auto page = s3.list(widened_prefix, "/", /* start_after */ {}, /* token */ {});
        std::vector<std::string> keys;
        keys.reserve(page.objects.size() + page.common_prefixes.size());
        for (const auto & object : page.objects)
            keys.push_back(object->relative_path);
        keys.insert(keys.end(), page.common_prefixes.begin(), page.common_prefixes.end());
        return keys;
    };
}

/// For choice-level assertions of `chooseDelimitedListingStartPrefix` that do not model a bucket: a
/// widened level with no loose objects at all, so the loose-object guard never rejects the widening.
std::vector<std::string> noLooseObjects(const std::string &)
{
    return {};
}

std::vector<std::string> drain(ObjectStorageParallelListingIterator & iterator)
{
    std::vector<std::string> result;
    while (auto batch = iterator.getCurrentBatchAndScheduleNext())
        for (const auto & object : *batch)
            result.push_back(object->relative_path);
    return result;
}

/// All keys under `prefix`, sorted (the full set the iterator must produce).
std::vector<std::string> expectedUnder(const FakeS3 & s3, const std::string & prefix)
{
    std::vector<std::string> e;
    for (const auto & k : s3.keys)
        if (k.starts_with(prefix))
            e.push_back(k);
    std::sort(e.begin(), e.end());
    return e;
}

/// Serially paginate the fake exactly as a plain (non-parallel) `ListObjectsV2` consumer would,
/// following continuation tokens, and collect the objects and common prefixes across all pages.
std::pair<std::vector<std::string>, std::vector<std::string>> paginateSerially(
    const FakeS3 & s3, const std::string & prefix, const std::string & delimiter)
{
    std::vector<std::string> objects;
    std::vector<std::string> prefixes;
    std::string token;
    while (true)
    {
        auto res = s3.list(prefix, delimiter, /* start_after */ "", token);
        for (const auto & object : res.objects)
            objects.push_back(object->relative_path);
        for (const auto & cp : res.common_prefixes)
            prefixes.push_back(cp);
        if (!res.is_truncated)
            break;
        token = res.next_continuation_token;
    }
    return {objects, prefixes};
}

auto descendAll = [](const std::string &) { return true; };

/// Runs the iterator over `prefix` at several parallelism levels and asserts the produced key set is
/// exactly `expected` every time (complete, no duplicates), regardless of thread scheduling.
void assertCompleteForAllParallelism(const FakeS3 & s3, const std::string & prefix, const std::vector<std::string> & expected)
{
    for (size_t threads : {1, 2, 4, 16, 64})
    {
        ObjectStorageParallelListingIterator iterator(
            prefix, threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), descendAll);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads << " prefix=" << prefix;
    }
}

}

TEST(ObjectStorageParallelListing, FlatBigDirectoryUUIDs)
{
    /// ~6000 UUID-like (hex) keys in one flat directory, page size small so it is heavily truncated and
    /// must be split by keyspace. Mimics musicbrainz/mlhdplus-complete.
    FakeS3 s3;
    s3.page_size = 50;
    for (size_t i = 0; i < 6000; ++i)
        s3.add("mb/flat/" + hexName(i) + ".txt.zst");
    s3.finalize();

    assertCompleteForAllParallelism(s3, "mb/flat/", expectedUnder(s3, "mb/flat/"));
}

TEST(ObjectStorageParallelListing, KeyspaceSplitCanBeDisabledForDirectoryBuckets)
{
    /// S3 Express / directory buckets reject `StartAfter`, so for them keyspace splitting is disabled. The
    /// same big flat directory must still be listed completely, but only via serial pagination — never
    /// issuing a `StartAfter` request — while the hierarchical delimiter walk (used here only at the root)
    /// stays available. (The split itself always keeps the '/' delimiter, so no request ever drops it,
    /// whether the split is enabled or not.)
    auto fill = [](FakeS3 & s3)
    {
        for (size_t i = 0; i < 6000; ++i)
            s3.add("mb/flat/" + hexName(i) + ".txt.zst");
        s3.finalize();
    };

    std::vector<std::string> expected;
    {
        FakeS3 s3;
        fill(s3);
        expected = expectedUnder(s3, "mb/flat/");
    }

    /// Sanity check the gate is meaningful: with splitting enabled, this uniform directory IS split, so
    /// `StartAfter` requests are indeed issued (while the '/' delimiter is always kept).
    {
        FakeS3 s3;
        s3.page_size = 50;
        fill(s3);
        ObjectStorageParallelListingIterator iterator(
            "mb/flat/", 16, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), descendAll,
            /* allow_keyspace_split */ true);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected);
        EXPECT_GT(s3.requests_with_start_after.load(), 0u);
        EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 0u);
    }

    /// With splitting disabled, the listing is still complete, but no `StartAfter` and no empty delimiter
    /// are ever sent, regardless of the requested parallelism.
    for (size_t threads : {1, 4, 16})
    {
        FakeS3 s3;
        s3.page_size = 50;
        fill(s3);
        ObjectStorageParallelListingIterator iterator(
            "mb/flat/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), descendAll,
            /* allow_keyspace_split */ false);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;
        EXPECT_EQ(s3.requests_with_start_after.load(), 0u) << "threads=" << threads;
        EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 0u) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, FlatSplitProbeUsesDedicatedCallback)
{
    /// Regression test: the flat keyspace-split existence probe must go through the dedicated probe callback,
    /// not the main `list_level`. In production the probe callback lists a single key with `with_tags=false`,
    /// so enabling `s3_list_object_parallelism` on a `_tags` scan must not turn the split probe into a fan of
    /// redundant `GetObjectTagging` requests for a page it discards. Here the two callbacks get separate
    /// counters, and the probe returns only one key, so a green run proves both that the split is driven by
    /// the dedicated probe and that a single-key probe is enough to keep the listing complete.
    FakeS3 s3;
    s3.page_size = 50;
    for (size_t i = 0; i < 6000; ++i)
        s3.add("mb/flat/" + hexName(i) + ".txt.zst");
    s3.finalize();

    std::atomic<size_t> probe_calls{0};
    auto base_probe = makeProbeLevel(s3);
    auto probe_level = [&probe_calls, base_probe](
        const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & token)
    {
        probe_calls.fetch_add(1, std::memory_order_relaxed);
        return base_probe(prefix, delimiter, start_after, token);
    };

    ObjectStorageParallelListingIterator iterator(
        "mb/flat/", 16, /* max_buffered_keys */ 256, makeListLevel(s3), probe_level, descendAll,
        /* allow_keyspace_split */ true);
    auto got = drain(iterator);
    std::sort(got.begin(), got.end());
    EXPECT_EQ(got, expectedUnder(s3, "mb/flat/"));
    /// This uniform flat directory is split, so the dedicated (tags-free, single-key) probe was exercised.
    EXPECT_GT(probe_calls.load(), 0u);
}

TEST(ObjectStorageParallelListing, GapsOutsideSampledAlphabet)
{
    /// Mostly hex keys, plus a handful whose first byte after the prefix is OUTSIDE the hex alphabet
    /// (punctuation, uppercase, and a high byte). These bytes never appear on the hex pages, so a naive
    /// alphabet-bucket split would miss them; contiguous range-tiling must still cover them.
    FakeS3 s3;
    s3.page_size = 40;
    for (size_t i = 0; i < 3000; ++i)
        s3.add("p/" + hexName(i, 12));
    /// Keys with first-byte well outside the hex range, spread across the byte space.
    for (char weird : {'!', '%', '-', '.', 'A', 'Z', '_', '~'})
        for (int j = 0; j < 5; ++j)
            s3.add(std::string("p/") + weird + "weird" + std::to_string(j));
    s3.add(std::string("p/") + '\x01' + "low");
    s3.add(std::string("p/") + '\xfe' + "high");
    s3.add(std::string("p/") + '\xff' + "highest");
    s3.finalize();

    assertCompleteForAllParallelism(s3, "p/", expectedUnder(s3, "p/"));
}

namespace
{

/// Strict UTF-8 validation (no overlong forms, no surrogates, nothing above U+10FFFF).
bool isValidUTF8(const std::string & s)
{
    size_t i = 0;
    while (i < s.size())
    {
        const auto c = static_cast<unsigned char>(s[i]);
        size_t len = 0;
        unsigned char lo = 0x80;
        unsigned char hi = 0xBF;
        if (c < 0x80)
            len = 1;
        else if (c >= 0xC2 && c <= 0xDF)
            len = 2;
        else if (c >= 0xE0 && c <= 0xEF)
        {
            len = 3;
            if (c == 0xE0)
                lo = 0xA0;
            else if (c == 0xED)
                hi = 0x9F;
        }
        else if (c >= 0xF0 && c <= 0xF4)
        {
            len = 4;
            if (c == 0xF0)
                lo = 0x90;
            else if (c == 0xF4)
                hi = 0x8F;
        }
        else
            return false;
        if (i + len > s.size())
            return false;
        for (size_t j = 1; j < len; ++j)
        {
            const auto cc = static_cast<unsigned char>(s[i + j]);
            if (cc < (j == 1 ? lo : 0x80) || cc > (j == 1 ? hi : 0xBF))
                return false;
        }
        i += len;
    }
    return true;
}

}

TEST(ObjectStorageParallelListing, KeyspaceSplitSendsValidUTF8StartAfter)
{
    /// Regression test: S3-compatible storages (e.g. OpenStack Swift) reject a `StartAfter` that is not valid
    /// UTF-8. The flat keyspace split builds synthetic `StartAfter` values (the existence probe and the slice
    /// boundaries) by appending or incrementing single bytes, which must never cut a multi-byte character or
    /// produce a lone continuation byte. Cover names beginning with a non-ASCII character as well as
    /// ASCII-leading names with a non-ASCII suffix, mixed with plain ASCII names so that splitting does happen.
    auto fill = [](FakeS3 & s3)
    {
        for (size_t i = 0; i < 2000; ++i)
            s3.add("p/" + hexName(i, 8) + ".csv");
        for (const char * name : {"é", "ê", "ü", "я", "日本", "😀", "a\xC3\xA9", "b\xC3\xAA", "f\xE6\x97\xA5", "z\xF0\x9F\x98\x80"})
            for (int j = 0; j < 3; ++j)
                s3.add(fmt::format("p/{}{}.csv", name, j));
        s3.add("p/\x7F" "del.csv");
        s3.finalize();
    };

    for (size_t page_size : {1, 7, 50})
    {
        FakeS3 s3;
        s3.page_size = page_size;
        fill(s3);

        std::atomic<size_t> invalid_start_after{0};
        auto validated = [&invalid_start_after](auto base)
        {
            return [&invalid_start_after, base](
                const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & token)
            {
                if (!isValidUTF8(start_after))
                    invalid_start_after.fetch_add(1, std::memory_order_relaxed);
                return base(prefix, delimiter, start_after, token);
            };
        };

        for (size_t threads : {1, 4, 16})
        {
            s3.requests_with_start_after = 0;
            ObjectStorageParallelListingIterator iterator(
                "p/", threads, /* max_buffered_keys */ 256, validated(makeListLevel(s3)), validated(makeProbeLevel(s3)), descendAll,
                /* allow_keyspace_split */ true);
            auto got = drain(iterator);
            std::sort(got.begin(), got.end());
            EXPECT_EQ(got, expectedUnder(s3, "p/")) << "page_size=" << page_size << " threads=" << threads;
            EXPECT_EQ(invalid_start_after.load(), 0u) << "page_size=" << page_size << " threads=" << threads;
            /// The ASCII part of the directory is still split.
            EXPECT_GT(s3.requests_with_start_after.load(), 0u) << "page_size=" << page_size << " threads=" << threads;
        }
    }
}

TEST(ObjectStorageParallelListing, SharedLongPrefixThenDiverge)
{
    /// All keys share a long common prefix beyond the directory before diverging — the split position
    /// must advance to where keys actually differ.
    FakeS3 s3;
    s3.page_size = 30;
    for (size_t i = 0; i < 2000; ++i)
        s3.add(fmt::format("d/common_prefix_part_{:05}", i));
    s3.finalize();

    assertCompleteForAllParallelism(s3, "d/", expectedUnder(s3, "d/"));
}

TEST(ObjectStorageParallelListing, BoundaryKeysExactlyOnePastPrefix)
{
    /// Keys that are exactly prefix+one byte (the split boundaries themselves), mixed with longer keys,
    /// to exercise the inclusive-end / exclusive-start handling so boundary keys are produced once.
    FakeS3 s3;
    s3.page_size = 5;
    for (char c = 'a'; c <= 'z'; ++c)
    {
        s3.add(std::string("k/") + c);            /// exactly prefix + one byte
        s3.add(std::string("k/") + c + "tail");   /// a longer key in the same bucket
        s3.add(std::string("k/") + c + c + "x");
    }
    s3.finalize();

    assertCompleteForAllParallelism(s3, "k/", expectedUnder(s3, "k/"));
}

TEST(ObjectStorageParallelListing, SinglePageNotSplit)
{
    FakeS3 s3;
    s3.page_size = 1000;
    for (int i = 0; i < 100; ++i)
        s3.add("s/" + std::to_string(i));
    s3.finalize();

    ObjectStorageParallelListingIterator iterator("s/", 8, 1000, makeListLevel(s3), makeProbeLevel(s3), descendAll);
    auto got = drain(iterator);
    std::sort(got.begin(), got.end());
    EXPECT_EQ(got, expectedUnder(s3, "s/"));
    /// A directory that fits in one page must not be split into many requests.
    EXPECT_LE(s3.requests.load(), 2u);
}

TEST(ObjectStorageParallelListing, HierarchicalTree)
{
    /// Hierarchical (Hive-style) layout listed via the '/' delimiter.
    FakeS3 s3;
    s3.page_size = 100;
    for (int y = 2020; y <= 2023; ++y)
        for (int m = 1; m <= 12; ++m)
            for (int f = 0; f < 30; ++f)
                s3.add(fmt::format("root/year={}/month={:02}/data_{:03}.parquet", y, m, f));
    s3.finalize();

    assertCompleteForAllParallelism(s3, "root/", expectedUnder(s3, "root/"));
}

TEST(ObjectStorageParallelListing, PendingRangeFrontierStaysBoundedOnWideTree)
{
    /// Regression test: a wide, deep hierarchical layout whose interior pages return only common prefixes
    /// (no leaf objects until the deepest level) must not let the pending-range frontier grow with the total
    /// directory count. The buffered-object backpressure never engages on those directory-only pages (there
    /// are no leaf objects for the consumer to drain), so a breadth-first walk would accumulate one pending
    /// range per directory — here ~8000 — and burn per-query memory unrelated to `s3_list_object_keys_size`.
    /// The depth-first walk keeps the frontier bounded by the active parallelism and the tree depth instead.
    FakeS3 s3;
    s3.page_size = 100;
    constexpr int width = 20; /// 20 x 20 x 20 leaf directories, one file each.
    for (int a = 0; a < width; ++a)
        for (int b = 0; b < width; ++b)
            for (int c = 0; c < width; ++c)
                s3.add(fmt::format("t/a={:02}/b={:02}/c={:02}/f.dat", a, b, c));
    s3.finalize();

    /// 20 + 400 + 8000 = 8420 directories in total; a breadth-first walk would reach ~8000 pending ranges.
    const size_t total_directories = width + (width * width) + (width * width * width);

    for (size_t threads : {2, 8, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "t/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), descendAll);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expectedUnder(s3, "t/")) << "threads=" << threads;

        /// The frontier stays far below the total directory count (bounded by ~threads * depth * fan-out),
        /// not the O(total_directories) a breadth-first walk would reach.
        const size_t peak = iterator.getPeakOutstandingRanges();
        EXPECT_LT(peak, total_directories / 3)
            << "pending-range frontier grew to " << peak << " of " << total_directories
            << " directories (threads=" << threads << ")";
    }
}

TEST(ObjectStorageParallelListing, PaginatedParentDirectoryFrontierStaysBounded)
{
    /// Regression test: a single directory whose common prefixes span *many pages* (far more immediate
    /// sub-directories than fit in one listing page), with no leaf objects until a deeper level, must not
    /// let the pending-range frontier grow with the number of siblings. Fully paginating that parent in
    /// place before descending would append one child range per sub-directory to the frontier — here
    /// ~8000 — reproducing the very `O(total_directories)` memory blow-up the depth-first walk is meant to
    /// remove; the earlier `PendingRangeFrontierStaysBoundedOnWideTree` fixture misses it because each of
    /// its directories fits in a single page. Re-enqueuing the parent's continuation as its own range keeps
    /// the frontier bounded to at most one page of siblings per active worker instead.
    FakeS3 s3;
    s3.page_size = 50;
    constexpr int width = 8000; /// one directory with 8000 immediate sub-directories = 160 pages of prefixes
    for (int a = 0; a < width; ++a)
        s3.add(fmt::format("w/d={:05}/f.dat", a)); /// the only leaf object lives one level below `w/`
    s3.finalize();

    /// The single wide directory has `width` immediate sub-directories, one leaf file each; a walk that
    /// paginates it in place would reach ~`width` pending ranges.
    const size_t total_directories = width;

    for (size_t threads : {1, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "w/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), descendAll);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expectedUnder(s3, "w/")) << "threads=" << threads;

        /// Bounded by ~threads * page_size (at most one page of siblings per active worker), which is far
        /// below the `O(total_directories)` an in-place pagination of the parent would reach.
        const size_t peak = iterator.getPeakOutstandingRanges();
        EXPECT_LT(peak, total_directories / 4)
            << "pending-range frontier grew to " << peak << " of " << total_directories
            << " sibling sub-directories (threads=" << threads << ")";
    }
}

TEST(ObjectStorageParallelListing, PendingRangeByteBudgetIsHard)
{
    /// Regression test: the pending-range frontier is capped by a hard *byte* budget across the shared
    /// queue and all private frontiers, not only shaped depth-first. Depth-first walking alone still lets
    /// each active worker retain a full page of children per tree level, i.e. `num_threads * page_size`
    /// ranges per level at the extreme settings — hundreds of MB. With a budget, a worker keeps only the
    /// children that fit and re-lists the parent after the last kept child later, so the peak stays near
    /// the budget regardless of the tree's width, while the listing stays complete.
    FakeS3 s3;
    s3.page_size = 100;
    constexpr int width = 20;
    for (int a = 0; a < width; ++a)
        for (int b = 0; b < width; ++b)
            for (int c = 0; c < width; ++c)
                s3.add(fmt::format("t/a={:02}/b={:02}/c={:02}/f.dat", a, b, c));
    s3.finalize();
    const auto expected = expectedUnder(s3, "t/");

    constexpr size_t budget = 4096; /// far below what this tree's unbudgeted frontier would occupy
    /// The trim's resume ranges rely on `StartAfter`, whose interaction with `CommonPrefixes` differs
    /// between real S3 and lenient S3-compatible implementations — test under both semantics.
    for (bool real_s3_start_after : {true, false})
    {
        s3.start_after_excludes_common_prefixes = real_s3_start_after;
        for (size_t threads : {1, 4, 16})
        {
            ObjectStorageParallelListingIterator iterator(
                "t/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), descendAll,
                /* allow_keyspace_split */ true, /* check_cancellation */ {}, budget);
            auto got = drain(iterator);
            std::sort(got.begin(), got.end());
            EXPECT_EQ(got, expected) << "threads=" << threads << " real_s3_start_after=" << real_s3_start_after;

            /// The budget is enforced without blocking, by keeping at least one range per trim for progress, so
            /// the only overshoot is that minimum: up to two ranges (one child + one resume) per level of each
            /// worker's active depth-first path. Depth is 3 here and a range of this fixture is well under 300
            /// bytes, so the slack below is generous — while an unbudgeted 16-thread run retains pages of ~100
            /// children per level (hundreds of KB), an order of magnitude above this bound.
            const size_t peak = iterator.getPeakPendingRangeBytes();
            EXPECT_LE(peak, budget + threads * 2 * 3 * 300)
                << "pending-range bytes grew to " << peak << " despite a budget of " << budget
                << " (threads=" << threads << " real_s3_start_after=" << real_s3_start_after << ")";
        }
    }
}

TEST(ObjectStorageParallelListing, BufferedObjectByteBudgetBoundsSlowConsumer)
{
    /// Regression test: the listed objects buffered ahead of the consumer (`ready_batches`) are capped by a
    /// hard *byte* budget, not only by the caller's count cap. Production derives that count cap from
    /// `list_object_keys_size * parallelism * 2`, so at extreme settings it alone would admit millions of
    /// buffered keys (hundreds of MB); here the count cap is made deliberately inert (huge) so any bound on
    /// the buffered bytes can only come from the byte budget. Workers may safely block on it because the
    /// buffer is drained by the external consumer, and a worker reserves room for its next page before
    /// listing it, so the only overshoot is about one page, whatever the number of threads.
    FakeS3 s3;
    s3.page_size = 50;
    constexpr size_t num_keys = 20000;
    for (size_t i = 0; i < num_keys; ++i)
        s3.add("big/" + hexName(i) + ".txt.zst");
    s3.finalize();
    const auto expected = expectedUnder(s3, "big/");

    constexpr size_t budget = 4096; /// far below the ~MBs the full key set would occupy if buffered at once
    /// One page is 50 keys; a buffered entry (shared_ptr + struct + ~25-char key) is well under 600 bytes,
    /// so one page stays under this slack.
    constexpr size_t page_slack = 50 * 600;
    for (size_t threads : {1, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "big/", threads, /* max_buffered_keys */ std::numeric_limits<size_t>::max(),
            makeListLevel(s3), makeProbeLevel(s3), descendAll,
            /* allow_keyspace_split */ true, /* check_cancellation */ {},
            ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES, budget);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;

        const size_t peak = iterator.getPeakBufferedObjectBytes();
        EXPECT_LE(peak, budget + page_slack)
            << "buffered-object bytes grew to " << peak << " despite a budget of " << budget
            << " (threads=" << threads << ")";
    }
}

TEST(ObjectStorageParallelListing, BufferedObjectByteBudgetIndependentOfFanOut)
{
    /// Regression test: the buffered-object byte budget must hold at the maximum fan-out
    /// (`s3_list_object_parallelism` = 1000), not only at a handful of threads. A wide hierarchical layout
    /// lets every worker list a page at once; if the budget were only *checked* before a request (and the
    /// page charged afterwards), all workers would pass the check against the same free space and the
    /// buffer would grow to one page per worker. Workers reserve room for their page before listing it, so
    /// the peak stays within the budget plus about one page.
    FakeS3 s3;
    s3.page_size = 50;
    constexpr size_t num_dirs = 1000;
    constexpr size_t keys_per_dir = 60;
    for (size_t d = 0; d < num_dirs; ++d)
        for (size_t k = 0; k < keys_per_dir; ++k)
            s3.add(fmt::format("wide/d{:04}/{:04}.parquet", d, k));
    s3.finalize();
    const auto expected = expectedUnder(s3, "wide/");

    /// Room for a few pages, so several listings are admitted concurrently, but far below 1000 pages.
    constexpr size_t budget = 64 * 1024;
    /// One page is 50 keys; a buffered entry (shared_ptr + struct + ~25-char key) is well under 600 bytes.
    constexpr size_t page_slack = 50 * 600;
    for (size_t threads : {16, 1000})
    {
        ObjectStorageParallelListingIterator iterator(
            "wide/", threads, /* max_buffered_keys */ std::numeric_limits<size_t>::max(),
            makeListLevel(s3), makeProbeLevel(s3), descendAll,
            /* allow_keyspace_split */ true, /* check_cancellation */ {},
            ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES, budget);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;

        const size_t peak = iterator.getPeakBufferedObjectBytes();
        EXPECT_LE(peak, budget + page_slack)
            << "buffered-object bytes grew to " << peak << " despite a budget of " << budget
            << " (threads=" << threads << ")";
    }
}

TEST(ObjectStorageParallelListing, BufferedObjectBytesChargeMetadataPayload)
{
    /// Regression test for the byte accounting itself: `batchBytes` must charge the `ObjectMetadata`
    /// payload, not only the path wrapper. S3 listings buffer an `etag` for every object, and a `_tags`
    /// scan fills `metadata.tags`, so if only the ~few-hundred-byte wrapper were charged, the
    /// buffered-object byte budget would admit an order of magnitude more real memory than advertised on
    /// metadata-heavy listings.
    RelativePathsWithMetadata plain;
    plain.push_back(std::make_shared<RelativePathWithMetadata>("m/key.parquet"));

    ObjectMetadata metadata;
    metadata.etag = std::string(512, 'e');
    for (size_t i = 0; i < 16; ++i)
        metadata.tags["tag" + std::to_string(i)] = std::string(96, 't');
    metadata.attributes["owner"] = std::string(64, 'o');
    size_t payload = metadata.etag.size();
    for (const auto & [key, value] : metadata.tags)
        payload += key.size() + value.size();
    for (const auto & [key, value] : metadata.attributes)
        payload += key.size() + value.size();

    RelativePathsWithMetadata heavy;
    heavy.push_back(std::make_shared<RelativePathWithMetadata>("m/key.parquet", metadata));

    EXPECT_GE(
        ObjectStorageParallelListingIterator::batchBytes(heavy),
        ObjectStorageParallelListingIterator::batchBytes(plain) + payload);
}

TEST(ObjectStorageParallelListing, BufferedObjectByteBudgetBoundsMetadataHeavyListing)
{
    /// End-to-end counterpart of the accounting test above, modeling a `_tags` scan: every listed object
    /// carries an `etag` and a tag set an order of magnitude bigger than its path. The reported buffered
    /// high-water mark must stay within the budget plus one page *measured including
    /// the metadata payload*, and a single page bigger than the whole budget must still flow through
    /// (workers never block an already-listed page, and the consumer drains it) rather than deadlock.
    FakeS3 s3;
    s3.page_size = 10;
    s3.object_etag = std::string(512, 'e');
    for (size_t i = 0; i < 16; ++i)
        s3.object_tags["tag" + std::to_string(i)] = std::string(96, 't');
    constexpr size_t num_keys = 3000;
    for (size_t i = 0; i < num_keys; ++i)
        s3.add("m/" + hexName(i) + ".parquet");
    s3.finalize();
    const auto expected = expectedUnder(s3, "m/");

    size_t metadata_payload = s3.object_etag.size();
    for (const auto & [key, value] : s3.object_tags)
        metadata_payload += key.size() + value.size();
    /// One ~2.6 KiB-of-metadata object with map-node and wrapper overhead stays under this.
    const size_t per_object_bound = metadata_payload + 2048;

    /// Smaller than a single page's metadata payload (10 * ~2.6 KiB), so pages overshoot the budget by
    /// design and the run only completes if such pages are enqueued and drained regardless.
    constexpr size_t budget = 16 * 1024;
    for (size_t threads : {1, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "m/", threads, /* max_buffered_keys */ std::numeric_limits<size_t>::max(),
            makeListLevel(s3), makeProbeLevel(s3), descendAll,
            /* allow_keyspace_split */ true, /* check_cancellation */ {},
            ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES, budget);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;

        const size_t peak = iterator.getPeakBufferedObjectBytes();
        EXPECT_LE(peak, budget + s3.page_size * per_object_bound)
            << "buffered-object bytes grew to " << peak << " despite a budget of " << budget
            << " (threads=" << threads << ")";
        /// The bound above must not be trivially satisfiable by ignoring the metadata: even a lone page
        /// of 10 objects carries ~26 KiB of metadata payload, above the whole budget.
        EXPECT_GE(peak, s3.page_size * metadata_payload) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, BufferedObjectByteBudgetBoundsSkewedPageSizes)
{
    /// Regression test: the reservation a worker makes before listing a page must bound the page whatever
    /// the sizes of the pages listed before it. Here the first page of every directory is small (plain
    /// keys), and the second one is metadata-heavy (as with a `_tags` scan over objects with big tag sets).
    /// If the reservation were only the largest page listed so far, every worker admitted against the small
    /// early pages could then list a heavy page at once, and the buffer would overshoot the budget by one
    /// heavy page per concurrent listing. With the caller's a-priori page bound (`pageBytesUpperBound`),
    /// the overshoot stays within one page, whatever the number of threads.
    FakeS3 s3;
    s3.page_size = 50;
    s3.object_etag = std::string(512, 'e');
    for (size_t i = 0; i < 16; ++i)
        s3.object_tags["tag" + std::to_string(i)] = std::string(96, 't');
    s3.has_metadata = [](const std::string & key) { return key.contains("/heavy"); };
    constexpr size_t num_dirs = 200;
    for (size_t d = 0; d < num_dirs; ++d)
    {
        for (size_t k = 0; k < s3.page_size; ++k)
        {
            s3.add(fmt::format("skew/d{:04}/a{:04}", d, k));
            s3.add(fmt::format("skew/d{:04}/heavy{:04}", d, k));
        }
    }
    s3.finalize();
    const auto expected = expectedUnder(s3, "skew/");

    size_t max_object_payload_bytes = std::string("skew/d0000/heavy0000").size() + s3.object_etag.size();
    for (const auto & [key, value] : s3.object_tags)
        max_object_payload_bytes += sizeof(ObjectAttributes::value_type) + key.size() + value.size();
    const size_t page_bound = ObjectStorageParallelListingIterator::pageBytesUpperBound(s3.page_size, max_object_payload_bytes);

    /// Room for a few light pages (so an estimate learned from them would admit several listings at once),
    /// but below the bound of a single page, so only a lone listing may run at any time.
    constexpr size_t budget = 64 * 1024;
    ASSERT_GT(page_bound, budget);
    for (size_t threads : {4, 16, 64})
    {
        std::atomic<size_t> listings_in_flight{0};
        std::atomic<size_t> max_listings_in_flight{0};
        auto list_level = [&s3, &listings_in_flight, &max_listings_in_flight](
            const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & token)
        {
            const size_t in_flight = listings_in_flight.fetch_add(1) + 1;
            size_t observed = max_listings_in_flight.load();
            while (observed < in_flight && !max_listings_in_flight.compare_exchange_weak(observed, in_flight))
            {
            }
            auto result = s3.list(prefix, delimiter, start_after, token);
            listings_in_flight.fetch_sub(1);
            return result;
        };

        ObjectStorageParallelListingIterator iterator(
            "skew/", threads, /* max_buffered_keys */ std::numeric_limits<size_t>::max(),
            list_level, makeProbeLevel(s3), descendAll,
            /* allow_keyspace_split */ true, /* check_cancellation */ {},
            ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES, budget,
            /* allow_start_after */ true, /* root_range_end */ {}, /* is_marker_only_prefix */ {},
            page_bound);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;

        const size_t peak = iterator.getPeakBufferedObjectBytes();
        EXPECT_LE(peak, budget + page_bound)
            << "buffered-object bytes grew to " << peak << " despite a budget of " << budget
            << " (threads=" << threads << ")";
        /// The reservation is the a-priori bound from the very first page, not the size of the small
        /// pages listed so far, so no second listing is ever admitted next to a running one.
        EXPECT_EQ(max_listings_in_flight.load(), 1) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, BudgetTrimKeepsListingExactlyOnce)
{
    /// Correctness of the budget trim's "resume" ranges under everything that makes them delicate: pages
    /// where leaf objects interleave with sub-directories (objects sorting past the resume point must be
    /// emitted exactly once — from the resume, not the trimmed page), directory-marker objects (`x/dNNN/`,
    /// simultaneously a key and a group: the kept child lists it, and the resume must not list it again —
    /// real S3 omits the group itself, lenient implementations re-emit it and rely on the iterator's skip),
    /// pruned sub-directories after the resume point (re-encountered and re-pruned), a flat
    /// leaf directory wide enough to be keyspace-split (whose contiguous slices are merged when trimmed),
    /// and heavy truncation. A tiny budget forces trimming constantly; every key must still be produced
    /// exactly once at every parallelism.
    FakeS3 s3;
    s3.page_size = 7;
    s3.add("x/aa.csv");
    s3.add("x/ab.csv");
    for (int d = 0; d < 60; ++d)
    {
        s3.add(fmt::format("x/d{:03}/", d)); /// directory-marker object
        s3.add(fmt::format("x/d{:03}/f0.csv", d));
        s3.add(fmt::format("x/d{:03}/f1.csv", d));
        s3.add(fmt::format("x/d{:03}/skip/deep.bin", d)); /// pruned below
    }
    for (size_t i = 0; i < 500; ++i)
        s3.add("x/flat/" + hexName(i, 10)); /// big flat directory: exercises split-slice merging
    s3.add("x/zz.csv"); /// plain files sorting after all the groups
    s3.finalize();

    auto should_descend = [](const std::string & prefix) { return !prefix.contains("skip"); };
    std::vector<std::string> expected;
    for (const auto & key : s3.keys)
        if (!key.contains("skip"))
            expected.push_back(key);
    std::sort(expected.begin(), expected.end());

    /// A resume's `StartAfter` is exactly the last kept child's common prefix, which is where real S3
    /// (dropping `CommonPrefixes` not greater than `StartAfter`) and lenient S3-compatible implementations
    /// (re-emitting that group afresh) diverge — so exact-once must hold under both semantics.
    for (bool real_s3_start_after : {true, false})
    {
        s3.start_after_excludes_common_prefixes = real_s3_start_after;
        for (size_t threads : {1, 2, 4, 16})
        {
            ObjectStorageParallelListingIterator iterator(
                "x/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), should_descend,
                /* allow_keyspace_split */ true, /* check_cancellation */ {}, /* max_pending_range_bytes */ 1024);
            auto got = drain(iterator);
            std::sort(got.begin(), got.end());
            EXPECT_EQ(got, expected) << "threads=" << threads << " real_s3_start_after=" << real_s3_start_after;
        }
    }
}

TEST(ObjectStorageParallelListing, BudgetTrimAvoidsStartAfterOnDirectoryBuckets)
{
    /// Regression test: the pending-range budget trim used to rebuild a hierarchical page's overflow work as
    /// a `StartAfter` resume of the parent unconditionally. S3 Express / directory buckets reject `StartAfter`
    /// entirely, so a wide hierarchical glob started failing on those endpoints as soon as the budget trimmed
    /// a page — even though disabling keyspace splitting for them promised the '/'-delimiter walk stays
    /// supported. With `allow_start_after = false` the resume must instead re-list the parent from the
    /// beginning and discard locally what the kept children already cover: no request may carry a
    /// `StartAfter` (the fake fails such a request, as the endpoint would), and every key must still be
    /// produced exactly once.
    FakeS3 s3;
    s3.page_size = 7;
    s3.reject_start_after = true;
    s3.add("x/aa.csv");
    for (int d = 0; d < 60; ++d)
    {
        s3.add(fmt::format("x/d{:03}/", d)); /// directory-marker object
        s3.add(fmt::format("x/d{:03}/f0.csv", d));
        s3.add(fmt::format("x/d{:03}/f1.csv", d));
        s3.add(fmt::format("x/d{:03}/skip/deep.bin", d)); /// pruned below
    }
    for (size_t i = 0; i < 200; ++i)
        s3.add("x/flat/" + hexName(i, 10)); /// paginated serially: keyspace splitting is unavailable here
    s3.add("x/zz.csv"); /// plain files sorting after all the groups
    s3.finalize();

    auto should_descend = [](const std::string & prefix) { return !prefix.contains("skip"); };
    std::vector<std::string> expected;
    for (const auto & key : s3.keys)
        if (!key.contains("skip"))
            expected.push_back(key);
    std::sort(expected.begin(), expected.end());

    /// The same listing with a budget large enough to never trim: the reference for both the result and the
    /// request count (re-listing a trimmed parent from its beginning costs extra requests).
    s3.requests.store(0);
    {
        ObjectStorageParallelListingIterator iterator(
            "x/", /* num_threads */ 1, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), should_descend,
            /* allow_keyspace_split */ false, /* check_cancellation */ {},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ false);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected);
    }
    const size_t requests_without_trimming = s3.requests.load();

    for (size_t threads : {1, 2, 4, 16})
    {
        s3.requests.store(0);
        ObjectStorageParallelListingIterator iterator(
            "x/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), should_descend,
            /* allow_keyspace_split */ false, /* check_cancellation */ {}, /* max_pending_range_bytes */ 512,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ false);
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;
        /// The trim really engaged (otherwise the test would pass vacuously): re-listing trimmed parents
        /// takes strictly more requests than the untrimmed walk of the same layout.
        EXPECT_GT(s3.requests.load(), requests_without_trimming) << "threads=" << threads;
    }
    EXPECT_EQ(s3.requests_with_start_after.load(), 0u);
}

TEST(ObjectStorageParallelListing, EmptyPathComponentIsNotPruned)
{
    /// `*` matches an empty path component, so `root//fixed/leaf/data.csv` matches `root/*/fixed/*/data.csv`.
    /// The descend predicate used to drop empty components and compared `leaf` against `fixed`, pruning the
    /// subtree and silently losing the matching key.
    const std::string glob = "root/*/fixed/*/data.csv";
    auto should_descend = makeShouldDescendPredicate(glob);
    EXPECT_TRUE(should_descend("root//"));
    EXPECT_TRUE(should_descend("root//fixed/"));
    EXPECT_TRUE(should_descend("root//fixed/leaf/"));
    EXPECT_TRUE(should_descend("root//fixed//"));
    EXPECT_FALSE(should_descend("root//other/"));
    EXPECT_FALSE(should_descend("root//fixed/leaf/data.csv/"));

    FakeS3 s3;
    s3.page_size = 2;
    s3.add("root//fixed/leaf/data.csv");
    s3.add("root//fixed//data.csv");
    s3.add("root/a/fixed/b/data.csv");
    s3.add("root/a/other/b/data.csv");
    s3.add("root//other/leaf/data.csv");
    s3.finalize();

    re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());
    const std::vector<std::string> expected{"root//fixed//data.csv", "root//fixed/leaf/data.csv", "root/a/fixed/b/data.csv"};
    for (size_t threads : {1, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), should_descend);
        std::vector<std::string> got;
        for (const auto & key : drain(iterator))
            if (re2::RE2::FullMatch(key, matcher))
                got.push_back(key);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, UnorderedDirectoryBucketWidenedWalkIsComplete)
{
    /// S3 Express / directory buckets list keys in no particular order. A widened walk over
    /// `root/year=*/month=*/data.csv` must therefore not stop at the end of the fixed prefix's key region
    /// when a page shows a key past it (`root/z-junk.csv`): a later page may still hold a matching subtree.
    FakeS3 s3;
    s3.page_size = 2;
    s3.reject_start_after = true;
    s3.unordered = true;
    s3.add("root/year=stray.csv");
    for (int i = 0; i < 20; ++i)
        s3.add(fmt::format("root/z-junk-{:02}.csv", i));
    for (int year = 2020; year < 2026; ++year)
        for (int month = 1; month <= 3; ++month)
            s3.add(fmt::format("root/year={}/month={:02}/data.csv", year, month));
    s3.finalize();

    const std::string glob = "root/year=*/month=*/data.csv";
    re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());
    std::vector<std::string> expected;
    for (const auto & key : s3.keys)
        if (re2::RE2::FullMatch(key, matcher))
            expected.push_back(key);
    ASSERT_EQ(expected.size(), 18u);

    for (size_t threads : {1, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ false, /* check_cancellation */ {},
            ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ false, /* root_range_end */ {}, /* is_marker_only_prefix */ {},
            /* max_page_bytes_bound */ 0, /* listing_is_ordered */ false);
        std::vector<std::string> got;
        for (const auto & key : drain(iterator))
            if (re2::RE2::FullMatch(key, matcher))
                got.push_back(key);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;
    }
    EXPECT_EQ(s3.requests_with_start_after.load(), 0u);
}

TEST(ObjectStorageParallelListing, UnorderedDirectoryBucketBudgetTrimKeepsEveryChild)
{
    /// The pending-range budget trim re-lists a parent after its last kept child, discarding the entries not
    /// after it. On an unordered page (`x/c/`, `x/a/`, `x/b/`) that would drop children sorting before the
    /// kept one, so an unordered listing must keep the whole fan-out instead.
    FakeS3 s3;
    s3.reject_start_after = true;
    s3.unordered = true;
    for (int d = 0; d < 60; ++d)
    {
        s3.add(fmt::format("x/d{:03}/f0.csv", d));
        s3.add(fmt::format("x/d{:03}/f1.csv", d));
    }
    s3.add("x/aa.csv");
    s3.add("x/zz.csv");
    s3.finalize();
    const auto expected = expectedUnder(s3, "x/");

    for (size_t page_size : {7, 1000})
    {
        s3.page_size = page_size;
        for (size_t threads : {1, 4, 16})
        {
            ObjectStorageParallelListingIterator iterator(
                "x/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), descendAll,
                /* allow_keyspace_split */ false, /* check_cancellation */ {}, /* max_pending_range_bytes */ 1,
                ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
                /* allow_start_after */ false, /* root_range_end */ {}, /* is_marker_only_prefix */ {},
                /* max_page_bytes_bound */ 0, /* listing_is_ordered */ false);
            auto got = drain(iterator);
            std::sort(got.begin(), got.end());
            EXPECT_EQ(got, expected) << "threads=" << threads << " page_size=" << page_size;
        }
    }
    EXPECT_EQ(s3.requests_with_start_after.load(), 0u);
}

TEST(ObjectStorageParallelListing, MixedHierarchicalAndFlat)
{
    /// A '/'-partitioned tree where each leaf directory is itself a big flat directory (needs both
    /// hierarchical descent and keyspace splitting).
    FakeS3 s3;
    s3.page_size = 25;
    for (int p = 0; p < 8; ++p)
        for (size_t i = 0; i < 400; ++i)
            s3.add("m/part=" + std::to_string(p) + "/" + hexName(p * 1000 + i, 10));
    s3.finalize();

    assertCompleteForAllParallelism(s3, "m/", expectedUnder(s3, "m/"));
}

TEST(ObjectStorageParallelListing, CrossComponentSelectorStaysOnSerialIterator)
{
    /// A '{...}' selector that spans '/' cannot be pruned per path component: `makeShouldDescendPredicate`
    /// degrades to an unconditional descend (one listing request per directory), so `GlobIterator` must
    /// keep such globs on the serial iterator, exactly like the recursive wildcard "**". This locks the
    /// detection the gate relies on, so this glob shape cannot silently route back through the delimiter
    /// walker.
    EXPECT_TRUE(globSelectorSpansPathComponents("root/{a/b,c/d}/*.csv"));
    EXPECT_TRUE(globSelectorSpansPathComponents("{a/b,c}/x"));
    EXPECT_TRUE(globSelectorSpansPathComponents("root/{a,b/c}"));

    EXPECT_FALSE(globSelectorSpansPathComponents("root/{a,b}/*.csv"));
    EXPECT_FALSE(globSelectorSpansPathComponents("root/{1..10}/x"));
    EXPECT_FALSE(globSelectorSpansPathComponents("root/{a,b}{c,d}/{1..3}/*.{csv,tsv}"));
    EXPECT_FALSE(globSelectorSpansPathComponents("root/*/x"));
    EXPECT_FALSE(globSelectorSpansPathComponents("root/plain/file.csv"));

    /// The predicate's safety net for the shape (unreachable when callers gate on the helper above):
    /// descend everywhere, never prune, so the walk stays correct even if misused.
    auto should_descend = makeShouldDescendPredicate("root/{a/b,c/d}/*.csv");
    EXPECT_TRUE(should_descend("root/a/"));
    EXPECT_TRUE(should_descend("root/unrelated/"));
    EXPECT_TRUE(should_descend("root/a/b/very/deep/"));
}

TEST(ObjectStorageParallelListing, CrossComponentSelectorHiddenByBalancedBraceCounts)
{
    /// `makeRegexpPatternFromGlobs` makes a group of a '{' followed by brace-free text and a '}', wherever
    /// the braces around it are. Here the group is `{ab/cd}` and spans '/', although each of the components
    /// `}{ab` and `cd}{` holds one '{' and one '}', so comparing the numbers of braces per component does
    /// not notice it. A walk pruning per component would compare the directory `}ab` with the literal
    /// component `}{ab` and drop the subtree of the matching key.
    const std::string glob = "root/}{ab/cd}{/*.csv";
    const re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());
    ASSERT_TRUE(re2::RE2::FullMatch("root/}ab/cd{/x.csv", matcher));

    EXPECT_TRUE(globSelectorSpansPathComponents(glob));
    EXPECT_TRUE(globSelectorSpansPathComponents("}{a/}{"));

    auto should_descend = makeShouldDescendPredicate(glob);
    EXPECT_TRUE(should_descend("root/}ab/"));
    EXPECT_TRUE(should_descend("root/}ab/cd{/"));

    /// Stray and nested braces are literal for the regexp, so these globs could be pruned per component.
    /// They are refused all the same: the check is deliberately simple, and the serial iterator is always
    /// correct.
    EXPECT_TRUE(globSelectorSpansPathComponents("root/a}b{c/*.csv"));
    EXPECT_TRUE(globSelectorSpansPathComponents("root/{a{b,c}}/*.csv"));
    EXPECT_TRUE(globSelectorSpansPathComponents("root/{a/*.csv"));
    EXPECT_TRUE(globSelectorSpansPathComponents("root/a}/*.csv"));
    EXPECT_TRUE(globSelectorSpansPathComponents("root/*/{a"));
}

TEST(ObjectStorageParallelListing, ComponentRegexpsMakeUpWholeGlobRegexp)
{
    /// The walk prunes a directory by matching each of its path components against the regexp of the
    /// corresponding glob component. This is sound only if the regexp of the whole glob is the regexps of its
    /// components joined by '/', which is what `globSelectorSpansPathComponents` promises by returning false
    /// (for globs without a recursive wildcard). Check the promise for every short glob over alphabets with
    /// braces, the separator, and what a group can hold: a comma, a wildcard, a range.
    auto check_all_globs = [](const std::string & alphabet, size_t max_length)
    {
        size_t num_checked = 0;
        size_t num_refused = 0;
        std::string glob;
        for (size_t length = 1; length <= max_length; ++length)
        {
            std::vector<size_t> letters(length, 0);
            while (true)
            {
                glob.clear();
                for (size_t letter : letters)
                    glob.push_back(alphabet[letter]);

                if (globSelectorSpansPathComponents(glob))
                {
                    ++num_refused;
                }
                else if (!globPathHasRecursiveWildcard(glob))
                {
                    std::string joined;
                    size_t pos = 0;
                    while (true)
                    {
                        const size_t next = glob.find('/', pos);
                        joined += makeRegexpPatternFromGlobs(glob.substr(pos, next == std::string::npos ? next : next - pos));
                        if (next == std::string::npos)
                            break;
                        /// The separator is literal text, which the regexp has quoted.
                        joined += "\\/";
                        pos = next + 1;
                    }
                    ASSERT_EQ(makeRegexpPatternFromGlobs(glob), joined) << "glob: " << glob;
                    ++num_checked;
                }

                size_t position = 0;
                while (position < length)
                {
                    ++letters[position];
                    if (letters[position] != alphabet.size())
                        break;
                    letters[position] = 0;
                    ++position;
                }
                if (position == length)
                    break;
            }
        }
        /// Both outcomes must occur, or the check above is vacuous.
        EXPECT_GT(num_checked, 0u);
        EXPECT_GT(num_refused, 0u);
    };

    check_all_globs("{}/,a*", 6);
    check_all_globs("{}/1.", 6);
}

TEST(ObjectStorageParallelListing, DetectsAllLegacyRecursiveGlobstarForms)
{
    /// Legacy object-storage globs use forms such as `**.parquet` and `key=**.parquet` recursively.
    /// The per-component descend predicate cannot represent that cross-directory behavior, so all `**`
    /// forms must stay on the serial iterator.
    EXPECT_TRUE(globPathHasRecursiveWildcard("**/data.csv"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/**/data.csv"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/**/"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/**.parquet"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/key=**.parquet"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/foo**bar/data.csv"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/**"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/***/data.csv"));
    /// `?` does not reset the previous character in `makeRegexpPatternFromGlobs`, so these match '/' too.
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/*?*.csv"));
    EXPECT_TRUE(globPathHasRecursiveWildcard("root/*??*.csv"));
    EXPECT_FALSE(globPathHasRecursiveWildcard("root/*/data.csv"));
    EXPECT_FALSE(globPathHasRecursiveWildcard("root/*?/*.csv"));
    EXPECT_FALSE(globPathHasRecursiveWildcard("root/?*?/*.csv"));
}

TEST(ObjectStorageParallelListing, DirectoryBucketStartsWalkFromPathBoundary)
{
    /// S3 Express / directory buckets accept a `Delimiter` only when the `Prefix` is the bucket root or ends
    /// with '/', so the walk cannot start from a glob prefix that ends mid-component (`root/year=` for
    /// `root/year=*/month=*/data_*.parquet`). Falling back to the serial iterator for every such glob would
    /// take the promised parallel speedup away from exactly the common Hive-style layouts, so the walk starts
    /// one '/' boundary earlier instead — a superset walk whose extra siblings the descend predicate prunes.
    auto directory_bucket = [](const std::string & prefix) { return prefix.empty() || prefix.ends_with('/'); };
    auto plain_bucket = [](const std::string &) { return true; };

    /// A '/'-aligned prefix is used as it is, and a plain bucket never needs the widening.
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/*/data.csv", "root/", directory_bucket, noLooseObjects), "root/");
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/year=*/month=*/data.csv", "root/year=", plain_bucket, noLooseObjects), "root/year=");

    /// A mid-component prefix with at least one "directory" level left below it backs up to the boundary.
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/year=*/month=*/data.csv", "root/year=", directory_bucket, noLooseObjects), "root/");
    EXPECT_EQ(chooseDelimitedListingStartPrefix("a/b/c_*/f.csv", "a/b/c_", directory_bucket, noLooseObjects), "a/b/");
    EXPECT_EQ(chooseDelimitedListingStartPrefix("year=*/month=*/data.csv", "year=", directory_bucket, noLooseObjects), "");

    /// With no "directory" level left below the widened prefix the walk would list a single flat range over a
    /// wider prefix than the serial iterator uses — and serially, since those endpoints reject the keyspace
    /// split — so it must stay serial.
    EXPECT_EQ(chooseDelimitedListingStartPrefix("data_??.csv", "data_", directory_bucket, noLooseObjects), std::nullopt);
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/data_??.csv", "root/data_", directory_bucket, noLooseObjects), std::nullopt);

    /// For a trailing-slash glob the final segment names the matching directory markers and is itself a
    /// "directory" level of the walk, so one segment below the widened prefix is enough to keep the walk.
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/year=*/", "root/year=", directory_bucket, noLooseObjects), "root/");
    EXPECT_EQ(chooseDelimitedListingStartPrefix("year=*/", "year=", directory_bucket, noLooseObjects), "");
    /// Without the trailing slash the same shape matches regular keys at that level: no level to walk.
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/year=*", "root/year=", directory_bucket, noLooseObjects), std::nullopt);

    /// End to end on such an endpoint: the widened walk must produce every key of the matching sub-tree
    /// exactly once, prune the non-matching siblings the wider prefix exposes, and never send a `StartAfter`.
    FakeS3 s3;
    /// Keep the widened level's first page within the fixed-prefix region. The `zother` siblings
    /// deliberately sort after it and exercise the root-range bound on a subsequent page.
    s3.page_size = 4;
    s3.reject_start_after = true;
    for (int y = 2020; y <= 2022; ++y)
        for (int m = 1; m <= 12; ++m)
            for (int f = 0; f < 5; ++f)
                s3.add(fmt::format("root/year={}/month={:02}/data_{:03}.parquet", y, m, f));
    /// Siblings after the fixed prefix's key region. The widened walk's root-range bound skips them
    /// without paging through them; siblings before the region deliberately keep this shape serial (see
    /// `WidenedWalkStaysSerialWhenOutOfRegionEntriesShow`).
    for (int i = 0; i < 40; ++i)
        s3.add(fmt::format("root/zother={:02}/month=01/data_000.parquet", i));
    /// A loose object at the walk's own level *inside* the fixed prefix's key region: the serial
    /// `Prefix=root/year=` listing fetches it too, so it must not send the shape serial (see
    /// `WidenedWalkStaysSerialWhenLooseObjectsShow` for keys outside the region) and it is still emitted.
    s3.add("root/year=stray.parquet");
    s3.finalize();

    const std::string glob = "root/year=*/month=*/data_*.parquet";
    const auto start_prefix = chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, makeWidenedLevelSample(s3));
    ASSERT_EQ(start_prefix, "root/");

    /// The loose in-region file that the wider prefix exposes at the walk's own level is still emitted (as
    /// with the serial iterator, only the per-file regexp of `GlobIterator` decides about such keys).
    const auto expected = expectedUnder(s3, "root/year=");

    for (size_t threads : {1, 2, 4, 16})
    {
        s3.requests.store(0);
        ObjectStorageParallelListingIterator iterator(
            *start_prefix, threads, /* max_buffered_keys */ 128, makeListLevel(s3), makeProbeLevel(s3),
            makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ false, /* check_cancellation */ {},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ false,
            /* root_range_end */ leastKeyAfterPrefixRegion("root/year=").value());
        auto got = drain(iterator);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads;
    }
    EXPECT_EQ(s3.requests_with_start_after.load(), 0u);
}

TEST(ObjectStorageParallelListing, DirectoryBucketKeepsWalkForTrailingSlashGlob)
{
    /// Regression: for a trailing-slash glob (`root/year=*/`) on a directory bucket the fixed prefix
    /// (`root/year=`) ends mid-component, and the matching keys are the directory markers themselves —
    /// there is no file-name segment below them. The widened walk from `root/` must still be chosen
    /// (the descend predicate descends one extra level to surface the markers), prune the non-matching
    /// siblings the wider prefix exposes, and never send a `StartAfter`.
    auto directory_bucket = [](const std::string & prefix) { return prefix.empty() || prefix.ends_with('/'); };

    FakeS3 s3;
    /// The three matching directory prefixes fill the widened level's first page; the following
    /// `zother` siblings are reached only if the root-range bound is ignored.
    s3.page_size = 3;
    s3.reject_start_after = true;
    for (int y = 2020; y <= 2022; ++y)
    {
        s3.add(fmt::format("root/year={}/", y));               /// directory-marker objects: the matches
        for (int f = 0; f < 5; ++f)
            s3.add(fmt::format("root/year={}/data_{:03}.csv", y, f));
    }
    for (int i = 0; i < 20; ++i)
        s3.add(fmt::format("root/zother={:02}/data.csv", i));  /// siblings beyond the fixed-prefix region
    s3.finalize();

    const std::string glob = "root/year=*/";
    const auto start_prefix = chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, makeWidenedLevelSample(s3));
    ASSERT_EQ(start_prefix, "root/");

    const re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());
    const std::vector<std::string> expected{"root/year=2020/", "root/year=2021/", "root/year=2022/"};

    for (size_t threads : {1, 2, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            *start_prefix, threads, /* max_buffered_keys */ 128, makeListLevel(s3), makeProbeLevel(s3),
            makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ false, /* check_cancellation */ {},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ false,
            /* root_range_end */ leastKeyAfterPrefixRegion("root/year=").value());
        auto listed = drain(iterator);

        /// The walk may emit extra non-matching keys (the downstream per-file matcher drops them); every
        /// glob-matching key must be produced exactly once.
        std::vector<std::string> matched;
        for (const auto & key : listed)
        {
            if (re2::RE2::FullMatch(key, matcher))
                matched.push_back(key);
        }
        std::sort(matched.begin(), matched.end());
        EXPECT_EQ(matched, expected) << "threads=" << threads;
    }
    EXPECT_EQ(s3.requests_with_start_after.load(), 0u);
}

TEST(ObjectStorageParallelListing, WidenedWalkStaysSerialWhenOutOfRegionEntriesShow)
{
    /// Regression: the widened walk has to fetch every page containing an entry before the fixed prefix,
    /// even though it later prunes a `CommonPrefixes` entry and drops loose objects by the per-file regexp.
    /// A directory bucket whose widened level holds many such entries would make the walk page through work
    /// the serial `Prefix=root/year=` listing never fetches — strictly worse than staying serial. The choice
    /// must therefore sample every kind of entry on the widened level's first page and keep such shapes on
    /// the serial iterator.
    auto directory_bucket = [](const std::string & prefix) { return prefix.empty() || prefix.ends_with('/'); };
    const std::string glob = "root/year=*/month=*/data_*.parquet";

    /// A sampled loose object outside the fixed prefix's key region rejects the widening; loose objects
    /// inside the region do not (the serial listing fetches them too).
    auto out_of_region = [](const std::string &) { return std::vector<std::string>{"root/2026-01-01.log"}; };
    EXPECT_EQ(chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, out_of_region), std::nullopt);
    auto out_of_region_common_prefix = [](const std::string &) { return std::vector<std::string>{"root/0001/"}; };
    EXPECT_EQ(chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, out_of_region_common_prefix), std::nullopt);
    auto in_region = [](const std::string &) { return std::vector<std::string>{"root/year=stray.parquet"}; };
    EXPECT_EQ(chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, in_region), "root/");

    /// The sample costs a listing request, so it must not be taken when no widening happens (a plain
    /// bucket, or a '/'-aligned prefix) or when a cheaper check already rejected the widening.
    size_t samples_taken = 0;
    auto counting_sample = [&samples_taken](const std::string &) { ++samples_taken; return std::vector<std::string>{}; };
    auto plain_bucket = [](const std::string &) { return true; };
    EXPECT_EQ(chooseDelimitedListingStartPrefix(glob, "root/year=", plain_bucket, counting_sample), "root/year=");
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/*/data.csv", "root/", directory_bucket, counting_sample), "root/");
    EXPECT_EQ(chooseDelimitedListingStartPrefix("root/data_??.csv", "root/data_", directory_bucket, counting_sample), std::nullopt);
    EXPECT_EQ(samples_taken, 0u);
    EXPECT_EQ(chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, counting_sample), "root/");
    EXPECT_EQ(samples_taken, 1u);

    /// End to end over a bucket: loose objects sort before `root/year=`, so they show up on the widened
    /// level's first page (the lexicographically first entries under `root/`) no matter how many they are.
    FakeS3 s3;
    s3.page_size = 7;
    s3.reject_start_after = true;
    for (int i = 0; i < 500; ++i)
        s3.add(fmt::format("root/{:04}.log", i));
    for (int y = 2020; y <= 2022; ++y)
        for (int m = 1; m <= 3; ++m)
            s3.add(fmt::format("root/year={}/month={:02}/data_000.parquet", y, m));
    s3.finalize();

    EXPECT_EQ(chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, makeWidenedLevelSample(s3)), std::nullopt);

    /// `CommonPrefixes` consume the same page budget as `Contents`. They can span arbitrarily many pages
    /// before the first `root/year=.../` child; sampling only `Contents` would miss all of them and wrongly
    /// choose the widened walk.
    FakeS3 common_prefixes;
    common_prefixes.page_size = 7;
    for (int i = 0; i < 500; ++i)
        common_prefixes.add(fmt::format("root/{:04}/data.parquet", i));
    for (int y = 2020; y <= 2022; ++y)
        common_prefixes.add(fmt::format("root/year={}/month=01/data.parquet", y));
    common_prefixes.finalize();

    EXPECT_EQ(chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, makeWidenedLevelSample(common_prefixes)), std::nullopt);
}

TEST(ObjectStorageParallelListing, WidenedWalkIsBoundedToThePrefixRegion)
{
    /// The counterpart of `WidenedWalkStaysSerialWhenOutOfRegionEntriesShow` for loose objects sorting *after*
    /// the fixed prefix's key region: they hide beyond the sampled first page whenever enough matching
    /// entries precede them, so the sample cannot reject them up front. Instead the walk's root range is
    /// bounded by `leastKeyAfterPrefixRegion(key_prefix)`: pagination of the widened level must stop at
    /// the end of the region rather than page through every later loose object (and must not emit them).
    EXPECT_EQ(leastKeyAfterPrefixRegion("root/year="), "root/year>");
    EXPECT_EQ(leastKeyAfterPrefixRegion("abc"), "abd");
    EXPECT_EQ(leastKeyAfterPrefixRegion("a\xff"), "b");
    EXPECT_EQ(leastKeyAfterPrefixRegion("\xff\xff"), std::nullopt);
    EXPECT_EQ(leastKeyAfterPrefixRegion(""), std::nullopt);

    auto directory_bucket = [](const std::string & prefix) { return prefix.empty() || prefix.ends_with('/'); };
    const std::string glob = "root/year=*/month=*/data_*.parquet";

    FakeS3 s3;
    s3.page_size = 7;
    s3.reject_start_after = true;
    for (int y = 0; y < 30; ++y)
        for (int m = 1; m <= 3; ++m)
            s3.add(fmt::format("root/year={:04}/month={:02}/data_000.parquet", y, m));
    for (int i = 0; i < 500; ++i)
        s3.add(fmt::format("root/z-log-{:04}", i)); /// after every `root/year=...` key
    s3.finalize();

    /// The first page under `root/` holds only (matching) `root/year=.../` groups, so the loose-object
    /// sample sees nothing and the widened walk is rightly kept.
    const auto start_prefix = chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, makeWidenedLevelSample(s3));
    ASSERT_EQ(start_prefix, "root/");

    const auto make_iterator = [&](size_t threads, std::string root_range_end)
    {
        return std::make_unique<ObjectStorageParallelListingIterator>(
            *start_prefix, threads, /* max_buffered_keys */ 128, makeListLevel(s3), makeProbeLevel(s3),
            makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ false, /* check_cancellation */ std::function<void()>{},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ false,
            std::move(root_range_end));
    };

    /// Reference: the same walk without the bound pages through (and emits) every trailing loose object.
    s3.requests.store(0);
    drain(*make_iterator(1, /* root_range_end */ {}));
    const size_t requests_without_bound = s3.requests.load();

    const auto expected = expectedUnder(s3, "root/year=");
    for (size_t threads : {1, 2, 4, 16})
    {
        s3.requests.store(0);
        auto got = drain(*make_iterator(threads, leastKeyAfterPrefixRegion("root/year=").value()));
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, expected) << "threads=" << threads; /// in particular, no `root/z-log-...` key
        /// The bound stops the root level's pagination at the end of the region: the ~500/7 pages of
        /// trailing loose objects are not fetched (not merely filtered out after fetching).
        EXPECT_LT(s3.requests.load() + 50, requests_without_bound) << "threads=" << threads;
    }
    EXPECT_EQ(s3.requests_with_start_after.load(), 0u);
}

TEST(ObjectStorageParallelListing, WidenedWalkBoundExcludesTheExactSuccessorKey)
{
    /// `WidenedWalkIsBoundedToThePrefixRegion` only covers loose objects sorting clearly after the region
    /// (`root/z-log-...`). The boundary case is the bound itself: `leastKeyAfterPrefixRegion` returns the
    /// least key *outside* the region, so it is exclusive and a real object named exactly like it
    /// (`root/year>` for `key_prefix = root/year=`) must be neither emitted nor paginated towards. With an
    /// inclusive bound that key passes the check, is buffered, and lets the root level fetch one more page
    /// before the next key finally trips the fence.
    auto directory_bucket = [](const std::string & prefix) { return prefix.empty() || prefix.ends_with('/'); };
    const std::string glob = "root/year=*/month=*/data_*.parquet";
    const std::string bound = leastKeyAfterPrefixRegion("root/year=").value();
    ASSERT_EQ(bound, "root/year>");

    const auto fill = [&](FakeS3 & s3, bool with_the_successor_key)
    {
        /// Sized so that the boundary key is the *last* entry of the second page of the `root/` level:
        /// beyond the sampled first page (which must stay all-matching, or the widening is rejected up
        /// front), and with nothing after it on its own page to trip an inclusive bound. An inclusive
        /// bound therefore buffers it and pays a third page to find out that the region is over.
        s3.page_size = 7;
        s3.reject_start_after = true;
        for (int y = 0; y < 13; ++y) /// 13 `root/year=.../` groups, so the 14th root entry is the boundary
            for (int m = 1; m <= 3; ++m)
                s3.add(fmt::format("root/year={:04}/month={:02}/data_000.parquet", y, m));
        if (with_the_successor_key)
            s3.add(bound);
        for (int i = 0; i < 200; ++i)
            s3.add(fmt::format("root/z-log-{:04}", i)); /// after every `root/year=...` key and after `bound`
        s3.finalize();
    };

    const auto walk = [&](FakeS3 & s3, size_t threads)
    {
        const auto start_prefix = chooseDelimitedListingStartPrefix(glob, "root/year=", directory_bucket, makeWidenedLevelSample(s3));
        EXPECT_EQ(start_prefix, "root/");
        s3.requests.store(0);
        auto got = drain(*std::make_unique<ObjectStorageParallelListingIterator>(
            *start_prefix, threads, /* max_buffered_keys */ 128, makeListLevel(s3), makeProbeLevel(s3),
            makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ false, /* check_cancellation */ std::function<void()>{},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ false,
            bound));
        std::sort(got.begin(), got.end());
        return got;
    };

    for (size_t threads : {1UZ, 2UZ, 4UZ, 16UZ})
    {
        /// The same layout without the boundary key: the reference for both the emitted keys and the
        /// number of requests the bounded walk is allowed to make.
        FakeS3 without_it;
        fill(without_it, /* with_the_successor_key */ false);
        const auto expected = walk(without_it, threads);
        EXPECT_EQ(expected, expectedUnder(without_it, "root/year=")) << "threads=" << threads;
        const size_t requests_without_it = without_it.requests.load();

        FakeS3 with_it;
        fill(with_it, /* with_the_successor_key */ true);
        const auto got = walk(with_it, threads);
        /// Adding a key that is out of the region changes neither the result ...
        EXPECT_EQ(got, expected) << "threads=" << threads;
        EXPECT_EQ(std::count(got.begin(), got.end(), bound), 0) << "threads=" << threads;
        /// ... nor the work: an inclusive bound would buffer it and pay one extra continuation request.
        EXPECT_LE(with_it.requests.load(), requests_without_it) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, Pruning)
{
    FakeS3 s3;
    s3.page_size = 100;
    for (int f = 0; f < 50; ++f)
        s3.add("root/keep/a" + std::to_string(f));
    for (int f = 0; f < 50; ++f)
        s3.add("root/skip/b" + std::to_string(f));
    s3.finalize();

    auto should_descend = [](const std::string & prefix) { return !prefix.contains("skip"); };
    ObjectStorageParallelListingIterator iterator("root/", 4, 1000, makeListLevel(s3), makeProbeLevel(s3), should_descend);
    auto got = drain(iterator);
    std::sort(got.begin(), got.end());
    EXPECT_EQ(got, expectedUnder(s3, "root/keep/"));
}

TEST(ObjectStorageParallelListing, MixedPrefixLooksFlatThenExposesSubdirectory)
{
    /// Regression test for a performance-contract violation of the flat keyspace split: a mixed prefix
    /// whose *first* truncated page contains only flat files (so it looks flat) but which exposes a
    /// sub-directory on a *later* page must not be keyspace-split in a way that scans that sub-tree
    /// recursively — the split must stay '/'-delimited so the sub-directory surfaces as a common prefix
    /// and `should_descend` prunes it, exactly as the plain hierarchical walk would.
    ///
    /// Here `root/` holds many `NNNNNNN.csv` files (first byte a digit, so they sort before `z`) plus a
    /// `root/zsub/` directory with its own large sub-tree. The small page size makes the first page all
    /// digit-named files (no common prefix) and truncated, so the flat split is attempted; a `should_descend`
    /// that prunes `zsub` (as the glob `root/*.csv` would) must keep the whole `zsub` sub-tree unlisted.
    FakeS3 s3;
    s3.page_size = 50;
    for (int i = 0; i < 3000; ++i)
        s3.add(fmt::format("root/{:07}.csv", i));
    for (int i = 0; i < 3000; ++i)
        s3.add(fmt::format("root/zsub/{:07}.bin", i));
    s3.finalize();

    auto should_descend = [](const std::string & prefix) { return !prefix.contains("zsub"); };

    std::vector<std::string> expected_csvs;
    for (const auto & key : s3.keys)
        if (!key.contains("zsub"))
            expected_csvs.push_back(key);
    std::sort(expected_csvs.begin(), expected_csvs.end());

    for (size_t threads : {1, 2, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), should_descend,
            /* allow_keyspace_split */ true);
        auto listed = drain(iterator);

        /// The pruned `zsub` sub-tree must never be scanned (that is the "much larger scan" the split
        /// would otherwise turn an opt-in speedup into).
        for (const auto & key : listed)
            EXPECT_FALSE(key.contains("zsub")) << "scanned pruned sub-tree: " << key << " threads=" << threads;

        /// The flat files must still all be produced exactly once.
        std::vector<std::string> csvs = listed;
        std::sort(csvs.begin(), csvs.end());
        EXPECT_EQ(csvs, expected_csvs) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, DirectoryMarkerMatchesTrailingSlashGlob)
{
    /// A "directory marker" object whose key itself ends with '/' (e.g. `root/dir/`, as created by some
    /// S3 tools). For glob `root/*/` the serial iterator returns the marker (the full regexp matches it),
    /// so the parallel walk driven by the real `makeShouldDescendPredicate` must surface it too: S3 returns
    /// `root/dir/` only as a `CommonPrefixes` entry when listing `root/`, and as a `Contents` entry when its
    /// own prefix is listed, so the predicate must descend into a common prefix that is itself a match.
    FakeS3 s3;
    s3.page_size = 100;
    s3.add("root/dir/");           /// directory-marker object that matches `root/*/`
    s3.add("root/dir/file.csv");   /// a regular file below it (does not match `root/*/`)
    s3.add("root/dir2/");          /// another matching marker
    s3.add("root/other/x.csv");    /// a sibling directory with no marker (does not match)
    s3.finalize();

    const std::string glob = "root/*/";
    const re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());

    /// What serial listing yields: every key under the prefix that the full glob regexp accepts.
    std::vector<std::string> expected;
    for (const auto & key : s3.keys)
        if (re2::RE2::FullMatch(key, matcher))
            expected.push_back(key);
    std::sort(expected.begin(), expected.end());
    ASSERT_EQ(expected, (std::vector<std::string>{"root/dir/", "root/dir2/"}));

    for (size_t threads : {1, 2, 4, 16, 64})
    {
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), makeShouldDescendPredicate(glob));
        auto listed = drain(iterator);

        /// The walk may legitimately emit extra non-matching keys (the downstream per-file matcher drops
        /// them); the invariant is that every glob-matching key is produced exactly once.
        std::vector<std::string> matched;
        for (const auto & key : listed)
            if (re2::RE2::FullMatch(key, matcher))
                matched.push_back(key);
        std::sort(matched.begin(), matched.end());
        EXPECT_EQ(matched, expected) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, DirectoryMarkerOnTruncatedPageBoundary)
{
    /// Regression test for the fake itself and for the walk over it: a directory-marker object key
    /// (`root/dir/`) landing exactly on a page boundary. The continuation token is opaque in real
    /// `ListObjectsV2`, so "the previous page ended on a common prefix" cannot be reconstructed from the
    /// marker text — `root/dir/` is simultaneously a real object key and the name of a group. With the
    /// kind encoded in the fake token, resuming after the *object* `root/dir/` must keep listing the
    /// keys below it, while resuming after the *common prefix* `root/dir/` must skip the whole group.
    /// `page_size = 1` forces every entry onto its own page, so both resume kinds are exercised.
    FakeS3 s3;
    s3.page_size = 1;
    s3.add("root/dir/");           /// directory-marker object
    s3.add("root/dir/a.csv");
    s3.add("root/dir/b.csv");
    s3.add("root/dir2/");          /// another marker, so a group boundary also lands on a page break
    s3.add("root/dir2/c.csv");
    s3.add("root/eee.csv");        /// a plain sibling file after all the groups
    s3.finalize();

    /// Listing the marker's own prefix returns the marker and its children as `Contents`; ending the
    /// first page on the object `root/dir/` must not skip `root/dir/a.csv` and `root/dir/b.csv`.
    {
        auto [objects, prefixes] = paginateSerially(s3, "root/dir/", "/");
        EXPECT_EQ(objects, (std::vector<std::string>{"root/dir/", "root/dir/a.csv", "root/dir/b.csv"}));
        EXPECT_TRUE(prefixes.empty());
    }

    /// Listing the parent groups each directory into one `CommonPrefixes` entry (the marker never shows
    /// up as `Contents` here, exactly like real S3), and a page ending on a group resumes after it.
    {
        auto [objects, prefixes] = paginateSerially(s3, "root/", "/");
        EXPECT_EQ(objects, (std::vector<std::string>{"root/eee.csv"}));
        EXPECT_EQ(prefixes, (std::vector<std::string>{"root/dir/", "root/dir2/"}));
    }

    /// The parallel walk over this maximally truncated layout must still produce every key exactly once.
    assertCompleteForAllParallelism(s3, "root/", expectedUnder(s3, "root/"));
    assertCompleteForAllParallelism(s3, "root/dir/", expectedUnder(s3, "root/dir/"));

    /// And the glob-driven walk (as in `DirectoryMarkerMatchesTrailingSlashGlob`, but under truncation)
    /// must still surface each matching marker exactly once.
    const std::string glob = "root/*/";
    const re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());
    for (size_t threads : {1, 2, 4, 16})
    {
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3), makeShouldDescendPredicate(glob));
        auto listed = drain(iterator);
        std::vector<std::string> matched;
        for (const auto & key : listed)
            if (re2::RE2::FullMatch(key, matcher))
                matched.push_back(key);
        std::sort(matched.begin(), matched.end());
        EXPECT_EQ(matched, (std::vector<std::string>{"root/dir/", "root/dir2/"})) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, TrailingSlashGlobStopsAtTheFirstPageOfEachDirectory)
{
    /// Regression: for a trailing-slash glob (`root/*/`) the walk descends one level into every matching
    /// directory only to surface its directory-marker object. The marker is a strict prefix of every other
    /// key under `root/dNNN/`, so it sorts first: once the first page of that prefix came back without it,
    /// no later page can hold a matching key. Paginating (or keyspace-splitting) the child anyway scans the
    /// whole subtree of every directory just to prove the marker is absent — on the common marker-less
    /// layout that is far more requests than the serial listing needs.
    const std::string glob = "root/*/";

    /// The predicate marks exactly the level of the markers as terminal.
    auto is_marker_only = makeIsMarkerOnlyPrefixPredicate(glob);
    EXPECT_TRUE(is_marker_only("root/dir/"));
    EXPECT_FALSE(is_marker_only("root/"));
    EXPECT_FALSE(is_marker_only("root/dir/sub/"));
    /// A glob without a trailing slash matches keys below the directories, so no directory is terminal.
    EXPECT_FALSE(makeIsMarkerOnlyPrefixPredicate("root/*/data.csv")("root/dir/"));

    constexpr size_t num_directories = 200;
    constexpr size_t files_per_directory = 20;

    FakeS3 s3;
    s3.page_size = 5;
    for (size_t d = 0; d < num_directories; ++d)
    {
        /// Only the first two directories carry a marker object; the rest model the usual layout where
        /// nothing but the files exists.
        if (d < 2)
            s3.add(fmt::format("root/d{:03}/", d));
        for (size_t f = 0; f < files_per_directory; ++f)
            s3.add(fmt::format("root/d{:03}/file_{:03}.csv", d, f));
    }
    s3.finalize();

    const re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());
    const std::vector<std::string> expected{"root/d000/", "root/d001/"};

    for (size_t threads : {1, 2, 4, 16})
    {
        s3.requests.store(0);
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 256, makeListLevel(s3), makeProbeLevel(s3),
            makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ true, /* check_cancellation */ {},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ true,
            /* root_range_end */ {},
            is_marker_only);
        auto listed = drain(iterator);

        std::vector<std::string> matched;
        for (const auto & key : listed)
        {
            if (re2::RE2::FullMatch(key, matcher))
                matched.push_back(key);
        }
        std::sort(matched.begin(), matched.end());
        EXPECT_EQ(matched, expected) << "threads=" << threads;

        /// One request per directory plus the root level's own pages — instead of one per page of every
        /// directory's files (which alone would be `num_directories * files_per_directory / page_size`).
        EXPECT_LE(s3.requests.load(), 2 * num_directories) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, TrailingSlashGlobFollowsEmptyTruncatedPages)
{
    /// Regression: `ListObjectsV2` may return a page with no entries but `IsTruncated` set and a
    /// continuation token. Such a page does not prove that the directory marker is absent, so a marker-only
    /// range must follow it until an entry (or the end of pagination) settles the question.
    const std::string glob = "root/*/";
    std::atomic<size_t> requests{0};
    auto list_level = [&](const std::string & prefix, const std::string &, const std::string &, const std::string & token)
        -> ObjectStorageListResult
    {
        requests.fetch_add(1, std::memory_order_relaxed);
        ObjectStorageListResult result;
        if (prefix == "root/")
        {
            result.common_prefixes = {"root/d/"};
        }
        else if (prefix == "root/d/" && token.empty())
        {
            result.is_truncated = true;
            result.next_continuation_token = "t1";
        }
        else if (prefix == "root/d/" && token == "t1")
        {
            result.objects.push_back(std::make_shared<RelativePathWithMetadata>("root/d/"));
            result.objects.push_back(std::make_shared<RelativePathWithMetadata>("root/d/file.csv"));
            result.is_truncated = true;
            result.next_continuation_token = "t2";
        }
        else
        {
            throw std::logic_error("unexpected listing request: " + prefix + " token " + token);
        }
        return result;
    };

    for (size_t threads : {1, 4})
    {
        requests.store(0);
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 256, list_level, list_level,
            makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ true, /* check_cancellation */ {},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ true,
            /* root_range_end */ {},
            makeIsMarkerOnlyPrefixPredicate(glob));
        EXPECT_EQ(drain(iterator), std::vector<std::string>{"root/d/"}) << "threads=" << threads;
        /// The root level, the empty truncated page, and the page settling the marker; the marker's page
        /// is not paginated further even though it is truncated.
        EXPECT_EQ(requests.load(), 3) << "threads=" << threads;
    }
}

namespace
{

/// Lists `root/` for `glob` at several parallelism levels, asserting that the glob matches exactly
/// `expected` and that the listing takes at most `max_requests` requests, of which at most
/// `max_recursive_requests` drop the '/' delimiter.
void assertGlobListing(
    FakeS3 & s3,
    const std::string & glob,
    const std::vector<std::string> & expected,
    size_t max_requests,
    size_t max_recursive_requests,
    std::function<bool(const std::string &)> should_descend = {})
{
    const re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
    ASSERT_TRUE(matcher.ok());
    for (size_t threads : {1, 2, 4, 16})
    {
        s3.requests.store(0);
        s3.requests_with_empty_delimiter.store(0);
        ObjectStorageParallelListingIterator iterator(
            "root/", threads, /* max_buffered_keys */ 4096, makeListLevel(s3), makeProbeLevel(s3),
            should_descend ? should_descend : makeShouldDescendPredicate(glob),
            /* allow_keyspace_split */ true, /* check_cancellation */ {},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ true,
            /* root_range_end */ {},
            makeIsMarkerOnlyPrefixPredicate(glob));
        auto listed = drain(iterator);

        std::vector<std::string> matched;
        for (const auto & key : listed)
        {
            if (re2::RE2::FullMatch(key, matcher))
                matched.push_back(key);
        }
        /// Sorting keeps duplicates, so this also checks that every key is listed exactly once.
        std::sort(matched.begin(), matched.end());
        EXPECT_EQ(matched, expected) << "threads=" << threads;
        EXPECT_LE(s3.requests.load(), max_requests) << "threads=" << threads;
        EXPECT_LE(s3.requests_with_empty_delimiter.load(), max_recursive_requests) << "threads=" << threads;
    }
}

}

TEST(ObjectStorageParallelListing, SparseDirectoriesAreListedRecursively)
{
    /// Regression: a sparse partitioned layout, one file per directory, which the glob does not prune.
    /// Descending into every directory takes one request per directory (10010 requests here), while the
    /// serial recursive listing takes one request per page (10). The walk must notice that the directories
    /// are sparse and list them recursively.
    constexpr size_t num_directories = 10000;
    FakeS3 s3;
    s3.page_size = 1000;
    std::vector<std::string> expected;
    for (size_t d = 0; d < num_directories; ++d)
        expected.push_back(fmt::format("root/p={:05}/data.csv", d));
    s3.keys = expected;
    s3.finalize();

    /// The first delimited page, the 10 recursive pages and one keyspace-split probe.
    assertGlobListing(s3, "root/p=*/data.csv", expected, /* max_requests */ 15, /* max_recursive_requests */ 12);
}

TEST(ObjectStorageParallelListing, SparseDirectoriesOfTrailingSlashGlobAreListedRecursively)
{
    /// The same for a trailing-slash glob, which matches the directory markers: every directory is listed
    /// for only one page, but that is still one request per directory.
    constexpr size_t num_directories = 5000;
    FakeS3 s3;
    s3.page_size = 1000;
    std::vector<std::string> expected;
    for (size_t d = 0; d < num_directories; ++d)
    {
        expected.push_back(fmt::format("root/d{:05}/", d));
        s3.add(fmt::format("root/d{:05}/", d));
        s3.add(fmt::format("root/d{:05}/data.csv", d));
    }
    s3.finalize();

    /// The first delimited page, the 10 recursive pages and one keyspace-split probe.
    assertGlobListing(s3, "root/*/", expected, /* max_requests */ 15, /* max_recursive_requests */ 12);
}

TEST(ObjectStorageParallelListing, FewValuesPerPartitionLevelAreListedRecursively)
{
    /// Regression: a partitioned layout with only a few values per level and small leaf directories, which
    /// the glob does not prune. The whole tree fits in one recursive page, while descending into every
    /// directory takes one request per directory (1 + 2 + 16 + 64 = 83 requests here). The walk must probe
    /// the recursive listing even though no level has many sub-directories.
    FakeS3 s3;
    s3.page_size = 1000;
    std::vector<std::string> expected;
    for (const auto * type : {"fixed", "mobile"})
        for (size_t year = 2019; year < 2027; ++year)
            for (size_t quarter = 1; quarter <= 4; ++quarter)
                expected.push_back(fmt::format("root/type={}/year={}/quarter={}/data.parquet", type, year, quarter));
    s3.keys = expected;
    s3.finalize();
    std::sort(expected.begin(), expected.end());

    /// The first delimited page and the recursive page.
    assertGlobListing(s3, "root/type=*/year=*/quarter=*/*.parquet", expected, /* max_requests */ 2, /* max_recursive_requests */ 1);
}

TEST(ObjectStorageParallelListing, SmallSubtreesBelowFewValuesAreListedRecursively)
{
    /// The same when the whole tree does not fit in one recursive page, but every subtree of the first
    /// level does: 11 years of 12 months of 26 files each. The recursive probe of the root spans too few
    /// directories to pay off, so the walk descends into the years, and each year is then listed with one
    /// recursive page instead of one request per month (1 + 11 + 132 = 144 requests).
    FakeS3 s3;
    s3.page_size = 1000;
    std::vector<std::string> expected;
    for (size_t year = 2016; year < 2027; ++year)
        for (size_t month = 1; month <= 12; ++month)
            for (size_t file = 0; file < 26; ++file)
                expected.push_back(fmt::format("root/year={}/month={:02}/{:02}.csv", year, month, file));
    s3.keys = expected;
    s3.finalize();
    std::sort(expected.begin(), expected.end());

    /// The delimited page and the failed recursive probe of the root, then the same two requests per year.
    assertGlobListing(s3, "root/year=*/month=*/*.csv", expected, /* max_requests */ 24, /* max_recursive_requests */ 12);
}

TEST(ObjectStorageParallelListing, DenseDirectoriesKeepDelimitedWalk)
{
    /// Directories with many files each: a recursive page spans a single directory, so listing them
    /// recursively saves nothing and only loses the parallelism. The walk lists one recursive page as a
    /// probe and keeps descending into the directories.
    constexpr size_t num_directories = 20;
    constexpr size_t files_per_directory = 2500;
    FakeS3 s3;
    s3.page_size = 1000;
    std::vector<std::string> expected;
    for (size_t d = 0; d < num_directories; ++d)
        for (size_t f = 0; f < files_per_directory; ++f)
            expected.push_back(fmt::format("root/d{:02}/{}.csv", d, hexName(d * files_per_directory + f)));
    s3.keys = expected;
    s3.finalize();
    std::sort(expected.begin(), expected.end());

    /// Each directory is keyspace-split (its slices paginated in parallel): about 14 requests per directory,
    /// plus the root page. The only request without the delimiter is the probe.
    assertGlobListing(s3, "root/*/*.csv", expected, /* max_requests */ 320, /* max_recursive_requests */ 1);
}

TEST(ObjectStorageParallelListing, PrunedSparseDirectoriesKeepDelimitedWalk)
{
    /// A recursive listing would scan the pruned directories too, so a page on which the glob prunes
    /// anything is never listed recursively.
    constexpr size_t num_directories = 2000;
    FakeS3 s3;
    s3.page_size = 1000;
    std::vector<std::string> expected;
    for (size_t d = 0; d < num_directories; ++d)
    {
        s3.add(fmt::format("root/d{:04}/data.csv", d));
        if (d % 2 == 0)
            expected.push_back(fmt::format("root/d{:04}/data.csv", d));
    }
    s3.finalize();

    auto should_descend = [](const std::string & prefix)
    {
        /// Only the directories with an even number, plus the root itself.
        return prefix == "root/" || (prefix.size() >= 2 && (prefix[prefix.size() - 2] - '0') % 2 == 0);
    };
    assertGlobListing(
        s3, "root/*/data.csv", expected, /* max_requests */ num_directories, /* max_recursive_requests */ 0, should_descend);
}

/// Lists `root_prefix` the way `GlobIterator` does it for a walk that starts from the glob's fixed prefix:
/// the listing may start as the serial one does (`start_as_serial_listing`).
struct SerialStartListing
{
    std::string root_prefix = "root/";
    size_t threads = 4;
    bool start_as_serial_listing = true;
    bool allow_recursive_listing = true;
    bool listing_is_ordered = true;
    std::string root_range_end{};
    std::function<bool(const std::string &)> should_descend = descendAll;
    std::function<bool(const std::string &)> is_marker_only_prefix{};

    std::unique_ptr<ObjectStorageParallelListingIterator> makeIterator(FakeS3 & s3) const
    {
        s3.requests.store(0);
        s3.requests_with_empty_delimiter.store(0);
        return std::make_unique<ObjectStorageParallelListingIterator>(
            root_prefix, threads, /* max_buffered_keys */ 4096, makeListLevel(s3), makeProbeLevel(s3), should_descend,
            /* allow_keyspace_split */ listing_is_ordered, /* check_cancellation */ std::function<void()>{},
            /* max_pending_range_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
            /* max_buffered_object_bytes */ ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
            /* allow_start_after */ listing_is_ordered,
            root_range_end,
            is_marker_only_prefix,
            /* max_page_bytes_bound */ 0,
            listing_is_ordered,
            allow_recursive_listing,
            start_as_serial_listing);
    }

    std::vector<std::string> list(FakeS3 & s3) const
    {
        auto iterator = makeIterator(s3);
        return drain(*iterator);
    }
};

TEST(ObjectStorageParallelListing, ListingOfOnePageTakesOneRequest)
{
    /// A deep layout with a single populated branch: the walk has to discover one level per request, one
    /// after another, with nothing to run in parallel, while the serial listing takes one request. With
    /// `start_as_serial_listing` the listing starts with that request and never walks.
    FakeS3 s3;
    s3.page_size = 1000;
    s3.add("root/year=2026/month=12/day=01/data.csv");
    s3.finalize();
    const auto expected = expectedUnder(s3, "root/");

    for (size_t threads : {1, 2, 16})
    {
        SerialStartListing listing{.threads = threads};
        EXPECT_EQ(listing.list(s3), expected);
        EXPECT_EQ(s3.requests.load(), 1u) << "threads=" << threads;
        EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 1u) << "threads=" << threads;

        /// Without it, every level is a request.
        listing.start_as_serial_listing = false;
        EXPECT_EQ(listing.list(s3), expected);
        EXPECT_EQ(s3.requests.load(), 4u) << "threads=" << threads;
        EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 0u) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, ListingOfOnePageKeepsTheOrderOfTheSerialListing)
{
    /// The walk emits loose objects of a level before the keys of its sub-"directories", and the
    /// sub-"directories" in the order the workers get to them. A listing that fits in one page is emitted
    /// as the storage returned it, which is the order of the serial listing. A page that is exactly full
    /// is still the whole listing.
    FakeS3 s3;
    s3.page_size = 1000;
    for (size_t d = 0; d < 33; ++d)
        for (size_t f = 0; f < 30; ++f)
            s3.add(fmt::format("root/d{:02}/{:02}.csv", d, f));
    for (size_t f = 0; f < 10; ++f)
        s3.add(fmt::format("root/loose-{}.csv", f));
    s3.finalize();
    const auto expected = expectedUnder(s3, "root/");
    ASSERT_EQ(expected.size(), s3.page_size);
    ASSERT_EQ(paginateSerially(s3, "root/", /* delimiter */ "").first, expected);

    for (size_t threads : {1, 2, 4, 16, 64})
    {
        /// Not sorted: the order is a part of the check.
        EXPECT_EQ(SerialStartListing{.threads = threads}.list(s3), expected) << "threads=" << threads;
        EXPECT_EQ(s3.requests.load(), 1u) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, EmptyListingTakesOneRequest)
{
    FakeS3 s3;
    s3.add("other/data.csv");
    s3.finalize();

    EXPECT_TRUE(SerialStartListing{.threads = 16}.list(s3).empty());
    EXPECT_EQ(s3.requests.load(), 1u);
}

TEST(ObjectStorageParallelListing, ListingOfTwoPagesIsTheSerialOne)
{
    /// A listing of two pages is left to the serial listing as well, whatever the layout: the walk would
    /// begin with a request for every "directory" level of the last key of the first page, and in a small
    /// listing most of them find nothing.
    auto fill_sparse = [](FakeS3 & s3)
    {
        /// One file per "directory", and a page smaller than the number of "directories" that marks a
        /// layout as sparse.
        s3.page_size = 2;
        for (size_t d = 0; d < 3; ++d)
            s3.add(fmt::format("root/p={}/data.csv", d));
    };
    auto fill_one_deep_branch = [](FakeS3 & s3)
    {
        /// The walk would list the rest of the "directory" of the files and find nothing after it on the
        /// three levels above.
        s3.page_size = 1000;
        for (size_t f = 0; f < 1001; ++f)
            s3.add(fmt::format("root/year=2026/month=12/day=01/{:04}.csv", f));
    };
    auto fill_flat = [](FakeS3 & s3)
    {
        s3.page_size = 1000;
        for (size_t f = 0; f < 2000; ++f)
            s3.add(fmt::format("root/a{:04}.csv", f));
    };

    for (const auto & fill : std::vector<std::function<void(FakeS3 &)>>{fill_sparse, fill_one_deep_branch, fill_flat})
    {
        FakeS3 s3;
        fill(s3);
        s3.finalize();
        const auto expected = expectedUnder(s3, "root/");
        ASSERT_GT(expected.size(), s3.page_size);
        ASSERT_LE(expected.size(), 2 * s3.page_size);

        for (size_t threads : {1, 4, 16})
        {
            /// Not sorted: the order is the one of the serial listing.
            EXPECT_EQ(SerialStartListing{.threads = threads}.list(s3), expected) << "threads=" << threads;
            EXPECT_EQ(s3.requests.load(), 2u) << "threads=" << threads;
            EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 2u) << "threads=" << threads;
        }
    }
}

TEST(ObjectStorageParallelListing, SerialPagesAreTheBeginningOfTheListing)
{
    /// A flat listing of three pages whose keys share their first byte (so a keyspace split cannot help):
    /// the serial listing takes three requests. The two serial pages are not listed again by the walk,
    /// which goes on from their last key, so the parallel listing takes three requests as well. Its first
    /// batch is the first page of the serial listing: the reader does not wait for the walk.
    for (const auto & [num_keys, page_size] : std::vector<std::pair<size_t, size_t>>{{5, 2}, {2001, 1000}, {3000, 1000}})
    {
        FakeS3 s3;
        s3.page_size = page_size;
        for (size_t i = 0; i < num_keys; ++i)
            s3.add(fmt::format("root/a{:04}.csv", i));
        s3.finalize();
        const auto expected = expectedUnder(s3, "root/");

        for (size_t threads : {1, 4, 16})
        {
            auto iterator = SerialStartListing{.threads = threads}.makeIterator(s3);
            auto first_batch = iterator->getCurrentBatchAndScheduleNext();
            ASSERT_TRUE(first_batch.has_value());
            std::vector<std::string> listed;
            for (const auto & object : *first_batch)
                listed.push_back(object->relative_path);
            EXPECT_EQ(listed, std::vector<std::string>(expected.begin(), expected.begin() + page_size)) << "threads=" << threads;

            for (const auto & key : drain(*iterator))
                listed.push_back(key);
            /// Not sorted: a single range follows the serial pages, so the order is the one of the keys.
            EXPECT_EQ(listed, expected) << "threads=" << threads;
            EXPECT_EQ(s3.requests.load(), 3u) << "keys=" << num_keys << " threads=" << threads;
        }
    }
}

TEST(ObjectStorageParallelListing, SparseDirectoriesAfterSerialPagesAreListedRecursively)
{
    /// One file per "directory", none of them pruned: the serial listing takes one request per page, while
    /// a walk that goes on after the serial pages would take one request per remaining "directory" (500
    /// here). The last serial page shows that the "directories" are sparse, so the listing goes on
    /// recursively, and takes the three requests of the serial listing.
    constexpr size_t num_directories = 2500;
    FakeS3 s3;
    s3.page_size = 1000;
    std::vector<std::string> expected;
    for (size_t d = 0; d < num_directories; ++d)
        expected.push_back(fmt::format("root/p=a{:04}/data.csv", d));
    s3.keys = expected;
    s3.finalize();

    for (size_t threads : {1, 4, 16})
    {
        auto listed = SerialStartListing{.threads = threads, .should_descend = makeShouldDescendPredicate("root/p=*/data.csv")}.list(s3);
        /// Not sorted: the listing is the serial one.
        EXPECT_EQ(listed, expected) << "threads=" << threads;
        EXPECT_EQ(s3.requests.load(), 3u) << "threads=" << threads;
    }

    /// The same when the glob prunes some of the "directories" of the serial pages: the walk must skip
    /// them, so it does not go on recursively, and the keys that the glob matches are still listed
    /// exactly once.
    const std::string selective_glob = "root/p=a?{0..4}?{0..4}/data.csv";
    const re2::RE2 matcher(makeRegexpPatternFromGlobs(selective_glob));
    ASSERT_TRUE(matcher.ok());
    std::vector<std::string> expected_matched;
    for (const auto & key : expected)
        if (re2::RE2::FullMatch(key, matcher))
            expected_matched.push_back(key);
    ASSERT_FALSE(expected_matched.empty());
    ASSERT_LT(expected_matched.size(), expected.size());
    for (size_t threads : {1, 4, 16})
    {
        std::vector<std::string> matched;
        for (const auto & key : SerialStartListing{.threads = threads, .should_descend = makeShouldDescendPredicate(selective_glob)}.list(s3))
            if (re2::RE2::FullMatch(key, matcher))
                matched.push_back(key);
        std::sort(matched.begin(), matched.end());
        EXPECT_EQ(matched, expected_matched) << "threads=" << threads;
    }
}

TEST(ObjectStorageParallelListing, SparseDirectoriesAfterDenseOneAreListedRecursively)
{
    /// The serial pages lie inside one big "directory", so they do not show that the ones after it are
    /// sparse. The range that resumes the root after that "directory" probes the recursive listing as a
    /// fresh range does, instead of listing every remaining "directory" with a request of its own (1500
    /// here). The recursive listing starts after the subtree of the big "directory", whose common prefix
    /// the range resumes after, and the object named as the successor of that prefix (`root/p=a00000`)
    /// is not lost.
    for (const bool start_after_excludes_common_prefixes : {true, false})
    {
        FakeS3 s3;
        s3.start_after_excludes_common_prefixes = start_after_excludes_common_prefixes;
        s3.page_size = 1000;
        for (size_t f = 0; f < 2500; ++f)
            s3.add(fmt::format("root/p=a0000/{:04}.csv", f));
        s3.add("root/p=a00000");
        for (size_t d = 1; d <= 1500; ++d)
            s3.add(fmt::format("root/p=a{:04}/data.csv", d));
        s3.finalize();
        const auto expected = expectedUnder(s3, "root/");
        ASSERT_EQ(expected.size(), 4001u);

        for (size_t threads : {1, 4, 16})
        {
            auto listed = SerialStartListing{.threads = threads}.list(s3);
            /// Sorting keeps duplicates, so this also checks that every key is listed exactly once.
            std::sort(listed.begin(), listed.end());
            EXPECT_EQ(listed, expected) << "threads=" << threads << " strict=" << start_after_excludes_common_prefixes;
            /// The serial pages, the rest of the big "directory", the delimited page and the recursive
            /// pages of the root after it, and the probes of the keyspace splits.
            EXPECT_LE(s3.requests.load(), 10u) << "threads=" << threads << " strict=" << start_after_excludes_common_prefixes;
        }
    }
}

/// A tree with names that sort around '/' ('.' and '-' sort before it, '0' and letters after it), objects
/// named as "directories" are, objects named as the successor of a "directory" prefix (`a0` next to `a/`),
/// directory markers, and "directories" nested up to four levels.
void fillTreeWithNamesAroundSlash(FakeS3 & s3)
{
    static const std::vector<std::string> names{"a", "a-", "a.", "a0", "ab", "b", "year=2020", "year=2021", "z"};
    static const std::vector<std::string> files{"a", "a.csv", "a0", "data.csv", "z.csv"};
    for (size_t i = 0; i < 900; ++i)
    {
        uint64_t h = splitMix64(i);
        std::string key = "root/";
        const size_t depth = h % 5;
        h /= 5;
        for (size_t level = 0; level < depth; ++level)
        {
            key += names[h % names.size()] + "/";
            h /= names.size();
        }
        /// One key out of eight is the marker of its "directory".
        if (depth == 0 || h % 8 != 0)
            key += files[(h / 8) % files.size()];
        s3.add(std::move(key));
    }
    s3.finalize();
}

TEST(ObjectStorageParallelListing, WalkAfterSerialPagesListsEveryKeyOnce)
{
    /// The serial pages end at an arbitrary key: in the root, deep in the tree, on a directory marker, or
    /// right before a "directory" named as the last key is. The ranges that follow them must cover every
    /// other key exactly once, whether the storage skips a common prefix equal to `StartAfter` (as S3
    /// does) or returns it again, and for a root prefix that ends in the middle of a name.
    for (const bool start_after_excludes_common_prefixes : {true, false})
    {
        FakeS3 s3;
        s3.start_after_excludes_common_prefixes = start_after_excludes_common_prefixes;
        fillTreeWithNamesAroundSlash(s3);

        for (const std::string root_prefix : {"root/", "root/a", "root/year=", "root/a/a"})
        {
            const auto expected = expectedUnder(s3, root_prefix);
            ASSERT_GT(expected.size(), 20u);
            for (size_t page_size = 1; page_size <= 40; ++page_size)
            {
                s3.page_size = page_size;
                for (size_t threads : {1, 4, 16})
                {
                    auto listed = SerialStartListing{.root_prefix = root_prefix, .threads = threads}.list(s3);
                    /// Sorting keeps duplicates, so this also checks that every key is listed exactly once.
                    std::sort(listed.begin(), listed.end());
                    EXPECT_EQ(listed, expected)
                        << "root=" << root_prefix << " page_size=" << page_size << " threads=" << threads
                        << " strict=" << start_after_excludes_common_prefixes;
                }
            }
        }
    }
}

TEST(ObjectStorageParallelListing, WalkAfterSerialPagesKeepsPruning)
{
    /// The same with a glob: a "directory" on the path of the last key of the serial pages that the glob
    /// does not match is not listed any further, and neither is one that is listed only for its marker
    /// (a trailing-slash glob). The keys the glob matches are listed exactly once.
    for (const bool start_after_excludes_common_prefixes : {true, false})
    {
        FakeS3 s3;
        s3.start_after_excludes_common_prefixes = start_after_excludes_common_prefixes;
        fillTreeWithNamesAroundSlash(s3);

        for (const std::string glob : {"root/*/*.csv", "root/a*/b/*", "root/year=*/*/data.csv", "root/*/", "root/*/*/", "root/a/*/z/*"})
        {
            const re2::RE2 matcher(makeRegexpPatternFromGlobs(glob));
            ASSERT_TRUE(matcher.ok());
            std::vector<std::string> expected;
            for (const auto & key : s3.keys)
                if (re2::RE2::FullMatch(key, matcher))
                    expected.push_back(key);
            ASSERT_FALSE(expected.empty()) << glob;

            for (size_t page_size : {1, 2, 3, 5, 8, 13, 21, 34, 55, 144})
            {
                s3.page_size = page_size;
                for (size_t threads : {1, 4, 16})
                {
                    SerialStartListing listing{
                        .threads = threads,
                        .should_descend = makeShouldDescendPredicate(glob),
                        .is_marker_only_prefix = makeIsMarkerOnlyPrefixPredicate(glob)};
                    std::vector<std::string> matched;
                    for (const auto & key : listing.list(s3))
                        if (re2::RE2::FullMatch(key, matcher))
                            matched.push_back(key);
                    std::sort(matched.begin(), matched.end());
                    EXPECT_EQ(matched, expected)
                        << "glob=" << glob << " page_size=" << page_size << " threads=" << threads
                        << " strict=" << start_after_excludes_common_prefixes;
                }
            }
        }
    }

    /// The walk does not request the "directories" that the glob does not match: the serial pages end
    /// inside `root/c/`, which is one of them, so nothing more of it is listed, and after it only the root
    /// and `root/e/` are.
    FakeS3 s3;
    s3.page_size = 4;
    for (const auto * directory : {"a", "b", "c", "d", "e"})
        for (size_t f = 0; f < 3; ++f)
            s3.add(fmt::format("root/{}/{}.csv", directory, f));
    s3.finalize();
    const std::string glob = "root/{a,e}/*.csv";
    SerialStartListing listing{.threads = 1, .should_descend = makeShouldDescendPredicate(glob)};
    auto listed = listing.list(s3);
    std::sort(listed.begin(), listed.end());
    /// The serial pages (all of `root/a/` and `root/b/`, two keys of `root/c/`) and `root/e/`.
    const std::vector<std::string> expected{
        "root/a/0.csv", "root/a/1.csv", "root/a/2.csv", "root/b/0.csv", "root/b/1.csv", "root/b/2.csv",
        "root/c/0.csv", "root/c/1.csv", "root/e/0.csv", "root/e/1.csv", "root/e/2.csv"};
    EXPECT_EQ(listed, expected);
    /// The two serial pages, the rest of the root, and `root/e/`.
    EXPECT_EQ(s3.requests.load(), 4u);
}

TEST(ObjectStorageParallelListing, TokenAfterStartAfterThatNamesNoKeyIsNotFollowed)
{
    /// A storage that gives a wrong continuation token in answer to a `StartAfter` that names no key (see
    /// `token_after_missing_start_after_skips_entry`). The ranges of the walk start after such keys all the
    /// time: a boundary of a keyspace split, a common prefix, the successor of one. They go on after the
    /// last entry of every page instead of following the token, so no key is lost.

    /// The fake does lose a key for a client that follows the token.
    {
        FakeS3 s3;
        s3.token_after_missing_start_after_skips_entry = true;
        s3.page_size = 2;
        for (const auto * name : {"a", "b", "c", "d", "e"})
            s3.add(fmt::format("root/{}", name));
        s3.finalize();
        auto first_page = s3.list("root/", "", "root/0", "");
        ASSERT_TRUE(first_page.is_truncated);
        auto second_page = s3.list("root/", "", "", first_page.next_continuation_token);
        ASSERT_FALSE(second_page.objects.empty());
        EXPECT_EQ(second_page.objects.front()->relative_path, "root/d");
    }

    /// A dense "directory" followed by sparse siblings: the serial pages end inside the dense one, and the
    /// range that resumes the root after it probes the recursive listing after the successor of its prefix,
    /// `root/aaa0`, which names no key.
    auto fill_dense_then_sparse = [](FakeS3 & s3)
    {
        s3.page_size = 8;
        for (size_t f = 0; f < 17; ++f)
            s3.add(fmt::format("root/aaa/data{:04}.csv", f));
        for (size_t d = 0; d < 17; ++d)
            s3.add(fmt::format("root/aaa{:04}/data.csv", d));
    };
    /// A flat "directory" with uniformly distributed names: it is keyspace-split at boundaries that name
    /// no key, and every slice takes several pages.
    auto fill_flat = [](FakeS3 & s3)
    {
        s3.page_size = 8;
        for (size_t f = 0; f < 3000; ++f)
            s3.add("root/" + hexName(f) + ".csv");
    };
    /// A level of many "directories": its pages end with common prefixes, which name no key either.
    auto fill_wide = [](FakeS3 & s3)
    {
        s3.page_size = 8;
        for (size_t d = 0; d < 300; ++d)
            for (size_t f = 0; f < 20; ++f)
                s3.add(fmt::format("root/d{:03}/{:02}.csv", d, f));
    };

    for (const auto & fill : std::vector<std::function<void(FakeS3 &)>>{fill_dense_then_sparse, fill_flat, fill_wide})
    {
        for (const bool start_after_excludes_common_prefixes : {true, false})
        {
            FakeS3 s3;
            s3.token_after_missing_start_after_skips_entry = true;
            s3.start_after_excludes_common_prefixes = start_after_excludes_common_prefixes;
            fill(s3);
            s3.finalize();
            const auto expected = expectedUnder(s3, "root/");

            for (const bool start_as_serial_listing : {true, false})
            {
                for (size_t threads : {1, 4, 16})
                {
                    auto listed = SerialStartListing{.threads = threads, .start_as_serial_listing = start_as_serial_listing}.list(s3);
                    /// Sorting keeps duplicates, so this also checks that every key is listed exactly once.
                    std::sort(listed.begin(), listed.end());
                    EXPECT_EQ(listed, expected)
                        << "keys=" << expected.size() << " threads=" << threads << " serial_start=" << start_as_serial_listing
                        << " strict=" << start_after_excludes_common_prefixes;
                }
            }
        }
    }

    /// The same over the tree with names that sort around '/', for every small page size. Except for pages
    /// of one entry on a storage that returns the common prefix that a request starts after again: such a
    /// page holds nothing but that common prefix, so there is no entry to go on after, and the token has
    /// to be followed. (MinIO does not return it again.)
    for (const bool start_after_excludes_common_prefixes : {true, false})
    {
        FakeS3 s3;
        s3.token_after_missing_start_after_skips_entry = true;
        s3.start_after_excludes_common_prefixes = start_after_excludes_common_prefixes;
        fillTreeWithNamesAroundSlash(s3);
        const auto expected = expectedUnder(s3, "root/");
        for (size_t page_size = start_after_excludes_common_prefixes ? 1 : 2; page_size <= 40; ++page_size)
        {
            s3.page_size = page_size;
            for (size_t threads : {1, 16})
            {
                auto listed = SerialStartListing{.threads = threads}.list(s3);
                std::sort(listed.begin(), listed.end());
                EXPECT_EQ(listed, expected)
                    << "page_size=" << page_size << " threads=" << threads << " strict=" << start_after_excludes_common_prefixes;
            }
        }
    }
}

TEST(ObjectStorageParallelListing, SerialStartIsNotUsedWhereRecursiveListingIsNot)
{
    /// The listing does not start as the serial one if it must not be recursive (a `_tags` scan fetches
    /// the tags of every listed object), on an unordered storage, and for a bounded root range, whose
    /// prefix is wider than the keys of interest. A single populated branch, so that the walk has no reason
    /// to probe a recursive listing by itself.
    FakeS3 s3;
    s3.page_size = 1000;
    s3.add("root/year=2026/month=12/day=01/data.csv");
    s3.finalize();
    const auto expected = expectedUnder(s3, "root/");

    EXPECT_EQ(SerialStartListing{.allow_recursive_listing = false}.list(s3), expected);
    EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 0u);
    EXPECT_EQ(s3.requests.load(), 4u);

    EXPECT_EQ(SerialStartListing{.root_range_end = "root/z"}.list(s3), expected);
    EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 0u);
    EXPECT_EQ(s3.requests.load(), 4u);

    s3.reject_start_after = true;
    s3.unordered = true;
    EXPECT_EQ(SerialStartListing{.listing_is_ordered = false}.list(s3), expected);
    EXPECT_EQ(s3.requests_with_empty_delimiter.load(), 0u);
    EXPECT_EQ(s3.requests.load(), 4u);
}

TEST(ObjectStorageParallelListing, ExceptionPropagates)
{
    auto list_level = [](const std::string & prefix, const std::string &, const std::string &, const std::string &) -> ObjectStorageListResult
    {
        if (prefix == "root/")
        {
            ObjectStorageListResult result;
            result.common_prefixes = {"root/bad/"};
            return result;
        }
        throw std::runtime_error("listing failed");
    };

    /// No flat split happens here, so the probe callback is never invoked; reuse `list_level` for it.
    ObjectStorageParallelListingIterator iterator("root/", 4, 1000, list_level, list_level, descendAll);
    EXPECT_THROW(drain(iterator), std::runtime_error);
}

TEST(ObjectStorageParallelListing, EmptyResult)
{
    FakeS3 s3;
    s3.finalize();
    ObjectStorageParallelListingIterator iterator("nothing/", 4, 1000, makeListLevel(s3), makeProbeLevel(s3), descendAll);
    EXPECT_TRUE(drain(iterator).empty());
}

TEST(ObjectStorageParallelListing, WorkersStartOnDemandNotEagerly)
{
    /// Regression test: a large `s3_list_object_parallelism` must not reserve the whole clamped worker
    /// count up front. Because the pool is backed by the global thread pool, eagerly scheduling
    /// `num_threads` workers for a listing that needs far fewer would let a single glob iterator grab (and
    /// idle) that many global-pool threads — enough to starve the server. Workers must be started on
    /// demand instead, so a listing with no fan-out runs on a single worker regardless of the requested
    /// parallelism.
    ///
    /// Here the root listing blocks and never returns (so it never discovers a sub-directory to fan out
    /// into): the single root worker parks inside it, and no further range ever appears. On-demand
    /// spawning schedules exactly one worker; the old eager code scheduled `num_threads` of them. We
    /// observe this via the pool's "scheduled jobs" metric, which is bumped synchronously as each worker
    /// is scheduled and only cleared when the worker finishes — and here no worker finishes before the
    /// listing is released.
    std::promise<void> worker_running;      /// fulfilled once the root worker is inside `list_level`
    std::atomic<bool> running_signaled{false};
    std::promise<void> release_listing;     /// fulfilled to let the (simulated) listing request return
    auto release_future = release_listing.get_future().share();

    auto list_level = [&](const std::string &, const std::string &, const std::string &, const std::string &) -> ObjectStorageListResult
    {
        if (!running_signaled.exchange(true))
            worker_running.set_value();
        release_future.wait();
        return {};
    };

    constexpr size_t num_threads = 64;
    const auto scheduled_before = CurrentMetrics::get(CurrentMetrics::ObjectStorageParallelListingThreadsScheduled);

    ObjectStorageParallelListingIterator iterator(
        "root/", num_threads, /* max_buffered_keys */ 256, list_level, list_level, descendAll);

    /// Drive the iterator from a separate thread: draining blocks until the (stalled) listing produces a
    /// batch or finishes.
    std::thread consumer([&] { drain(iterator); });

    /// Deterministic wait (no sleep): once the single worker is parked inside the blocked `list_level`,
    /// its own scheduling is already reflected in the metric and — since nothing fans out — no other
    /// worker is ever scheduled, so the count is stable at one.
    worker_running.get_future().wait();
    EXPECT_EQ(
        CurrentMetrics::get(CurrentMetrics::ObjectStorageParallelListingThreadsScheduled) - scheduled_before, 1)
        << "expected a single on-demand worker for a no-fan-out listing, not the full num_threads="
        << num_threads;

    /// Let the stalled request return so the walk finishes and the consumer thread unblocks.
    release_listing.set_value();
    consumer.join();
}

TEST(ObjectStorageParallelListing, CancellationUnblocksBlockedConsumer)
{
    /// Regression test for the `Hung check` deadlock: while the producers make no progress (a stalled
    /// listing request) the consumer must not block forever — `check_cancellation` is polled and, once it
    /// throws, the wait is interrupted and the exception propagates. Without the fix the consumer would
    /// wait indefinitely (nothing buffered, not finished, not stopped), ignoring query cancellation.
    std::promise<void> entered_listing;     /// fulfilled when the (simulated) listing request starts
    std::atomic<bool> entered_done{false};
    std::promise<void> release_listing;     /// fulfilled to let the (simulated) listing request return
    auto release_future = release_listing.get_future().share();

    auto list_level = [&](const std::string &, const std::string &, const std::string &, const std::string &) -> ObjectStorageListResult
    {
        if (!entered_done.exchange(true))
            entered_listing.set_value();
        /// Simulate a `ListObjectsV2` that stalls and does not return until released, so the consumer is
        /// forced to wait with nothing buffered and the walk not finished.
        release_future.wait();
        return {};
    };

    std::atomic<bool> cancelled{false};
    std::function<void()> check_cancellation = [&]
    {
        if (cancelled.load())
            throw std::runtime_error("query cancelled");
    };

    ObjectStorageParallelListingIterator iterator(
        "root/", 4, /* max_buffered_keys */ 256, list_level, list_level, descendAll,
        /* allow_keyspace_split */ true, std::move(check_cancellation));

    /// Cancel only once a worker is actually parked inside the stalled listing request.
    std::thread canceller([&]
    {
        entered_listing.get_future().wait();
        cancelled.store(true);
    });

    EXPECT_THROW(drain(iterator), std::runtime_error);

    canceller.join();
    /// Let the stalled request return so the iterator can be destroyed without blocking on the worker.
    release_listing.set_value();
}

TEST(ObjectStorageParallelListing, GetCurrentBatchReturnsWithoutWaitingForNextBatch)
{
    /// Regression test: `getCurrentBatchAndScheduleNext` must return the current batch immediately and let
    /// the workers keep filling the next one in the background, rather than blocking on the next batch
    /// before returning the current one. The batching API is how the consumer
    /// (`StorageObjectStorageSource::GlobIterator`) overlaps listing with reading files; if the first batch
    /// were withheld until the next batch is produced, a glob whose first page is followed by a large pruned
    /// subtree would make the first file read wait for the whole remaining walk, re-serializing listing and
    /// reading and erasing the speedup this iterator adds.
    ///
    /// Here `root/` yields a first batch of leaf objects plus one sub-directory `root/sub/` whose listing
    /// stalls until released. The first `getCurrentBatchAndScheduleNext` must return the `root/` leaves
    /// while `root/sub/` is still stalled; the old eager code blocked here until `root/sub/` produced a
    /// batch (i.e. until the stall was released).
    FakeS3 s3;
    s3.add("root/a.dat");
    s3.add("root/b.dat");
    s3.add("root/sub/c.dat");
    s3.finalize();

    std::promise<void> release_sub;         /// fulfilled to let the sub-directory listing return
    auto release_sub_future = release_sub.get_future().share();

    auto list_level = [&](const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & token) -> ObjectStorageListResult
    {
        /// Only the sub-directory listing stalls; the root listing (which produces the first batch) does not.
        if (prefix == "root/sub/")
            release_sub_future.wait();
        return s3.list(prefix, delimiter, start_after, token);
    };

    ObjectStorageParallelListingIterator iterator(
        "root/", /* num_threads */ 4, /* max_buffered_keys */ 256, list_level, list_level, descendAll);

    /// Ask for the first batch on a separate thread so the main thread can observe whether it returns before
    /// the (stalled) sub-directory listing is released.
    auto first_batch_future = std::async(std::launch::async, [&] { return iterator.getCurrentBatchAndScheduleNext(); });

    /// The first batch must become available without waiting for the release. A bounded wait that succeeds
    /// proves it was returned early; the old eager behavior would keep this pending until `release_sub`. The
    /// timeout only ever elapses if the regression is present, and it is generous enough to never trip on a
    /// loaded CI machine for an in-memory listing that normally completes in microseconds.
    const bool returned_early = first_batch_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready;

    /// Always release the stalled listing so the worker (and the async task) can finish, regardless of the
    /// outcome, then join before asserting so a failure never leaks a blocked thread.
    release_sub.set_value();
    auto first_batch = first_batch_future.get();

    ASSERT_TRUE(returned_early) << "the current batch was withheld until the next (stalled) batch was produced";
    ASSERT_TRUE(first_batch.has_value());
    std::vector<std::string> first_paths;
    for (const auto & object : *first_batch)
        first_paths.push_back(object->relative_path);
    std::sort(first_paths.begin(), first_paths.end());
    EXPECT_EQ(first_paths, (std::vector<std::string>{"root/a.dat", "root/b.dat"}));

    /// The remainder (the sub-directory's key) is produced once released, and the whole listing completes.
    std::vector<std::string> rest;
    while (auto batch = iterator.getCurrentBatchAndScheduleNext())
        for (const auto & object : *batch)
            rest.push_back(object->relative_path);
    EXPECT_EQ(rest, (std::vector<std::string>{"root/sub/c.dat"}));
}

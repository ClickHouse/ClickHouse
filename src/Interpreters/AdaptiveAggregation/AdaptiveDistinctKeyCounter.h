#pragma once

#include <Common/HashTable/Hash.h>
#include <Common/HyperLogLogCounter.h>
#include <base/types.h>

#include <algorithm>
#include <bit>

namespace DB
{

/// Counts the distinct keys of one adaptive aggregation thread approximately: the keys that its tables insert
/// and the keys that it stages. A frozen table stages the keys that it misses instead of inserting them, so
/// its size stops counting the thread's keys at the freeze. The counter keeps counting them, so a thread
/// under a throw-mode `max_rows_to_group_by` can throw while it reads instead of at the merge.
///
/// The counter takes the hash of a key in the thread's table, which is also the routing hash of the key's
/// staged records, so a key counts once whether a table inserted it, a frozen table staged it, or both. The
/// NULL key of a single `Nullable` key has no hash, because a table keeps it in a slot of its own instead of
/// a cell, and a frozen table never stages it. So it counts exactly, once, however many learning or thawed
/// tables insert it. A frozen table takes it into the slot uncounted, which leaves the count one key short at
/// most and only defers a throw. It
/// mixes the hash first, because the bits of a table hash can depend on the data: `HashCRC32` of an integer
/// is linear, so the keys that pass a filter on the parity of some of their bits can all share the low bit
/// of their hashes. The low `sample_bits` bits of the mixed hash choose the sample, one key in
/// 2^sample_bits, and the HyperLogLog reads the bits above them. The sample shrinks as `precise_count`, the
/// count that the caller compares the estimate with, grows, so a thread at that count has 2^16 to 2^17
/// sampled keys: every key up to 131071, one in 8 at 10^6, one in 2^17 at 10^10. The estimate of such a
/// count then has a standard error of about 0.9%: 0.8% from the 2^14 buckets of the HyperLogLog and 0.4%
/// from the sample.
///
/// The counter counts distinct hashes, and the table hash of most methods is a CRC32 of 32 bits
/// (`HashCRC32` for integers, `StringViewHash` for strings). Near 2^32 keys, distinct keys share hashes,
/// so the estimate falls behind the keys: it exceeds a `precise_count` of 10^9 by the error margin only
/// at about 1.22 times as many keys, a `precise_count` of 2 * 10^9 only at about 1.47 times, and a
/// `precise_count` above about 4 * 10^9 never. An estimate that falls behind only defers a throw to the
/// exact checks of the table and of the merge: it never makes a thread throw under the limit.
class AdaptiveDistinctKeyCounter
{
public:
    explicit AdaptiveDistinctKeyCounter(UInt64 precise_count)
        : error_margin(precise_count / 16)
        , sample_bits(std::max(0, std::bit_width(precise_count) - 1 - min_sample_bits))
        , sample_mask((UInt64{1} << sample_bits) - 1)
    {
    }

    /// The caller passes the hash of a key in the thread's table. It may be 32-bit.
    void add(UInt64 hash)
    {
        const UInt64 mixed = intHash64(hash);
        if ((mixed & sample_mask) == 0)
            sampled_keys.insert(mixed >> sample_bits);
    }

    /// Adds the NULL key of a single `Nullable` key, which a table keeps in a slot without a hash.
    void addNullKey() { has_null_key = true; }

    [[nodiscard]] UInt64 getCount() const { return (sampled_keys.size() << sample_bits) + has_null_key; }

    /// The error that the estimate of a count near `precise_count` practically never exceeds: a sixteenth of
    /// the count, about seven standard errors. A count that exceeds another by more than the margin means
    /// more keys.
    [[nodiscard]] UInt64 getErrorMargin() const { return error_margin; }

private:
    /// A thread at `precise_count` keys counts at least 2^min_sample_bits sampled keys.
    static constexpr int min_sample_bits = 16;

    const UInt64 error_margin;
    const int sample_bits;
    /// The low `sample_bits` bits of a mixed hash, all zero for a key in the sample.
    const UInt64 sample_mask;
    HyperLogLogCounter<14, UInt64, TrivialHash, UInt64> sampled_keys;
    bool has_null_key = false;
};

}

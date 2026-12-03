#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <span>

namespace DB
{

/// Estimates how many distinct keys the right side of a hash join has, and the share of them seen more than once, while
/// its blocks wait for their insert.
///
/// A HyperLogLog with 2^14 one-byte registers over a 64-bit hash of the key: a standard error of 0.81%. It is read with the
/// estimator of Ertl ("New cardinality estimation algorithms for HyperLogLog sketches", 2017), which needs no bias correction
/// for small counts. The first 1,024 registers also keep a 4-bit fingerprint and a seen-once flag in one 16-bit word: the
/// largest (rank, fingerprint) pair wins, a larger pair sets the flag and an equal one clears it. The flagged share of the
/// non-empty words estimates the share of keys seen once.
///
/// One build stream writes a sketch while a refresh on another thread merges it. Each register is written with one relaxed
/// store, so the refresh sees an older or the current value of a register, never a torn one: it can only read a lower count.
class JoinKeySketch
{
public:
    static constexpr size_t precision = 14;
    static constexpr size_t num_registers = 1ULL << precision;
    static constexpr size_t num_annotated = 1024;
    /// A rank is the number of leading zeros of the 50 bits after the register index, plus one.
    static constexpr size_t max_rank = 64 - precision + 1;

    ALWAYS_INLINE void insert(UInt64 hash)
    {
        const size_t index = hash >> (64 - precision);
        const auto rank = static_cast<UInt8>(std::countl_zero((hash << precision) | (1ULL << (precision - 1))) + 1);

        /// Branchless: the rank of a register is rarely raised, but the branch on it would be mispredicted in the first rows.
        std::atomic_ref<UInt8> rank_register(ranks[index]);
        rank_register.store(std::max(rank, rank_register.load(std::memory_order_relaxed)), std::memory_order_relaxed);

        if (index < num_annotated) [[unlikely]]
        {
            std::atomic_ref<UInt16> word_ref(words[index]);
            const UInt16 word = word_ref.load(std::memory_order_relaxed);
            const auto pair = static_cast<UInt16>((rank << 4) | (hash & 15));
            if (pair > (word >> 1))
                word_ref.store(static_cast<UInt16>((pair << 1) | 1), std::memory_order_relaxed);
            else if (pair == (word >> 1) && (word & 1))
                word_ref.store(word & ~UInt16(1), std::memory_order_relaxed);
        }
    }

    /// Call after a batch of inserts, so that the next `Union::merge` merges the ranks of this sketch.
    void markChanged() { changed.store(true, std::memory_order_release); }

    class Union
    {
    public:
        /// Call with all the sketches each time. The ranks of a sketch merge only if it changed since the last call; the words
        /// are merged afresh from all of them, because merging the same pair twice would clear its flag.
        void merge(std::span<JoinKeySketch * const> sketches);

        /// The estimated count of distinct keys.
        [[nodiscard]] double distinct() const;
        /// The estimated share of keys seen more than once, in [0, 1].
        [[nodiscard]] double repeatedShare() const;

    private:
        alignas(64) std::array<UInt8, num_registers> ranks{};
        std::array<UInt16, num_annotated> words{};
    };

private:
    alignas(64) std::array<UInt8, num_registers> ranks{};
    std::array<UInt16, num_annotated> words{};
    std::atomic<bool> changed{false};
};

/// The 64-bit hash that `JoinKeySketch` takes, of a number key or of a hash of any other key. Most join maps hash with
/// CRC32, which is linear: the sketch would overcount keys that follow a pattern, such as consecutive numbers. The mix
/// breaks the pattern, and the salt keeps a number key's hash independent of the map's hash.
struct JoinKeySketchHash
{
    static constexpr UInt64 salt = 0x9e3779b97f4a7c15ULL;

    static ALWAYS_INLINE UInt64 hash(UInt64 key) { return intHash64(key ^ salt); }
};

}

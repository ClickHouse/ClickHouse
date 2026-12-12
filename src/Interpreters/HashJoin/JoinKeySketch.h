#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>

#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <span>

namespace DB
{

/// Estimates how many distinct keys the right side of a hash join has, and the share of them seen more than once, while
/// its blocks wait for their insert.
///
/// A HyperLogLog with 2^14 one-byte registers over a 64-bit hash of the key. That many registers give a standard error of
/// 1.04 / sqrt(2^14), or 0.81%. The first 1,024 registers also keep a 4-bit fingerprint and a seen-once flag in one 16-bit
/// word: the largest (rank, fingerprint) pair wins, a larger pair sets the flag and an equal one clears it. The flagged share
/// of the non-empty words estimates the share of keys seen once.
///
/// One build stream writes a sketch while a refresh on another thread merges it. When the stream raises a register from
/// 1,024 on, it copies the 8-byte word of `ranks` that holds the register to `published_rank_words` with one relaxed store; raises are
/// rare after the first rows. The refresh loads `published_rank_words` one word at a time, so it sees each register at an older or the
/// current value, never a torn one: it can only read a lower rank. The refresh takes the rank of a register with a fingerprint from
/// its word, with one relaxed 16-bit load. The pair of a word only grows, so that rank is never torn or too high either.
class JoinKeySketch
{
    static constexpr size_t precision = 14;
    static constexpr size_t num_registers = 1ULL << precision;
    static constexpr size_t num_rank_words = num_registers / sizeof(UInt64);
    static constexpr size_t num_fingerprint_registers = 1024;
    /// A rank is the number of leading zeros of the 50 bits after the register index, plus one.
    static constexpr size_t max_rank = 64 - precision + 1;

public:
    JoinKeySketch() = default;
    /// Not while `other` is written or merged. The copy counts as changed for the next `Union::merge`.
    JoinKeySketch(const JoinKeySketch & other)
        : ranks(other.ranks)
        , published_rank_words(other.published_rank_words)
        , words(other.words)
        , changed(true)
    {
    }
    JoinKeySketch & operator=(const JoinKeySketch &) = delete;

    ALWAYS_INLINE void insert(UInt64 hash)
    {
        const size_t index = hash >> (64 - precision);
        const auto zeros = static_cast<UInt8>(std::countl_zero((hash << precision) | (1ULL << (precision - 1))));
        if (zeros >= ranks[index]) [[unlikely]]
            raise(index, static_cast<UInt8>(zeros + 1), hash);
    }

    /// Call after a batch of inserts, so that the next `Union::merge` merges the ranks of this sketch.
    void markChanged() { changed.store(true, std::memory_order_release); }

    /// The estimated share of the keys of `sketches` seen more than once, in [0, 1]. It merges the words of all of them at each
    /// call, because merging the same pair twice would clear its flag.
    [[nodiscard]] static double repeatedKeyShare(std::span<JoinKeySketch * const> sketches);

    class Union
    {
    public:
        /// Call with all the sketches each time. The ranks of a sketch merge only if it changed since the last call. Returns
        /// the estimated count of distinct keys.
        [[nodiscard]] double merge(std::span<JoinKeySketch * const> sketches);

    private:
        /// The estimator of Ertl ("New cardinality estimation algorithms for HyperLogLog sketches", 2017), which needs no bias
        /// correction for small counts.
        [[nodiscard]] double estimateDistinct() const;

        alignas(64) std::array<UInt8, num_registers> ranks{};
        double distinct_keys = 0;
    };

private:
    ALWAYS_INLINE void raise(size_t index, UInt8 rank, UInt64 hash)
    {
        if (index < num_fingerprint_registers)
        {
            std::atomic_ref<UInt16> word_ref(words[index]);
            const UInt16 word = word_ref.load(std::memory_order_relaxed);
            const auto pair = static_cast<UInt16>((rank << 4) | (hash & 15));
            if (pair > (word >> 1))
            {
                word_ref.store(static_cast<UInt16>((pair << 1) | 1), std::memory_order_relaxed);
                ranks[index] = static_cast<UInt8>(rank - 1);
            }
            else if (pair == (word >> 1) && (word & 1))
                word_ref.store(word & ~UInt16(1), std::memory_order_relaxed);
            return;
        }

        ranks[index] = rank;
        const size_t word_index = index / sizeof(UInt64);
        UInt64 word = 0;
        std::memcpy(&word, &ranks[word_index * sizeof(UInt64)], sizeof(word));
        std::atomic_ref<UInt64>(published_rank_words[word_index]).store(word, std::memory_order_relaxed);
    }

    /// Only the stream that writes the sketch reads `ranks`. From register 1,024 on, a byte holds the rank of its register.
    /// A register with a fingerprint holds the rank of its word minus one, or 0 while the word is empty, so the one compare in
    /// `insert` passes every row that can change the word.
    alignas(64) std::array<UInt8, num_registers> ranks{};
    /// Words 0 to 127 stay unused: they would hold the registers with a fingerprint, whose ranks `Union::merge` reads from `words`.
    alignas(64) std::array<UInt64, num_rank_words> published_rank_words{};
    /// Bits 5 and up hold the rank, bits 1 to 4 the fingerprint, and bit 0 the seen-once flag.
    std::array<UInt16, num_fingerprint_registers> words{};
    std::atomic<bool> changed{false};
};

/// The 64-bit hash that `JoinKeySketch` takes, of a number key or of a hash of any other key. The sketch takes the register
/// index from the top bits, which a small number and the 32-bit CRC32 hash of most join maps leave zero: without the mix,
/// all their keys would fall into one register. The salt keeps a number key's hash independent of the map's hash.
ALWAYS_INLINE inline UInt64 joinKeySketchHash(UInt64 key) { return intHash64(key ^ 0x9e3779b97f4a7c15ULL); }

}

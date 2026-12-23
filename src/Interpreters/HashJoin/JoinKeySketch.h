#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <array>
#include <bit>

namespace DB
{

/// Estimates the distinct keys of the build side and the `RowRefList` nodes that their rows take.
/// A HyperLogLog with 2^14 registers has a standard error of about 0.81%.
/// For a sample of registers, it counts the rows of the key with the highest (rank, fingerprint) pair.
/// The hash alone picks that key, so the sample does not favor frequent keys.
class JoinKeySketch
{
    static constexpr size_t precision = 14;
    static constexpr size_t num_registers = 1ULL << precision;
    static constexpr size_t num_fingerprint_registers = 1024;
    static constexpr size_t rank_shift = 26;
    static constexpr UInt32 count_mask = 0xffff;
    /// A rank is the number of leading zeros of the 50 bits after the register index, plus one.
    static constexpr size_t max_rank = 64 - precision + 1;

public:
    /// `hash` must be well mixed: its top bits pick the register.
    ALWAYS_INLINE void insert(UInt64 hash)
    {
        const size_t index = hash >> (64 - precision);
        const auto zeros = static_cast<UInt8>(std::countl_zero((hash << precision) | (1ULL << (precision - 1))));
        if (zeros >= ranks[index]) [[unlikely]]
            raise(index, static_cast<UInt8>(zeros + 1), hash);
    }

    /// Merge each stream once per estimate to count each occurrence once.
    void merge(const JoinKeySketch & sketch);
    [[nodiscard]] double estimateDistinct() const;
    /// `keys` must not exceed `eligible_rows`.
    [[nodiscard]] size_t estimateListNodes(size_t keys) const;
    /// The sketch omits rows with a null key or a false join mask.
    size_t eligible_rows = 0;

private:
    /// Treat equal fingerprints at the same rank as one key. Saturate the count of a very frequent key.
    ALWAYS_INLINE static UInt32 combine(UInt32 lhs, UInt32 rhs)
    {
        if ((lhs >> 16) != (rhs >> 16))
            return lhs > rhs ? lhs : rhs;
        const UInt32 count = (lhs & count_mask) + (rhs & count_mask);
        return (lhs & ~count_mask) | (count < count_mask ? count : count_mask);
    }

    ALWAYS_INLINE void raise(size_t index, UInt8 rank, UInt64 hash)
    {
        if (index < num_fingerprint_registers)
        {
            const auto sample = static_cast<UInt32>((static_cast<UInt64>(rank) << rank_shift) | ((hash & 1023) << 16) | 1);
            words[index] = combine(words[index], sample);
            ranks[index] = static_cast<UInt8>(rank - 1);
        }
        else
            ranks[index] = rank;
    }

    /// A fingerprint register keeps rank minus one so the fast comparison in `insert` also accepts equal ranks.
    alignas(64) std::array<UInt8, num_registers> ranks{};
    /// From high to low, 6 bits of rank, 10 bits of fingerprint and 16 bits of count.
    std::array<UInt32, num_fingerprint_registers> words{};
};

}

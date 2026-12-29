#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/RowRefs.h>

#include <algorithm>
#include <cmath>

namespace DB
{

namespace
{

/// The series of Ertl's estimator, see `JoinKeySketch::estimateDistinct`. It is infinite at 1, for an empty sketch.
double sigma(double x)
{
    double z = x;
    double z_prev = 0;
    for (double y = 1; z != z_prev; y += y)
    {
        x *= x;
        z_prev = z;
        z += x * y;
    }
    return z;
}

}

void JoinKeySketch::merge(const JoinKeySketch & sketch)
{
    eligible_rows += sketch.eligible_rows;
    for (size_t i = 0; i < num_fingerprint_registers; ++i)
        words[i] = combine(words[i], sketch.words[i]);
    for (size_t i = 0; i < num_registers; ++i)
        ranks[i] = std::max(ranks[i], sketch.ranks[i]);
}

/// Ertl's estimator ("New cardinality estimation algorithms for HyperLogLog sketches", 2017) needs no bias correction for
/// small counts. It leaves out his term for registers at `max_rank`: a register gets there once in about 2^50 keys.
double JoinKeySketch::estimateDistinct() const
{
    /// The sum of 2^-rank over the registers, times 2^(max_rank - 1).
    UInt64 sum = 0;
    size_t empty = 0;
    const auto add = [&](size_t rank)
    {
        empty += rank == 0;
        sum += rank ? (1ULL << (max_rank - rank)) >> 1 : 0;
    };
    for (size_t i = 0; i < num_fingerprint_registers; ++i)
        add(words[i] >> rank_shift);
    for (size_t i = num_fingerprint_registers; i < num_registers; ++i)
        add(ranks[i]);

    constexpr double m = num_registers;
    const double z = std::ldexp(static_cast<double>(sum), 1 - static_cast<int>(max_rank)) + m * sigma(static_cast<double>(empty) / m);
    constexpr double alpha_inf = 0.721347520444481703680;
    return alpha_inf * m * m / z;
}

size_t JoinKeySketch::estimateListNodes(size_t keys) const
{
    /// The first node holds up to seven rows. Chained nodes hold six each.
    constexpr size_t slots = RowRefList::Batch::SLOTS;
    static_assert(RowRefList::MAX_LOCAL == slots + 1);
    chassert(keys <= eligible_rows);
    size_t samples = 0;
    size_t unused = 0;
    for (UInt32 word : words)
    {
        const size_t n = word & count_mask;
        samples += n != 0;
        if (n > 1)
        {
            const size_t nodes = n <= slots + 1 ? 1 : (n + slots - 1) / slots;
            unused += nodes * slots - (n - 1);
        }
    }
    /// Account for all duplicates, even a hot key outside the sample. Only
    /// the unused slots (at most one node per key) come from the sample.
    const double per_key = samples ? static_cast<double>(unused) / static_cast<double>(samples) : 0;
    const size_t overhead = static_cast<size_t>(std::llround(static_cast<double>(keys) * per_key));
    return (eligible_rows - keys + overhead) / slots;
}

}

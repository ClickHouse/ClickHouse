#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/RowRefs.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB
{

namespace
{

/// The series of Ertl's estimator, see `JoinKeySketch::estimateDistinct`.
double sigma(double x)
{
    if (x == 1)
        return std::numeric_limits<double>::infinity();
    double y = 1;
    double z = x;
    double z_prev = 0;
    do
    {
        x *= x;
        z_prev = z;
        z += x * y;
        y += y;
    } while (z != z_prev);
    return z;
}

double tau(double x)
{
    if (x == 0 || x == 1)
        return 0;
    double y = 1;
    double z = 1 - x;
    double z_prev = 0;
    do
    {
        x = std::sqrt(x);
        z_prev = z;
        y *= 0.5;
        z -= (1 - x) * (1 - x) * y;
    } while (z != z_prev);
    return z / 3;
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
/// small counts.
double JoinKeySketch::estimateDistinct() const
{
    /// Eight histograms summed after: with one, each increment waits for the store of the one before whenever the ranks
    /// repeat, as the empty registers of a small sketch all do.
    std::array<std::array<UInt32, max_rank + 1>, 8> partial{};
    for (size_t i = 0; i < num_fingerprint_registers; ++i)
        ++partial[i % partial.size()][words[i] >> rank_shift];
    for (size_t i = num_fingerprint_registers; i < num_registers; ++i)
        ++partial[i % partial.size()][ranks[i]];
    std::array<size_t, max_rank + 1> counts{};
    for (const auto & histogram : partial)
        for (size_t k = 0; k <= max_rank; ++k)
            counts[k] += histogram[k];

    constexpr double m = num_registers;
    constexpr size_t q = max_rank - 1;
    double z = m * tau(1 - static_cast<double>(counts[q + 1]) / m);
    for (size_t k = q; k >= 1; --k)
        z = 0.5 * (z + static_cast<double>(counts[k]));
    z += m * sigma(static_cast<double>(counts[0]) / m);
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

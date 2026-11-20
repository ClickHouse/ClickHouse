#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <vector>

#include <Interpreters/HashJoin/AmacRing.h>

using namespace DB;

namespace
{

struct CountingPolicy
{
    struct Ring
    {
        std::array<UInt32, amac_ring_size> row{};
        std::array<UInt8, amac_ring_size> remaining{};
    };

    std::vector<UInt32> & completions;
    size_t & synchronous;

    bool start(Ring & ring, size_t s, size_t row)
    {
        if (row % 5 == 0)
        {
            ++completions[row];
            ++synchronous;
            return false;
        }
        ring.row[s] = static_cast<UInt32>(row);
        ring.remaining[s] = static_cast<UInt8>(row % 4);
        return true;
    }

    AmacStepResult step(Ring & ring, size_t s)
    {
        if (ring.remaining[s] > 0)
        {
            --ring.remaining[s];
            return AmacStepResult::Advance;
        }
        ++completions[ring.row[s]];
        return AmacStepResult::Done;
    }
};

}

TEST(AmacRing, EveryRowCompletesOnce)
{
    /// Every fifth row finishes in `start`, so this many rows fill the ring exactly.
    constexpr size_t full_ring_rows = amac_ring_size * 5 / 4;
    for (const size_t rows : {0uz, 1uz, full_ring_rows - 1, full_ring_rows, full_ring_rows + 1, 10007uz})
    {
        std::vector<UInt32> completions(rows, 0);
        size_t synchronous = 0;
        CountingPolicy policy{completions, synchronous};
        amacRun(policy, rows);
        EXPECT_TRUE(std::ranges::all_of(completions, [](UInt32 count) { return count == 1; })) << "rows " << rows;
        EXPECT_EQ(synchronous, (rows + 4) / 5) << "rows " << rows;
    }
}

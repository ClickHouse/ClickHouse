#include <Interpreters/DiskSet/RunMerge.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>

namespace
{

struct RunRange
{
    int first;
    int last;
    bool file;
};

TEST(DiskSetRunMerge, MemoryRunsPreserveFileFanIn)
{
    /// The files fit in two chains, [0, 3] [5, 10] and [2, 9] [11, 12]. If [1, 4] takes [11, 12]
    /// instead, advancing past 4 opens a third file while the other two readers are still active.
    const std::array<RunRange, 5> runs{{{0, 3, true}, {5, 10, true}, {11, 12, true}, {2, 9, true}, {1, 4, false}}};
    const auto chains = DB::DiskSetRunMerge::splitIntoChains<RunRange>(runs);
    const auto file_chains = std::ranges::count_if(chains, [&](const auto & chain)
    {
        return std::ranges::any_of(chain, [&](size_t i) { return runs[i].file; });
    });
    EXPECT_EQ(file_chains, 2);
}

TEST(DiskSetRunMerge, SingleKeyAtBoundary)
{
    const std::array<RunRange, 3> runs{{{0, 2, true}, {2, 4, true}, {2, 2, true}}};
    EXPECT_EQ(DB::DiskSetRunMerge::splitIntoChains<RunRange>(runs).size(), 1u);
}

}

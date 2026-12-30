#include <Dictionaries/RangeDictionaryIndex.h>
#include <base/types.h>

#include <gtest/gtest.h>

#include <array>
#include <optional>

namespace DB
{

TEST(RangeDictionaryIndex, MatchesLinearScan)
{
    using Strategy = RangeHashedDictionaryLookupStrategy;
    // All closed intervals on five endpoints, deliberately out of order.
    // Spacing the endpoints by two lets us probe between them as well.
    const std::array<Interval<Int32>, 15> intervals{{
        {2, 6}, {4, 4}, {0, 8}, {0, 0}, {6, 8},
        {2, 2}, {0, 4}, {4, 8}, {8, 8}, {2, 4},
        {0, 2}, {6, 6}, {4, 6}, {0, 6}, {2, 8},
    }};

    for (size_t mask = 0; mask < (size_t{1} << intervals.size()); ++mask)
    {
        for (auto strategy : {Strategy::min, Strategy::max})
        {
            SCOPED_TRACE(testing::Message() << "mask=" << mask << ", strategy=" << (strategy == Strategy::min ? "min" : "max"));
            RangeDictionaryIndex<Int32> index;
            for (size_t i = 0; i < intervals.size(); ++i)
                if (mask & (size_t{1} << i))
                    index.emplace(intervals[i], i);
            index.build(strategy);

            for (Int32 point = -1; point <= 9; ++point)
            {
                std::optional<size_t> expected;
                for (size_t i = 0; i < intervals.size(); ++i)
                {
                    if (!(mask & (size_t{1} << i)) || !intervals[i].contains(point))
                        continue;
                    if (!expected || (strategy == Strategy::min ? intervals[i] < intervals[*expected] : intervals[i] > intervals[*expected]))
                        expected = i;
                }

                ASSERT_EQ(index.find(point), expected) << "point=" << point;
                ASSERT_EQ(index.has(point), expected.has_value()) << "point=" << point;
            }
        }
    }
}

}

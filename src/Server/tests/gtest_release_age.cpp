#include <gtest/gtest.h>

#include <Server/ReleaseAge.h>

#include <chrono>

namespace
{

constexpr std::chrono::year_month_day date(int year, unsigned month, unsigned day)
{
    return std::chrono::year{year} / std::chrono::month{month} / std::chrono::day{day};
}

}

TEST(ReleaseAge, LtsReleaseWarnsAfterConservativeSupportWindow)
{
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 8, "v25.8.1.1-lts", true, date(2026, 9, 30)));
    EXPECT_TRUE(DB::isOldOfficialRelease(25, 8, "v25.8.1.1-lts", true, date(2026, 10, 1)));
}

TEST(ReleaseAge, StableReleaseWarnsAfterSixMonths)
{
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 11, "v25.11.1.1-stable", true, date(2026, 4, 30)));
    EXPECT_TRUE(DB::isOldOfficialRelease(25, 11, "v25.11.1.1-stable", true, date(2026, 5, 1)));
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 12, "v25.12.1.1-stable", true, date(2026, 5, 31)));
    EXPECT_TRUE(DB::isOldOfficialRelease(25, 12, "v25.12.1.1-stable", true, date(2026, 6, 1)));
}

TEST(ReleaseAge, SkipsTestingAndUnofficialBuilds)
{
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 8, "v25.8.1.1-testing", true, date(2027, 1, 1)));
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 8, "v25.8.1.1-lts", false, date(2027, 1, 1)));
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 8, "v25.8.1.1-custom", true, date(2027, 1, 1)));
}

TEST(ReleaseAge, SkipsInvalidDatesAndFutureReleases)
{
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 8, "v25.8.1.1-lts", true, date(2026, 2, 30)));
    EXPECT_FALSE(DB::isOldOfficialRelease(25, 13, "v25.13.1.1-stable", true, date(2027, 1, 1)));
    EXPECT_FALSE(DB::isOldOfficialRelease(26, 12, "v26.12.1.1-stable", true, date(2025, 12, 30)));
}

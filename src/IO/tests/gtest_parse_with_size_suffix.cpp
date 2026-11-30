#include <gtest/gtest.h>

#include <IO/ReadHelpers.h>
#include <Common/Exception.h>

#include <fmt/format.h>

#include <limits>
#include <optional>
#include <string_view>
#include <vector>


using namespace DB;

namespace
{

/// One row: `expected` is the parsed value, or `std::nullopt` when parsing must throw.
template <typename T>
struct Case
{
    std::string_view description;
    std::string_view input;
    std::optional<T> expected;
};

template <typename T>
void runCases(const std::vector<Case<T>> & cases)
{
    for (const auto & c : cases)
    {
        SCOPED_TRACE(fmt::format("{}: '{}'", c.description, c.input));
        if (c.expected)
        {
            EXPECT_EQ(parseWithSizeSuffix<T>(c.input), *c.expected);
        }
        else
        {
            std::optional<T> got;
            try
            {
                got = parseWithSizeSuffix<T>(c.input);
            }
            catch (const Exception &) // NOLINT(bugprone-empty-catch)
            {
            }
            EXPECT_FALSE(got.has_value()) << "expected an exception, got " << ::testing::PrintToString(*got);
        }
    }
}

constexpr std::nullopt_t throws = std::nullopt;

}

TEST(ParseWithSizeSuffix, Int32)
{
    runCases<Int32>({
        /// positive
        {"plain number", "1024", 1024},
        {"decimal k", "1k", 1000},
        {"decimal K", "1K", 1000},
        {"binary Ki", "1Ki", 1024},
        {"binary Mi", "2Mi", 2 << 20},
        {"decimal G", "1G", 1000000000},
        {"negative binary", "-1Ki", -1024},
        /// negative
        {"unknown suffix", "1KB", throws},
        {"not a number", "abc", throws},
        {"bad suffix letter", "1X", throws},
        {"empty string", "", throws},
        /// boundary
        {"largest Ki that fits", "2097151Ki", 2097151 << 10},
        {"Ki one past max", "2097152Ki", throws},
        {"smallest Ki that fits", "-2097152Ki", std::numeric_limits<Int32>::min()},
        {"Ki one past min", "-2097153Ki", throws},
        {"1Gi fits", "1Gi", 1 << 30},
        {"2Gi overflows", "2Gi", throws},
        {"2G fits", "2G", 2000000000},
        {"3G overflows", "3G", throws},
        /// corner
        {"Ti shift wider than the type", "1Ti", throws},
        {"T multiplier wider than the type", "3T", throws},
        {"zero with a huge suffix", "0Ti", 0},
        /// readIntText reads no digits as 0, so a bare suffix is 0 (old behavior, kept).
        {"suffix without number", "Ki", 0},
    });
}

TEST(ParseWithSizeSuffix, UInt32)
{
    runCases<UInt32>({
        {"binary Mi", "1Mi", 1u << 20},
        {"largest Gi that fits", "3Gi", 3u << 30},
        {"Gi overflows", "4Gi", throws},
        {"largest G that fits", "4G", 4000000000u},
        {"G overflows", "5G", throws},
        {"Ti shift wider than the type", "1Ti", throws},
        {"negative is rejected", "-1Ki", throws},
        {"zero with a huge suffix", "0T", 0},
        /// The number before the suffix must fit too.
        {"plain max", "4294967295", std::numeric_limits<UInt32>::max()},
        {"plain 2^32", "4294967296", throws},
        {"number wraps to 1 before Ki", "4294967297Ki", throws},
    });
}

TEST(ParseWithSizeSuffix, Int64)
{
    runCases<Int64>({
        {"binary Ti", "1Ti", Int64(1) << 40},
        {"decimal T", "2T", 2000000000000LL},
        {"negative binary Ti", "-1Ti", -(Int64(1) << 40)},
        {"largest Ti that fits", "8388607Ti", Int64(8388607) << 40},
        {"Ti one past max", "8388608Ti", throws},
        {"smallest Ti that fits", "-8388608Ti", std::numeric_limits<Int64>::min()},
        {"Ti one past min", "-8388609Ti", throws},
        {"wraps to a negative value today", "99999999Ti", throws},
        {"largest T that fits", "9223372T", 9223372000000000000LL},
        {"T overflows", "9223373T", throws},
        /// The number before the suffix must fit too.
        {"plain min", "-9223372036854775808", std::numeric_limits<Int64>::min()},
        {"plain 2^63", "9223372036854775808", throws},
        {"number wraps negative before Ki", "9223372036854775808Ki", throws},
    });
}

TEST(ParseWithSizeSuffix, UInt64)
{
    runCases<UInt64>({
        {"plain max", "18446744073709551615", std::numeric_limits<UInt64>::max()},
        {"binary Ti", "1Ti", UInt64(1) << 40},
        {"largest Ti that fits", "16777215Ti", UInt64(16777215) << 40},
        {"Ti equal to 2^64", "16777216Ti", throws},
        {"largest T that fits", "18446744T", 18446744000000000000ULL},
        {"T overflows", "18446745T", throws},
        {"huge T", "99999999T", throws},
        {"trailing garbage after suffix", "1Kix", throws},
        /// The number before the suffix must fit too.
        {"plain 2^64", "18446744073709551616", throws},
        {"number wraps to 0 before Ki", "18446744073709551616Ki", throws},
        {"number wraps to 1 before Ki", "18446744073709551617Ki", throws},
    });
}

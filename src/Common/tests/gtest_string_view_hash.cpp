#include <memory>
#include <string_view>

#include <base/StringViewHash.h>

#include <gtest/gtest.h>

using std::string_view_literals::operator""sv;

/// The operators from `StringViewHash.h` take separate paths at run time and under constant
/// evaluation, so check every case both ways.
#define CHECK(expression) \
    static_assert(expression); \
    ASSERT_TRUE(expression)

TEST(StringViewComparison, ConstantEvaluatedAndRunTimePathsAgree)
{
    CHECK("a"sv == "a"sv);
    CHECK("a"sv != "b"sv);
    CHECK("a"sv < "b"sv);
    CHECK("b"sv > "a"sv);

    /// One view a prefix of the other, so only the size breaks the tie.
    CHECK("abc"sv < "abcd"sv);
    CHECK("abcd"sv > "abc"sv);
}

#undef CHECK

/// Exact-size buffers, so that a sanitizer build also catches a read outside them.
TEST(StringViewComparison, EqualityDetectsEveryDifferingByte)
{
    for (size_t offset : {0, 1, 7, 15})
    {
        for (size_t size = 0; size <= 200; ++size)
        {
            auto lhs_buffer = std::make_unique<char[]>(offset + size);
            auto rhs_buffer = std::make_unique<char[]>(size);
            char * lhs = lhs_buffer.get() + offset;
            char * rhs = rhs_buffer.get();
            for (size_t i = 0; i < size; ++i)
                lhs[i] = rhs[i] = static_cast<char>('a' + i % 26);

            ASSERT_TRUE(std::string_view(lhs, size) == std::string_view(rhs, size)) << "size " << size;
            for (size_t i = 0; i < size; ++i)
            {
                rhs[i] ^= 1;
                ASSERT_FALSE(std::string_view(lhs, size) == std::string_view(rhs, size)) << "size " << size << ", byte " << i;
                rhs[i] ^= 1;
            }
        }
    }
}

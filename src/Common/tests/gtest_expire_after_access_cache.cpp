#include <Common/ExpireAfterAccessCache.h>

#include <gtest/gtest.h>

#include <chrono>
#include <stdexcept>
#include <string>

using namespace DB;
using namespace std::chrono_literals;


TEST(ExpireAfterAccessCache, Basic)
{
    ExpireAfterAccessCache<int, std::string> cache(1h);
    EXPECT_FALSE(cache.get(1).has_value());

    cache.set(1, "a");
    cache.set(2, "b");
    cache.set(1, "c");
    EXPECT_EQ(cache.get(1), "c");
    EXPECT_EQ(cache.get(2), "b");
    EXPECT_EQ(cache.size(), 2);

    cache.remove(1);
    cache.remove(3);
    EXPECT_FALSE(cache.get(1).has_value());
    EXPECT_EQ(cache.size(), 1);
}


TEST(ExpireAfterAccessCache, Expiration)
{
    /// Every entry has expired by the next call.
    ExpireAfterAccessCache<int, std::string> cache(0s);

    cache.set(1, "a");
    EXPECT_FALSE(cache.get(1).has_value());
    EXPECT_EQ(cache.size(), 0);

    cache.set(1, "a");
    cache.set(2, "b");
    EXPECT_EQ(cache.size(), 1);
}


namespace
{

/// The copy constructor throws on the copy number `copies_before_throw` (counted from 0), if it is not negative.
/// There is no move constructor, so every transfer of a key is a counted copy.
struct ThrowingKey
{
    static inline int copies_before_throw = -1;

    int value;

    explicit ThrowingKey(int value_) : value(value_) {}

    ThrowingKey(const ThrowingKey & other) : value(other.value)
    {
        if (copies_before_throw == 0)
            throw std::runtime_error("Cannot copy the key");
        if (copies_before_throw > 0)
            --copies_before_throw;
    }

    ThrowingKey & operator=(const ThrowingKey &) = default;

    bool operator<(const ThrowingKey & other) const { return value < other.value; }
};

}


TEST(ExpireAfterAccessCache, FailedSetChangesNothing)
{
    ExpireAfterAccessCache<ThrowingKey, std::string> cache(1h);
    cache.set(ThrowingKey(1), "a");

    int throw_at = 0;
    for (;; ++throw_at)
    {
        ThrowingKey::copies_before_throw = throw_at;
        bool thrown = false;
        try
        {
            cache.set(ThrowingKey(2), "b");
        }
        catch (const std::runtime_error &)
        {
            thrown = true;
        }
        ThrowingKey::copies_before_throw = -1;

        if (!thrown)
            break;

        EXPECT_EQ(cache.size(), 1);
        EXPECT_FALSE(cache.get(ThrowingKey(2)).has_value());
        EXPECT_EQ(cache.get(ThrowingKey(1)), "a");
    }

    EXPECT_EQ(cache.get(ThrowingKey(2)), "b");
    EXPECT_EQ(cache.size(), 2);
    /// The insertion copies the key twice: into the list and into the index.
    EXPECT_GE(throw_at, 2);
}

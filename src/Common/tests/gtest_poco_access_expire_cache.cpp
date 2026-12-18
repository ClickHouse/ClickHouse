#include <gtest/gtest.h>

#include <new>
#include <string>

#include <Poco/AbstractCache.h>
#include <Poco/AccessExpireStrategy.h>

/// `Poco::AccessExpireCache` (the context access cache, the role cache) keeps two containers which refer to each other:
/// the keys with an iterator into the time index, and the time index. An allocation which fails while one of them is
/// being updated must leave both as they were. The values are in a third container, which must hold the same keys.

namespace
{

/// A key whose copy fails on demand, like an allocation refused by the memory tracker.
struct Key
{
    explicit Key(int value_) : value(value_) {}

    Key(const Key & other) : value(other.value)
    {
        if (copies_until_failure < 0)
            return;

        --copies_until_failure;
        if (copies_until_failure < 0)
            throw std::bad_alloc();
    }

    Key & operator=(const Key &) = default;

    bool operator<(const Key & other) const { return value < other.value; }

    int value;

    /// The number of copies which succeed before the one which fails. Negative: no copy fails.
    /// Only one copy fails, the ones after it succeed again.
    static inline int copies_until_failure = -1;
};

struct Strategy : public Poco::AccessExpireStrategy<Key, int>
{
    using Poco::AccessExpireStrategy<Key, int>::AccessExpireStrategy;

    /// Every key has exactly one entry in the time index, and the time index has no other entries.
    /// Does not dereference the iterators kept in the keys, they are the ones which may dangle.
    [[nodiscard]] bool isConsistent() const
    {
        if (_keys.size() != _keyIndex.size())
            return false;

        for (auto index_it = _keyIndex.begin(); index_it != _keyIndex.end(); ++index_it)
        {
            auto key_it = _keys.find(index_it->second);
            if (key_it == _keys.end() || key_it->second != index_it)
                return false;
        }
        return true;
    }

    [[nodiscard]] size_t keyCount() const { return _keys.size(); }

    [[nodiscard]] bool hasKey(const Key & key) const { return _keys.contains(key); }

    /// The key which expires first comes first.
    [[nodiscard]] std::string keysByExpiration() const
    {
        std::string res;
        for (const auto & entry : _keyIndex)
            res += std::to_string(entry.second.value) + " ";
        return res;
    }
};

struct Cache : public Poco::AbstractCache<Key, int, Strategy>
{
    Cache() : Poco::AbstractCache<Key, int, Strategy>(Strategy(600000)) {}

    /// The strategy is consistent and holds the keys of the values, no more and no less.
    [[nodiscard]] bool isConsistent()
    {
        Poco::FastMutex::ScopedLock lock(_mutex);
        if (!_strategy.isConsistent() || _data.size() != _strategy.keyCount())
            return false;

        for (const auto & entry : _data)
        {
            if (!_strategy.hasKey(entry.first))
                return false;
        }
        return true;
    }

    [[nodiscard]] std::string keysByExpiration()
    {
        Poco::FastMutex::ScopedLock lock(_mutex);
        return _strategy.keysByExpiration();
    }
};

/// Runs `operation` on a cache prepared by `prepare`, failing its first copy of a key, then its second one, and so on
/// until it has no more copies to fail, and checks the cache after each attempt.
template <typename Prepare, typename Operation>
void checkEveryFailingCopy(Prepare && prepare, Operation && operation)
{
    const Key key(1);
    const Key other_key(2);

    for (int copies = 0;; ++copies)
    {
        SCOPED_TRACE("copies of a key before the failing one: " + std::to_string(copies));
        ASSERT_LT(copies, 100);

        Cache cache;
        cache.add(other_key, 2);
        prepare(cache, key);

        bool failed = false;
        Key::copies_until_failure = copies;
        try
        {
            operation(cache, key);
        }
        catch (const std::bad_alloc &)
        {
            failed = true;
        }
        Key::copies_until_failure = -1;

        ASSERT_TRUE(cache.isConsistent());

        /// Every operation sets the value of the key to 1 when it does not fail.
        if (!failed)
        {
            auto attempted_value = cache.get(key);
            ASSERT_FALSE(attempted_value.isNull());
            ASSERT_EQ(*attempted_value, 1);
        }

        /// The cache is usable afterwards: the key can be looked up, removed and added again.
        cache.get(key);
        ASSERT_TRUE(cache.isConsistent());

        cache.remove(key);
        ASSERT_TRUE(cache.isConsistent());
        ASSERT_FALSE(cache.has(key));

        cache.add(key, 3);
        ASSERT_TRUE(cache.isConsistent());

        auto value = cache.get(key);
        ASSERT_FALSE(value.isNull());
        ASSERT_EQ(*value, 3);

        auto other_value = cache.get(other_key);
        ASSERT_FALSE(other_value.isNull());
        ASSERT_EQ(*other_value, 2);

        if (!failed)
            break;
    }
}

}

TEST(PocoAccessExpireCache, GetPostponesExpiration)
{
    Cache cache;
    cache.add(Key(1), 1);
    cache.add(Key(2), 2);
    EXPECT_EQ(cache.keysByExpiration(), "1 2 ");

    cache.get(Key(1));
    EXPECT_EQ(cache.keysByExpiration(), "2 1 ");
    EXPECT_TRUE(cache.isConsistent());

    cache.get(Key(2));
    EXPECT_EQ(cache.keysByExpiration(), "1 2 ");
    EXPECT_TRUE(cache.isConsistent());
}

TEST(PocoAccessExpireCache, UpdatePostponesExpiration)
{
    Cache cache;
    cache.add(Key(1), 1);
    cache.add(Key(2), 2);
    EXPECT_EQ(cache.keysByExpiration(), "1 2 ");

    cache.update(Key(1), Poco::SharedPtr<int>(new int(10)));
    EXPECT_EQ(cache.keysByExpiration(), "2 1 ");
    EXPECT_TRUE(cache.isConsistent());

    cache.update(Key(2), 20);
    EXPECT_EQ(cache.keysByExpiration(), "1 2 ");
    EXPECT_TRUE(cache.isConsistent());

    auto value_1 = cache.get(Key(1));
    ASSERT_FALSE(value_1.isNull());
    EXPECT_EQ(*value_1, 10);

    auto value_2 = cache.get(Key(2));
    ASSERT_FALSE(value_2.isNull());
    EXPECT_EQ(*value_2, 20);
}

TEST(PocoAccessExpireCache, FailureInGet)
{
    checkEveryFailingCopy(
        [](Cache & cache, const Key & key) { cache.add(key, 1); },
        [](Cache & cache, const Key & key) { cache.get(key); });
}

TEST(PocoAccessExpireCache, FailureInAdd)
{
    checkEveryFailingCopy(
        [](Cache &, const Key &) {},
        [](Cache & cache, const Key & key) { cache.add(key, 1); });
}

TEST(PocoAccessExpireCache, FailureInAddOfExistingKey)
{
    checkEveryFailingCopy(
        [](Cache & cache, const Key & key) { cache.add(key, 0); },
        [](Cache & cache, const Key & key) { cache.add(key, 1); });
}

TEST(PocoAccessExpireCache, FailureInAddOfSharedPtr)
{
    checkEveryFailingCopy(
        [](Cache &, const Key &) {},
        [](Cache & cache, const Key & key) { cache.add(key, Poco::SharedPtr<int>(new int(1))); });
}

TEST(PocoAccessExpireCache, FailureInUpdate)
{
    checkEveryFailingCopy(
        [](Cache &, const Key &) {},
        [](Cache & cache, const Key & key) { cache.update(key, 1); });
}

TEST(PocoAccessExpireCache, FailureInUpdateOfSharedPtr)
{
    checkEveryFailingCopy(
        [](Cache &, const Key &) {},
        [](Cache & cache, const Key & key) { cache.update(key, Poco::SharedPtr<int>(new int(1))); });
}

TEST(PocoAccessExpireCache, FailureInUpdateOfExistingKey)
{
    checkEveryFailingCopy(
        [](Cache & cache, const Key & key) { cache.add(key, 0); },
        [](Cache & cache, const Key & key) { cache.update(key, Poco::SharedPtr<int>(new int(1))); });
}

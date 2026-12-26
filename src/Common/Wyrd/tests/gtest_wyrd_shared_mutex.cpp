#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/SharedMutex.h>
#include <Common/Wyrd/Testing/Gate.h>
#include <Common/Wyrd/Testing/Race.h>
#include <Common/Wyrd/Testing/Test.h>

#include <mutex>
#include <shared_mutex>

using namespace DB::Wyrd;

WYRD_TEST(Wyrd, SharedMutexWriterIsAlone)
{
    SharedMutex mutex;
    size_t first = 0;
    size_t second = 0;

    Race race;
    race.add(
        2,
        [&](size_t)
        {
            for (size_t i = 0; i < 50; ++i)
            {
                std::unique_lock lock(mutex);
                ++first;
                ++second;
            }
        });
    race.add(
        2,
        [&](size_t)
        {
            for (size_t i = 0; i < 50; ++i)
            {
                std::shared_lock lock(mutex);
                EXPECT_EQ(first, second);
            }
        });
    race.run();

    EXPECT_EQ(first, 100u);
    EXPECT_EQ(second, 100u);
}

WYRD_TEST(Wyrd, SharedMutexReadersAreInsideTogether)
{
    SharedMutex mutex;
    Gate first_is_inside;
    Gate second_is_inside;

    Race race;
    race.add(
        1,
        [&](size_t)
        {
            std::shared_lock lock(mutex);
            first_is_inside.open();
            second_is_inside.pass();
        });
    race.add(
        1,
        [&](size_t)
        {
            std::shared_lock lock(mutex);
            second_is_inside.open();
            first_is_inside.pass();
        });
    race.run();
}

WYRD_TEST(Wyrd, SharedMutexTryLockNeverEntersAHeldSection)
{
    SharedMutex mutex;
    Atomic<size_t> readers_inside{0};

    Race race;
    race.add(
        2,
        [&](size_t)
        {
            for (size_t i = 0; i < 50; ++i)
            {
                std::shared_lock lock(mutex);
                readers_inside.fetch_add(1);
                readers_inside.fetch_sub(1);
            }
        });
    race.add(
        2,
        [&](size_t)
        {
            for (size_t i = 0; i < 50; ++i)
            {
                std::unique_lock lock(mutex, std::try_to_lock);
                if (lock.owns_lock())
                    EXPECT_EQ(readers_inside.load(), 0u);
            }
        });
    race.run();
}

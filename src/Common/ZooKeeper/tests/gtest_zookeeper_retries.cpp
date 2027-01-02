#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/tests/gtest_global_context.h>
#include <Core/Settings.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/IAST.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace
{

QueryStatusPtr makeQueryStatus(const String & query_id)
{
    ClientInfo client_info;
    client_info.current_query_id = query_id;
    Settings settings;
    return std::make_shared<QueryStatus>(
        getContext().context,
        "INSERT INTO t VALUES (1)",
        /*normalized_query_hash_*/ 0,
        client_info,
        /*user_id_*/ std::nullopt,
        /*priority_handle_*/ QueryPriorities::Handle{},
        /*query_slot_*/ nullptr,
        /*memory_reservation_*/ nullptr,
        /*holds_admission_slot_*/ false,
        /*thread_group_*/ nullptr,
        IAST::QueryKind::Insert,
        settings,
        /*watch_start_nanoseconds*/ 0,
        /*is_internal*/ false);
}

ZooKeeperRetriesControl makeRetriesControl(UInt64 max_retries, QueryStatusPtr query_status = nullptr)
{
    return ZooKeeperRetriesControl(
        "gtest", /*logger_*/ nullptr, ZooKeeperRetriesInfo(max_retries, /*initial_backoff_ms_*/ 0, /*max_backoff_ms_*/ 0, query_status));
}

void throwHardwareKeeperError()
{
    throw zkutil::KeeperException(Coordination::Error::ZCONNECTIONLOSS);
}

/// Runs `f` and returns the code of the `DB::Exception` it throws, or fails the test if it does not throw one.
int thrownCode(auto && f)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    ADD_FAILURE() << "expected an exception";
    return 0;
}

}

TEST(ZooKeeperRetriesOnGiveUp, NotCalledOnSuccess)
{
    auto retries_ctl = makeRetriesControl(3);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&] { ++give_ups; });

    size_t attempts = 0;
    retries_ctl.retryLoop([&]
    {
        ++attempts;
        if (attempts == 1)
            throwHardwareKeeperError();
    });

    EXPECT_EQ(attempts, 2);
    EXPECT_EQ(give_ups, 0);
}

TEST(ZooKeeperRetriesOnGiveUp, NotCalledOnNonHardwareKeeperError)
{
    auto retries_ctl = makeRetriesControl(3);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&] { ++give_ups; });

    EXPECT_THROW(
        retries_ctl.retryLoop([&] { throw zkutil::KeeperException(Coordination::Error::ZNODEEXISTS); }),
        zkutil::KeeperException);
    EXPECT_EQ(give_ups, 0);
}

/// On the retry-limit path no exception is in flight, so an error recorded by the callback becomes the outcome.
TEST(ZooKeeperRetriesOnGiveUp, RetryLimitReportsUserErrorFromCallback)
{
    auto retries_ctl = makeRetriesControl(2);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&]
    {
        ++give_ups;
        retries_ctl.setUserError(Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "unknown status"));
    });

    size_t attempts = 0;
    EXPECT_EQ(thrownCode([&] { retries_ctl.retryLoop([&] { ++attempts; throwHardwareKeeperError(); }); }),
              ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
    EXPECT_EQ(attempts, 3);
    EXPECT_EQ(give_ups, 1);
}

TEST(ZooKeeperRetriesOnGiveUp, CalledOnStopRetries)
{
    auto retries_ctl = makeRetriesControl(10);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&] { ++give_ups; });

    EXPECT_EQ(thrownCode([&]
    {
        retries_ctl.retryLoop([&]
        {
            retries_ctl.setUserError(Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "stop"));
            retries_ctl.stopRetries();
        });
    }), ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
    EXPECT_EQ(give_ups, 1);
}

/// A non-Keeper exception is in flight when the callback runs, so it is kept as the outcome
/// even if the callback records a user error.
TEST(ZooKeeperRetriesOnGiveUp, NonKeeperExceptionKeepsExceptionInFlight)
{
    auto retries_ctl = makeRetriesControl(10);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&]
    {
        ++give_ups;
        retries_ctl.setUserError(Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "unknown status"));
    });

    size_t attempts = 0;
    EXPECT_EQ(thrownCode([&]
    {
        retries_ctl.retryLoop([&]
        {
            ++attempts;
            throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "memory limit");
        });
    }), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_EQ(attempts, 1);
    EXPECT_EQ(give_ups, 1);
}

/// A callback that must replace the exception in flight does so by throwing.
TEST(ZooKeeperRetriesOnGiveUp, NonKeeperExceptionReplacedByThrowingCallback)
{
    auto retries_ctl = makeRetriesControl(10);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&]
    {
        ++give_ups;
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "unknown status");
    });

    EXPECT_EQ(thrownCode([&]
    {
        retries_ctl.retryLoop([&] { throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "memory limit"); });
    }), ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
    EXPECT_EQ(give_ups, 1);
}

/// The query is cancelled between retries: the cancellation check gives up and keeps the cancellation as the outcome.
TEST(ZooKeeperRetriesOnGiveUp, CalledOnQueryCancellation)
{
    auto query_status = makeQueryStatus("gtest_zookeeper_retries_on_give_up_cancel");
    auto retries_ctl = makeRetriesControl(10, query_status);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&] { ++give_ups; });

    size_t attempts = 0;
    EXPECT_EQ(thrownCode([&]
    {
        retries_ctl.retryLoop([&]
        {
            ++attempts;
            query_status->cancelQuery(CancelReason::CANCELLED_BY_USER);
            throwHardwareKeeperError();
        });
    }), ErrorCodes::QUERY_WAS_CANCELLED);
    EXPECT_EQ(attempts, 1);
    EXPECT_EQ(give_ups, 1);
}

TEST(ZooKeeperRetriesOnGiveUp, QueryCancellationReplacedByThrowingCallback)
{
    auto query_status = makeQueryStatus("gtest_zookeeper_retries_on_give_up_cancel_replaced");
    auto retries_ctl = makeRetriesControl(10, query_status);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&]
    {
        ++give_ups;
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "unknown status");
    });

    EXPECT_EQ(thrownCode([&]
    {
        retries_ctl.retryLoop([&]
        {
            query_status->cancelQuery(CancelReason::CANCELLED_BY_USER);
            throwHardwareKeeperError();
        });
    }), ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
    EXPECT_EQ(give_ups, 1);
}

/// The callback runs at most once per `retryLoop` call, and again for a later `retryLoop` call that also gives up.
TEST(ZooKeeperRetriesOnGiveUp, CalledOncePerRetryLoop)
{
    auto retries_ctl = makeRetriesControl(10);
    size_t give_ups = 0;
    retries_ctl.onGiveUp([&] { ++give_ups; });

    for (size_t loop = 1; loop <= 2; ++loop)
    {
        EXPECT_EQ(thrownCode([&]
        {
            retries_ctl.retryLoop([&] { throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "memory limit"); });
        }), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
        EXPECT_EQ(give_ups, loop);
    }
}

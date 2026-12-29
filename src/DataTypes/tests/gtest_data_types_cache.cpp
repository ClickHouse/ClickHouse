#include <gtest/gtest.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/QueryScope.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/scope_guard_safe.h>
#include <Common/tests/gtest_global_context.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypesCache.h>
#include <Interpreters/Context.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <limits>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

ContextMutablePtr makeQueryContext(const String & query_id, const String & session_timezone)
{
    auto query_context = Context::createCopy(getContext().context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId(query_id);
    query_context->setSetting("session_timezone", session_timezone);
    return query_context;
}

/// The gtest binary's main thread already has a `MainThreadStatus` attached, and
/// `ThreadStatus`'s constructor asserts no `ThreadStatus` is already current on this
/// thread. Reset `current_thread` before constructing a local `ThreadStatus` and restore
/// it afterward, matching the `FileCacheTest` fixture pattern in gtest_filecache.cpp.
/// Declare this before the `ThreadStatus` it guards so construction/destruction order
/// (reverse of declaration) resets first and restores last.
struct ResetCurrentThreadGuard
{
    ResetCurrentThreadGuard() { current_thread = nullptr; }
    ~ResetCurrentThreadGuard() { current_thread = MainThreadStatus::get(); }
};

/// `DateTime` without an explicit timezone captures the current query's `session_timezone`
/// at construction (see TimezoneMixin and DateLUT::instance), so the timezone of the returned
/// type shows which query context the cached entry was built under.
String cachedDateTimeTimezone()
{
    auto type = getDataTypesCache().getType("DateTime");
    return assert_cast<const DataTypeDateTime &>(*type).getTimeZone().getTimeZone();
}

}

TEST(DataTypesCache, ReusesEntriesWithinOneQuery)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    auto query_context = makeQueryContext("data_types_cache_test_same_query", "UTC");
    auto query_scope = QueryScope::create(query_context);

    auto first = getDataTypesCache().getType("DateTime64(3)");
    auto second = getDataTypesCache().getType("DateTime64(3)");
    ASSERT_EQ(first.get(), second.get());
}

TEST(DataTypesCache, InvalidatedOnQueryContextChange)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    /// A long-lived thread serves one query, caching a context-dependent type...
    {
        auto query_context = makeQueryContext("data_types_cache_test_query_1", "Asia/Tokyo");
        auto query_scope = QueryScope::create(query_context);

        ASSERT_EQ(cachedDateTimeTimezone(), "Asia/Tokyo");
        /// The second lookup is served from the cache and must see the same context.
        ASSERT_EQ(cachedDateTimeTimezone(), "Asia/Tokyo");
    }

    /// ...and is then reused by another query with a different `session_timezone`.
    /// Without query-scoped invalidation, the thread-local cache would return the
    /// `DateTime` type constructed under the previous query's timezone.
    {
        auto query_context = makeQueryContext("data_types_cache_test_query_2", "Europe/Amsterdam");
        auto query_scope = QueryScope::create(query_context);

        ASSERT_EQ(cachedDateTimeTimezone(), "Europe/Amsterdam");
    }
}

TEST(DataTypesCache, InvalidatedOnQueryContextChangeForNestedDateTime)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    auto nested_time_zone = []
    {
        auto type = getDataTypesCache().getType("Array(DateTime)");
        return assert_cast<const DataTypeDateTime &>(*assert_cast<const DataTypeArray &>(*type).getNestedType()).getTimeZone().getTimeZone();
    };

    {
        auto query_context = makeQueryContext("data_types_cache_test_nested_query_1", "Asia/Tokyo");
        auto query_scope = QueryScope::create(query_context);
        ASSERT_EQ(nested_time_zone(), "Asia/Tokyo");
    }

    {
        auto query_context = makeQueryContext("data_types_cache_test_nested_query_2", "Europe/Amsterdam");
        auto query_scope = QueryScope::create(query_context);
        ASSERT_EQ(nested_time_zone(), "Europe/Amsterdam");
    }
}

TEST(DataTypesCache, PoolsNonPoolableSerializationsWithinOneQuery)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    auto query_context = makeQueryContext("data_types_cache_test_non_poolable_same_query", "UTC");
    auto query_scope = QueryScope::create(query_context);

    /// SerializationJSON has supportsPooling() == false (it holds mutable per-use state in
    /// its extraction tree, see the comment in SerializationJSON::create), but its contract
    /// only forbids reuse *across queries*: within one query, on one thread, pooling one
    /// instance across many lookups (and hence many rows) is the same trusted pattern
    /// ColumnDynamic's per-column serialization_cache already relies on.
    auto first_type = getDataTypesCache().getType("JSON");
    auto second_type = getDataTypesCache().getType("JSON");
    ASSERT_EQ(first_type.get(), second_type.get());

    auto first_serialization = getDataTypesCache().getSerialization("JSON");
    auto second_serialization = getDataTypesCache().getSerialization("JSON");
    ASSERT_FALSE(first_serialization->supportsPooling());
    ASSERT_EQ(first_serialization.get(), second_serialization.get());
}

TEST(DataTypesCache, InvalidatesNonPoolableSerializationsAcrossQueries)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    /// Kept alive (not just its raw address) across both query scopes: if only the address
    /// were recorded, the first cache entry could be destroyed once its query scope ends,
    /// and an unrelated later allocation could reuse the same address, making the comparison
    /// below pass even when invalidation was actually broken.
    SerializationPtr first_serialization;
    {
        auto query_context = makeQueryContext("data_types_cache_test_non_poolable_query_1", "UTC");
        auto query_scope = QueryScope::create(query_context);
        first_serialization = getDataTypesCache().getSerialization("JSON");
    }

    /// A new query on the same thread must not be served the previous query's pooled
    /// SerializationJSON instance: pooling supportsPooling() == false serializations is
    /// only safe because the cache is cleared on every query-context change.
    {
        auto query_context = makeQueryContext("data_types_cache_test_non_poolable_query_2", "UTC");
        auto query_scope = QueryScope::create(query_context);
        ASSERT_NE(getDataTypesCache().getSerialization("JSON").get(), first_serialization.get());
    }
}

TEST(DataTypesCache, InvalidatedOnSessionTimezoneChangeWithinOneContext)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    /// clickhouse-client keeps one long-lived client context attached to the client thread
    /// by a single query scope for the whole session, and mutates `session_timezone` on it
    /// in place between queries (see `ClientBase::onTimezoneUpdate`). The context identity
    /// never changes here, so the cache must track the setting value itself.
    auto client_context = makeQueryContext("data_types_cache_test_client_session", "Asia/Tokyo");
    auto query_scope = QueryScope::create(client_context);

    ASSERT_EQ(cachedDateTimeTimezone(), "Asia/Tokyo");

    /// The next query of the same client session changes the setting on the same context.
    client_context->setSetting("session_timezone", String("Europe/Amsterdam"));

    ASSERT_EQ(cachedDateTimeTimezone(), "Europe/Amsterdam");
}

TEST(DataTypesCache, InvalidatedOnSettingsReplacedWithinOneContext)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    auto other_context = makeQueryContext("data_types_cache_test_other_settings", "Europe/Amsterdam");
    auto client_context = makeQueryContext("data_types_cache_test_replaced_settings", "Asia/Tokyo");
    auto query_scope = QueryScope::create(client_context);

    ASSERT_EQ(cachedDateTimeTimezone(), "Asia/Tokyo");

    /// Replaces all settings of the attached context, including `session_timezone`, by copy assignment.
    client_context->setSettings(other_context->getSettingsRef());

    ASSERT_EQ(cachedDateTimeTimezone(), "Europe/Amsterdam");
}

TEST(DataTypesCache, InvalidatedOnQueryContextChangeWithoutSettingsChanges)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    /// Both contexts are created before the first query, so no setting changes between the two queries.
    auto first_context = makeQueryContext("data_types_cache_test_same_settings_query_1", "UTC");
    auto second_context = makeQueryContext("data_types_cache_test_same_settings_query_2", "UTC");

    SerializationPtr first_serialization;
    {
        auto query_scope = QueryScope::create(first_context);
        first_serialization = getDataTypesCache().getSerialization("JSON");
    }

    {
        auto query_scope = QueryScope::create(second_context);
        ASSERT_NE(getDataTypesCache().getSerialization("JSON").get(), first_serialization.get());
    }
}

/// Sanitizers replace `operator new`, so its allocations are not tracked and cannot hit the memory limit.
#if !defined(SANITIZER)

namespace
{

/// Looks up `DateTime` with every allocation failing, as under a memory limit, and returns the error code.
int lookUpWithFailingAllocations(ThreadStatus & thread_status)
{
    const Int64 saved_untracked_limit = thread_status.untracked_memory_limit;
    const Int64 saved_hard_limit = thread_status.memory_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
    SCOPE_EXIT_SAFE({
        thread_status.memory_tracker.setHardLimit(saved_hard_limit);
        thread_status.untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    });

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    thread_status.untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    /// Negative, so that every allocation exceeds it, whatever the lookup frees first.
    thread_status.memory_tracker.setHardLimit(std::numeric_limits<Int64>::min());

    try
    {
        getDataTypesCache().getType("DateTime");
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

}

TEST(DataTypesCache, InvalidatedOnSessionTimezoneChangeAfterFailedRefresh)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    auto client_context = makeQueryContext("data_types_cache_test_failed_refresh", "UTC");
    auto query_scope = QueryScope::create(client_context);

    ASSERT_EQ(cachedDateTimeTimezone(), "UTC");

    client_context->setSetting("session_timezone", String("America/Argentina/Buenos_Aires"));
    ASSERT_EQ(lookUpWithFailingAllocations(thread_status), ErrorCodes::MEMORY_LIMIT_EXCEEDED);

    /// The retry refills the cache in the new time zone, and the change back to the old one must not keep those entries.
    ASSERT_EQ(cachedDateTimeTimezone(), "America/Argentina/Buenos_Aires");
    client_context->setSetting("session_timezone", String("UTC"));
    ASSERT_EQ(cachedDateTimeTimezone(), "UTC");
}

TEST(DataTypesCache, InvalidatedOnQueryContextChangeAfterFailedRefresh)
{
    ResetCurrentThreadGuard reset_current_thread;
    ThreadStatus thread_status;

    /// Both contexts are created before the first query, so no setting changes between the two queries.
    auto first_context = makeQueryContext("data_types_cache_test_failed_refresh_query_1", "UTC");
    auto second_context = makeQueryContext("data_types_cache_test_failed_refresh_query_2", "America/Argentina/Buenos_Aires");

    {
        auto query_scope = QueryScope::create(first_context);
        ASSERT_EQ(cachedDateTimeTimezone(), "UTC");
    }

    auto query_scope = QueryScope::create(second_context);
    ASSERT_EQ(lookUpWithFailingAllocations(thread_status), ErrorCodes::MEMORY_LIMIT_EXCEEDED);

    ASSERT_EQ(cachedDateTimeTimezone(), "America/Argentina/Buenos_Aires");
    second_context->setSetting("session_timezone", String("UTC"));
    ASSERT_EQ(cachedDateTimeTimezone(), "UTC");
}

#endif

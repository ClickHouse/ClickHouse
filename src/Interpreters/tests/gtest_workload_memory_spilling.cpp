#include <gtest/gtest.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/WorkloadMemorySpilling.h>
#include <Common/CurrentThread.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>

#include <optional>

using namespace DB;

/// A thread of a query can outlive the entry of the query in the process list. Such a query has no memory reservation.
TEST(WorkloadMemorySpilling, FinishedQueryIsNotDrivenByWorkload)
{
    auto query_context = Context::createCopy(getContext().context);
    query_context->makeQueryContext();

    std::optional<ThreadStatus> thread_status;
    if (!CurrentThread::isInitialized())
        thread_status.emplace();
    auto thread_group = std::make_shared<ThreadGroup>(query_context, 0);
    ThreadGroupSwitcher switcher(thread_group, ThreadName::UNKNOWN, /*allow_existing_group=*/true);

    auto query_status = std::make_shared<QueryStatus>(
        query_context, "", 0, query_context->getClientInfo(), std::nullopt, QueryPriorities::Handle{}, nullptr, nullptr, nullptr,
        IAST::QueryKind::Select, query_context->getSettingsRef(), 0, /*is_internal=*/false);
    query_context->setProcessListElement(query_status);
    EXPECT_FALSE(isSpillingDrivenByWorkload(query_context->getSettingsRef()));

    query_status.reset();
    EXPECT_FALSE(isSpillingDrivenByWorkload(query_context->getSettingsRef()));
}

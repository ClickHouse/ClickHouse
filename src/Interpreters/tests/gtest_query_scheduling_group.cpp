#include <Interpreters/Context.h>
#include <Interpreters/QuerySchedulingGroup.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Common/tests/gtest_global_context.h>

#include <gtest/gtest.h>

#include <barrier>
#include <thread>
#include <vector>

using namespace DB;

namespace
{

ContextMutablePtr makeQuery()
{
    auto query = Context::createCopy(getContext().context);
    query->makeQueryContext();
    return query;
}

QuerySchedulingGroupPtr makeGroup()
{
    return std::make_shared<QuerySchedulingGroup>(/*classifier_=*/ nullptr);
}

/// Joins the query whose group has id `group_id`, the way a stateless worker does.
QuerySchedulingGroupPtr join(const UUID & group_id)
{
    return QuerySchedulingGroup::getOrCreate(group_id, "all", ClassifierSettings{});
}

}

/// A copy of a query context, such as the context of a subquery, uses the group of its query, also when
/// it sets its own scheduling settings.
TEST(QuerySchedulingGroup, CopyOfQueryContextUsesItsGroup)
{
    auto query = makeQuery();
    auto subquery = Context::createCopy(query);
    subquery->setSetting("weight", Field(2.0));

    ASSERT_NE(query->getSchedulingGroup(), nullptr);
    EXPECT_EQ(subquery->getSchedulingGroup(), query->getSchedulingGroup());
    EXPECT_EQ(subquery->getWorkloadClassifier(), query->getWorkloadClassifier());
}

/// A part of a query with its own query context joins the group of its query, also when it sets its own
/// workload.
TEST(QuerySchedulingGroup, PartJoinsGroupOfItsQuery)
{
    auto query = makeQuery();
    auto part = makeQuery();
    part->setSetting("workload", Field("other"));
    part->setParentSchedulingGroup(query->getSchedulingGroup());

    EXPECT_EQ(part->getSchedulingGroup(), query->getSchedulingGroup());
}

/// A task of a distributed plan that runs in the process of the query has a query context of its own, made
/// from the in-process executor's copy of the query context, and uses the classifier of the query.
TEST(QuerySchedulingGroup, LocalTaskUsesClassifierOfItsQuery)
{
    auto query = makeQuery();
    auto executor_context = Context::createCopy(query);
    executor_context->setSetting("make_distributed_plan", Field(false));

    auto task = makeLocalTaskContext(executor_context);

    EXPECT_EQ(task->getWorkloadClassifier(), query->getWorkloadClassifier());
}

/// Another query gets a group of its own, also when its context is a copy of a query context.
TEST(QuerySchedulingGroup, NewQueryGetsItsOwnGroup)
{
    auto query = makeQuery();
    auto other = Context::createCopy(query);
    other->makeQueryContext();

    EXPECT_NE(other->getSchedulingGroup(), query->getSchedulingGroup());
}

/// Parts of one query that join concurrently, with no group registered yet, get one group.
TEST(QuerySchedulingGroup, ConcurrentJoinGetsOneGroup)
{
    const auto group_id = UUIDHelpers::generateV4();
    constexpr size_t num_threads = 16;
    std::vector<QuerySchedulingGroupPtr> joined(num_threads);
    std::barrier<> start(num_threads);

    std::vector<std::thread> threads;
    for (size_t i = 0; i < num_threads; ++i)
        threads.emplace_back([&, i]
        {
            start.arrive_and_wait();
            joined[i] = join(group_id);
        });
    for (auto & thread : threads)
        thread.join();

    for (const auto & group : joined)
        EXPECT_EQ(group, joined.front());
    EXPECT_EQ(joined.front()->getId(), group_id);
}

/// A part joins the group the initiator registered.
TEST(QuerySchedulingGroup, PartJoinsRegisteredGroup)
{
    auto initiator = makeGroup();
    QuerySchedulingGroup::registerGroup(initiator);

    EXPECT_EQ(join(initiator->getId()), initiator);
    EXPECT_NE(join(UUIDHelpers::generateV4()), initiator);
}

/// A part whose group is no longer alive gets a new one.
TEST(QuerySchedulingGroup, ExpiredGroupIsReplaced)
{
    const auto group_id = UUIDHelpers::generateV4();
    QuerySchedulingGroup::registerGroup(std::make_shared<QuerySchedulingGroup>(nullptr, group_id));

    auto group = join(group_id);
    ASSERT_NE(group, nullptr);
    EXPECT_EQ(join(group_id), group);
}

/// A task from another server joins the group of its query by id, also with a workload of its own.
TEST(QuerySchedulingGroup, TaskJoinsGroupById)
{
    auto query = makeQuery();
    QuerySchedulingGroup::registerGroup(query->getSchedulingGroup());

    auto task = makeQuery();
    task->setSetting("workload", Field("other"));
    task->setSchedulingGroupId(query->getSchedulingGroup()->getId());

    EXPECT_EQ(task->getSchedulingGroup(), query->getSchedulingGroup());
}

/// Tasks of one query on a server where the query does not run share one group.
TEST(QuerySchedulingGroup, TasksWithOneGroupIdShareGroup)
{
    const auto group_id = UUIDHelpers::generateV4();
    auto first = makeQuery();
    first->setSchedulingGroupId(group_id);
    auto second = makeQuery();
    second->setSchedulingGroupId(group_id);

    EXPECT_EQ(first->getSchedulingGroup(), second->getSchedulingGroup());
    EXPECT_EQ(first->getSchedulingGroup()->getId(), group_id);
}

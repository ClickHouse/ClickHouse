#include <Interpreters/Context.h>
#include <Interpreters/QuerySchedulingGroup.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Common/tests/gtest_global_context.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

ContextMutablePtr makeQuery()
{
    auto query = Context::createCopy(getContext().context);
    query->makeQueryContext();
    return query;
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

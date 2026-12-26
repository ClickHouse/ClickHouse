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

/// A query that knows the distributed query it belongs to, as the initial query or as a secondary one.
ContextMutablePtr makeDistributedQuery(ClientInfo::QueryKind kind, const String & initial_query_id, Int64 start_time_microseconds)
{
    auto query = makeQuery();
    auto client_info = query->getClientInfo();
    client_info.query_kind = kind;
    client_info.initial_query_id = initial_query_id;
    client_info.initial_query_start_time_microseconds = start_time_microseconds;
    query->setClientInfo(client_info);
    return query;
}

constexpr auto INITIAL = ClientInfo::QueryKind::INITIAL_QUERY;
constexpr auto SECONDARY = ClientInfo::QueryKind::SECONDARY_QUERY;

const UUID ALICE{UInt128(1)};
const UUID BOB{UInt128(2)};
const UUID DEFAULT{UInt128(3)};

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

/// A secondary query joins the group of its query on this server, also under another workload.
TEST(QuerySchedulingGroup, SecondaryQueryJoinsGroupOfItsQuery)
{
    auto initial = makeDistributedQuery(INITIAL, "join", 1);
    auto secondary = makeDistributedQuery(SECONDARY, "join", 1);
    secondary->setSetting("workload", Field("other"));

    auto group = initial->getSchedulingGroup();
    EXPECT_EQ(secondary->getSchedulingGroup(), group);
}

/// Secondary queries of one query share a group on a server that does not run the initial query.
TEST(QuerySchedulingGroup, SecondaryQueriesShareGroupWithoutInitialQuery)
{
    auto first = makeDistributedQuery(SECONDARY, "remote", 1);
    auto second = makeDistributedQuery(SECONDARY, "remote", 1);

    EXPECT_EQ(first->getSchedulingGroup(), second->getSchedulingGroup());
}

/// The query id is unique only on the server of the initial query, so the start time has to match too.
TEST(QuerySchedulingGroup, SameQueryIdFromTwoServersIsTwoQueries)
{
    auto first = makeDistributedQuery(SECONDARY, "same", 1);
    auto second = makeDistributedQuery(SECONDARY, "same", 2);
    auto unknown_start = makeDistributedQuery(SECONDARY, "same", 0);

    EXPECT_NE(first->getSchedulingGroup(), second->getSchedulingGroup());
    EXPECT_NE(unknown_start->getSchedulingGroup(), first->getSchedulingGroup());
}

/// A query that runs inside another one with a copy of its client info does not join it and does not take its place.
TEST(QuerySchedulingGroup, InnerQueryDoesNotReplaceGroup)
{
    auto outer = makeDistributedQuery(INITIAL, "inner", 1);
    auto group = outer->getSchedulingGroup();
    auto inner = makeDistributedQuery(INITIAL, "inner", 1);
    EXPECT_NE(inner->getSchedulingGroup(), group);

    auto secondary = makeDistributedQuery(SECONDARY, "inner", 1);
    EXPECT_EQ(secondary->getSchedulingGroup(), group);
}

/// A secondary query with the id of another user's query does not join it, whichever of the two comes first.
TEST(QuerySchedulingGroup, OtherUserDoesNotJoin)
{
    const QuerySchedulingGroup::DistributedQueryID id{"other_user", 1};
    auto forged = std::make_shared<QuerySchedulingGroup>(nullptr);
    auto initial = std::make_shared<QuerySchedulingGroup>(nullptr);
    EXPECT_EQ(QuerySchedulingGroup::registerGroup(id, BOB, forged, /* is_initial_query= */ false), forged);
    EXPECT_EQ(QuerySchedulingGroup::registerGroup(id, ALICE, initial, /* is_initial_query= */ true), initial);

    EXPECT_EQ(QuerySchedulingGroup::find(id, BOB, "bob"), forged);
    EXPECT_EQ(QuerySchedulingGroup::find(id, ALICE, "alice"), initial);
    /// Another user who got the name of the user of the query.
    EXPECT_EQ(QuerySchedulingGroup::find(id, DEFAULT, "alice"), nullptr);
}

/// A secondary query that the server of the initial query sent as another user joins the group.
TEST(QuerySchedulingGroup, RemoteUserOfInitialQueryJoins)
{
    const QuerySchedulingGroup::DistributedQueryID id{"remote_user", 1};
    auto initial = std::make_shared<QuerySchedulingGroup>(nullptr);
    QuerySchedulingGroup::registerGroup(id, ALICE, initial, /* is_initial_query= */ true);
    QuerySchedulingGroup::addRemoteUser(id, "default");

    EXPECT_EQ(QuerySchedulingGroup::find(id, DEFAULT, "default"), initial);
    EXPECT_EQ(QuerySchedulingGroup::find(id, BOB, "bob"), nullptr);
}

/// The id of a secondary query can be made up, so it does not open its group for the queries of another user.
TEST(QuerySchedulingGroup, SecondaryQueryDoesNotAddRemoteUser)
{
    const QuerySchedulingGroup::DistributedQueryID id{"forged", 1};
    auto forged = std::make_shared<QuerySchedulingGroup>(nullptr);
    QuerySchedulingGroup::registerGroup(id, BOB, forged, /* is_initial_query= */ false);
    QuerySchedulingGroup::addRemoteUser(id, "alice");

    EXPECT_EQ(QuerySchedulingGroup::find(id, ALICE, "alice"), nullptr);
}

/// The registry does not keep a group alive.
TEST(QuerySchedulingGroup, FinishedQueryIsForgotten)
{
    const QuerySchedulingGroup::DistributedQueryID id{"finished", 1};
    auto group = std::make_shared<QuerySchedulingGroup>(nullptr);
    auto forged = std::make_shared<QuerySchedulingGroup>(nullptr);
    QuerySchedulingGroup::registerGroup(id, ALICE, group, /* is_initial_query= */ true);
    QuerySchedulingGroup::registerGroup(id, BOB, forged, /* is_initial_query= */ false);
    QuerySchedulingGroup::addRemoteUser(id, "default");
    EXPECT_EQ(QuerySchedulingGroup::find(id, DEFAULT, "default"), group);

    group.reset();
    EXPECT_EQ(QuerySchedulingGroup::find(id, ALICE, "alice"), nullptr);
    EXPECT_EQ(QuerySchedulingGroup::find(id, DEFAULT, "default"), nullptr);
    EXPECT_EQ(QuerySchedulingGroup::find(id, BOB, "bob"), forged);
}

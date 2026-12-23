#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/OptimizerContext.h>
#include <Common/Logger.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class Memo
{
public:
    explicit Memo(LoggerPtr log_)
        : log(log_)
    {}

    GroupId addGroup(GroupExpressionPtr group_expression);

    GroupPtr getGroup(GroupId group_id);
    [[nodiscard]] GroupConstPtr getGroup(GroupId group_id) const;

    [[nodiscard]] size_t getGroupCount() const { return groups_by_id.size(); }

    [[nodiscard]] const OptimizerContext & getContext() const { return context; }
    void setContext(OptimizerContext context_) { context = std::move(context_); }

    void dump(WriteBuffer & out) const;
    [[nodiscard]] String dump() const;

    /// The group of the writer of the result `result_id` of a common subplan; its readers take their
    /// statistics from it.
    void setSubqueryResultWriterGroup(size_t result_id, GroupId group_id);
    [[nodiscard]] GroupId getSubqueryResultWriterGroup(size_t result_id) const;

private:
    LoggerPtr log;
    VectorWithMemoryTracking<GroupPtr> groups_by_id;
    OptimizerContext context;
    UnorderedMapWithMemoryTracking<size_t, GroupId> subquery_result_writer_groups;
};

}

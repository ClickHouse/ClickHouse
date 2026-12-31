#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/OptimizerContext.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Core/UUID.h>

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

    /// The group of the step that writes the common buffer `buffer_id`; the step that reads it takes its
    /// statistics from it.
    void setCommonBufferWriterGroup(const UUID & buffer_id, GroupId group_id);
    [[nodiscard]] GroupId getCommonBufferWriterGroup(const UUID & buffer_id) const;

private:
    LoggerPtr log;
    VectorWithMemoryTracking<GroupPtr> groups_by_id;
    OptimizerContext context;
    MapWithMemoryTracking<UUID, GroupId> common_buffer_writer_groups;
};

}

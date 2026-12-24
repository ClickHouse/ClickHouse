#pragma once

#include <boost/noncopyable.hpp>
#include <Core/Block.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>


namespace DB
{

/// The interface that determines how tasks for reading (MergeTreeReadTask)
/// are distributed among data parts with ranges.
class IMergeTreeReadPool : private boost::noncopyable
{
public:
    virtual ~IMergeTreeReadPool() = default;
    [[nodiscard]] virtual String getName() const = 0;
    [[nodiscard]] virtual Block getHeader() const = 0;

    /// Returns true if tasks are returned in the same order as the order of ranges passed to pool
    [[nodiscard]] virtual bool preservesOrderOfRanges() const = 0;

    /// task_idx is an implementation defined identifier that helps
    /// to get required task. E.g. it may be number of thread in case of Default reading type or an index of a part in case of InOrder/InReverseOrder reading type.
    virtual MergeTreeReadTaskPtr getTask(size_t task_idx, MergeTreeReadTask * previous_task) = 0;
    virtual void profileFeedback(ReadBufferFromFileBase::ProfileInfo info) = 0;

    /// Changes a task that is not being read yet, and the next tasks of its part, to compute the virtual columns `columns` of
    /// text indexes by the predicates that they replaced in the query.
    virtual void computeTextIndexColumnsInTask(MergeTreeReadTask & task, const NameSet & columns) = 0;
};

using MergeTreeReadPoolPtr = std::shared_ptr<IMergeTreeReadPool>;

}

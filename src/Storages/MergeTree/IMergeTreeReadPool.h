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
    /// The columns read from the parts, before the row-level filter and `PREWHERE` are applied.
    [[nodiscard]] virtual Block getHeader() const = 0;
    /// The header of the chunks returned by the processors of the pool, after the row-level filter and `PREWHERE`.
    [[nodiscard]] virtual const Block & getResultHeader() const = 0;
    /// The steps of the row-level filter, index reads and `PREWHERE`. All processors of the pool execute them
    /// concurrently, so their `ExpressionActions` must be thread-safe.
    [[nodiscard]] virtual const PrewhereExprInfo & getPrewhereActions() const = 0;

    /// Returns true if tasks are returned in the same order as the order of ranges passed to pool
    [[nodiscard]] virtual bool preservesOrderOfRanges() const = 0;

    /// task_idx is an implementation defined identifier that helps
    /// to get required task. E.g. it may be number of thread in case of Default reading type or an index of a part in case of InOrder/InReverseOrder reading type.
    virtual MergeTreeReadTaskPtr getTask(size_t task_idx, MergeTreeReadTask * previous_task) = 0;
    virtual void profileFeedback(ReadBufferFromFileBase::ProfileInfo info) = 0;
};

using MergeTreeReadPoolPtr = std::shared_ptr<IMergeTreeReadPool>;

}

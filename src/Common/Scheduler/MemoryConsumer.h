#pragma once

#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <boost/intrusive/list.hpp>

namespace DB
{

/// Memory used without admission. Each consumer publishes its own absolute size, so shards
/// never contend on a workload counter. `MemoryWorker` samples all consumers once per tick.
class MemoryConsumer
{
public:
    class Group;

    explicit MemoryConsumer(Group & group_);
    ~MemoryConsumer();
    MemoryConsumer(const MemoryConsumer &) = delete;
    MemoryConsumer & operator=(const MemoryConsumer &) = delete;

    void setUsage(Int64 bytes) { usage.store(bytes, std::memory_order_relaxed); }

    static Group & system();

private:
    Group & group;
    std::atomic<Int64> usage{0};
    boost::intrusive::list_member_hook<> hook;
};

using MemoryConsumerPtr = std::unique_ptr<MemoryConsumer>;

/// A group outlives its consumers and stays valid across workload and resource reconfiguration.
class MemoryConsumer::Group
{
public:
    MemoryConsumerPtr add() { return std::make_unique<MemoryConsumer>(*this); }
    Int64 getUsage() const;

private:
    friend class MemoryConsumer;
    mutable std::mutex mutex;
    boost::intrusive::list<MemoryConsumer,
        boost::intrusive::member_hook<MemoryConsumer, boost::intrusive::list_member_hook<>, &MemoryConsumer::hook>> consumers;
};

}

#pragma once

#include <Processors/ISpillable.h>

#include <utility>

namespace DB
{

/// Owned by a processor or shared state to expose `ISpillable` through composition.
template <typename Owner>
class SpillableAdapter final : public ISpillable
{
public:
    explicit SpillableAdapter(Owner & owner_) : owner(owner_) {}

    ProcessorMemoryStats getMemoryStats() const override
    {
        return std::as_const(owner).getMemoryStats();
    }

    size_t spill(size_t at_least_bytes) override
    {
        return owner.spill(at_least_bytes);
    }

    const TemporaryDataOnDiskScope * getSpillScope() const override
    {
        if constexpr (requires { std::as_const(owner).getSpillScope(); })
            return std::as_const(owner).getSpillScope();
        else
            return nullptr;
    }

private:
    Owner & owner;
};

/// The same, for an owner with more than one spill target: each target calls its own pair of members.
template <typename Owner, ProcessorMemoryStats (Owner::*get_memory_stats)() const, size_t (Owner::*do_spill)(size_t)>
class SpillableMemberAdapter final : public ISpillable
{
public:
    explicit SpillableMemberAdapter(Owner & owner_) : owner(owner_) {}

    ProcessorMemoryStats getMemoryStats() const override
    {
        return (std::as_const(owner).*get_memory_stats)();
    }

    size_t spill(size_t at_least_bytes) override
    {
        return (owner.*do_spill)(at_least_bytes);
    }

private:
    Owner & owner;
};

}

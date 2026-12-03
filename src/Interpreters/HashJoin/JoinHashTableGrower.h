#pragma once

namespace DB
{

/// Whether the buckets of a build slot may grow, and whether an insert found one at its fill limit. Shared by the buckets of the
/// slot and read and written only under the slot lock, see `BuildSlots`.
struct JoinGrowthStop
{
    bool refuse = false;
    bool refused = false;
};

/// The grower of a bucket of a join map. While `growth_stop` refuses the growth, an insert that fills the bucket above its limit
/// keeps the key and leaves the bucket as it is, and the insert loop stops after that row. The bucket has free cells still,
/// because its limit is below the limit of its buffer.
template <typename Base>
class JoinHashTableGrower : public Base
{
public:
    JoinGrowthStop * growth_stop = nullptr;

    /// Called by the hash table instead of a resize, see `HashTable::emplaceNonZeroImpl`.
    [[nodiscard]] bool refusesGrowth() const
    {
        if (!growth_stop || !growth_stop->refuse)
            return false;
        growth_stop->refused = true;
        return true;
    }
};

}

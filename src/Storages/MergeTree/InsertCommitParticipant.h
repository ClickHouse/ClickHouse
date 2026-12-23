#pragma once

#include <Common/ZooKeeper/IKeeper.h>
#include <Core/UUID.h>
#include <Processors/Chunk.h>

namespace DB
{
/// Lets the author of a block take part in the Keeper transaction that commits it to a `ReplicatedMergeTree` table.
class IInsertCommitParticipant
{
public:
    virtual ~IInsertCommitParticipant() = default;

    /// Adds operations to the transaction, or throws to refuse the part. Called again if the commit is repeated with another block number.
    virtual void addOperations(Int64 block_number, size_t rows, Coordination::Requests & ops) = 0;

    /// Nothing was committed, because one of these operations failed. The insert throws after that.
    virtual void onConflict() = 0;
};

class InsertCommitParticipantInfo : public ChunkInfoCloneable<InsertCommitParticipantInfo>
{
public:
    InsertCommitParticipantInfo(const UUID & table_, std::shared_ptr<IInsertCommitParticipant> participant_)
        : table(table_)
        , participant(std::move(participant_))
    {
    }

    /// The block can also go to other tables, through materialized views.
    UUID table;
    std::shared_ptr<IInsertCommitParticipant> participant;
};
}

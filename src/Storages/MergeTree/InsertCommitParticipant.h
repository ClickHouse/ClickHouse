#pragma once

#include <Common/ZooKeeper/IKeeper.h>
#include <Core/UUID.h>
#include <Processors/Chunk.h>
#include <Core/Block.h>

namespace DB
{
/// Lets the author of a block take part in the Keeper transaction that commits it to a `ReplicatedMergeTree` table.
class IInsertCommitParticipant
{
public:
    virtual ~IInsertCommitParticipant() = default;

    /// The rows of an insert, before they are split into partitions. Called again for the rows that are left after
    /// duplicates were removed, as they were inserted.
    virtual void beforeSplit(Block &) const { }
    /// The rows of one part. Called again if some of them turn out to be duplicates, with the others.
    virtual void beforeWrite(Block &) const { }

    /// Adds operations to the transaction, or throws to refuse the part. Called again if the commit is repeated with another block number.
    virtual void addOperations(Int64 block_number, size_t rows, Coordination::Requests & ops) = 0;

    /// Nothing was committed, because one of these operations failed. The insert throws after that, unless this throws already.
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

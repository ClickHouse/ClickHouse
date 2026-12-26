#pragma once

#include <base/types.h>

#include <memory>

namespace DB
{

/** Tells a metadata storage whether this server is still the one that writes under a path that it shares with other
  * servers (see `IMetadataStorage::registerPathSharedWithOtherServers`).
  *
  * The servers choose the writer among themselves, one at a time (a `MergeTree` table with `leader_election` does it
  * with a lease). Every time a server is chosen it gets an epoch: a number greater than every epoch it had before.
  *
  * The storage needs it for what it does on its own after a failure. A transaction that failed in the middle is
  * reversed by more writes, and the storage repeats them until the object storage accepts them, which can be long
  * after the failure. By then another server may be the writer. It has read what the transaction had written and may
  * rely on it: a directory that the transaction renamed can be a data part that the other server has loaded, after
  * which it removed the parts that this part replaces. So the reversal is made only while this server is the writer
  * in the epoch in which the transaction started to change the storage, and it is not made at all once the
  * transaction has renamed a directory (see `UndoFence`). Otherwise everything stays as after a server that stopped
  * in the middle of the transaction, which the other servers have to handle anyway.
  */
class ISharedPathWriter
{
public:
    virtual ~ISharedPathWriter() = default;

    /// The epoch in which this server was chosen as the writer the last time, or zero if it never was.
    [[nodiscard]] virtual UInt64 getEpoch() const = 0;

    /// Whether this server is the writer now and was chosen in `epoch`.
    [[nodiscard]] virtual bool isWriterInEpoch(UInt64 epoch) const = 0;

    /// The storage did not reverse a transaction that failed in `epoch`, so what is stored under the path is no
    /// longer what this server has in memory. The same holds when the transaction failed because it found a
    /// directory under the path with another name than the one that this server has in memory: a rename that an
    /// earlier writer sent while it still was the writer has reached the object storage late. The server must not
    /// go on as the writer of that epoch: it has to read the storage again before it writes there, as a server that
    /// becomes the writer does.
    virtual void onRollbackAbandoned(UInt64 epoch) const noexcept = 0;
};

using SharedPathWriterPtr = std::shared_ptr<const ISharedPathWriter>;

}

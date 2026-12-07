#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/ISharedPathWriter.h>

#include <Common/Logger.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/noncopyable.hpp>

#include <functional>
#include <string>
#include <string_view>

namespace DB
{

/** Repeats a stage of an `undo` until object storage accepts it.
  *
  * An `undo` that stops halfway leaves its earlier writes behind while the failed transaction publishes nothing, so
  * object storage describes a filesystem this process does not have until the next load. What is stored is unknown
  * from here, so the reversal does not give up; a stage that succeeded never repeats. A stage that keeps failing holds
  * the thread, and the metadata lock with it, which is deliberate - a disk whose metadata cannot be repaired must not
  * accept more metadata.
  *
  * `LOGICAL_ERROR`, `CORRUPTED_DATA` and `READONLY` are not repeated, because asking again repairs nothing. A stage
  * throws `CORRUPTED_DATA` when the blob it has to restore exists nowhere; `MetadataOperationsHolder::rollback` then
  * stops, and the operations below it keep their writes. `READONLY` comes from an object storage that refuses every
  * write for its whole life, so the transaction wrote nothing there to reverse.
  *
  * A stage is not started, and `ABORTED` is thrown instead, once the `UndoFence` of the thread refuses the reversal.
  * The rollback stops then in the same way.
  */
void undoWithRetries(const LoggerPtr & log, std::string_view description, const std::function<void()> & stage);

/** Repeats a stage that finishes a change which is not going to be reversed, until object storage accepts it.
  *
  * A transaction that has sent the request that gives a directory its new name under a path shared with other
  * servers is not reversed (see `UndoFence`). If that request fails, it is not known whether it has reached object
  * storage, and the directories inside the renamed one have their new paths already. So the stage reads what is
  * stored and sends the request again if it has to.
  *
  * A stage is not started, and `ABORTED` is thrown instead, once this server is not the writer of the paths of the
  * transaction in the epoch that the `UndoFence` of the thread remembers: object storage is then left as after a
  * server that has stopped in the middle of the rename. `LOGICAL_ERROR`, `CORRUPTED_DATA`, `READONLY` and `ABORTED`
  * are not repeated; a stage throws `ABORTED` when another server has changed what it has to write over.
  */
void finishWithRetries(const LoggerPtr & log, std::string_view description, const std::function<void()> & stage);

/** Tells the stages of an `undo` whether they may still change the object storage.
  *
  * Under a path that this server shares with other servers, a reversal is a write that may land on what another
  * server has done since the failure (see `ISharedPathWriter`). The fence holds the writers of the paths that a
  * transaction changes, each with its epoch as of the moment when the transaction started to change the storage, and
  * allows the reversal only while this server is the writer of every such path in that epoch. It is asked before
  * every attempt of every stage, because a stage can be repeated for longer than a server stays the writer.
  *
  * A check before a request does not tell when the request reaches the object storage: the request can stall on its
  * way for longer than this server stays the writer. That matters for a directory that the transaction has renamed.
  * Under its new name the directory can be all that another server needs to take it for good: a data part under its
  * final name, the result of a merge, after which that server removes the parts that the merge replaced. A late
  * reversal would take away the only copy of their rows. So a transaction that has renamed a directory under such
  * a path is never reversed, whoever the writer is (see `onDirectoryRename`).
  *
  * A directory has its new name when its own `prefix.path` object has it. The directories inside it have objects of
  * their own, and a rename gives them their new paths before that (see
  * `MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::execute`): alone they are not a directory that another
  * server takes, so a rename that fails among them is reversed like any other change.
  */
class UndoFence : private boost::noncopyable
{
public:
    /// Remembers the writer with its epoch as of now.
    void add(SharedPathWriterPtr writer);

    /// Remembers a path, shared with other servers, that the transaction changes something under.
    void addSharedPath(std::string path);

    /// The fence of the transaction that this thread commits (see `Scope`), if the directory is under one of the
    /// paths, shared with other servers, that the transaction changes. Null otherwise.
    /// The operations of the transaction ask it to tell whether what they write to the object storage has to be
    /// conditional on what is stored there (see
    /// `MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::setConditionalOnStoredState`).
    static UndoFence * getOfCurrentTransactionForSharedDirectory(std::string_view normalized_directory);

    /// The transaction is about to send the request that gives a directory another name: the one for the directory
    /// itself, after the directories inside it have got their new paths.
    /// Does nothing if the transaction changes no path that is shared with other servers.
    void onDirectoryRename();

    /// The transaction has found that a directory under a path that is shared with other servers is stored under
    /// another name than the one that this server has in memory (see
    /// `MetadataStorageFromPlainObjectStorageMoveDirectoryOperation::setConditionalOnStoredState`). So another
    /// server has written there, and a reversal would write over it what this server remembers. The writers are told
    /// at once: the operation that has found it has changed nothing, so no stage of an `undo` may ever ask.
    /// Does nothing if the transaction changes no path that is shared with other servers.
    void onStoredStateDiffers();

    /// False after `onDirectoryRename` and after `onStoredStateDiffers`, and from the first time that this server is
    /// not the writer of one of the paths in the remembered epoch. The writers are told then that the transaction is
    /// not reversed (see `ISharedPathWriter::onRollbackAbandoned`).
    bool mayUndo();

    /// Whether this server is the writer of every path of the transaction in the remembered epoch. Unlike `mayUndo`,
    /// it does not depend on what the transaction has done: it is for `finishWithRetries`.
    [[nodiscard]] bool isWriterOfSharedPaths() const;

    /// Whether `mayUndo` returned false, so a part of the failed transaction was left in the object storage.
    [[nodiscard]] bool hasRefused() const { return refused; }

    /// Why `mayUndo` returned false, for a message.
    [[nodiscard]] std::string_view getReasonOfRefusal() const;

    /// While it lives, `undoWithRetries` asks the fence before every attempt of a stage that it runs in this thread.
    class Scope : private boost::noncopyable
    {
    public:
        explicit Scope(UndoFence & fence);
        ~Scope();

    private:
        UndoFence * const previous;
    };

private:
    struct Entry
    {
        SharedPathWriterPtr writer;
        UInt64 epoch = 0;
    };

    VectorWithMemoryTracking<Entry> entries;
    VectorWithMemoryTracking<std::string> shared_paths;
    bool renamed_directory = false;
    bool stored_state_differs = false;
    bool refused = false;
};

}

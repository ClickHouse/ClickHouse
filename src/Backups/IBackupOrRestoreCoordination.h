#pragma once

#include <exception>


namespace DB
{

/// The part of the coordination of `BACKUP` and `RESTORE` which is the same for both:
/// how a host lets other hosts know about an error or the end of its work, and how the coordination info is removed.
/// See `IBackupCoordination` and `IRestoreCoordination`.
class IBackupOrRestoreCoordination
{
public:
    virtual ~IBackupOrRestoreCoordination() = default;

    /// Sets that other hosts work on this backup or restore too: the query was sent to them, or the current host isn't the initiator.
    /// After an error, the caller checks it to decide whether to wait for other hosts, and whether removing what the operation
    /// left behind requires all hosts to have finished or only the current one.
    virtual void setQueryIsSentToOtherHosts() = 0;
    [[nodiscard]] virtual bool isQuerySentToOtherHosts() const = 0;

    /// Lets other hosts know that the current host has encountered an error.
    virtual void setError(std::exception_ptr exception, bool throw_if_error) = 0;

    /// Returns true if some host (the current host or one of the other hosts) has encountered an error.
    [[nodiscard]] virtual bool isErrorSet() const = 0;

    /// Waits until all the other hosts finish their work.
    /// Stops waiting and throws an exception if another host encounters an error or if some host gets cancelled.
    virtual void waitOtherHostsFinish(bool throw_if_error) const = 0;

    /// Lets other hosts know that the current host has finished its work.
    virtual void finish(bool throw_if_error) = 0;

    /// Returns true if this host finished its work (i.e. `finish` was called successfully).
    [[nodiscard]] virtual bool finished() const = 0;

    /// Returns true if all the hosts finished their work.
    [[nodiscard]] virtual bool allHostsFinished() const = 0;

    /// Removes temporary nodes in ZooKeeper.
    virtual void cleanup(bool throw_if_error) = 0;
};

}

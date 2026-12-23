#pragma once

#include <base/types.h>

#include <chrono>
#include <string_view>

/// Locking of the files that MIT Kerberos tools share with us: credential caches and keytabs.
namespace DB::Kerberos
{

/// Whether `lockWholeFile` takes open file description locks (Linux). They belong to the descriptor, so threads of one
/// process exclude each other. Elsewhere (macOS, FreeBSD) the lock is a POSIX record lock, which belongs to the process:
/// a second lock of the same process replaces the first one instead of waiting, and closing any descriptor of the file
/// in any thread releases it. Callers then hold `InProcessFileLock` from the open of the file to the close.
bool hasOpenFileDescriptionLocks();

/// The time by which a wait for a lock gives up. MIT waits without a limit; a stuck `kinit`, a reader that keeps a
/// shared lock or a stalled NFS lock server would then block every login of the server.
using FileLockDeadline = std::chrono::steady_clock::time_point;

/// How long a wait for a lock lasts by default.
constexpr std::chrono::milliseconds DEFAULT_FILE_LOCK_TIMEOUT{10000};

/// The deadline of a wait that starts now.
FileLockDeadline getFileLockDeadline();

/// Changes the timeout of the waits that start later, for tests.
void setFileLockTimeoutForTesting(std::chrono::milliseconds timeout);

/// Waits for an `fcntl` lock of the whole file, `F_RDLCK` or `F_WRLCK`, the same kind of lock as MIT takes, so that
/// MIT processes and we exclude each other. Throws `KERBEROS_ERROR` naming the file if the lock is still held by
/// somebody else at the deadline, `CANNOT_FCNTL` for other errors. `what` names the file in the message.
void lockWholeFile(int fd, short type, const String & path, std::string_view what, FileLockDeadline deadline);

/// The same with the deadline of a wait that starts now.
void lockWholeFile(int fd, short type, const String & path, std::string_view what);

/// Serialises the users of one file inside this process, from construction to destruction. Two spellings of a path in
/// the same directory (`.` components, links to the directory) share the mutex; a link as the last component does not,
/// so callers resolve it first. The mutexes are created on demand and removed when their last user is gone.
/// The last component is compared as spelled: on a case-insensitive file system (macOS) `cc` and `CC` get two mutexes.
/// Only systems without open file description locks depend on the mutex, and a lost update there costs a KDC request.
/// Throws `KERBEROS_ERROR` naming the file if another thread still holds the mutex at the deadline.
class InProcessFileLock
{
public:
    explicit InProcessFileLock(const String & path, FileLockDeadline deadline = getFileLockDeadline());
    ~InProcessFileLock();

    InProcessFileLock(const InProcessFileLock &) = delete;
    InProcessFileLock & operator=(const InProcessFileLock &) = delete;

    /// The mutex of a path, an implementation detail.
    struct Entry;

private:
    String key;
    Entry * entry = nullptr;
};

/// Follows the symbolic links of the last component of `path` (at most 40), so that the lock, the read and the rename
/// of a credential cache all refer to the target. A missing target ends the resolution: its path is returned.
/// A relative link target is relative to the directory of the link. Throws for a loop or an unreadable link, and for a
/// link in a world writable sticky directory such as `/tmp` (another user may have planted it); the directory is checked
/// and the link read through one descriptor of the directory. Links elsewhere,
/// for example a Kubernetes secret mounted as a link to a file in a hidden directory, are followed.
String resolveSymbolicLinks(const String & path);

}

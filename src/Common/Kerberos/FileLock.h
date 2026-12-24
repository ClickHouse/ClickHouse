#pragma once

#include <base/types.h>

#include <chrono>
#include <string_view>

/// Locking of the files that MIT krb5 tools (`kinit`, `klist`) share with us: credential caches and keytabs.
namespace DB::Kerberos
{

/// Whether `lockWholeFile` takes open file description locks (Linux), which exclude threads of one process.
/// Elsewhere it takes POSIX record locks, which belong to the process, so callers hold `InProcessFileLock` from the
/// open of the file to the close.
bool hasOpenFileDescriptionLocks();

/// The time by which a wait for a lock gives up. MIT krb5 waits without a limit, so a stuck `kinit` would block every login.
using FileLockDeadline = std::chrono::steady_clock::time_point;

/// How long a wait for a lock lasts by default.
constexpr std::chrono::milliseconds DEFAULT_FILE_LOCK_TIMEOUT{10000};

/// The deadline of a wait that starts now.
FileLockDeadline getFileLockDeadline();

/// Changes the timeout of the waits that start later, for tests.
void setFileLockTimeoutForTesting(std::chrono::milliseconds timeout);

/// Waits for an `fcntl` lock of the whole file, the same kind of lock as MIT krb5 takes, so that its programs and we
/// exclude each other. Throws `KERBEROS_ERROR` at the deadline, `CANNOT_FCNTL` for other errors. `what` names the file.
void lockWholeFile(int fd, short type, const String & path, std::string_view what, FileLockDeadline deadline);

/// The same with the deadline of a wait that starts now.
void lockWholeFile(int fd, short type, const String & path, std::string_view what);

/// Serialises the users of one file inside this process, from construction to destruction.
/// Spellings of a path that differ in the directory share the mutex; a link as the last component does not,
/// so callers resolve it first. Throws `KERBEROS_ERROR` if another thread still holds the mutex at the deadline.
class InProcessFileLock
{
public:
    explicit InProcessFileLock(const String & path, FileLockDeadline deadline = getFileLockDeadline());
    ~InProcessFileLock();

    InProcessFileLock(const InProcessFileLock &) = delete;
    InProcessFileLock & operator=(const InProcessFileLock &) = delete;

    struct Entry;

private:
    String key;
    Entry * entry = nullptr;
};

/// Follows the symbolic links of the last component of `path`, so that the lock, the read and the rename of a
/// credential cache all refer to the target. A missing target ends the resolution.
/// Throws for a loop and for a link in a world writable sticky directory such as `/tmp`, where another user may have
/// planted it.
String resolveSymbolicLinks(const String & path);

}

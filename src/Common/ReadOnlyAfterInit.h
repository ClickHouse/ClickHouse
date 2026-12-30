#pragma once

#include <cstddef>
#include <memory>
#include <span>
#include <vector>

#include <Common/ReadOnlyAfterInitMode.h>
#include <base/types.h>

#if defined(OS_LINUX)
#include <csignal>
#include <ucontext.h>
#endif

/// Many global variables are written only during startup: tables of function pointers that dispatch by
/// the CPU features, allocator hooks, callbacks, handler tables of libraries. Later they are only read, but
/// they stay writable, so a stray or malicious write silently changes where the code jumps.
///
/// The linker places such variables next to each other, on pages of their own: they are listed in
/// `programs/ro_after_init_variables.txt`, which is a symbol ordering file of the linker.
/// When the startup is finished, the server makes these pages read-only.
///
/// The list of variables is found by observation, so it can contain a variable that some code writes later.
/// That is why there is a mode in which a write is not fatal (`ReadOnlyAfterInitMode::Report`): the signal
/// handler records it, makes the page writable and restarts the instruction, and a background thread reports
/// the variable with the stack trace of the writer and makes the pages read-only again. Until then, the other
/// writes to this page are not faults: the thread reports the variables whose values have changed.
/// In `ReadOnlyAfterInitMode::Enforce`, a write is a segmentation fault.
///
/// A wrong entry of the list must not be able to terminate a server in production, and in `Report` it can:
/// the kernel terminates a thread that writes to a read-only page while it blocks `SIGSEGV`. So there is
/// a mode that does not make the pages read-only at all (`ReadOnlyAfterInitMode::Check`): the thread only
/// compares the variables with their previous values and reports the changed ones, without a stack trace.
namespace DB
{

class ReadOnlyAfterInitMonitor
{
public:
    /// In the `Report` and `Enforce` modes makes the variables read-only; in the `Check` and `Report` modes
    /// starts the thread that reports the changes of the variables and the writes to them.
    /// Does nothing in the `Off` mode and in a binary that is linked without the list of variables.
    explicit ReadOnlyAfterInitMonitor(ReadOnlyAfterInitMode mode);

    /// For tests: the same for the given memory instead of the variables. These are at most two ranges
    /// of whole pages, which stay mapped until the process exits.
    ReadOnlyAfterInitMonitor(ReadOnlyAfterInitMode mode, const std::vector<std::span<char>> & ranges_for_test);

    /// Stops the thread and makes the variables writable again: the shutdown is allowed to write to them.
    /// The changes that the thread has not seen yet are reported.
    ~ReadOnlyAfterInitMonitor();

    /// The size of the pages of the variables that are read-only or checked, zero if there are none.
    [[nodiscard]] size_t getVariablesBytes() const { return variables_bytes; }

    /// Whether this binary can make memory read-only this way.
    [[nodiscard]] static bool isSupported();

    /// The number of writes that were allowed in the `Report` mode since the process started.
    [[nodiscard]] static size_t getNumAllowedWrites();

    /// The number of variables that were reported in the `Check` and `Report` modes since the process started.
    [[nodiscard]] static size_t getNumReports();

private:
    void start(ReadOnlyAfterInitMode mode);

    struct Impl;
    std::unique_ptr<Impl> impl;
    size_t variables_bytes = 0;
};

#if defined(OS_LINUX)
/// To be called from the handler of SIGSEGV; async-signal-safe. Returns true if the fault was a write to
/// one of the variables while they are read-only in the `Report` mode: its page is writable now, and the
/// instruction can be restarted.
bool handleWriteToReadOnlyAfterInit(int sig, const siginfo_t & info, const ucontext_t & context);
#endif

/// For the message about a fault. If the address belongs to the variables that are read-only after startup,
/// returns the name of the variable (or a description of the place, if it is not inside a variable),
/// otherwise an empty string. Not async-signal-safe.
String describeReadOnlyAfterInitVariable(const void * address);

}

#pragma once

#include <cstddef>
#include <cstdint>
#include <sys/types.h>

/// Global variables that are written only during startup are collected by the linker into the `.ro_after_init`
/// section (see `programs/ro_after_init.ld`), which occupies whole pages. `sealReadOnlyAfterInit` makes these
/// pages read-only, so a later write to such a variable (a function pointer of a dispatch table, a hook, a
/// handler) is a segmentation fault that is reported as memory corruption instead of a silent change.
namespace DB
{

/// Returns the number of bytes that were made read-only (zero in a binary linked without the section),
/// or -1 if `mprotect` failed.
ssize_t sealReadOnlyAfterInit();

bool isReadOnlyAfterInitAddress(const void * address);

/// In the report-only mode a write to the section does not terminate the server: the signal handler records
/// the address, makes its page writable and lets the write proceed. The pages become read-only again at the
/// next call of `sealReadOnlyAfterInit`.
void setReadOnlyAfterInitReportOnly(bool value);

/// To be called from the handler of SIGSEGV; async-signal-safe. Returns true if the fault was a write to the
/// section in the report-only mode, and the faulting instruction can be restarted.
bool handleReadOnlyAfterInitViolation(const void * address);

/// Copies the recorded addresses, as offsets from the start of the section, starting from the record
/// number `from`. Returns the total number of records.
size_t getReadOnlyAfterInitViolations(size_t from, uintptr_t * offsets, size_t max_offsets);

}

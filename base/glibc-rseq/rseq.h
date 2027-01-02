#pragma once
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/// Return cpuid from registered rseq
///
/// Return:
/// - On success >= 0
/// - -1 if uninitialized (or unavailable, i.e. old glibc)
/// - -2 registration failed
int32_t rseq_cpu_id(void);

/// Check that the kernel processes the rseq critical section of a thread it preempts (and so aborts an interrupted one)
///
/// Return:
/// - 1 if it does
/// - 0 if it does not
/// - -1 if the check could not run (no rseq registration, its threads could not be created or pinned, never preempted)
int rseq_critical_sections_work(void);

#ifdef __cplusplus
}
#endif

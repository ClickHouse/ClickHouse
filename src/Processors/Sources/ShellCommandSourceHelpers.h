#pragma once

#include <Common/ShellCommand.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/Sources/TimeoutPipeBuffers.h>

#include <string_view>

namespace DB
{

class UDFProcessSubtreeSampler;

/// Report any diagnostics left by a discarded worker before its pipes are closed.
void logDirtyChannelDiscard(
    const char * log_name,
    TimeoutReadBufferFromFileDescriptor & output,
    const TimeoutReadBufferFromFileDescriptor::ChannelState & state,
    std::string_view advice);

/// A first row mistaken for a header changes the result count. Disable parallel parsing
/// for fixed-size results so the parser stops at the requested number of rows.
ContextMutablePtr makeContextForReadingCommandOutput(const ContextPtr & context, bool read_fixed_number_of_rows);

/// Take the CPU and RSS baseline for the worker selected for this borrow.
void recordPooledAcquisitionNoThrow(UDFProcessSubtreeSampler * sampler, const ShellCommand & worker) noexcept;

/// Read `/proc` before the worker exits or is returned to the pool.
void recordPooledReleaseNoThrow(UDFProcessSubtreeSampler * sampler, bool is_pooled, const char * log_name) noexcept;

/// Record elapsed time and collect CPU usage from `wait4` within the termination deadline.
/// Profiling leaves the exit status check to the caller.
void recordNonPooledUsage(UDFProcessSubtreeSampler & sampler, ShellCommand & command, const char * log_name);

/// Drain output after closing the command's input. Apply the configured stderr reaction
/// and fail if the requested exit status could not be collected within the timeout.
void waitForCommandExit(
    ShellCommand & command,
    TimeoutReadBufferFromFileDescriptor & output,
    ShellCommand::WaitDrainingOptions options);

/// Check a reused worker before sending the next request. Any pending output belongs
/// to the previous request. Diagnostics under `stderr_reaction = throw` would fail
/// the new request even if the worker has only just started writing them.
enum class UnfitReusedWorker : uint8_t
{
    NONE,
    EXITED,
    STRAY_STDOUT,
    STRAY_STDERR,
};

/// A descendant can keep the worker's pipes open after the worker itself has exited.
bool pooledWorkerExited(const ShellCommand & worker);

UnfitReusedWorker inspectReusedWorker(const ShellCommand & worker, bool stderr_throws);

/// Report diagnostics left by an idle worker before discarding it.
void reportUnfitReusedWorker(
    const ShellCommand & worker,
    UnfitReusedWorker reason,
    ExternalCommandStderrReaction stderr_reaction,
    const char * log_name,
    std::string_view subject,
    std::string_view with);

}

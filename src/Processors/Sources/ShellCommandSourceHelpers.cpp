#if !defined(OS_WINDOWS)

#include <Processors/Sources/ShellCommandSourceHelpers.h>

#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/UDFProcessSubtreeSampler.h>
#include <Common/logger_useful.h>
#include <Common/waitForPid.h>
#include <Core/Field.h>
#include <Core/SettingsEnums.h>
#include <Interpreters/Context.h>
#include <base/unit.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_WAITPID;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNSUPPORTED_METHOD;
}

void logDirtyChannelDiscard(
    const char * log_name,
    TimeoutReadBufferFromFileDescriptor & output,
    const TimeoutReadBufferFromFileDescriptor::ChannelState & state,
    std::string_view advice)
{
    const bool read_stderr = state.stderr_has_unread_output || (output.stderrIsObserved() && output.stderrHasPendingOutput());
    const String leftover_stderr = read_stderr ? output.consumePendingStderr() : String{};

    if (state.stdout_hung_up && !state.stdout_has_unread_output)
    {
        /// What it said on its way out is the one clue to why it exited.
        if (leftover_stderr.empty())
            LOG_DEBUG(getLogger(log_name), "The process of a pooled command exited after answering, so it was not returned to the pool.");
        else
            LOG_WARNING(
                getLogger(log_name),
                "The process of a pooled command exited after answering, so it was not returned to the pool. Stderr: {}",
                leftover_stderr);
        return;
    }

    LOG_WARNING(
        getLogger(log_name),
        "A pooled command left unread output on its {} after answering, so its process was discarded instead of reused. {}{}{}",
        state.stdout_has_unread_output && state.stderr_has_unread_output ? "stdout and stderr"
                                                                         : (state.stdout_has_unread_output ? "stdout" : "stderr"),
        advice,
        leftover_stderr.empty() ? "" : " Stderr: ",
        leftover_stderr);
}

ContextMutablePtr makeContextForReadingCommandOutput(const ContextPtr & context, bool read_fixed_number_of_rows)
{
    auto context_for_reading = Context::createCopy(context);
    if (read_fixed_number_of_rows)
        context_for_reading->setSetting("input_format_parallel_parsing", false);
    context_for_reading->setSetting("input_format_csv_detect_header", false);
    context_for_reading->setSetting("input_format_tsv_detect_header", false);
    context_for_reading->setSetting("input_format_custom_detect_header", false);
    return context_for_reading;
}

void recordPooledAcquisitionNoThrow(UDFProcessSubtreeSampler * sampler, const ShellCommand & worker) noexcept
{
    if (!sampler)
        return;

    try
    {
        sampler->recordPidAcquired(worker.getPid());
    }
    catch (...)
    {
        tryLogCurrentException("ShellCommandSource");
    }
}

void recordPooledReleaseNoThrow(UDFProcessSubtreeSampler * sampler, bool is_pooled, const char * log_name) noexcept
{
    if (!sampler || !is_pooled)
        return;

    try
    {
        sampler->recordReleased();
    }
    catch (...)
    {
        tryLogCurrentException(log_name);
    }
}

void recordNonPooledUsage(UDFProcessSubtreeSampler & sampler, ShellCommand & command, const char * log_name)
{
    if (!command.isWaitCalled())
    {
        try
        {
            command.tryWaitWithoutStatusCheck();
        }
        catch (...)
        {
            tryLogCurrentException(log_name);
        }
    }

    /// Peak memory is independent of the wait: it comes from /proc VmHWM sampled during IO and
    /// stamped by recordExecutableElapsed. CPU requires the wait4 rusage and is recorded only when
    /// the wait succeeded.
    sampler.recordExecutableElapsed();

    if (command.wasChildResourceUsageCaptured())
        sampler.recordExecutableFinished(command.getChildUserTimeMicroseconds(), command.getChildSystemTimeMicroseconds());
}

void waitForCommandExit(
    ShellCommand & command,
    TimeoutReadBufferFromFileDescriptor & output,
    ShellCommand::WaitDrainingOptions options)
{
    options.stderr_sink = [&output](std::string_view str) { output.consumeStderrBytes(str); };
    if (output.stderrThrows())
        options.has_stderr_error = [&output] { return output.hasStderr(); };
    try
    {
        const bool reaped = command.waitDrainingOutput(options);
        if (!reaped && options.check_exit_status && !output.hasStderr())
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "The process of an executable UDF did not exit within command_termination_timeout ({} seconds) "
                "after its stdin was closed, so its exit code could not be checked; it will be signalled. "
                "Give it a longer command_termination_timeout, or set check_exit_code to 0 for a command "
                "that is not expected to exit on its own",
                command.terminationTimeoutSeconds());
    }
    catch (Exception & e)
    {
        /// Enriched with what the command said on stderr: the buffered part (`log_first`/`log_last`),
        /// and under `throw` what was accumulated - which this wait may have read only now, after the
        /// check that gives stderr priority over the exit status has already passed. A command that
        /// writes its diagnostic and exits with an error must not come out as a bare exit status.
        String stderr_content = output.consumeBufferedStderr();
        if (!stderr_content.empty())
            e.addMessage("Stderr: {}", stderr_content);
        if (output.hasStderr())
            e.addMessage("Executable generates stderr: {}", output.getStderr());
        throw;
    }

    if (output.hasStderr())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Executable generates stderr: {}", output.getStderr());
}

bool pooledWorkerExited(const ShellCommand & worker)
{
    /// Leave the status and the process group for the normal exit path.
    const auto child = peekChildState(worker.getPid(), /*blocking=*/ false);
    if (child == ChildState::UNKNOWN)
        throw ErrnoException(ErrorCodes::CANNOT_WAITPID, "Cannot check pooled command pid {}", worker.getPid());
    return child != ChildState::RUNNING;
}

UnfitReusedWorker inspectReusedWorker(const ShellCommand & worker, bool stderr_throws)
{
    const auto state = TimeoutReadBufferFromFileDescriptor::probeChannel(
        worker.out.getFD(), worker.err.getFD(), stderr_throws, /*buffered_stdout=*/ false);
    if (state.stdout_has_unread_output)
        return UnfitReusedWorker::STRAY_STDOUT;
    if (state.stdout_hung_up)
        return UnfitReusedWorker::EXITED;
    if (state.stderr_has_unread_output)
        return UnfitReusedWorker::STRAY_STDERR;
    if (pooledWorkerExited(worker))
        return UnfitReusedWorker::EXITED;
    return UnfitReusedWorker::NONE;
}

void reportUnfitReusedWorker(
    const ShellCommand & worker,
    UnfitReusedWorker reason,
    ExternalCommandStderrReaction stderr_reaction,
    const char * log_name,
    std::string_view subject,
    std::string_view with)
{
    static constexpr size_t max_reported = 4_KiB;
    const String leftover_stderr = stderr_reaction == ExternalCommandStderrReaction::NONE
        ? String{} : readWhatThePipeHolds(worker.err.getFD(), max_reported);
    /// An idle worker's diagnostics belong to the previous invocation.
    CurrentThread::BlockClientLogForwarding hide_logs(!leftover_stderr.empty());
    const auto log = getLogger(log_name);
    switch (reason)
    {
        case UnfitReusedWorker::NONE:
            return;
        case UnfitReusedWorker::EXITED:
            if (leftover_stderr.empty())
                LOG_DEBUG(log, "{} (pid {}) exited while it was idle in the pool; it is discarded{} and a replacement is "
                    "started for this borrow.", subject, worker.getPid(), with);
            else
                LOG_WARNING(log, "{} (pid {}) exited while it was idle in the pool, after writing to its stderr; it is "
                    "discarded{} and a replacement is started for this borrow. Stderr: {}",
                    subject, worker.getPid(), with, leftover_stderr);
            return;
        case UnfitReusedWorker::STRAY_STDOUT:
            LOG_WARNING(log, "{} (pid {}) had unread output on its stdout when it was borrowed, so it wrote after the "
                "response of an earlier invocation; it is discarded{} and a replacement is started for this borrow. The "
                "command must write nothing past its answer.{}{}",
                subject, worker.getPid(), with, leftover_stderr.empty() ? "" : " Stderr: ", leftover_stderr);
            return;
        case UnfitReusedWorker::STRAY_STDERR:
            LOG_WARNING(log, "{} (pid {}) had unread output on its stderr when it was borrowed under stderr_reaction "
                "'{}', so it wrote after the response of an earlier invocation and may still be writing; it is "
                "discarded{} and a replacement is started for this borrow. Stderr: {}",
                subject, worker.getPid(), SettingFieldExternalCommandStderrReactionTraits::toString(stderr_reaction), with, leftover_stderr);
            return;
    }
}

}

#endif

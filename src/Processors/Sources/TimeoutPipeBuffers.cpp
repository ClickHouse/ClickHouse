#if !defined(OS_WINDOWS)

#include <Processors/Sources/TimeoutPipeBuffers.h>

#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/UDFProcessSubtreeSampler.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

#include <fcntl.h>
#include <poll.h>
#include <sys/ioctl.h>
#ifdef __sun
#include <sys/filio.h>  // illumos defines FIONREAD in sys/filio.h, not sys/ioctl.h
#endif

#include <limits>
#include <ranges>
#include <span>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_FCNTL;
    extern const int CANNOT_POLL;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNSUPPORTED_METHOD;
}

static void makeFdNonBlocking(int fd)
{
    const int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
        throw ErrnoException(ErrorCodes::CANNOT_FCNTL, "Cannot set non-blocking mode of pipe");
}

static void makeFdBlocking(int fd)
{
    const int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1 || fcntl(fd, F_SETFL, flags & ~O_NONBLOCK) == -1)
        throw ErrnoException(ErrorCodes::CANNOT_FCNTL, "Cannot set blocking mode of pipe");
}

static int pollWithTimeout(pollfd * pfds, size_t num, size_t timeout_milliseconds, bool check_cancelled)
{
    auto logger = getLogger("TimeoutReadBufferFromFileDescriptor");
    auto describe_fd = [](const auto & pollfd) { return fmt::format("(fd={}, flags={})", pollfd.fd, fcntl(pollfd.fd, F_GETFL)); };

    int res = 0;

    /// A stalled command must not hold a cancelled query until `command_read_timeout` or
    /// `command_write_timeout`. Charge each cancellation check and each `EINTR` to the same deadline.
    const UInt64 poll_step_ms = check_cancelled ? 100 : std::numeric_limits<int>::max();
    const UInt64 deadline_ns = monotonicDeadlineNs(timeout_milliseconds);
    UInt64 remaining_ms = timeout_milliseconds;

    while (true)
    {
        LOG_TEST(logger, "Polling descriptors: {}", fmt::join(std::span(pfds, pfds + num) | std::views::transform(describe_fd), ", "));

        res = poll(pfds, static_cast<nfds_t>(num), static_cast<int>(std::min(remaining_ms, poll_step_ms)));
        if (res > 0 || (res == 0 && remaining_ms <= poll_step_ms))
            break;
        if (res < 0 && errno != EINTR)
            throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll");

        /// A signal interrupting a non-blocking probe says nothing about readiness.
        if (timeout_milliseconds == 0)
            continue;

        if (check_cancelled)
            CurrentThread::checkIfNotCancelled();
        remaining_ms = millisecondsUntil(deadline_ns);
        if (!remaining_ms)
        {
            res = 0;
            break;
        }
    }

    LOG_TEST(
        logger,
        "Poll for descriptors: {} returned {}",
        fmt::join(std::span(pfds, pfds + num) | std::views::transform(describe_fd), ", "),
        res);

    return res;
}

static int tryGetBytesInPipe(int fd) noexcept
{
    int available = 0;
    int result = 0;
    do
        result = ::ioctl(fd, FIONREAD, &available);
    while (result < 0 && errno == EINTR);

    return result == 0 ? std::max(available, 0) : -1;
}

static size_t bytesInPipe(int fd)
{
    if (fd < 0)
        return 0;

    const int available = tryGetBytesInPipe(fd);
    if (available < 0)
        throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot query the pipe {} for buffered bytes", fd);

    return static_cast<size_t>(available);
}

String readWhatThePipeHolds(int fd, size_t max_size)
{
    String result;
    result.resize(std::min(bytesInPipe(fd), max_size));
    size_t done = 0;
    while (done < result.size())
    {
        const ssize_t res = ::read(fd, result.data() + done, result.size() - done);
        if (res > 0)
            done += static_cast<size_t>(res);
        else if (res == -1 && errno == EINTR)
            continue;
        else
            break;
    }
    result.resize(done);
    return result;
}

TimeoutReadBufferFromFileDescriptor::TimeoutReadBufferFromFileDescriptor(
    int stdout_fd_,
    int stderr_fd_,
    size_t timeout_milliseconds_,
    ExternalCommandStderrReaction stderr_reaction_,
    UDFProcessSubtreeSampler * sampler_,
    size_t buffer_size)
    : BufferWithOwnMemory<ReadBuffer>(buffer_size)
    , stdout_fd(stdout_fd_)
    , stderr_fd(stderr_fd_)
    , timeout_milliseconds(timeout_milliseconds_)
    , stderr_reaction(stderr_reaction_)
    , sampler(sampler_)
    /// Allocated up front rather than on first use: the first use may be from a `noexcept`
    /// probe on a cleanup path (`controlChannelIsClean`),
    /// where an allocation refused by the memory limit would terminate the server.
    , stderr_read_buf(new char[BUFFER_SIZE])
{
    makeFdNonBlocking(stdout_fd);
    makeFdNonBlocking(stderr_fd);

    pfds[0].fd = stdout_fd;
    pfds[0].events = POLLIN;
    pfds[1].fd = stderr_fd;
    pfds[1].events = POLLIN;
}

bool TimeoutReadBufferFromFileDescriptor::nextImpl()
{
    if (stdout_is_done)
        return false;

    /// A shared-memory response has one deadline across all reads, including wake-ups
    /// caused by stderr. Ordinary pipe formats use a separate timeout for each poll.
    const bool reading_control_frame = frame_deadline_ns != 0;
    if (reading_control_frame && count() != 0)
        CurrentThread::checkIfNotCancelled();

    size_t bytes_read = 0;

    /// While waiting for a shared-memory reply, drain even ignored stderr so a full pipe
    /// cannot prevent the worker from sending its control frame.
    const size_t num_pfds = reading_control_frame || stderrIsObserved() ? 2 : 1;

    while (!bytes_read)
    {
        pfds[0].revents = 0;
        pfds[1].revents = 0;
        const size_t timeout = reading_control_frame ? remainingMs(frame_deadline_ns) : timeout_milliseconds;
        int num_events = pollWithTimeout(pfds, num_pfds, timeout, reading_control_frame);
        if (num_events <= 0)
            throwReadTimeout();

        bool has_stdout = pfds[0].revents > 0;
        bool has_stderr = pfds[1].revents > 0;

        if (has_stderr)
            readStderrOnce();

        if (has_stdout)
        {
            ssize_t res = ::read(stdout_fd, internal_buffer.begin(), internal_buffer.size());

            if (-1 == res && errno != EINTR)
                throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from pipe");

            if (res == 0)
            {
                stdout_is_done = true;
                /// Pipe formats collect the tail of stderr at EOF. A shared-memory control frame
                /// has its own deadline and its caller drains late diagnostics when waiting for exit.
                if (!reading_control_frame && stderrIsObserved() && stderr_reaction != ExternalCommandStderrReaction::LOG)
                {
                    while (!stderr_is_done && pollWithTimeout(&pfds[1], 1, 100, /*check_cancelled=*/ false) > 0)
                    {
                        if (!readStderrOnce() || (hasStderr() && getStderr().size() >= MAX_STDERR_SIZE))
                            break;
                    }
                }
                break;
            }

            if (res > 0)
            {
                bytes_read += res;
                if (sampler)
                {
                    sampler->recordOutputBytes(static_cast<size_t>(res));
                    /// The child produced this output, so it was running; sample its subtree VmHWM.
                    /// It may have already exited (short-lived UDF) — then the read finds no VmHWM
                    /// and this is a harmless no-op. Also a no-op on the pool path (executable_root_pid <= 0).
                    sampler->sampleExecutablePeak();
                }
            }
        }

        /// Even a zero timeout permits one readiness probe. A busy stderr pipe can
        /// keep that probe ready indefinitely without delivering any response bytes.
        if (reading_control_frame && !bytes_read)
        {
            if (remainingMs(frame_deadline_ns) == 0)
                throwReadTimeout();
            /// A command continuously writing to stderr can keep every `poll` ready.
            CurrentThread::checkIfNotCancelled();
        }
    }

    if (bytes_read > 0)
    {
        setWorkingBufferFromInternal();
        working_buffer.resize(bytes_read);
    }
    else
    {
        /// Concluding best-effort tail sample. The function has closed stdout, so
        /// this is the last point it is typically still alive; take one final
        /// subtree sample (bypassing the throttle) to catch a peak reached after
        /// the last IO sample but before EOF. Fired once; a no-op on the pool path
        /// and harmless if the child has already exited. This is a single tail
        /// attempt, not continuous sampling during the post-output reap.
        /// This concluding sample is best-effort and is intentionally NOT covered
        /// by a deterministic test — whether the child is still resident when EOF
        /// is detected is timing-dependent, so any assertion on it would be
        /// flaky; the deterministic guarantees (output-phase capture, max-not-sum,
        /// parent-independence) are covered by the integration tests.
        if (sampler && !final_sample_taken)
        {
            final_sample_taken = true;
            sampler->sampleExecutablePeak(/*is_final=*/true);
        }
        return false;
    }

    return true;
}

TimeoutReadBufferFromFileDescriptor::~TimeoutReadBufferFromFileDescriptor()
{
    /// Do not touch stdout_fd/stderr_fd here: they are owned by the ShellCommand, which may
    /// already have closed them (`ShellCommand::wait` closes the streams), and the numbers may
    /// be recycled by another thread. An fcntl on them would corrupt an unrelated descriptor.

    // Handle LOG_FIRST and LOG_LAST cases with circular buffer
    if (!stderr_result_buf.empty())
    {
        String stderr_result;
        stderr_result.reserve(stderr_result_buf.size());
        stderr_result.append(stderr_result_buf.begin(), stderr_result_buf.end());

        if (stderr_reaction == ExternalCommandStderrReaction::LOG_FIRST || stderr_reaction == ExternalCommandStderrReaction::LOG_LAST)
        {
            LOG_WARNING(
                getLogger("ShellCommandSource"),
                "Executable generates stderr at the {}: {}",
                stderr_reaction == ExternalCommandStderrReaction::LOG_FIRST ? "beginning" : "end",
                stderr_result);
        }
    }
}

String TimeoutReadBufferFromFileDescriptor::consumeBufferedStderr()
{
    if (stderr_result_buf.empty())
        return {};
    String result;
    result.reserve(stderr_result_buf.size());
    result.append(stderr_result_buf.begin(), stderr_result_buf.end());
    stderr_result_buf.clear();
    return result;
}

TimeoutReadBufferFromFileDescriptor::ChannelState
TimeoutReadBufferFromFileDescriptor::channelState() const noexcept
{
    return probeChannel(stdout_fd, stderr_fd, stderrThrows(), hasPendingData());
}

static bool stderrPipeHasUnreadOutput(int fd) noexcept
{
    const Int16 events = ShellCommand::pendingEvents(fd);
    if ((events & (POLLERR | POLLNVAL)) != 0)
        return true;

    /// `POLLIN` can also mean that a read returns EOF. Confirm that there are buffered bytes
    /// before discarding a worker that closed its stderr. An error probing the pipe still
    /// makes the worker unfit for reuse.
    return (events & POLLIN) != 0 && tryGetBytesInPipe(fd) != 0;
}

bool TimeoutReadBufferFromFileDescriptor::stderrHasPendingOutput() const noexcept
{
    return stderrPipeHasUnreadOutput(stderr_fd);
}

TimeoutReadBufferFromFileDescriptor::ChannelState TimeoutReadBufferFromFileDescriptor::probeChannel(
    int stdout_fd, int stderr_fd, bool stderr_throws, bool buffered_stdout) noexcept
{
    const Int16 stdout_events = ShellCommand::pendingEvents(stdout_fd);
    ChannelState state;
    state.stdout_has_unread_output = buffered_stdout || ((stdout_events & POLLIN) != 0
        && ((stdout_events & POLLHUP) == 0 || tryGetBytesInPipe(stdout_fd) > 0));
    state.stdout_hung_up = (stdout_events & (POLLERR | POLLNVAL | POLLHUP)) != 0;

    /// Asked only under `ExternalCommandStderrReaction::THROW`, the one reaction under which
    /// stderr that reaches the wrong query is a wrong verdict rather than a log line in the
    /// wrong place. Under every other one the next borrow takes what is left off the pipe
    /// without the reaction and logs it against the worker (`canReuseAfterIdleStderr`), and a command that keeps logging is not worth
    /// a process per call.
    if (stderr_throws)
        state.stderr_has_unread_output = stderrPipeHasUnreadOutput(stderr_fd);

    return state;
}

String TimeoutReadBufferFromFileDescriptor::consumePendingStderr()
{
    String result = readPendingStderr();

    if (stderr_reaction == ExternalCommandStderrReaction::THROW)
        accumulateStderrForThrow(result);

    return result;
}

void TimeoutReadBufferFromFileDescriptor::addPendingStderrToException(Exception & exception)
{
    if (!stderrIsObserved())
        return;

    try
    {
        /// Stdout may reach EOF with bytes still queued on stderr. Take one snapshot so
        /// `log_last` includes its tail even if the command keeps writing.
        size_t remaining = bytesInPipe(stderr_fd);
        if (stderrThrows())
            remaining = std::min(remaining, MAX_STDERR_SIZE - (hasStderr() ? getStderr().size() : 0));
        else if (stderr_reaction == ExternalCommandStderrReaction::LOG_FIRST)
            remaining = std::min(remaining, stderr_result_buf.reserve());
        while (remaining)
        {
            const size_t bytes_read = readStderrOnce(/*with_reaction=*/ true, remaining);
            if (!bytes_read)
            {
                if (!stderr_is_done && errno == EINTR)
                    continue;
                break;
            }
            remaining -= bytes_read;
        }
    }
    catch (...)
    {
        /// Preserve the original exchange error if collecting its diagnostic fails.
        tryLogCurrentException("TimeoutReadBufferFromFileDescriptor");
    }
    addBufferedStderrToException(exception);
}

void TimeoutReadBufferFromFileDescriptor::addBufferedStderrToException(Exception & exception) noexcept
{
    try
    {
        if (hasStderr())
            exception.addMessage("Executable generates stderr: {}", getStderr());
        else if (!stderr_result_buf.empty())
        {
            /// Keep the bytes for the warning emitted by the reader's destructor.
            exception.addMessage("Stderr: {}", std::string_view(stderr_result_buf.linearize(), stderr_result_buf.size()));
        }
    }
    catch (...)
    {
        tryLogCurrentException("TimeoutReadBufferFromFileDescriptor");
    }
}

bool TimeoutReadBufferFromFileDescriptor::drainStderrFully(size_t budget_milliseconds, bool with_reaction, size_t bytes_already_read)
{
    const UInt64 deadline_ns = monotonicDeadlineNs(budget_milliseconds);

    /// An empty pipe is answered at once: nothing pending, nothing to wait for. But a pipe
    /// that was full may belong to a command in the middle of a burst - blocked in `write`,
    /// and only now, with room made, being woken to write the rest. That wake-up takes a
    /// moment, longer on a loaded machine, and a poll with no timeout would find the pipe
    /// momentarily empty and declare the burst over, leaving its tail to land in the middle of
    /// the next request. So once enough has been read that the writer may have been blocked,
    /// each further poll waits a little for it, up to the budget.
    ///
    /// Only then: a command that wrote a log line and went back to waiting for its next
    /// request is not blocked on anything, and waiting for it would put an idle window on
    /// every pooled call that logs, which is the hot path of `executable_pool`. A writer can
    /// be blocked only on a pipe without room for its write - less than `PIPE_BUF` free - so
    /// that is what is looked for before every read, until it is seen once. The bytes consumed
    /// for the borrow's diagnostic count as well: the pipe held them too.
    static constexpr size_t wait_for_writer_ms = 20;
    /// The diagnostic may already have emptied the pipe. Check before the first poll so
    /// that a writer woken by that read has a chance to finish the same write.
    bool writer_may_be_blocked = bytes_already_read && stderrPipeIsNearlyFull(bytes_already_read);

    while (!stderr_is_done)
    {
        const size_t remaining_ms = remainingMs(deadline_ns);
        if (remaining_ms == 0)
            return false;

        pfds[1].revents = 0;
        const size_t wait_ms = writer_may_be_blocked ? std::min(remaining_ms, wait_for_writer_ms) : 0;
        if (pollWithTimeout(&pfds[1], 1, wait_ms, /*check_cancelled=*/ true) <= 0 || pfds[1].revents == 0)
            return !writer_may_be_blocked || remaining_ms >= wait_for_writer_ms;

        if (!writer_may_be_blocked)
            writer_may_be_blocked = stderrPipeIsNearlyFull(0);
        readStderrOnce(with_reaction);
    }
    return true;
}

bool TimeoutReadBufferFromFileDescriptor::stderrPipeIsNearlyFull(size_t bytes_already_read) const
{
#if defined(OS_LINUX)
    int queued = 0;
    const int capacity = ::fcntl(stderr_fd, F_GETPIPE_SZ);
    if (capacity <= 0 || 0 != ::ioctl(stderr_fd, FIONREAD, &queued) || queued < 0)
        return true;
    return static_cast<size_t>(queued) + bytes_already_read + PIPE_BUF > static_cast<size_t>(capacity);
#else
    UNUSED(bytes_already_read);
    return true;
#endif
}

bool TimeoutReadBufferFromFileDescriptor::canReuseAfterIdleStderr(const char * log_name)
{
    /// The usual case, a quiet pipe, answered with one `poll`.
    if (!stderrHasPendingOutput())
        return true;
    if (stderrThrows())
        return false;

    static constexpr size_t stderr_drain_budget_ms = 100;
    const String leftover = stderrIsObserved() ? consumePendingStderrWithoutReaction() : String{};
    const bool drained = drainStderrFully(stderr_drain_budget_ms, /*with_reaction=*/ false, leftover.size());
    if (!leftover.empty())
    {
        CurrentThread::BlockClientLogForwarding hide_logs;
        LOG_WARNING(
            getLogger(log_name),
            "The process of a pooled command had unread output on its stderr when it was borrowed, so it was "
            "written after the response of an earlier invocation. It is reported here rather than against "
            "this query, which did not cause it. Stderr: {}",
            leftover);
    }
    return !stderrIsObserved() || (drained && !stderrHasPendingOutput());
}

void TimeoutReadBufferFromFileDescriptor::consumeStderrChunk(std::string_view str)
{
    switch (stderr_reaction)
    {
        case ExternalCommandStderrReaction::NONE:
            break;
        case ExternalCommandStderrReaction::THROW:
            accumulateStderrForThrow(str);
            break;
        case ExternalCommandStderrReaction::LOG:
            LOG_WARNING(getLogger("TimeoutReadBufferFromFileDescriptor"), "Executable generates stderr: {}", str);
            break;
        case ExternalCommandStderrReaction::LOG_FIRST:
        {
            const size_t to_insert = std::min(stderr_result_buf.reserve(), str.size());
            if (to_insert > 0)
                stderr_result_buf.insert(stderr_result_buf.end(), str.begin(), str.begin() + to_insert);
            break;
        }
        case ExternalCommandStderrReaction::LOG_LAST:
            stderr_result_buf.insert(stderr_result_buf.end(), str.begin(), str.end());
            break;
    }
}

void TimeoutReadBufferFromFileDescriptor::accumulateStderrForThrow(std::string_view str)
{
    /// Nothing read is not something written. `hasStderr` is "the command has produced output
    /// on its stderr", and under `throw` that is a verdict on the query - so a read that came
    /// back empty must leave it alone. The probes call this with whatever the pipe held, and
    /// for a worker discarded over its *stdout* the pipe usually holds nothing at all: a
    /// value emplaced here would fail a query whose rows were already correct, with an empty
    /// message to explain it.
    if (str.empty())
        return;

    const size_t current_size = stderr_full_output ? stderr_full_output->size() : 0;
    if (current_size >= MAX_STDERR_SIZE)
        return;

    if (!stderr_full_output)
    {
        stderr_full_output.emplace();
        /// Under `throw` the query has already failed. Allow a short interval for
        /// the accompanying response, as in `ShellCommand::waitDrainingOutput`.
        /// More diagnostics must not extend the wait for a control frame.
        if (frame_deadline_ns)
            frame_deadline_ns = std::min(frame_deadline_ns, monotonicDeadlineNs(100));
    }

    stderr_full_output->append(str.substr(0, MAX_STDERR_SIZE - current_size));
}

size_t TimeoutReadBufferFromFileDescriptor::readStderrOnce(bool with_reaction, size_t max_size)
{
    const ssize_t res = ::read(stderr_fd, stderr_read_buf.get(), std::min(max_size, BUFFER_SIZE));
    if (res > 0)
    {
        if (with_reaction)
            consumeStderrChunk(std::string_view(stderr_read_buf.get(), static_cast<size_t>(res)));
        return static_cast<size_t>(res);
    }

    if (res < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
        return 0;

    stopPollingStderr();
    return 0;
}

void TimeoutReadBufferFromFileDescriptor::stopPollingStderr() noexcept
{
    stderr_is_done = true;
    /// `poll` ignores a negative descriptor and leaves its `revents` zero.
    pfds[1].fd = -1;
    pfds[1].revents = 0;
}

void TimeoutReadBufferFromFileDescriptor::throwReadTimeout() const
{
    if (frame_deadline_ns && hasStderr())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Executable wrote to stderr without completing its response");
    throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Pipe read timeout exceeded {} milliseconds", timeout_milliseconds);
}

TimeoutWriteBufferFromFileDescriptor::TimeoutWriteBufferFromFileDescriptor(
    int fd_, size_t timeout_milliseconds_, UDFProcessSubtreeSampler * sampler_, size_t buffer_size, bool check_cancelled_)
    : BufferWithOwnMemory<WriteBuffer>(buffer_size)
    , fd(fd_)
    , timeout_milliseconds(timeout_milliseconds_)
    , sampler(sampler_)
    , check_cancelled(check_cancelled_)
{
    makeFdNonBlocking(fd);
}

void TimeoutWriteBufferFromFileDescriptor::nextImpl()
{
    if (!offset())
        return;

    size_t bytes_written = 0;
    pollfd pfd{.fd = fd, .events = POLLOUT, .revents = 0};

    while (bytes_written != offset())
    {
        if (!pollWithTimeout(&pfd, 1, timeout_milliseconds, check_cancelled))
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Pipe write timeout exceeded {} milliseconds", timeout_milliseconds);

        ssize_t res = ::write(fd, working_buffer.begin() + bytes_written, offset() - bytes_written);

        if ((-1 == res || 0 == res) && errno != EINTR)
            throw ErrnoException(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, "Cannot write into pipe");

        if (res > 0)
        {
            bytes_written += res;
            if (sampler)
            {
                sampler->recordInputBytes(static_cast<size_t>(res));
                /// The child's stdin is still open (this write succeeded), so it was
                /// running; sample its subtree VmHWM. It may exit before we sample — a
                /// harmless no-op. Also a no-op on the pool path (executable_root_pid <= 0).
                sampler->sampleExecutablePeak();
            }
        }

        if (check_cancelled && bytes_written != offset())
            CurrentThread::checkIfNotCancelled();
    }
}

void TimeoutWriteBufferFromFileDescriptor::reset() const
{
    makeFdBlocking(fd);
}

}

#endif

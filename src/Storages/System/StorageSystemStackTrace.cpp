#if defined(OS_LINUX) || defined(OS_DARWIN)

#include <poll.h>
#include <unistd.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <chrono>
#include <mutex>
#include <unordered_map>
#include <memory>

#include <base/scope_guard.h>

#include <Storages/System/StorageSystemStackTrace.h>
#include <Storages/VirtualColumnUtils.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <IO/ReadHelpers.h>
#include <Common/PipeFDs.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/HashTable/Hash.h>
#include <Common/logger_useful.h>
#include <Common/StackTrace.h>
#include <Common/Stopwatch.h>
#include <Common/ErrnoException.h>

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#ifdef OS_LINUX
#include <filesystem>
#include <IO/ReadBufferFromFile.h>
#include <sys/syscall.h>
#endif

#ifdef OS_DARWIN
#include <mach/mach.h>
#include <pthread.h>
#endif

/// `errno` from glibc expands as `#define errno (*__errno_location())` and
/// triggers `-Wdisabled-macro-expansion`. The macro is referenced in many
/// places below (signal handler, errno checks after libc calls), so we keep
/// the suppression file-wide rather than wrapping every single use.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

namespace DB
{
namespace Setting
{
    extern const SettingsMilliseconds storage_system_stack_trace_pipe_read_timeout_ms;
}

namespace ErrorCodes
{
    extern const int CANNOT_SIGQUEUE;
    extern const int CANNOT_MANIPULATE_SIGSET;
    extern const int CANNOT_SET_SIGNAL_HANDLER;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int LOGICAL_ERROR;
}


namespace
{

/** Notes:
  * Only one collection of stack traces can run at the moment of time.
  * This is ensured by the mutex below, which StackTraceSource holds while it fills one block only:
  * a single query plan can read this table more than once, on one thread.
  * On Linux, we obtain information about threads by sending signal and receiving info from the signal handler.
  * Information is passed via global variables and pipe is used for signaling.
  * Actually we can send all information via pipe, but we read from it with timeout just in case,
  * so it's convenient to use it only for signaling.
  */
std::timed_mutex mutex;

constexpr size_t max_query_id_size = 128;

#ifdef OS_LINUX
// Initialized in StorageSystemStackTrace's ctor and used in signalHandler.
std::atomic<pid_t> server_pid;

std::atomic<int> sequence_num = 0;    /// For messages sent via pipe.
std::atomic<int> data_ready_num = 0;
std::atomic<bool> signal_latch = false;   /// Only need for thread sanitizer.

/// strsignal is not thread-safe and the description never changes, so it is resolved once.
const std::string signal_description = strsignal(STACK_TRACE_SERVICE_SIGNAL); /// NOLINT(concurrency-mt-unsafe)

StackTrace stack_trace{NoCapture{}};

char query_id_data[max_query_id_size];
size_t query_id_size = 0;

Int64 untracked_memory_data = 0;

LazyPipeFDs notification_pipe;

int rt_tgsigqueueinfo(pid_t tgid, pid_t tid, int sig, siginfo_t *info)
{
    return static_cast<int>(syscall(__NR_rt_tgsigqueueinfo, tgid, tid, sig, info));
}

void signalHandler(int, siginfo_t * info, void * context)
{
    DENY_ALLOCATIONS_IN_SCOPE;
    auto saved_errno = errno;   /// We must restore previous value of errno in signal handler.

    /// In case malicious user is sending signals manually (for unknown reason).
    /// If we don't check - it may break our synchronization.
    if (info->si_pid != server_pid)
        return;

    /// Signal received too late.
    int notification_num = info->si_value.sival_int;
    if (notification_num != sequence_num.load(std::memory_order_acquire))
        return;

    bool expected = false;
    if (!signal_latch.compare_exchange_strong(expected, true, std::memory_order_acquire))
        return;

    /// Re-check under the latch: a handler delayed past the reader's timeout must not overwrite the next thread's data.
    const bool still_expected = notification_num == sequence_num.load(std::memory_order_acquire);
    if (!still_expected)
    {
        signal_latch.store(false, std::memory_order_release);
        errno = saved_errno;
        return;
    }

    /// All these methods are signal-safe.
    const ucontext_t signal_context = *reinterpret_cast<ucontext_t *>(context);
    /// The ucontext StackTrace constructor recovers internally from a fault while unwinding the
    /// target thread (e.g. off a frame-pointer-less libsystem frame or a fiber stack on macOS),
    /// yielding an empty trace instead of crashing the server.
    stack_trace = StackTrace(signal_context);

    auto query_id = CurrentThread::getQueryId();
    query_id_size = std::min(query_id.size(), max_query_id_size);
    if (!query_id.empty())
        memcpy(query_id_data, query_id.data(), query_id_size);

    untracked_memory_data = current_thread ? current_thread->untracked_memory.load() : 0;

    /// This is unneeded (because we synchronize through pipe) but makes TSan happy.
    data_ready_num.store(notification_num, std::memory_order_release);

    ssize_t res = ::write(notification_pipe.fds_rw[1], &notification_num, sizeof(notification_num));

    /// We cannot do anything if write failed.
    (void)res;

    errno = saved_errno;

    signal_latch.store(false, std::memory_order_release);
}

/// Wait for data in pipe and read it.
bool wait(int timeout_ms)
{
    /// Deduct the time actually spent rather than one millisecond per `EINTR`: the old counter gave up
    /// long before the deadline under dense signals, needed thousands of interruptions to expire under
    /// sparse ones, and - because it tested for equality with zero - could step past zero into
    /// `poll(fd, 1, -1)`, waiting forever. Same accounting as `ReadBufferFromFileDescriptor::poll`.
    const UInt64 timeout_microseconds = timeout_ms > 0 ? static_cast<UInt64>(timeout_ms) * 1000 : 0;
    int remaining_ms = timeout_ms;
    Stopwatch watch;

    while (true)
    {
        int fd = notification_pipe.fds_rw[0];
        pollfd poll_fd{fd, POLLIN, 0};

        int poll_res = poll(&poll_fd, 1, remaining_ms);
        if (poll_res < 0)
        {
            if (errno == EINTR)
            {
                /// No positive deadline to exhaust (a non-blocking probe, or an indefinite wait):
                /// retry the probe instead of letting a signal decide the outcome.
                if (timeout_microseconds == 0)
                    continue;

                const UInt64 elapsed_microseconds = watch.elapsedMicroseconds();
                if (elapsed_microseconds >= timeout_microseconds)
                    return false;
                remaining_ms = static_cast<int>((timeout_microseconds - elapsed_microseconds + 999) / 1000);
                continue;
            }

            throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot poll pipe");
        }
        if (poll_res == 0)
            return false;

        int notification_num = 0;
        ssize_t read_res = ::read(fd, &notification_num, sizeof(notification_num));

        if (read_res < 0)
        {
            if (errno == EINTR)
                continue;

            throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from pipe");
        }

        if (read_res == sizeof(notification_num))
        {
            if (notification_num == sequence_num.load(std::memory_order_relaxed))
                return true;
            continue; /// Drain delayed notifications.
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Read wrong number of bytes from pipe");
    }
}
#endif

using ThreadIdToName = std::unordered_map<UInt64, String, DefaultHash<UInt64>>;

#ifdef OS_LINUX
ThreadIdToName getFilteredThreadNames(const ActionsDAG::Node * predicate, ContextPtr context, PaddedSpan<const UInt64> thread_ids, LoggerPtr log)
{
    ThreadIdToName tid_to_name;
    MutableColumnPtr all_thread_names = ColumnString::create();

    Stopwatch watch;
    for (UInt64 tid : thread_ids)
    {
        String thread_name;
        constexpr size_t comm_buf_size = 32; /// More than enough for thread name

        try
        {
            ReadBufferFromFile comm(fmt::format("/proc/self/task/{}/comm", tid), comm_buf_size);
            readEscapedStringUntilEOL(thread_name, comm);
            comm.close();
        }
        catch (const ErrnoException & e)
        {
            /// Ignore TOCTOU error
            if (e.getErrno() == ENOENT || e.getErrno() == ESRCH)
                continue;
            throw;
        }

        tid_to_name[tid] = thread_name;
        all_thread_names->insert(thread_name);
    }
    LOG_TRACE(log, "Read {} thread names for {} threads, took {} ms", tid_to_name.size(), thread_ids.size(), watch.elapsedMilliseconds());

    Block block { ColumnWithTypeAndName(std::move(all_thread_names), make_intrusive<DataTypeString>(), "thread_name") };
    VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);
    ColumnPtr thread_names = std::move(block.getByPosition(0).column);

    std::unordered_set<String> filtered_thread_names;
    for (size_t i = 0; i != thread_names->size(); ++i)
    {
        const auto & thread_name = thread_names->getDataAt(i);
        filtered_thread_names.emplace(thread_name);
    }

    for (auto it = tid_to_name.begin(); it != tid_to_name.end();)
    {
        if (!filtered_thread_names.contains(it->second))
            it = tid_to_name.erase(it);
        else
            ++it;
    }

    return tid_to_name;
}

bool parseHexNumber(std::string_view sv, UInt64 & res)
{
    errno = 0; /// Functions strto* don't clear errno.
    char * pos_integer = const_cast<char *>(sv.data());
    res = std::strtoull(sv.data(), &pos_integer, 16); /// NOLINT(bugprone-suspicious-stringview-data-usage)
    return (pos_integer == sv.data() + sv.size() && errno != ERANGE);
}

bool isSignalBlocked(UInt64 tid, int signal)
{
    String buffer;

    try
    {
        ReadBufferFromFile status(fmt::format("/proc/{}/status", tid));
        while (!status.eof())
        {
            readEscapedStringUntilEOL(buffer, status);
            if (!status.eof())
                ++status.position();
            if (buffer.starts_with("SigBlk:"))
                break;
        }
        status.close();

        std::string_view line(buffer);
        line = line.substr(strlen("SigBlk:"));
        line = line.substr(0, line.rend() - std::find_if_not(line.rbegin(), line.rend(), ::isspace));

        UInt64 sig_blk = 0;
        if (parseHexNumber(line, sig_blk))
            return sig_blk & (1ULL << (signal - 1));
    }
    catch (const ErrnoException & e)
    {
        /// Ignore TOCTOU error
        if (e.getErrno() != ENOENT && e.getErrno() != ESRCH)
            throw;
    }

    return false;
}
#endif

#ifdef OS_DARWIN
ThreadIdToName getFilteredThreadNames(
    const ActionsDAG::Node * predicate,
    ContextPtr context,
    PaddedSpan<const UInt64> thread_ids,
    const std::unordered_map<UInt64, mach_port_t, DefaultHash<UInt64>> & tid_to_mach_thread,
    LoggerPtr log)
{
    ThreadIdToName tid_to_name;
    MutableColumnPtr all_thread_names = ColumnString::create();

    Stopwatch watch;
    for (UInt64 tid : thread_ids)
    {
        auto it = tid_to_mach_thread.find(tid);
        if (it == tid_to_mach_thread.end())
            continue;

        /// Null once the thread has exited.
        pthread_t thread = pthread_from_mach_thread_np(it->second);
        char name_buf[256];
        if (!thread || pthread_getname_np(thread, name_buf, sizeof(name_buf)) != 0)
            continue;

        String thread_name(name_buf);
        tid_to_name[tid] = thread_name;
        all_thread_names->insert(thread_name);
    }
    LOG_TRACE(log, "Read {} thread names for {} threads, took {} ms", tid_to_name.size(), thread_ids.size(), watch.elapsedMilliseconds());

    Block block { ColumnWithTypeAndName(std::move(all_thread_names), make_intrusive<DataTypeString>(), "thread_name") };
    VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);
    ColumnPtr thread_names = std::move(block.getByPosition(0).column);

    std::unordered_set<String> filtered_thread_names;
    for (size_t i = 0; i != thread_names->size(); ++i)
    {
        const auto & thread_name = thread_names->getDataAt(i);
        filtered_thread_names.emplace(thread_name);
    }

    for (auto it = tid_to_name.begin(); it != tid_to_name.end();)
    {
        if (!filtered_thread_names.contains(it->second))
            it = tid_to_name.erase(it);
        else
            ++it;
    }

    return tid_to_name;
}
#endif

/// Linux: send a signal to every thread and wait for result.
/// We must wait for every thread one by one sequentially,
///  because there is a limit on number of queued signals in OS and otherwise signals may get lost.
/// Also, non-RT signals are not delivered if previous signal is handled right now (by default; but we use RT signals).
/// macOS: stop every thread in turn with `thread_suspend` and read its stack and state directly. No
/// signal is sent: one delivered to a thread waiting on a Darwin psynch lock can make the lock lose
/// the wakeup and deadlock the process (Apple FB24027930).
class StackTraceSource final : public ISource
{
public:
    StackTraceSource(
        const Names & column_names,
        SharedHeader header_,
        std::shared_ptr<const ActionsDAG> filter_dag_,
        ContextPtr context_,
        UInt64 max_block_size_,
        LoggerPtr log_)
        : ISource(header_)
        , context(context_)
        , header(std::move(header_))
        , filter_dag(std::move(filter_dag_))
        , predicate(filter_dag ? filter_dag->getOutputs().at(0) : nullptr)
        , max_block_size(max_block_size_)
        , pipe_read_timeout_ms(
              static_cast<int>(context->getSettingsRef()[Setting::storage_system_stack_trace_pipe_read_timeout_ms].totalMilliseconds()))
        , log(log_)
#ifdef OS_LINUX
        , proc_it("/proc/self/task")
#endif
    {
        /// Create a mask of what columns are needed in the result.
        NameSet names_set(column_names.begin(), column_names.end());
        send_signal = names_set.contains("trace") || names_set.contains("query_id") || names_set.contains("untracked_memory");
        read_thread_names = names_set.contains("thread_name");

#ifdef OS_DARWIN
        enumerateThreads();
#endif
    }

#ifdef OS_DARWIN
    ~StackTraceSource() override
    {
        for (const auto & [tid, mach_thread] : tid_to_mach_thread)
            mach_port_deallocate(mach_task_self(), mach_thread);
    }
#endif

    String getName() const override { return "StackTrace"; }

protected:
    Chunk generate() override
    {
        /// The signal protocol passes data through process-global state, so collections must not
        /// overlap. One block at a time is enough, and one plan may read this table twice on one thread.
        std::unique_lock lock(mutex, std::defer_lock);
        while (!lock.try_lock_for(std::chrono::milliseconds(50)))
            if (isCancelled())
                return {};

        MutableColumns res_columns = header->cloneEmptyColumns();

        ColumnPtr thread_ids;
        {
            Stopwatch watch;
            thread_ids = getFilteredThreadIds();
            LOG_TRACE(log, "Read {} threads, took {} ms", thread_ids->size(), watch.elapsedMilliseconds());
        }
        if (thread_ids->empty())
            return Chunk();

        const auto & thread_ids_data = assert_cast<const ColumnUInt64 &>(*thread_ids).getData();

        /// NOTE: This is racy, so you may get incorrect thread_name.
        ThreadIdToName thread_names;
        if (read_thread_names)
        {
#ifdef OS_LINUX
            thread_names = getFilteredThreadNames(predicate, context, thread_ids_data, log);
#else
            thread_names = getFilteredThreadNames(predicate, context, thread_ids_data, tid_to_mach_thread, log);
#endif
        }

        for (UInt64 tid : thread_ids_data)
        {
            if (isCancelled())
                return {};

            size_t res_index = 0;

            String thread_name;
            if (read_thread_names)
            {
                if (auto it = thread_names.find(tid); it != thread_names.end())
                    thread_name = it->second;
                else
                    continue; /// was filtered out by "thread_name" condition
            }

            if (!send_signal)
            {
                res_columns[res_index]->insert(thread_name);
                ++res_index;
                res_columns[res_index]->insert(tid);
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
            }
            else
            {
#ifdef OS_LINUX
                /// NOTE: This check is racy (thread can be
                /// destroyed/replaced/...), but it is OK, since only the
                /// following could happen:
                /// - it will incorrectly detect that the signal is blocked and
                ///   will not send it this time
                /// - it will incorrectly detect that the signal is not blocked
                ///   then it will wait storage_system_stack_trace_pipe_read_timeout_ms
                bool signal_blocked = isSignalBlocked(tid, STACK_TRACE_SERVICE_SIGNAL);
                if (!signal_blocked)
                {
                    ++threads_captured;
                    Stopwatch watch;
                    SCOPE_EXIT({
                        threads_captured_ms += watch.elapsedMilliseconds();

                        /// Signed integer overflow is undefined behavior in both C and C++. However, according to
                        /// C++ standard, Atomic signed integer arithmetic is defined to use two's complement; there
                        /// are no undefined results. See https://en.cppreference.com/w/cpp/atomic/atomic and
                        /// http://eel.is/c++draft/atomics.types.generic#atomics.types.int-8
                        ++sequence_num;
                    });

                    siginfo_t sig_info{};
                    sig_info.si_code = SI_QUEUE; /// sigqueue()
                    sig_info.si_pid = server_pid;
                    sig_info.si_value.sival_int = sequence_num.load(std::memory_order_acquire);

                    if (0 != rt_tgsigqueueinfo(server_pid, static_cast<pid_t>(tid), STACK_TRACE_SERVICE_SIGNAL, &sig_info))
                    {
                        /// The thread may has been already finished.
                        if (ESRCH == errno)
                            continue;

                        throw ErrnoException(ErrorCodes::CANNOT_SIGQUEUE, "Cannot queue a signal");
                    }

                    /// Just in case we will wait for pipe with timeout. In case signal didn't get processed.
                    if (wait(pipe_read_timeout_ms) && sig_info.si_value.sival_int == data_ready_num.load(std::memory_order_acquire))
                    {
                        size_t stack_trace_size = stack_trace.getSize();
                        size_t stack_trace_offset = stack_trace.getOffset();
                        auto frame_pointers = stack_trace.getFramePointers();

                        Array arr;
                        arr.reserve(stack_trace_size - stack_trace_offset);
                        for (size_t i = stack_trace_offset; i < stack_trace_size; ++i)
                            arr.emplace_back(StackTrace::resolveAddressForStorage(frame_pointers[i]));

                        res_columns[res_index]->insert(thread_name);
                        ++res_index;
                        res_columns[res_index]->insert(tid);
                        ++res_index;
                        res_columns[res_index]->insertData(query_id_data, query_id_size);
                        ++res_index;
                        res_columns[res_index]->insert(arr);
                        ++res_index;
                        res_columns[res_index]->insert(untracked_memory_data);
                        ++res_index;

                        continue;
                    }
                }

                if (signal_blocked)
                    LOG_DEBUG(log, "Thread {} ({}) blocks SIG{} signal", tid, thread_name, signal_description);
                else
                    LOG_DEBUG(log, "Cannot obtain a stack trace for thread {} ({})", tid, thread_name);

                res_columns[res_index]->insert(thread_name);
                ++res_index;
                res_columns[res_index]->insert(tid);
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
#else
                ++threads_captured;
                Stopwatch watch;
                SCOPE_EXIT({ threads_captured_ms += watch.elapsedMilliseconds(); });

                auto it = tid_to_mach_thread.find(tid);
                if (it == tid_to_mach_thread.end())
                    continue;
                auto handle = StackTrace::ThreadHandle::fromMachThread(it->second);
                if (!handle)
                    continue; /// the thread has exited

                StackTrace stack_trace{NoCapture{}};
                char query_id_data[max_query_id_size];
                size_t query_id_size = 0;
                Int64 untracked_memory = 0;

                if (handle->thread == pthread_self())
                {
                    stack_trace = StackTrace();
                    auto query_id = CurrentThread::getQueryId();
                    query_id_size = std::min(query_id.size(), max_query_id_size);
                    memcpy(query_id_data, query_id.data(), query_id_size);
                    untracked_memory = CurrentThread::isInitialized() ? CurrentThread::get().untracked_memory.load() : 0;
                }
                else
                {
                    /// Taken before the thread is stopped, so the stopped thread can never hold it. No
                    /// allocation may happen until the thread is resumed: it may hold malloc's lock.
                    auto [registry_lock, thread_status] = ThreadStatus::findByThreadId(tid);
                    StackTrace::SuspendedThread suspended(*handle);
                    stack_trace = suspended.captureStackTrace();
                    if (suspended.isSuspended() && thread_status)
                    {
                        auto query_id = thread_status->getQueryId();
                        query_id_size = std::min(query_id.size(), max_query_id_size);
                        memcpy(query_id_data, query_id.data(), query_id_size);
                        untracked_memory = thread_status->untracked_memory.load();
                    }
                }

                if (stack_trace.getSize() != 0)
                {
                    Array arr;
                    arr.reserve(stack_trace.getSize());
                    for (size_t i = 0; i < stack_trace.getSize(); ++i)
                        arr.emplace_back(StackTrace::resolveAddressForStorage(stack_trace.getFramePointers()[i]));

                    res_columns[res_index]->insert(thread_name);
                    ++res_index;
                    res_columns[res_index]->insert(tid);
                    ++res_index;
                    res_columns[res_index]->insertData(query_id_data, query_id_size);
                    ++res_index;
                    res_columns[res_index]->insert(arr);
                    ++res_index;
                    res_columns[res_index]->insert(untracked_memory);
                    ++res_index;
                    continue;
                }

                LOG_DEBUG(log, "Cannot obtain a stack trace for thread {} ({})", tid, thread_name);

                res_columns[res_index]->insert(thread_name);
                ++res_index;
                res_columns[res_index]->insert(tid);
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
                res_columns[res_index]->insertDefault();
                ++res_index;
#endif
            }
        }
        LOG_TRACE(log, "Captured stack traces of {} threads (total), took {} ms", threads_captured, threads_captured_ms);

        UInt64 num_rows = res_columns.at(0)->size();
        Chunk chunk(std::move(res_columns), num_rows);
        return chunk;
    }

private:
    ContextPtr context;
    SharedHeader header;
    const std::shared_ptr<const ActionsDAG> filter_dag;
    const ActionsDAG::Node * predicate;

    const size_t max_block_size;
    const int pipe_read_timeout_ms;
    bool send_signal = false;
    bool read_thread_names = false;

    LoggerPtr log;

#ifdef OS_LINUX
    std::filesystem::directory_iterator proc_it;
    std::filesystem::directory_iterator end;
#elif defined(OS_DARWIN)
    /// The ports are held until the source is destroyed: a port of a thread that has exited meanwhile
    /// stays valid and just makes the Mach calls fail, unlike its pthread_t, which dangles.
    std::unordered_map<UInt64, mach_port_t, DefaultHash<UInt64>> tid_to_mach_thread;
    PaddedPODArray<UInt64> enumerated_tids;
    size_t tid_index = 0;

    void enumerateThreads()
    {
        thread_act_array_t thread_list;
        mach_msg_type_number_t thread_count;
        kern_return_t kr = task_threads(mach_task_self(), &thread_list, &thread_count);
        if (kr != KERN_SUCCESS)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "task_threads failed: {}", mach_error_string(kr));

        /// Every port right is released exactly once: by the map's owner (the destructor) once stored,
        /// here otherwise. The destructor does not run if this constructor-time call throws.
        mach_msg_type_number_t i = 0;
        SCOPE_EXIT({
            for (; i < thread_count; ++i)
                mach_port_deallocate(mach_task_self(), thread_list[i]);
            vm_deallocate(mach_task_self(), reinterpret_cast<vm_address_t>(thread_list), sizeof(thread_act_t) * thread_count);
        });

        try
        {
            for (; i < thread_count; ++i)
            {
                pthread_t pt = pthread_from_mach_thread_np(thread_list[i]);
                uint64_t tid = 0;
                if (!pt || pthread_threadid_np(pt, &tid) != 0)
                {
                    mach_port_deallocate(mach_task_self(), thread_list[i]);
                    continue;
                }
                enumerated_tids.push_back(tid);
                tid_to_mach_thread[tid] = thread_list[i]; /// throws only before storing; the SCOPE_EXIT then releases port i
            }
        }
        catch (...)
        {
            for (const auto & [tid, mach_thread] : tid_to_mach_thread)
                mach_port_deallocate(mach_task_self(), mach_thread);
            tid_to_mach_thread.clear();
            throw;
        }
    }
#endif

    size_t threads_captured = 0;
    size_t threads_captured_ms = 0;

    ColumnPtr getFilteredThreadIds()
    {
        MutableColumnPtr all_thread_ids = ColumnUInt64::create();

#ifdef OS_LINUX
        size_t i = 0;
        /// There is no better way to enumerate threads in a process other than looking into procfs.
        for (; i < max_block_size && proc_it != end; ++proc_it, ++i)
        {
            pid_t tid = parse<pid_t>(proc_it->path().filename());
            all_thread_ids->insert(tid);
        }
#elif defined(OS_DARWIN)
        size_t i = 0;
        for (; i < max_block_size && tid_index < enumerated_tids.size(); ++tid_index, ++i)
        {
            all_thread_ids->insert(enumerated_tids[tid_index]);
        }
#endif

        Block block { ColumnWithTypeAndName(std::move(all_thread_ids), make_intrusive<DataTypeUInt64>(), "thread_id") };
        VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);

        return block.getByPosition(0).column;
    }
};

class ReadFromSystemStackTrace : public SourceStepWithFilter
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromSystemStackTrace"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        Pipe pipe(std::make_shared<StackTraceSource>(
            column_names,
            getOutputHeader(),
            filter_actions_dag,
            context,
            max_block_size,
            log));
        pipeline.init(std::move(pipe));
    }

    ReadFromSystemStackTrace(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        size_t max_block_size_,
        LoggerPtr log_)
        : SourceStepWithFilter(std::make_shared<const Block>(std::move(sample_block)), column_names_, query_info_, storage_snapshot_, context_)
        , column_names(column_names_)
        , max_block_size(max_block_size_)
        , log(log_)
    {
    }

private:
    Names column_names;
    size_t max_block_size;
    LoggerPtr log;
};

}


StorageSystemStackTrace::StorageSystemStackTrace(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
    , log(getLogger("StorageSystemStackTrace"))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(ColumnsDescription({
        {"thread_name", make_intrusive<DataTypeString>(), "The name of the thread."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "The thread identifier"},
        {"query_id", make_intrusive<DataTypeString>(), "The ID of the query this thread belongs to."},
        {"trace", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "The stacktrace of this thread. Except on FreeBSD, addresses inside the main ClickHouse binary "
            "are stored as physical file offsets, and frames outside it (shared libraries, JIT code) are stored as 0."},
        {"untracked_memory", make_intrusive<DataTypeInt64>(), "Per-thread counter of memory allocations not yet propagated to the parent MemoryTracker. May be negative if more was freed than allocated since the last flush."},
    }));
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

#ifdef OS_LINUX
    notification_pipe.open();

    /// Setup signal handler.
    server_pid = getpid();
    struct sigaction sa{};
    sa.sa_sigaction = signalHandler;
    sa.sa_flags = SA_SIGINFO;

    /// On macOS, sigemptyset and sigaddset are macros that always return 0.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunreachable-code"
    if (sigemptyset(&sa.sa_mask))
        throw ErrnoException(ErrorCodes::CANNOT_MANIPULATE_SIGSET, "Cannot set signal handler");

    if (sigaddset(&sa.sa_mask, STACK_TRACE_SERVICE_SIGNAL))
        throw ErrnoException(ErrorCodes::CANNOT_MANIPULATE_SIGSET, "Cannot set signal handler");

    /// This handler captures through StackTrace(ucontext), sharing one thread-local async-unwind recovery
    /// (asynchronous_stack_unwinding + sigjmp_buf in StackTrace) with the query profiler and the debug
    /// SIGTSTP stack dumper. Block their signals (SIGUSR1/SIGUSR2 profilers, SIGTSTP) while it runs so
    /// none can nest and clobber that buffer, which would make the next fault's siglongjmp jump to the
    /// wrong frame (or, if SIGTSTP cleared the flag on return, turn a recoverable unwind fault into a
    /// fatal crash).
    if (sigaddset(&sa.sa_mask, SIGUSR1) || sigaddset(&sa.sa_mask, SIGUSR2) || sigaddset(&sa.sa_mask, SIGTSTP))
        throw ErrnoException(ErrorCodes::CANNOT_MANIPULATE_SIGSET, "Cannot set signal handler");
#pragma clang diagnostic pop

    if (sigaction(STACK_TRACE_SERVICE_SIGNAL, &sa, nullptr))
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler");
#endif
}


VirtualColumnsDescription StorageSystemStackTrace::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StorageSystemStackTrace::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);
    Block sample_block = storage_snapshot->metadata->getSampleBlock();

    auto reading = std::make_unique<ReadFromSystemStackTrace>(
        column_names, query_info, storage_snapshot, context, sample_block, max_block_size, log);
    query_plan.addStep(std::move(reading));
}

}

#pragma clang diagnostic pop


/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemStackTrace) }

#endif

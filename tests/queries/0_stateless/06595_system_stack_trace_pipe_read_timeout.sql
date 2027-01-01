-- Tags: no-msan
-- Tag no-msan: a non-zero query_profiler_real_time_period_ns throws NOT_IMPLEMENTED in a
-- MemorySanitizer build (src/Core/Settings.cpp, SettingsImpl::set).

-- system.stack_trace "contains stack traces of all server threads"
-- (docs/reference/system-tables/stack_trace.mdx): the table lists every thread of the server, one row
-- per thread, and a thread that does not deliver its stack inside
-- storage_system_stack_trace_pipe_read_timeout_ms ("Maximum time to read from a pipe for receiving
-- information from the threads when querying the system.stack_trace table. This setting is used for
-- testing purposes", src/Core/Settings.cpp) is listed all the same, with an empty trace. The two
-- statements below assert that contract on the two sides of that setting: a timeout of zero, where
-- practically no thread answers in time, and a positive timeout, where an answer that is delivered has
-- to land on the row of the thread it came from. Both scans also set
-- query_profiler_real_time_period_ns ("Sets the period for a real clock timer of the query profiler",
-- src/Core/Settings.cpp) to the shortest period there is - it is clamped to one millisecond
-- (src/Common/QueryProfiler.cpp, Timer::set) - so the thread that reads the table is interrupted at
-- about a kilohertz while it waits on the notification pipe for another thread's answer, and the
-- asserted results have to hold under those interruptions just as they do without them.
--
-- Every term below is an invariant of the result that holds for any schedule. The test deliberately
-- asserts nothing about how many threads answer: that is a function of the schedule and of the load of
-- the machine, and an answer may also be lost outright, because a thread whose handler finds the
-- process-wide signal_latch occupied returns without writing a notification
-- (StorageSystemStackTrace.cpp, signalHandler) and the signal is never resent. For the same reason the
-- test is not a regression test for how the deadline of a wait is accounted across interruptions: a
-- wait that resumes for the remainder of its deadline, one that gives up on the first interruption and
-- one that deducts a fixed amount per interruption all keep the listed set complete and put every
-- answer that is delivered on the right row, and they differ only in the number of answers.

-- A zero timeout: every read of an answer is a non-blocking probe, so almost no thread answers in time
-- (measured: 452 of 453 rows empty), and the rows of all those threads must be there all the same. The
-- completeness term is the fourth one, and it names one thread that has to be listed although it is
-- not a thread of this query: the signal listener of the daemon, created by
-- BaseDaemon::startSignalListener before the server accepts a connection and joined only at shutdown
-- (src/Daemon/BaseDaemon.cpp), whose name is ThreadName::SIGNAL_LISTENER = 'SignalListnr'
-- (src/Common/setThreadName.h). Exactly one such thread exists and it is alive for the whole scan, so
-- its row is in a complete listing whether it answered or not - and with a zero deadline it practically
-- never answers, so an implementation that dropped the threads that did not answer in time, instead of
-- listing them with an empty trace, loses that row (measured 348 answers against 454 listed; dropping
-- the silent threads leaves 1 to 2 rows, all of them this query's own). The term therefore cannot be
-- satisfied by this query's own threads alone, and unlike a count taken from a live thread-pool metric
-- it is not a sample of a number that concurrent queries can shrink before the scan enumerates the
-- threads: the signal listener is not a pool thread. The first three terms are the shape of the listed
-- set: one row per thread, no row for a thread id that is not a thread, and every trace a whole frame
-- array of at most FRAMEPOINTER_CAPACITY = 45 pointers (src/Common/FramePointers.h) rather than a piece
-- of the answer protocol. The statement also has to come back at all, under a kilohertz of
-- interruptions and with no deadline left to wait out.
SELECT count() = uniqExact(thread_id), countIf(thread_id = 0) = 0, countIf(length(trace) > 45) = 0,
    countIf(thread_name = 'SignalListnr') = 1
FROM system.stack_trace
SETTINGS storage_system_stack_trace_pipe_read_timeout_ms = 0, max_block_size = 65409, max_threads = 1,
    query_profiler_real_time_period_ns = 100000;

-- A timeout of two seconds - long enough that a thread which was merely descheduled under load still
-- answers, while an answer that is discarded is discarded at once. The term combines completeness of
-- the listing with the attribution assertion, on the one thread named above. The signal listener is a
-- thread of no query: it is started before the server accepts a connection and only waits on the
-- signal pipe (src/Daemon/BaseDaemon.cpp, src/Common/SignalHandlers.cpp), so its row is listed exactly
-- once and carries an empty query id, both when it delivers its stack inside the deadline and when it
-- does not. A thread stores its query id next to its stack (StorageSystemStackTrace.cpp,
-- signalHandler), so an answer that arrived after its own wait had been given up and was then taken
-- for the answer of the next thread signalled would put the query id of the thread that sent it on
-- this row. The term is an invariant for any schedule, and it names no thread of this query and no
-- thread name of a protocol handler, so it holds over every protocol that a .sql test is run over
-- (clickhouse-test --protocols, tests/protocol_client.py), not only over the native one.
SELECT countIf(thread_name = 'SignalListnr' AND query_id = '') = 1
FROM system.stack_trace
SETTINGS storage_system_stack_trace_pipe_read_timeout_ms = 2000, max_block_size = 65409, max_threads = 1,
    query_profiler_real_time_period_ns = 100000;

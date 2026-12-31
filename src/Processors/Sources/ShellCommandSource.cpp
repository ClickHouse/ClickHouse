#include <Processors/Sources/ShellCommandSource.h>

#include <Common/Exception.h>
#include <Poco/Util/AbstractConfiguration.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
}

std::optional<std::string_view> findSharedMemoryConfigurationKey(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, bool except_the_switch)
{
    for (const auto & shared_memory_key : SHARED_MEMORY_CONFIGURATION_KEYS)
    {
        if (except_the_switch && shared_memory_key == SHARED_MEMORY_CONFIGURATION_KEYS.front())
            continue;
        if (config.has(config_prefix + "." + std::string(shared_memory_key)))
            return shared_memory_key;
    }
    return std::nullopt;
}

void checkSharedMemoryIsNotConfigured(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, const std::string & surface)
{
    if (const auto shared_memory_key = findSharedMemoryConfigurationKey(config, config_prefix, /*except_the_switch=*/ false))
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "{}: `{}` is not supported here - the shared-memory transport is available for executable "
            "user defined functions only",
            surface, *shared_memory_key);
}

}

/// Reads a child process's stdout and stderr and writes its stdin, multiplexing the three with
/// `poll`. Windows has no `poll` for pipes - the nearest thing is `WaitForMultipleObjects` on
/// handles - and, more to the point, `ShellCommand` cannot start a child there at all, so nothing
/// can reach this. The two out-of-line members are defined so that the executable table function
/// and dictionaries, which do get built, still link.
#if defined(OS_WINDOWS)

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

ShellCommandSourceCoordinator::ShellCommandSourceCoordinator(const Configuration & configuration_)
    : configuration(configuration_)
{
}

Pipe ShellCommandSourceCoordinator::createPipe(
    const std::string & command,
    const VectorWithMemoryTracking<std::string> & arguments,
    Pipes && input_pipes,
    Block sample_block,
    ContextPtr context,
    const ShellCommandSourceConfiguration & source_configuration)
{
    UNUSED(arguments, input_pipes, sample_block, context, source_configuration);
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows (command: {})", command);
}

}

#else

#include <Processors/Sources/ShellCommandHolder.h>
#include <Processors/Sources/ShellCommandSourceHelpers.h>
#include <Processors/Sources/TimeoutPipeBuffers.h>
#include <Processors/Sources/ShellCommandSharedMemorySource.h>

#include <Common/CurrentThread.h>
#include <Common/Stopwatch.h>
#include <Common/UDFProcessSubtreeSampler.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/scope_guard_safe.h>

#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/ISimpleTransform.h>
#include <QueryPipeline/Pipe.h>
#include <Core/Block.h>
#include <Core/Field.h>

#include <algorithm>
#include <atomic>
#include <csignal>

namespace DB
{

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{
    /// Each input pipeline sends data to the command on a separate thread.
    /// The source reads stdout and returns a completed pooled command to its holder.
    class ShellCommandSource final : public ISource
    {
    public:

        using SendDataTask = std::function<void()>;

        ShellCommandSource(
            ContextPtr context_,
            const std::string & format_,
            size_t command_read_timeout_milliseconds,
            ExternalCommandStderrReaction stderr_reaction,
            bool check_exit_code_,
            SharedHeader sample_block_,
            std::unique_ptr<ShellCommand> && command_,
            VectorWithMemoryTracking<SendDataTask> && send_data_tasks,
            const ShellCommandSourceConfiguration & configuration_,
            BorrowedShellCommandHolder && command_holder_)
            : ISource(std::make_shared<const Block>(sample_block_->cloneEmpty()))
            , context(context_)
            , format(format_)
            , sample_block(sample_block_)
            , command_holder(std::move(command_holder_))
            , command(std::move(command_))
            , configuration(configuration_)
            , timeout_command_out(command->out.getFD(), command->err.getFD(), command_read_timeout_milliseconds, stderr_reaction, configuration_.sampler.get())
            , check_exit_code(check_exit_code_)
        {
            try
            {
                context = makeContextForReadingCommandOutput(context, configuration.read_fixed_number_of_rows);

                for (auto && send_data_task : send_data_tasks)
                {
                    send_data_threads.emplace_back(attachedJob(ThreadName::SEND_TO_SHELL_CMD, [task = std::move(send_data_task), this]() mutable
                    {
                        try
                        {
                            task();
                        }
                        catch (...)
                        {
                            std::lock_guard lock(send_data_lock);
                            exception_during_send_data = std::current_exception();
                        }

                        // In case of exception, the task should be reset in thread
                        // worker function or else it breaks d'tor invariants such
                        // as in ~WriteBuffer.
                        //
                        // For completed execution, the task reset allows to account
                        // memory deallocation in sending data thread group.
                        task = {};
                    }));
                }
                size_t max_block_size = configuration.max_block_size;

                if (configuration.read_fixed_number_of_rows)
                {
                    if (configuration.read_number_of_rows_from_process_output)
                    {
                        /// Initialize executor in generate
                        return;
                    }

                    max_block_size = configuration.number_of_rows_to_read;
                }

                pipeline = QueryPipeline(Pipe(context->getInputFormat(format, timeout_command_out, *sample_block, max_block_size)));
                pipeline.disableProfileEventUpdate();
                executor = std::make_unique<PullingPipelineExecutor>(pipeline);
            }
            catch (...)
            {
                cleanup();
                throw;
            }
        }

        ~ShellCommandSource() override
        {
            cleanup();
        }

    protected:
        void cleanup()
        {
            for (auto & thread : send_data_threads)
                if (thread.joinable())
                    thread.join();

            if (command_holder)
                recordPooledReleaseNoThrow(configuration.sampler.get(), true, "ShellCommandSource");
            else if (command && configuration.sampler)
                recordNonPooledUsage(*configuration.sampler, *command, "ShellCommandSource");

            if (command_is_invalid)
                command = nullptr;

            if (command_holder)
            {
                /// The default row count is not final until the output header has been read.
                /// `prepare` intentionally keeps the old check: it must not wait on a live pooled worker.
                bool valid_command = configuration.read_fixed_number_of_rows
                    && (!configuration.read_number_of_rows_from_process_output || executor)
                    && current_read_rows >= configuration.number_of_rows_to_read;

                /// A worker that will not be reused is reaped before its slot is published.
                if (command && valid_command)
                    command_holder->returnCommand(std::move(command));
                else
                    command = nullptr;
                command_holder.returnToPool();
            }
        }

        Chunk generate() override
        {
            rethrowExceptionDuringSendDataIfNeeded();

            Chunk chunk;

            try
            {
                if (configuration.read_fixed_number_of_rows)
                {
                    if (!executor && configuration.read_number_of_rows_from_process_output)
                    {
                        readText(configuration.number_of_rows_to_read, timeout_command_out);
                        char dummy = 0;
                        readChar(dummy, timeout_command_out);

                        size_t max_block_size = configuration.number_of_rows_to_read;
                        pipeline = QueryPipeline(Pipe(context->getInputFormat(format, timeout_command_out, *sample_block, max_block_size)));
                        pipeline.disableProfileEventUpdate();
                        executor = std::make_unique<PullingPipelineExecutor>(pipeline);
                    }

                    if (current_read_rows >= configuration.number_of_rows_to_read)
                        return {};
                }

                if (!executor->pull(chunk))
                    return {};

                current_read_rows += chunk.getNumRows();
            }
            catch (...)
            {
                command_is_invalid = true;
                throw;
            }

            return chunk;
        }

        Status prepare() override
        {
            auto status = ISource::prepare();

            if (status == Status::Finished)
            {
                for (auto & thread : send_data_threads)
                    if (thread.joinable())
                        thread.join();

                /// Check if stderr was accumulated before checking exit code
                /// This ensures stderr exceptions take priority over exit code exceptions
                if (timeout_command_out.hasStderr())
                {
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                                  "Executable generates stderr: {}", timeout_command_out.getStderr());
                }

                /// Do not wait for a command whose output was not read to the end: it may never exit while its pipes stay open.
                if (check_exit_code && finished)
                {
                    try
                    {
                        if (command_holder)
                        {
                            bool valid_command
                                = configuration.read_fixed_number_of_rows && current_read_rows >= configuration.number_of_rows_to_read;

                            // We can only wait for pooled commands when they are invalid.
                            if (!valid_command)
                                command->wait();
                        }
                        else
                            command->wait();
                    }
                    catch (Exception & e)
                    {
                        /// Enrich exit code exception with buffered stderr content (LOG_FIRST/LOG_LAST modes)
                        String stderr_content = timeout_command_out.consumeBufferedStderr();
                        if (!stderr_content.empty())
                            e.addMessage("Stderr: {}", stderr_content);
                        throw;
                    }
                }

                rethrowExceptionDuringSendDataIfNeeded();
            }

            return status;
        }

        String getName() const override { return "ShellCommandSource"; }

    private:

        void rethrowExceptionDuringSendDataIfNeeded()
        {
            std::lock_guard lock(send_data_lock);
            if (exception_during_send_data)
            {
                command_is_invalid = true;
                std::rethrow_exception(exception_during_send_data);
            }
        }

        ContextPtr context;
        std::string format;
        SharedHeader sample_block;

        /// Destroy the worker before returning its slot if construction fails.
        BorrowedShellCommandHolder command_holder;
        std::unique_ptr<ShellCommand> command;
        ShellCommandSourceConfiguration configuration;

        TimeoutReadBufferFromFileDescriptor timeout_command_out;

        size_t current_read_rows = 0;

        bool check_exit_code = false;

        QueryPipeline pipeline;
        std::unique_ptr<PullingPipelineExecutor> executor;

        VectorWithMemoryTracking<ThreadFromGlobalPool> send_data_threads;

        std::mutex send_data_lock;
        std::exception_ptr exception_during_send_data;

        std::atomic<bool> command_is_invalid {false};
    };

    class SendingChunkHeaderTransform final : public ISimpleTransform
    {
    public:
        SendingChunkHeaderTransform(SharedHeader header, WriteBuffer & buffer_)
            : ISimpleTransform(header, header, false)
            , buffer(buffer_)
        {
        }

        String getName() const override { return "SendingChunkHeaderTransform"; }

    protected:

        void transform(Chunk & chunk) override
        {
            writeText(chunk.getNumRows(), buffer);
            writeChar('\n', buffer);
        }

    private:
        WriteBuffer & buffer;
    };

}

ShellCommandSourceCoordinator::ShellCommandSourceCoordinator(const Configuration & configuration_)
    : configuration(configuration_)
{
    if (configuration.is_executable_pool)
        process_pool = std::make_shared<ProcessPool>(configuration.pool_size ? configuration.pool_size : std::numeric_limits<size_t>::max());
}

namespace
{

/// How a process is started for `createPipe`. It is given the descriptors the child has to inherit -
/// the shared-memory region, if any - so that the same builder serves both transports: the pipe
/// transport passes none. The command's extra inputs, past the first one on stdin, are written to
/// descriptors 3, 4, ...
ShellCommandHolder::ShellCommandBuilderFunc makeCommandBuilder(
    const ShellCommandSourceCoordinator::Configuration & configuration,
    const std::string & command,
    const VectorWithMemoryTracking<std::string> & arguments,
    size_t num_inputs,
    bool collect_resource_usage)
{
    ShellCommand::Config command_config(command);
    command_config.arguments = arguments;
    command_config.pipe_capacity = configuration.command_pipe_capacity;
    for (size_t i = 1; i < num_inputs; ++i)
        command_config.write_fds.emplace_back(i + 2);

    command_config.terminate_in_destructor_strategy
        = ShellCommand::DestructorStrategy{true /*terminate_in_destructor*/, SIGTERM, configuration.command_termination_timeout_seconds};
    command_config.register_in_udf_process_registry = configuration.is_user_defined_function;

    /// A shared-memory command shares its region with the server, and the server stops charging
    /// for the region when it drops the process. A process that outlived its termination signal,
    /// or a descendant that inherited the descriptor, could still write into the region after that
    /// and take pages nobody is charged for. So such a command runs in a process group of its own,
    /// and its group is ended with `SIGKILL` before the region goes - when the command exits, or
    /// when it is dropped (see `ShellCommand::Config::own_process_group`).
    command_config.own_process_group = configuration.use_shared_memory;
    command_config.collect_resource_usage = collect_resource_usage;

    const bool execute_direct = configuration.execute_direct;
    return [command_config, execute_direct](const std::vector<std::pair<int, int>> & inherited_fds) mutable // STYLE_CHECK_ALLOW_STD_CONTAINERS -- the type of `ShellCommand::Config::inherited_fds`
    {
        command_config.inherited_fds = inherited_fds;
        if (execute_direct)
            return ShellCommand::executeDirect(command_config);
        return ShellCommand::execute(command_config);
    };
}

/// Borrows a holder from the pool, waiting up to `max_command_execution_time`; a holder the pool
/// allocates anew starts its processes with `build_process`. The holder is owned by a
/// `BorrowedShellCommandHolder` from the moment it is borrowed, so whatever throws after that
/// returns it to the pool.
BorrowedShellCommandHolder borrowHolderFromPool(
    const std::shared_ptr<ProcessPool> & process_pool,
    const ShellCommandSourceCoordinator::Configuration & configuration,
    const ShellCommandHolder::ShellCommandBuilderFunc & build_process,
    UDFProcessSubtreeSampler * sampler)
{
    /// Check cancellation between waits for a shared-memory worker. The pipe transport
    /// waits once for the configured `max_command_execution_time`.
    static constexpr UInt64 cancellation_check_ms = 100;
    const UInt64 timeout_ms = std::min(configuration.max_command_execution_time_seconds, std::numeric_limits<size_t>::max() / 1000) * 1000;
    const UInt64 deadline_ns = monotonicDeadlineNs(timeout_ms);
    UInt64 remaining_ms = timeout_ms;
    /// Include timed-out and cancelled waits. Worker startup follows this function
    /// and is accounted for separately in `ElapsedMicroseconds`.
    SCOPE_EXIT({
        if (sampler)
            sampler->recordPoolWaitDone();
    });
    ShellCommandHolderPtr borrowed;
    do
    {
        if (process_pool->tryBorrowObject(
                borrowed,
                [&build_process]() { return std::make_unique<ShellCommandHolder>(ShellCommandHolder::ShellCommandBuilderFunc(build_process)); },
                configuration.use_shared_memory ? std::min(remaining_ms, cancellation_check_ms) : remaining_ms))
            break;
        if (!configuration.use_shared_memory)
            break;
        CurrentThread::checkIfNotCancelled();
        remaining_ms = millisecondsUntil(deadline_ns);
    }
    while (remaining_ms);

    /// Empty when the borrow timed out.
    BorrowedShellCommandHolder holder(std::move(borrowed), process_pool);

    if (!holder)
        throw Exception(
            ErrorCodes::TIMEOUT_EXCEEDED,
            "Could not get process from pool, max command execution timeout exceeded {} seconds",
            configuration.max_command_execution_time_seconds);

    return holder;
}

}

Pipe ShellCommandSourceCoordinator::createPipe(
    const std::string & command,
    const VectorWithMemoryTracking<std::string> & arguments,
    Pipes && input_pipes,
    Block sample_block,
    ContextPtr context,
    const ShellCommandSourceConfiguration & source_configuration)
{
    UDFProcessSubtreeSampler * sampler = source_configuration.sampler.get();

    if (configuration.use_shared_memory && input_pipes.size() != 1)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Shared-memory mode supports exactly one input pipe, got {}", input_pipes.size());

    const bool is_executable_pool = (process_pool != nullptr);
    auto build_process = makeCommandBuilder(
        configuration, command, arguments, input_pipes.size(), /*collect_resource_usage=*/ !is_executable_pool && sampler != nullptr);

    BorrowedShellCommandHolder process_holder;
    if (is_executable_pool)
        process_holder = borrowHolderFromPool(process_pool, configuration, build_process, sampler);

    if (configuration.use_shared_memory)
    {
        /// The region and the process are both created inside the source, in that order: the
        /// process inherits the region's descriptor at `exec`, so it has to exist first. Doing
        /// it there also means a failure anywhere along the way - reserving a region, charging its
        /// memory, starting the process - is handled by the source's constructor cleanup, which
        /// decides what goes back to the pool with the borrowed holder.
        return createShellCommandSharedMemoryPipe(
            context,
            configuration,
            std::make_shared<const Block>(std::move(sample_block)),
            std::move(build_process),
            std::move(input_pipes[0]),
            source_configuration,
            std::move(process_holder));
    }

    std::unique_ptr<ShellCommand> process;
    if (is_executable_pool)
    {
        process = process_holder->buildCommand();
        recordPooledAcquisitionNoThrow(sampler, *process);
    }
    else
    {
        process = build_process({});
        if (sampler)
            sampler->recordExecutablePid(process->getPid());
    }

    VectorWithMemoryTracking<ShellCommandSource::SendDataTask> tasks;
    tasks.reserve(input_pipes.size());

    for (size_t i = 0; i < input_pipes.size(); ++i)
    {
        WriteBufferFromFile * write_buffer = nullptr;

        if (i == 0)
        {
            write_buffer = &process->in;
        }
        else
        {
            int descriptor = static_cast<int>(i) + 2;
            auto it = process->write_fds.find(descriptor);
            if (it == process->write_fds.end())
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Process does not contain descriptor to write {}", descriptor);

            write_buffer = &it->second;
        }

        int write_buffer_fd = write_buffer->getFD();
        /// Only the primary stdin pipe (i == 0) contributes to InputBytes.
        /// Additional write descriptors carry side-channel data that isn't
        /// part of the UDF's observable input.
        UDFProcessSubtreeSampler * write_sampler = (i == 0) ? sampler : nullptr;
        auto timeout_write_buffer
            = std::make_shared<TimeoutWriteBufferFromFileDescriptor>(write_buffer_fd, configuration.command_write_timeout_milliseconds, write_sampler);

        input_pipes[i].resize(1);

        /// A process gets no input for an empty input query, as before: the block without rows that the `Native` format writes
        /// for an empty result would not pass through `SendingChunkHeaderTransform`, so it would come without its row count.
        auto format_settings = getFormatSettings(context);
        format_settings.native.write_header_for_empty_result = false;
        format_settings.write_utf8_bom = false;
        auto out = context->getOutputFormat(
            configuration.format, *timeout_write_buffer, materializeBlock(input_pipes[i].getHeader()), format_settings);
        out->setAutoFlush();

        if (configuration.send_chunk_header)
        {
            /// We cannot use timeout_write_buffer directly since the output format may wrap the buffer, so we need to use a wrapper
            auto transform = std::make_shared<SendingChunkHeaderTransform>(input_pipes[i].getSharedHeader(), *out->getWriteBufferPtr());
            input_pipes[i].addTransform(std::move(transform));
        }

        auto num_streams = input_pipes[i].maxParallelStreams();
        auto pipeline = std::make_shared<QueryPipeline>(std::move(input_pipes[i]));
        pipeline->setNumThreads(num_streams);
        pipeline->complete(std::move(out));

        ShellCommandSource::SendDataTask task = [pipeline, timeout_write_buffer, write_buffer, is_executable_pool]()
        {
            CompletedPipelineExecutor executor(*pipeline);
            executor.execute();

            timeout_write_buffer->finalize();
            (*timeout_write_buffer).reset();

            if (!is_executable_pool)
            {
                write_buffer->close();
            }
        };

        tasks.emplace_back(std::move(task));
    }

    auto source = std::make_unique<ShellCommandSource>(
        context,
        configuration.format,
        configuration.command_read_timeout_milliseconds,
        configuration.stderr_reaction,
        configuration.check_exit_code,
        std::make_shared<const Block>(std::move(sample_block)),
        std::move(process),
        std::move(tasks),
        source_configuration,
        std::move(process_holder));

    return Pipe(std::move(source));
}

}

#endif

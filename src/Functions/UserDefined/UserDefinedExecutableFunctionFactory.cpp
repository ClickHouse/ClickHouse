#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>

#include <Core/Settings.h>
#include <DataTypes/FieldToDataType.h>
#include <Common/scope_guard_safe.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/FieldVisitorToString.h>
#include <Common/ProfileEvents.h>
#include <Common/UDFProcessSubtreeSampler.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <unordered_map>

#include <Processors/Sources/ShellCommandSource.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Formats/formatBlock.h>

#include <Functions/FunctionHelpers.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/UserDefined/ExternalUserDefinedExecutableFunctionsLoader.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>

#include <boost/algorithm/string/join.hpp>


namespace ProfileEvents
{
    extern const Event ExecutableUserDefinedFunctionInvocations;
    extern const Event ExecutableUserDefinedFunctionElapsedMicroseconds;
    extern const Event ExecutableUserDefinedFunctionPoolWaitMicroseconds;
    extern const Event ExecutableUserDefinedFunctionUserTimeMicroseconds;
    extern const Event ExecutableUserDefinedFunctionSystemTimeMicroseconds;
    extern const Event ExecutableUserDefinedFunctionPeakMemoryByteSeconds;
    extern const Event ExecutableUserDefinedFunctionInputBytes;
    extern const Event ExecutableUserDefinedFunctionOutputBytes;
}

// On illumos, <sys/regset.h> defines FS as a macro (x86 segment register).
// Undef it to allow use of the FS:: namespace from filesystemHelpers.h.
#ifdef FS
#  undef FS
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int BAD_ARGUMENTS;
    extern const int UDF_EXECUTION_FAILED;
}

namespace Setting
{
    extern const SettingsBool log_queries;
}

namespace
{

/// Per-UDF state for the first-time-per-procfs-op LOG_WARNING that
/// `UDFProcessSubtreeSampler` raises when /proc reads fail. Keeps
/// operators aware of a silent metric degradation (e.g. a seccomp
/// profile that blocks /proc reads) without spamming the log on
/// every borrow.
struct UDFProcfsFailureLoggedFlags
{
    std::atomic<bool> clear_refs{false};
    std::atomic<bool> read_stat{false};
    std::atomic<bool> read_peak_rss{false};
    std::atomic<bool> subtree_truncated{false};
};

UDFProcfsFailureLoggedFlags & getUDFProcfsFailureFlags(const String & udf_name)
{
    static std::mutex mutex;
    /// Process-level state — keyed by UDF name, lives for the server's
    /// lifetime, not query memory, so the regular MemoryTracker-backed
    /// container alternatives do not apply here.
    static std::unordered_map<String, std::unique_ptr<UDFProcfsFailureLoggedFlags>> flags_by_udf; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    std::lock_guard lock(mutex);
    auto & ptr = flags_by_udf[udf_name];
    if (!ptr)
        ptr = std::make_unique<UDFProcfsFailureLoggedFlags>();
    return *ptr;
}

class UserDefinedFunction final : public IFunction
{
public:
    explicit UserDefinedFunction(
        ExternalUserDefinedExecutableFunctionsLoader::UserDefinedExecutableFunctionPtr executable_function_,
        ContextPtr context_,
        Array parameters_)
        : executable_function(std::move(executable_function_))
        , context(std::move(context_))
    {
        const auto & configuration = executable_function->getConfiguration();
        size_t command_parameters_size = configuration.parameters.size();
        if (command_parameters_size != parameters_.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Executable user defined function {} number of parameters does not match. Expected {}. Actual {}",
                configuration.name,
                command_parameters_size,
                parameters_.size());

        command_with_parameters = configuration.command;
        command_arguments_with_parameters = configuration.command_arguments;

        for (size_t i = 0; i < command_parameters_size; ++i)
        {
            const auto & command_parameter = configuration.parameters[i];
            const auto & parameter_value = parameters_[i];
            auto converted_parameter = convertFieldToTypeOrThrow(parameter_value, *command_parameter.type);
            auto parameter_placeholder = "{" + command_parameter.name + "}";

            auto parameter_value_string = applyVisitor(FieldVisitorToString(), converted_parameter);
            bool find_placedholder = false;

            auto try_replace_parameter_placeholder_with_value = [&](std::string & command_part)
            {
                size_t previous_parameter_placeholder_position = 0;

                while (true)
                {
                    auto parameter_placeholder_position = command_part.find(parameter_placeholder, previous_parameter_placeholder_position);
                    if (parameter_placeholder_position == std::string::npos)
                        break;

                    size_t parameter_placeholder_size = parameter_placeholder.size();
                    command_part.replace(parameter_placeholder_position, parameter_placeholder_size, parameter_value_string);
                    previous_parameter_placeholder_position = parameter_placeholder_position + parameter_value_string.size();
                    find_placedholder = true;
                }

                find_placedholder = true;
            };

            for (auto & command_argument : command_arguments_with_parameters)
                try_replace_parameter_placeholder_with_value(command_argument);

            try_replace_parameter_placeholder_with_value(command_with_parameters);

            if (!find_placedholder)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Executable user defined function {} no placeholder for parameter {}",
                    configuration.name,
                    command_parameter.name);
            }
        }
    }

    [[nodiscard]] String getName() const override { return executable_function->getConfiguration().name; }

    [[nodiscard]] bool isVariadic() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return executable_function->getConfiguration().arguments.size(); }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isDeterministic() const override { return executable_function->getConfiguration().is_deterministic; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return executable_function->getConfiguration().is_deterministic; }
    /// The function runs an external program, which can perform external actions and, with a pool of
    /// reused processes, keep state between invocations. Evaluating it on more rows or more times
    /// (e.g. on a query result preview) is observable even if the function is declared deterministic.
    [[nodiscard]] bool hasObservableSideEffects() const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes &) const override
    {
        const auto & configuration = executable_function->getConfiguration();
        return configuration.result_type;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /// Do not start user defined script during query analysis. Because user script startup could be heavy.
        if (input_rows_count == 0)
            return result_type->createColumn();

        auto coordinator = executable_function->getCoordinator();
        const auto & coordinator_configuration = coordinator->getConfiguration();
        const auto & configuration = executable_function->getConfiguration();

        String command = command_with_parameters;

        if (coordinator_configuration.execute_direct)
        {
            const bool use_function_working_directory = !configuration.command_working_directory.empty();
            auto executable_base_path = use_function_working_directory ? configuration.command_working_directory : context->getUserScriptsPath();
            const char * executable_base_path_description = use_function_working_directory ? "working directory" : "user scripts folder";
            auto script_path = executable_base_path + '/' + command;

            if (!fileOrSymlinkPathStartsWith(script_path, executable_base_path))
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "Executable file {} must be inside {} {}",
                    command,
                    executable_base_path_description,
                    executable_base_path);

            if (!FS::exists(script_path))
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "Executable file {} does not exist inside {} {}",
                    command,
                    executable_base_path_description,
                    executable_base_path);

            if (!FS::canExecute(script_path))
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "Executable file {} is not executable inside {} {}",
                    command,
                    executable_base_path_description,
                    executable_base_path);

            command = std::move(script_path);
        }

        size_t argument_size = arguments.size();
        auto arguments_copy = arguments;

        for (size_t i = 0; i < argument_size; ++i)
        {
            auto & column_with_type = arguments_copy[i];
            column_with_type.column = column_with_type.column->convertToFullColumnIfConst();

            const auto & argument = configuration.arguments[i];
            column_with_type.name = argument.name;

            const auto & argument_type = argument.type;

            if (arguments_copy[i].type->equals(*argument_type))
                continue;

            ColumnWithTypeAndName column_to_cast = {column_with_type.column, column_with_type.type, column_with_type.name};
            column_with_type.column = castColumnAccurate(column_to_cast, argument_type);
            column_with_type.type = argument_type;
        }

        try
        {
            ColumnWithTypeAndName result(result_type, configuration.result_name);
            Block result_block({result});

            Block arguments_block(arguments_copy);
            auto source = std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(arguments_block)));
            auto shell_input_pipe = Pipe(std::move(source));

            ShellCommandSourceConfiguration shell_command_source_configuration;

            /// Count every executeImpl call — both pool and executable paths — even those
            /// that fail before the child is ready. The other resource counters are
            /// emitted only when the child actually ran and was observed.
            ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionInvocations);

            std::shared_ptr<UDFProcessSubtreeSampler> sampler = std::make_shared<UDFProcessSubtreeSampler>();
            shell_command_source_configuration.sampler = sampler;

            if (coordinator_configuration.is_executable_pool)
            {
                shell_command_source_configuration.read_fixed_number_of_rows = true;
                shell_command_source_configuration.number_of_rows_to_read = input_rows_count;
            }

            /// Flush resource accumulators into ProfileEvents on every exit
            /// path — successful return AND exception thrown from the
            /// pipeline. The pipeline / executor below are declared after
            /// this `SCOPE_EXIT`, so by the C++ stack unwinding rules they
            /// destruct first; `recordReleased` (pool) or `recordExecutableFinished`
            /// (executable) fires from `~ShellCommandSource` during that destruction
            /// and the sampler holds the final counters by the time this guard runs.
            SCOPE_EXIT_SAFE({
                if (!sampler)
                    return;

                /// `PoolWaitMicroseconds` fires whenever `tryBorrowObject`
                /// returned (success OR timeout). On timeout the throw
                /// short-circuits the borrow but pool contention still
                /// happened and is worth reporting.
                if (sampler->poolWaitDone())
                    ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionPoolWaitMicroseconds, sampler->getPoolWaitMicroseconds());

                /// Byte counters are recorded by the pipe buffers as data streams through
                /// (`recordInputBytes` / `recordOutputBytes`) and are valid for any call
                /// that performed I/O, independent of whether the child was reaped.
                ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionInputBytes, sampler->getInputBytes());
                ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionOutputBytes, sampler->getOutputBytes());

                /// Elapsed and CPU/memory counters: on the pool path a procfs snapshot is
                /// taken at `borrowAcquired`; on the executable path, `executableFinished`
                /// is set by `recordExecutableElapsed` unconditionally in cleanup, so elapsed
                /// is always available. CPU and peak-RSS are populated only when `wait4`
                /// rusage was captured; they remain zero for a lingering child that was never
                /// reaped.
                if (sampler->borrowAcquired() || sampler->executableFinished())
                {
                    ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionElapsedMicroseconds, sampler->getElapsedMicroseconds());
                    ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionUserTimeMicroseconds, sampler->getUserTimeMicroseconds());
                    ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionSystemTimeMicroseconds, sampler->getSystemTimeMicroseconds());
                    ProfileEvents::increment(ProfileEvents::ExecutableUserDefinedFunctionPeakMemoryByteSeconds, sampler->getPeakMemoryByteSeconds());
                }

                /// If any of the three procfs reads silently failed during
                /// this borrow, or the subtree walk hit the MAX_PIDS cap,
                /// surface it once per UDF + op so an operator running under
                /// a restrictive seccomp profile (or a UDF spawning more
                /// descendants than the sampler can enumerate) has a visible
                /// signal that the resource counters they see are degraded.
                if (sampler->clearRefsFailedAnyPid() || sampler->readStatFailedAnyPid() || sampler->readPeakRssFailedAnyPid() || sampler->subtreeWalkTruncated())
                {
                    const auto & udf_name = getName();
                    auto & failure_logged = getUDFProcfsFailureFlags(udf_name);
                    if (sampler->clearRefsFailedAnyPid() && !failure_logged.clear_refs.exchange(true))
                        LOG_WARNING(getLogger("UDFProcessSubtreeSampler"),
                            "UDF '{}': writing to /proc/<pid>/clear_refs failed for at least one subtree pid. "
                            "PeakMemoryByteSeconds will report the worker's lifetime peak instead of the per-borrow peak. "
                            "Logged once per UDF.",
                            udf_name);
                    if (sampler->readStatFailedAnyPid() && !failure_logged.read_stat.exchange(true))
                        LOG_WARNING(getLogger("UDFProcessSubtreeSampler"),
                            "UDF '{}': reading /proc/<pid>/stat failed for at least one subtree pid. "
                            "UserTimeMicroseconds and SystemTimeMicroseconds will under-count. "
                            "Logged once per UDF.",
                            udf_name);
                    if (sampler->readPeakRssFailedAnyPid() && !failure_logged.read_peak_rss.exchange(true))
                        LOG_WARNING(getLogger("UDFProcessSubtreeSampler"),
                            "UDF '{}': reading /proc/<pid>/status failed for at least one subtree pid. "
                            "PeakMemoryByteSeconds will under-count. "
                            "Logged once per UDF.",
                            udf_name);
                    if (sampler->subtreeWalkTruncated() && !failure_logged.subtree_truncated.exchange(true))
                        LOG_WARNING(getLogger("UDFProcessSubtreeSampler"),
                            "UDF '{}': descendant count exceeded the per-borrow MAX_PIDS cap, "
                            "the subtree walk was truncated and additional descendants were not enumerated. "
                            "UserTimeMicroseconds, SystemTimeMicroseconds and PeakMemoryByteSeconds will under-count. "
                            "Logged once per UDF.",
                            udf_name);
                }
            });

            Pipes shell_input_pipes;
            shell_input_pipes.emplace_back(std::move(shell_input_pipe));

            Pipe pipe = coordinator->createPipe(
                command,
                command_arguments_with_parameters,
                std::move(shell_input_pipes),
                result_block,
                context,
                shell_command_source_configuration);

            QueryPipeline pipeline(std::move(pipe));
            PullingPipelineExecutor executor(pipeline);

            auto result_column = result_type->createColumn();
            result_column->reserve(input_rows_count);

            Block block;
            while (executor.pull(block))
            {
                const auto & result_column_to_add = *block.safeGetByPosition(0).column;
                result_column->insertRangeFrom(result_column_to_add, 0, result_column_to_add.size());
            }

            size_t result_column_size = result_column->size();
            if (result_column_size != input_rows_count)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "Function {}: wrong result, expected {} row(s), actual {}",
                    quoteString(getName()),
                    input_rows_count,
                    result_column_size);

            return result_column;
        }
        catch (...)
        {
            VectorWithMemoryTracking<String> quoted_arguments_with_parameters;
            for (const auto & argument : command_arguments_with_parameters)
                quoted_arguments_with_parameters.push_back("\"" + argument + "\"");
            String quoted_arguments_string = boost::algorithm::join(quoted_arguments_with_parameters, ", ");

            String error_message = getCurrentExceptionMessage(true /* with_stacktrace */);

            throw Exception(ErrorCodes::UDF_EXECUTION_FAILED,
                "User defined function '{}' failed. "
                "Command: '{}', Arguments: [{}]. "
                "Original error: {}",
                getName(),
                command_with_parameters,
                quoted_arguments_string,
                error_message);
        }
        UNREACHABLE();
    }

private:
    ExternalUserDefinedExecutableFunctionsLoader::UserDefinedExecutableFunctionPtr executable_function;
    ContextPtr context;
    String command_with_parameters;
    VectorWithMemoryTracking<String> command_arguments_with_parameters;
};

}

UserDefinedExecutableFunctionFactory & UserDefinedExecutableFunctionFactory::instance()
{
    static UserDefinedExecutableFunctionFactory result;
    return result;
}

FunctionOverloadResolverPtr UserDefinedExecutableFunctionFactory::get(const String & function_name, ContextPtr context, Array parameters)
{
    const auto & loader = context->getExternalUserDefinedExecutableFunctionsLoader();
    auto executable_function = std::static_pointer_cast<const UserDefinedExecutableFunction>(loader.load(function_name));
    context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::UserDefinedFunction, function_name);
    auto function = std::make_shared<UserDefinedFunction>(std::move(executable_function), std::move(context), std::move(parameters));

    if (CurrentThread::isInitialized())
    {
        auto query_context = CurrentThread::get().tryGetQueryContext();
        if (query_context && query_context->getSettingsRef()[Setting::log_queries])
            query_context->addQueryFactoriesInfo(Context::QueryLogFactories::ExecutableUserDefinedFunction, function_name);
    }

    return std::make_unique<FunctionToOverloadResolverAdaptor>(std::move(function));
}

FunctionOverloadResolverPtr UserDefinedExecutableFunctionFactory::tryGet(const String & function_name, ContextPtr context, Array parameters)
{
    const auto & loader = context->getExternalUserDefinedExecutableFunctionsLoader();
    auto load_result = loader.getLoadResult(function_name);

    if (load_result.object)
    {
        context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::UserDefinedFunction, function_name);
        auto executable_function = std::static_pointer_cast<const UserDefinedExecutableFunction>(load_result.object);
        auto function = std::make_shared<UserDefinedFunction>(std::move(executable_function), std::move(context), std::move(parameters));

        if (CurrentThread::isInitialized())
        {
            auto query_context = CurrentThread::get().tryGetQueryContext();
            if (query_context && query_context->getSettingsRef()[Setting::log_queries])
                query_context->addQueryFactoriesInfo(Context::QueryLogFactories::ExecutableUserDefinedFunction, function_name);
        }

        return std::make_unique<FunctionToOverloadResolverAdaptor>(std::move(function));
    }

    return nullptr;
}

bool UserDefinedExecutableFunctionFactory::has(const String & function_name, ContextPtr context)
{
    const auto & loader = context->getExternalUserDefinedExecutableFunctionsLoader();
    auto load_result = loader.getLoadResult(function_name);

    bool result = load_result.object != nullptr;
    return result;
}

std::optional<bool> UserDefinedExecutableFunctionFactory::tryGetIsDeterministic(const String & function_name, ContextPtr context)
{
    const auto & loader = context->getExternalUserDefinedExecutableFunctionsLoader();
    auto load_result = loader.getLoadResult(function_name);

    if (!load_result.object)
        return std::nullopt;

    auto executable_function = std::static_pointer_cast<const UserDefinedExecutableFunction>(load_result.object);
    return executable_function->getConfiguration().is_deterministic;
}

VectorWithMemoryTracking<String> UserDefinedExecutableFunctionFactory::getRegisteredNames(ContextPtr context)
{
    const auto & loader = context->getExternalUserDefinedExecutableFunctionsLoader();
    auto loaded_objects = loader.getLoadedObjects();

    VectorWithMemoryTracking<String> registered_names;
    registered_names.reserve(loaded_objects.size());

    for (auto & loaded_object : loaded_objects)
        registered_names.emplace_back(loaded_object->getLoadableName());

    return registered_names;
}

}

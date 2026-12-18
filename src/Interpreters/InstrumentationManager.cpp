#include <Interpreters/InstrumentationManager.h>

#if USE_XRAY

#include <base/getThreadId.h>
#include <base/scope_guard.h>
#include <Interpreters/TraceLog.h>
#include <Common/CurrentThread.h>
#include <Common/CPUID.h>
#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <Common/logger_useful.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/randomSeed.h>
#include <Common/SharedLockGuard.h>
#include <Common/StackTrace.h>
#include <Common/SymbolIndex.h>
#include <Common/ThreadStatus.h>
#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Poco/String.h>
#include <pcg_random.hpp>

#include <xray/xray_interface.h>

#include <chrono>
#include <cmath>
#include <limits>
#include <thread>
#include <random>
#include <ranges>
#include <stack>
#include <unistd.h>
#include <variant>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int INSTRUMENTATION_ERROR;
extern const int LOGICAL_ERROR;
}

static constexpr String SLEEP_HANDLER = "sleep";
static constexpr String LOG_HANDLER = "log";
static constexpr String PROFILE_HANDLER = "profile";

static auto logger = getLogger("InstrumentationManager");

static Float64 getSleepArgumentValue(const InstrumentationManager::InstrumentedArgument & arg)
{
    if (std::holds_alternative<Int64>(arg))
        return static_cast<Float64>(std::get<Int64>(arg));
    if (std::holds_alternative<Float64>(arg))
        return std::get<Float64>(arg);

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected numeric argument (Int64 or Float64) for sleep, but got something else");
}

static Int64 getSleepDurationMilliseconds(Float64 seconds)
{
    if (!std::isfinite(seconds))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Sleep duration must be finite");

    if (seconds < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Sleep duration must be non-negative");

    const auto milliseconds = static_cast<long double>(seconds) * 1000.0L;
    if (milliseconds > static_cast<long double>(std::numeric_limits<Int64>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Sleep duration is too large to represent in milliseconds");

    return static_cast<Int64>(milliseconds);
}

static Float64 validateSleepArgumentValue(const InstrumentationManager::InstrumentedArgument & arg)
{
    auto value = getSleepArgumentValue(arg);
    getSleepDurationMilliseconds(value);

    return value;
}

static void validateSleepArguments(const VectorWithMemoryTracking<InstrumentationManager::InstrumentedArgument> & args)
{
    if (args.empty() || args.size() > 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected one or two arguments for sleep instrumentation, but got {}", args.size());

    auto min = validateSleepArgumentValue(args[0]);

    if (args.size() == 2)
    {
        auto max = validateSleepArgumentValue(args[1]);

        if (min > max)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Sleep minimum duration must be less than or equal to maximum duration");
    }
}

namespace Instrumentation
{

EntryType fromXRayEntryType(XRayEntryType entry_type)
{
    switch (entry_type)
    {
        case XRayEntryType::ENTRY: return EntryType::ENTRY;
        case XRayEntryType::EXIT: return EntryType::EXIT;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong XRay entry_type to convert: {}", entry_type);
    }
}

String entryTypeToString(EntryType entry_type)
{
    switch (entry_type)
    {
        case EntryType::ENTRY: return "Entry";
        case EntryType::EXIT: return "Exit";
        case EntryType::ENTRY_AND_EXIT: return "EntryAndExit";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong entry_type to convert to String: {}", entry_type);
}

}

String InstrumentationManager::InstrumentedPointInfo::toString() const
{
    String entry_type_str = entryTypeToString(entry_type);
    String arguments_str;

    arguments_str = ", arguments [";
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        const auto & arg = arguments[i];
        if (std::holds_alternative<String>(arg))
            arguments_str += fmt::format("{}", std::get<String>(arg));
        else if (std::holds_alternative<Int64>(arg))
            arguments_str += fmt::format("{}", std::get<Int64>(arg));
        else if (std::holds_alternative<Float64>(arg))
            arguments_str += fmt::format("{}", std::get<Float64>(arg));

        if (i < arguments.size() - 1)
            arguments_str += ", ";
    }
    arguments_str += "]";

    return fmt::format("id {}, function_id {}, function_name '{}', handler_name {}, entry_type {}, symbol {}{}",
        id, function_id, function_name, handler_name, entry_type_str, symbol, arguments_str);
}

InstrumentationManager::InstrumentationManager()
{
    registerHandler(LOG_HANDLER, [this](XRayEntryType entry_type, const InstrumentedPointInfo & ip) { log(entry_type, ip); });
    registerHandler(PROFILE_HANDLER, [this](XRayEntryType entry_type, const InstrumentedPointInfo & ip) { profile(entry_type, ip); });
    registerHandler(SLEEP_HANDLER, [this](XRayEntryType entry_type, const InstrumentedPointInfo & ip) { sleep(entry_type, ip); });
}

InstrumentationManager & InstrumentationManager::instance()
{
    static InstrumentationManager instance;
    return instance;
}

void InstrumentationManager::registerHandler(const String & name, XRayHandlerFunction handler)
{
    handler_name_to_function.emplace(name, handler);
}

void InstrumentationManager::ensureInitialization()
{
    callOnce(initialized, [this]()
    {
        /// Lives as long as the process, not the query that first needs it (the map takes about 170 MiB).
        ServerOwnedMemoryScope not_charged_to_the_query;
        __xray_init();
        parseInstrumentationMap();
        if (__xray_set_handler(&InstrumentationManager::dispatchHandler) == 0)
            throw Exception(ErrorCodes::INSTRUMENTATION_ERROR, "Error setting handler");
    });
}

static void handleXRayPatchingStatus(XRayPatchingStatus status, Int32 function_id, const String & method)
{
    switch (status)
    {
        case XRayPatchingStatus::FAILED:
            throw Exception(ErrorCodes::INSTRUMENTATION_ERROR, "Error {} the function {}: XRay failed", method, function_id);
        case XRayPatchingStatus::NOT_INITIALIZED:
            throw Exception(ErrorCodes::INSTRUMENTATION_ERROR, "Error {} the function {}: XRay not initialized", method, function_id);

        /// In case of SUCCESS or ONGOING, there's nothing else to warn about. Everything's sound.
        case XRayPatchingStatus::SUCCESS: [[fallthrough]];
        case XRayPatchingStatus::ONGOING:
            return;
    }
}

void InstrumentationManager::patchFunctionIfNeeded(Int32 function_id)
{
    /// Called after the new point is added to `instrumented_points`, so only the first point of the function patches it.
    if (instrumented_points.get<FunctionId>().count(function_id) > 1)
        return;
    const auto status = __xray_patch_function(function_id);
    handleXRayPatchingStatus(status, function_id, "patching");
}

void InstrumentationManager::unpatchFunctionIfNeeded(Int32 function_id)
{
    size_t count = instrumented_points.get<FunctionId>().count(function_id);
    if (count == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Function id {} to unpatch not previously patched", function_id);

    if (count <= 1)
    {
        const auto status = __xray_unpatch_function(function_id);
        handleXRayPatchingStatus(status, function_id, "unpatching");
    }
}

bool InstrumentationManager::shouldPatchFunction(String function_to_patch, String full_qualified_function)
{
    /// We need to check all occurrences of function_to_patch, not just the first one,
    /// because earlier matches may be inside template arguments while later ones are not.
    size_t found_pos = full_qualified_function.find(function_to_patch);
    while (found_pos != std::string::npos)
    {
        /// Check whether the match is within a template argument by counting bracket depth.
        size_t depth = 0;
        for (size_t pos = 0; pos < found_pos; ++pos)
        {
            if (full_qualified_function[pos] == '<')
                ++depth;
            else if (full_qualified_function[pos] == '>' && depth > 0)
                --depth;
        }

        if (depth == 0)
            return true;

        LOG_INFO(logger, "Not instrumenting function '{}' because the match is within a template argument: '{}'", function_to_patch, full_qualified_function);
        found_pos = full_qualified_function.find(function_to_patch, found_pos + 1);
    }
    return false;
}

void InstrumentationManager::patchFunction(ContextPtr context, const String & function_name, const String & handler_name, Instrumentation::EntryType entry_type, const VectorWithMemoryTracking<InstrumentedArgument> & arguments)
{
    auto handler_name_lower = Poco::toLower(handler_name);

    if (std::ranges::none_of(handler_name_to_function, [&](const auto & pair) { return pair.first == handler_name_lower; }))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown XRay handler: ({})", handler_name);

    if (handler_name_lower == SLEEP_HANDLER)
        validateSleepArguments(arguments);

    /// Lazy load the XRay instrumentation map only once we need to set up a handler
    ensureInitialization();

    struct Function
    {
        Int32 function_id;
        String symbol;
    };

    std::vector<Function> functions_to_patch;
    auto fn_it = functions_container.get<FunctionName>().find(function_name);

    /// First, assume the name provided is the full qualified name.
    if (fn_it != functions_container.get<FunctionName>().end())
    {
        functions_to_patch.emplace_back(fn_it->function_id, fn_it->function_name);
    }
    else
    {
        /// Otherwise, search if the provided function_name can be found as a substr of every member.
        for (const auto & [id, function] : functions_container)
        {
            if (shouldPatchFunction(function_name, function))
                functions_to_patch.emplace_back(id, function);
        }
    }

    if (functions_to_patch.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown function to instrument: '{}'. XRay instruments by default only functions of at least 200 instructions. "
            "You can change that threshold with '-fxray-instruction-threshold=1'. You can also force the instrumentation of specific functions decorating them with '[[clang::xray_always_instrument]]' "
            "and making sure they are not decorated with '[[clang::xray_never_instrument]]'", function_name);

    std::lock_guard lock(shared_mutex);

    for (const auto & [function_id, symbol] : functions_to_patch)
    {
        /// Add the point before patching the function, and remove it if patching fails: otherwise an allocation that
        /// fails after patching would leave the function patched without a point that `unpatchFunction` could find.
        InstrumentedPointInfo info{context, instrumented_point_ids, function_id, function_name, handler_name_lower, entry_type, symbol, arguments};
        LOG_INFO(logger, "Adding instrumentation point for {}", info.toString());
        const auto it = instrumented_points.emplace(std::move(info)).first;
        try
        {
            patchFunctionIfNeeded(function_id);
        }
        catch (...)
        {
            instrumented_points.erase(it);
            throw;
        }
        instrumented_point_ids++;
    }
}

void InstrumentationManager::unpatchFunction(std::variant<UInt64, Instrumentation::All, String> id)
{
    std::lock_guard lock(shared_mutex);

    if (std::holds_alternative<Instrumentation::All>(id))
    {
        LOG_INFO(logger, "Removing all instrumentation points");
        for (const auto & info : instrumented_points)
        {
            LOG_INFO(logger, "Removing instrumented function {}", info.toString());
            unpatchFunctionIfNeeded(info.function_id);
        }
        instrumented_points.clear();
    }
    else
    {
        std::vector<InstrumentedPointInfo> functions_to_unpatch;
        if (std::holds_alternative<String>(id))
        {
            const String name = std::get<String>(id);
            LOG_INFO(logger, "Removing all instrumented functions that match the function_name '{}'", name);

            for (const auto & info : instrumented_points)
            {
                if (info.function_name == name)
                    functions_to_unpatch.push_back(info);
            }

        }
        else
        {
            const auto it = instrumented_points.get<Id>().find(std::get<UInt64>(id));
            if (it == instrumented_points.get<Id>().end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown instrumentation point id to remove: ({})", std::get<UInt64>(id));

            functions_to_unpatch.push_back(*it);
        }

        if (functions_to_unpatch.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found any instrumentation point that matches");

        for (const auto & info : functions_to_unpatch)
        {
            const auto it = instrumented_points.get<Id>().find(info.id);
            if (it == instrumented_points.get<Id>().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Instrumentation point {} does not exist", info.toString());
            LOG_INFO(logger, "Removing instrumented function {}", it->toString());
            unpatchFunctionIfNeeded(it->function_id);
            instrumented_points.erase(it);
        }
    }
}

InstrumentationManager::InstrumentedPoints InstrumentationManager::getInstrumentedPoints() const
{
    SharedLockGuard lock(shared_mutex);
    InstrumentedPoints points;
    points.reserve(instrumented_points.size());

    for (const auto & info : instrumented_points)
        points.emplace_back(info);

    return points;
}

const InstrumentationManager::FunctionsContainer & InstrumentationManager::getFunctions()
{
    ensureInitialization();
    return functions_container;
}

void InstrumentationManager::dispatchHandler(Int32 func_id, XRayEntryType entry_type)
{
    static thread_local bool dispatching = false;

    /// Prevent reentrancy.
    if (dispatching)
        return;

    dispatching = true;
    SCOPE_EXIT(dispatching = false);

    /// Called from the XRay trampoline of the instrumented function, which an exception cannot unwind through.
    /// Collecting the instrumentation points allocates, so it can throw `MEMORY_LIMIT_EXCEEDED` in a query near its
    /// memory limit: then the points are skipped for this call, as when a handler throws.
    try
    {
        InstrumentationManager::instance().dispatchHandlerImpl(func_id, entry_type);
    }
    catch (...)
    {
        /// Without a message, which would allocate.
        tryLogCurrentException(logger);
    }
}

void InstrumentationManager::dispatchHandlerImpl(Int32 func_id, XRayEntryType entry_type)
{
    /// We don't need to distinguish between a normal EXIT and a TAIL EXIT, so we convert
    /// the latter to the former to simplify the rest of the logic.
    if (entry_type == XRayEntryType::TAIL)
        entry_type = XRayEntryType::EXIT;

    if (entry_type != XRayEntryType::ENTRY && entry_type != XRayEntryType::EXIT)
        return;

    std::vector<InstrumentedPointInfo> func_ips;
    SharedLockGuard lock(shared_mutex);
    auto range = instrumented_points.get<FunctionId>().equal_range(func_id);
    for (auto it = range.first; it != range.second; ++it)
    {
        func_ips.emplace_back(*it);
    }
    lock.unlock();

    for (const auto & info : func_ips)
    {
        if (info.entry_type != Instrumentation::EntryType::ENTRY_AND_EXIT && info.entry_type != Instrumentation::fromXRayEntryType(entry_type))
            continue;

        try
        {
            auto handler_function = handler_name_to_function.find(info.handler_name);
            if (handler_function == handler_name_to_function.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Handler {} not found when trying to run instrumentation point {}", info.handler_name, info.toString());
            handler_function->second(entry_type, info);
        }
        catch (const std::exception & e)
        {
            LOG_ERROR(logger, "Exception in handler '{}': {}", info.handler_name, e.what());
        }
    }
}

/// Resolves the function ids of the XRay runtime's instrumentation map into demangled names.
void InstrumentationManager::parseInstrumentationMap()
{
    const size_t max_function_id = __xray_max_function_id();

    LOG_DEBUG(logger, "Starting to parse the XRay instrumentation map. This takes a few seconds...");

    functions_container.reserve(max_function_id);
    const SymbolIndex & symbol_index = SymbolIndex::instance();
    size_t errors = 0;

    for (Int32 func_id = 1; static_cast<size_t>(func_id) <= max_function_id; ++func_id)
    {
        const auto * symbol = symbol_index.findSymbolByAddress(reinterpret_cast<const void *>(__xray_function_address(func_id)));
        if (symbol)
        {
            if (const char * symbol_name = symbol_index.getSymbolNameCString(*symbol); *symbol_name)
            {
                const auto symbol_demangled = demangle(symbol_name);
                functions_container.emplace(func_id, symbol_demangled);
            }
            else
            {
                errors++;
            }
        }
        else
        {
            errors++;
        }
    }

    LOG_DEBUG(logger, "Finished parsing the XRay instrumentation map: {} symbols parsed successfully, {} with errors", functions_container.size(), errors);
}

TraceLogElement InstrumentationManager::createTraceLogElement(const InstrumentedPointInfo & instrumented_point, XRayEntryType entry_type, std::chrono::system_clock::time_point event_time) const
{
    using namespace std::chrono;

    TraceLogElement element;

    auto event_time_us = duration_cast<microseconds>(event_time.time_since_epoch()).count();
    element.event_time = time_t(duration_cast<seconds>(event_time.time_since_epoch()).count());
    element.event_time_microseconds = Decimal64(event_time_us);
    element.timestamp_ns = duration_cast<nanoseconds>(event_time.time_since_epoch()).count();
    element.instrumented_point_id = instrumented_point.id;
    element.trace_type = TraceType::Instrumentation;
    element.cpu_id = CPU::get_cpuid();
    element.thread_id = getThreadId();
    element.query_id = CurrentThread::isInitialized() ? CurrentThread::getQueryId() : "";
    element.function_id = instrumented_point.function_id;
    element.function_name = instrumented_point.symbol;
    element.handler = instrumented_point.handler_name;
    element.entry_type = Instrumentation::fromXRayEntryType(entry_type);
    element.symbolize = true;

    const auto stack_trace = StackTrace();
    const auto frame_pointers = stack_trace.getFramePointers();

    element.trace.reserve(stack_trace.getSize() - stack_trace.getOffset());
    for (size_t i = stack_trace.getOffset(); i < stack_trace.getSize(); ++i)
        element.trace.emplace_back(reinterpret_cast<UInt64>(frame_pointers[i]));

    return element;
}

void InstrumentationManager::sleep([[maybe_unused]] XRayEntryType entry_type, const InstrumentedPointInfo & instrumented_point)
{
    using namespace std::chrono;

    static thread_local pcg64_fast random_generator{randomSeed()};

    const auto & args = instrumented_point.arguments;
    validateSleepArguments(args);

    Int64 duration_ms = 0;

    if (args.size() == 1)
    {
        duration_ms = getSleepDurationMilliseconds(getSleepArgumentValue(args[0]));
    }
    else
    {
        auto min = getSleepArgumentValue(args[0]);
        auto max = getSleepArgumentValue(args[1]);

        std::uniform_real_distribution<> distrib(min, max);
        duration_ms = getSleepDurationMilliseconds(distrib(random_generator));
    }

    LOG_TRACE(logger, "Sleep ({}, function_id {}): sleeping for {} ms", instrumented_point.function_name, instrumented_point.function_id, duration_ms);
    auto now = std::chrono::system_clock::now();
    std::this_thread::sleep_for(duration<Float64, std::milli>(duration_ms));
    if (instrumented_point.context)
    {
        if (auto log = instrumented_point.context->getTraceLog())
            log->add([&](TraceLogElement & element) { element = createTraceLogElement(instrumented_point, entry_type, now); });
    }
}

void InstrumentationManager::log(XRayEntryType entry_type, const InstrumentedPointInfo & instrumented_point)
{
    const auto & args = instrumented_point.arguments;
    if (args.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing arguments for log instrumentation");

    if (args.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected exactly one argument for log instrumentation, but got {}", args.size());

    const auto & arg = args[0];

    if (std::holds_alternative<String>(arg))
    {
        String logger_info = std::get<String>(arg);
        StackTrace stack_trace;
        String stack_trace_str = StackTrace::toString(stack_trace.getFramePointers().data(), stack_trace.getOffset(), stack_trace.getSize() - stack_trace.getOffset());

        LOG_INFO(logger, "Log ({}, function_id {}, {}): {}\nStack trace:\n{}",
            instrumented_point.function_name, instrumented_point.function_id,
            entry_type == XRayEntryType::ENTRY ? "Entry" : "Exit", logger_info, stack_trace_str);

        if (instrumented_point.context)
        {
            if (auto log = instrumented_point.context->getTraceLog())
                log->add([&](TraceLogElement & element) { element = createTraceLogElement(instrumented_point, entry_type, std::chrono::system_clock::now()); });
        }
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected String for log, but got something else");
    }
}

void InstrumentationManager::profile(XRayEntryType entry_type, const InstrumentedPointInfo & instrumented_point)
{
    using namespace std::chrono;

    struct ProfileElement
    {
        TraceLogElement element;
        high_resolution_clock::time_point time;
    };

    /// This is the easiest way to store the elements, because otherwise we'd need to have a mutex to protect a
    /// shared std::unordered_map. However, there might be a race condition in which this handler is already triggered
    /// on entry and the function is unpatched immediately afterwards. That's fine, since we're using the instrumented
    /// point ID to know for sure whether this execution is tight to the stored element or not.
    /// We also remove the element once we realize it's from a different generation, but it's not cleared until then.
    static thread_local std::unordered_map<Int32, std::stack<ProfileElement>> profile_elements;

    auto now_high_res = std::chrono::high_resolution_clock::now();
    auto now_system_clock = std::chrono::system_clock::now();

    LOG_TRACE(logger, "Profile ({}, function_id {})", instrumented_point.function_name, instrumented_point.function_id);

    if (entry_type == XRayEntryType::ENTRY)
    {
        auto element = createTraceLogElement(instrumented_point, entry_type, std::chrono::system_clock::now());
        if (instrumented_point.context)
        {
            if (auto log = instrumented_point.context->getTraceLog())
                log->add([&](TraceLogElement & log_element) { log_element = element; });
        }
        profile_elements[instrumented_point.function_id].emplace(std::move(element), now_high_res);

    }
    else if (entry_type == XRayEntryType::EXIT)
    {
        auto it = profile_elements.find(instrumented_point.function_id);
        if (it != profile_elements.end())
        {
            if (it->second.empty())
            {
                profile_elements.erase(it);
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Profile element for instrumented point {} not found", instrumented_point.toString());
            }

            auto & top_entry = it->second.top();
            auto & element = top_entry.element;
            auto previous_time = top_entry.time;

            if (element.instrumented_point_id != instrumented_point.id)
            {
                LOG_TRACE(logger, "Profile exit called for a different ID than the one set up. "
                    "Current ID is {}, but stored ID is {}. Instrumented point: {}",
                    instrumented_point.id, element.instrumented_point_id, instrumented_point.toString());
                profile_elements.erase(it);
                return;
            }

            auto now_us = duration_cast<microseconds>(now_system_clock.time_since_epoch()).count();

            element.event_time = time_t(duration_cast<seconds>(now_system_clock.time_since_epoch()).count());
            element.event_time_microseconds = Decimal64(now_us);
            element.timestamp_ns = duration_cast<nanoseconds>(now_system_clock.time_since_epoch()).count();
            element.duration_nanoseconds = duration_cast<nanoseconds>(now_high_res - previous_time).count();
            element.entry_type = Instrumentation::EntryType::EXIT;

            if (instrumented_point.context)
            {
                if (auto log = instrumented_point.context->getTraceLog())
                    log->add([&](TraceLogElement & log_element) { log_element = element; });
            }

            it->second.pop();

            if (it->second.empty())
                profile_elements.erase(it);
        }
    }
}

}

#endif

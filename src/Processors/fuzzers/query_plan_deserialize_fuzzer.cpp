#include <AggregateFunctions/registerAggregateFunctions.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Functions/registerFunctions.h>
#include <IO/ReadBufferFromMemory.h>
#include <Interpreters/Context.h>
#include <Parsers/SecretArguments.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Common/Base64.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/IO.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <set>
#include <unistd.h>


/// The input is the body of a `QueryPlan` packet, which `TCPHandler::receiveQueryPlan` reads from
/// the initiator of a query with `serialize_query_plan`. The sets are made as `executeQuery` does next.
/// No table is attached, so the sets and steps that read a table fail to resolve it.
/// A `LOGICAL_ERROR` is a valid answer to a forged packet: the fuzzer reports it and continues.

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

extern std::atomic_bool continue_after_logical_error;

}

using namespace DB;

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
/// Weak, because a build without a sanitizer does not have it.
extern "C" [[gnu::weak]] void __sanitizer_print_stack_trace();
#pragma clang diagnostic pop

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (setSecretArgumentsFinder(&NoSecretArgumentsFinder::instance()), true);

static ContextMutablePtr context;
static std::string_view current_input;

/// Prints each different place that throws a `LOGICAL_ERROR` once, `tests/fuzz/runner.py` collects these reports.
static void reportLogicalError(std::string_view format_string, int code, bool /* remote */, const Exception::Trace & trace)
{
    if (code != ErrorCodes::LOGICAL_ERROR)
        return;

    /// The constructors of the exception and a check that many functions share take up to 9 frames, the caller comes next.
    static constexpr size_t max_frames = 12;
    static std::mutex mutex;
    static std::set<Exception::Trace> reported; // STYLE_CHECK_ALLOW_STD_CONTAINERS

    std::lock_guard lock(mutex);
    if (!reported.emplace(trace.begin(), trace.begin() + std::min(trace.size(), max_frames)).second)
        return;

    String report = fmt::format(
        "LOGICAL_ERROR, the fuzzer continues: {:?}\nBase64: {}\n", format_string, base64Encode(String(current_input)));
    writeRetry(STDERR_FILENO, report.data(), report.size());
    if (__sanitizer_print_stack_trace)
        __sanitizer_print_stack_trace();
}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    static SharedContextHolder shared_context = Context::createShared();
    context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();

    MainThreadStatus::getInstance();

    registerFunctions();
    registerAggregateFunctions();
    /// As `Server` and `LocalServer` do, otherwise every step is unknown.
    QueryPlanStepRegistry::registerPlanSteps();

    Exception::callback = reportLogicalError;
    continue_after_logical_error = true;
    /// The first stack loads the debug info, which can take longer than the timeout of an input.
    if (__sanitizer_print_stack_trace)
        __sanitizer_print_stack_trace();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    current_input = {reinterpret_cast<const char *>(data), size};
    try
    {
        total_memory_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1_GiB);
        CurrentThread::get().memory_tracker.resetCounters();
        CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

        /// The steps keep the context of the query they are deserialized for.
        auto query_context = Context::createCopy(context);
        query_context->makeQueryContext();

        ReadBufferFromMemory in(data, size);
        auto plan_and_sets = QueryPlan::deserialize(
            in, query_context, getBinaryTypeDecodingComplexityLimit(query_context), /* skip_data */ false, /* external_data */ true);
        std::ignore = QueryPlan::makeSets(std::move(plan_and_sets), query_context);
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Malformed plans are rejected with exceptions.
    }

    return 0;
}

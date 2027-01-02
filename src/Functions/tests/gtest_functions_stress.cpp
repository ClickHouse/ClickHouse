#include <gtest/gtest.h>
#include <Formats/FormatSettings.h>

#include <Poco/ConsoleChannel.h>
#include <absl/log/globals.h>
#include <boost/program_options.hpp>
#include <fmt/ranges.h>
#include <csignal>
#include <pthread.h>
#include <thread>
#include <unordered_set>

#include <base/demangle.h>
#include <base/phdr_cache.h>
#include <base/scope_guard.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/validateColumnType.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/logger_useful.h>
#include <Common/SignalHandlers.h>
#include <Common/StackTrace.h>
#include <Common/StackTraceServiceSignal.h>
#include <Common/SymbolIndex.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Common/thread_local_rng.h>
#include <Common/ThreadStatus.h>
#include <Common/iota.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/Utils.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionGenerateRandomStructure.h>
#include <Interpreters/CancellationChecker.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <IO/WriteHelpers.h>
#include <Storages/StorageGenerateRandom.h>

#if defined(ADDRESS_SANITIZER)
#include <sanitizer/asan_interface.h>
#endif

using namespace DB;
namespace po = boost::program_options;

namespace DB::ErrorCodes
{
    extern const int BAD_TYPE_OF_FIELD;
    extern const int CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int INCORRECT_DATA;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NO_COMMON_TYPE;
    extern const int NOT_IMPLEMENTED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int QUERY_WAS_CANCELLED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
    extern const int TYPE_MISMATCH;
}

namespace
{

/// Errors that signal an outer guard fired (server-imposed limits, KILL QUERY, query timeout),
/// not a bug in the function being tested. Inner helpers must let these propagate to the top
/// of `run()` so the iteration loop can account for them and move on.
bool isOuterGuardError(int code)
{
    return code == ErrorCodes::MEMORY_LIMIT_EXCEEDED
        || code == ErrorCodes::QUERY_WAS_CANCELLED
        || code == ErrorCodes::TIMEOUT_EXCEEDED
        || code == ErrorCodes::LOGICAL_ERROR;
}

/// Comma-separated strings in command line arguments.
struct VectorOfStrings
{
    std::vector<String> v;
};
std::istream & operator>>(std::istream & in, VectorOfStrings & strs)
{
    String s;
    in >> s;
    size_t i = 0;
    while (i < s.size())
    {
        size_t ii = s.find(',', i);
        if (ii == String::npos)
            ii = s.size();
        strs.v.push_back(s.substr(i, ii - i));
        i = ii + 1;
    }
    return in;
}
std::ostream & operator<<(std::ostream & out, const VectorOfStrings & strs)
{
    for (size_t i = 0; i < strs.v.size(); ++i)
    {
        if (i > 0)
            out << ",";
        out << strs.v[i];
    }
    return out;
}

/// Different sins that a function implementation may commit, of varying severity.
/// See `problemInfo` for documentation.
/// (We have to classify and aggregate errors like this because there are lots of known problems in
///  lots of functions, so we can't just stop the test on first error.)
enum Problem
{
    P_LATE_TYPECHECK = 0,
    P_EXCEPTION_IN_PREPARE,
    /// Partial list of functions with this error:
    /// https://github.com/ClickHouse/ClickHouse/blob/eca34edf9ceef5d36a57dbef160a3653191d6bc7/src/Functions/tests/gtest_functions_stress.cpp#L413
    P_CONST_DEPENDENT_CHECKS,
    P_DATA_DEPENDENT_CONST,
    P_BROKEN_NULLABLE_INPUT,
    P_BULK_SUCCESS_BUT_ROW_ERROR,
    P_BULK_ERROR_BUT_ROW_SUCCESS,
    P_BROKEN_DETERMINISM,
    P_BROKEN_INJECTIVITY,
    P_BROKEN_MONOTONICITY,
    P_BROKEN_IDEMPOTENCE,
    P_BROKEN_INVOLUTION,
    P_FIELD_COMPARISON_INCONSISTENCY,
    P_VALIDATION_INFRASTRUCTURE,
    P_TIMEOUT_NOT_HONORED,
    P_SCALE_DIVERGENT_RESULT,
    P_UNEXPECTED_ERROR,

    P_COUNT,
};

std::pair<String, String> problemInfo(Problem p)
{
    switch (p)
    {
        case P_LATE_TYPECHECK: return {"late_typecheck",
            "type error throws from IExecutableFunction::execute (instead of IFunctionOverloadResolver::build)"};
        case P_EXCEPTION_IN_PREPARE: return {"exception_in_prepare",
            "exception in IFunctionBase::prepare (instead of IFunctionOverloadResolver::build)"};
        case P_CONST_DEPENDENT_CHECKS: return {"const_dependent_checks",
            "function failed after making some arguments const"};
        case P_DATA_DEPENDENT_CONST: return {"data_dependent_const",
            "function result had different constness when run on many rows vs one row (with same constness of inputs)"};
        case P_BROKEN_NULLABLE_INPUT: return {"broken_nullable_input",
            "function failed on multiple rows, but succeeded on each of those rows separately; some arguments are nullable, so this is probably a known problem: https://github.com/ClickHouse/ClickHouse/issues/93660"};
        case P_BULK_SUCCESS_BUT_ROW_ERROR: return {"bulk_success_but_row_error",
            "function succeeded on multiple rows, but failed on one of those rows separately"};
        case P_BULK_ERROR_BUT_ROW_SUCCESS: return {"bulk_error_but_row_success",
            "function failed on multiple rows, but succeeded on each of those rows separately"};
        case P_BROKEN_DETERMINISM: return {"broken_determinism",
            "function says it's deterministic, but returned different values when executed twice"};
        case P_UNEXPECTED_ERROR: return {"unexpected_error",
            "function threw from unexpected place or with unexpected error code, or misc test failure"};
        case P_BROKEN_INJECTIVITY: return {"broken_injectivity", "function said it's injective, but returned the same value on different inputs"};
        case P_BROKEN_MONOTONICITY: return {"broken_monotonicity", "function said it's monotonic, but returned nonmonotonic values"};
        case P_BROKEN_IDEMPOTENCE: return {"broken_idempotence",
            "function said it's idempotent, but f(f(x)) is not f(x), or f(x) throws for an x of the type of f(x)"};
        case P_BROKEN_INVOLUTION: return {"broken_involution",
            "function said it's an involution, but f(f(x)) is not x, or f(x) throws"};
        case P_FIELD_COMPARISON_INCONSISTENCY: return {"field_comparison_inconsistency",
            "Field-level comparison (accurateLess etc.) disagrees with IColumn::compareAt, e.g. due to NaN or type-specific logic"};
        case P_VALIDATION_INFRASTRUCTURE: return {"validation_infrastructure",
            "exception from validation infrastructure (sorting, Field comparisons, monotonicity checks) rather than the tested function itself"};
        case P_TIMEOUT_NOT_HONORED: return {"timeout_not_honored",
            "iteration ran longer than the configured iteration-too-slow threshold before stopping; "
            "the function is slow and either does not check CurrentThread::isQueryCanceled often enough, "
            "should be made faster, or should reject the offending input shape inside the function itself"};
        case P_SCALE_DIVERGENT_RESULT: return {"scale_divergent_result",
            "function returned a Decimal/DateTime64/Time64 column whose scale differs from its declared "
            "result type. getDataType() is scale-blind so this passes the top-level type check, but the "
            "column object is structurally inconsistent with its type. Such a column is not stashed for "
            "reuse (it would surface as a misattributed writeSlice LOGICAL_ERROR in an innocent consumer "
            "like arrayPushBack, see issue #108517); the producing function should build the result column "
            "at the declared scale"};

        case P_COUNT: std::abort();
    }
    std::abort();
}

struct Options
{
    int num_threads = -1;

    int duration_seconds = 600;

    /// Per-iteration `max_execution_time`. The `CancellationChecker` flips
    /// `QueryStatus::is_killed` once this many seconds elapse inside a single function
    /// execution. Accepts fractional seconds.
    double iteration_timeout_seconds = 15;

    /// Wall-clock threshold above which an iteration is reported as `P_TIMEOUT_NOT_HONORED`.
    /// Independent from `iteration_timeout_seconds` so the slack between the timeout firing
    /// and the function actually noticing can be tuned without changing the timeout itself.
    /// Accepts fractional seconds.
    double iteration_too_slow_seconds = 20;

    size_t rows_per_batch = 32;

    /// avoid_* are flags to ignore some known issues.
    /// Would be good to fix the issues and disable the flags.

    /// Many functions return ColumnNullable where null_map says some value is null, but nested column
    /// has non-default value for that row. Some other functions break when receiving such column
    /// as input (e.g. maybe they look at the nested column, see invalid value, and throw exception
    /// before checking the null map; or maybe a hash function hashes the nested column value even
    /// if null_map says null).
    bool avoid_nondefault_null = true;

    /// Some IFunction implementations expect one IFunction instance to be used for only one overload
    /// and from only one thread. E.g. see `mutable bool to_nullable` in FunctionsConversion.h.
    /// But FunctionToOverloadResolverAdaptor uses one IFunction to resolve any overload.
    /// So currently there's a weird unspoken rule that one instance of IFunctionOverloadResolver
    /// must be used to resolve at most one overload, from one thread. This rule is probably not
    /// consistently followed.
    bool avoid_reusing_overload_resolver = true;

    /// Known pre-existing issues in many functions that we cannot fix all at once.
    /// These should be enabled one at a time as the underlying issues are fixed.
    /// The `unexpected_error` check is enabled - it catches real bugs and sanitizer errors.
    /// Use --ignore-problems to override (e.g. pass empty value to enable all checks).
    VectorOfStrings ignore_problems = {{"late_typecheck", "const_dependent_checks", "broken_nullable_input", "data_dependent_const",
        "exception_in_prepare", "bulk_success_but_row_error", "bulk_error_but_row_success",
        "broken_determinism", "broken_injectivity", "broken_monotonicity",
        "field_comparison_inconsistency", "validation_infrastructure", "timeout_not_honored",
        "scale_divergent_result"}};
    VectorOfStrings functions;
    VectorOfStrings skip_functions;

    std::array<bool, P_COUNT> ignore_problem {};

    void parse(int argc, const char * const * argv)
    {
        po::options_description desc("gtest_functions_stress");
        desc.add_options()
            ("threads", po::value<int>(&num_threads)->default_value(num_threads), "how many instances of the test to run in parallel, -1 for num cores")
            ("duration", po::value<int>(&duration_seconds)->default_value(duration_seconds), "run for this many seconds, -1 to run forever")
            ("iteration-timeout", po::value<double>(&iteration_timeout_seconds)->default_value(iteration_timeout_seconds), "per-iteration max_execution_time in seconds (fractional allowed)")
            ("iteration-too-slow", po::value<double>(&iteration_too_slow_seconds)->default_value(iteration_too_slow_seconds), "iterations that take longer than this many seconds are reported as timeout_not_honored (fractional allowed)")
            ("rows-per-batch", po::value<size_t>(&rows_per_batch)->default_value(rows_per_batch), "number of rows to feed into a function at once")
            ("avoid-nondefault-null", po::value<bool>(&avoid_nondefault_null)->default_value(avoid_nondefault_null), "avoid using Nullable values where the null_map says the value is NULL, but the nested column has nondefault value; if a function returns such value, fix it up before passing it to other functions; this makes the test unrealistic, we should ideally fix all cases where this breaks functions and disable this option")
            ("avoid-reusing-overload-resolver", po::value<bool>(&avoid_reusing_overload_resolver)->default_value(avoid_reusing_overload_resolver), "create a new instance of IFunctionOverloadResolver for every overload resolution")
            ("ignore-problems", po::value<VectorOfStrings>(&ignore_problems)->default_value(ignore_problems), "comma-separated list of types of problems to ignore; see problemInfo for the list of accepted names")
            ("functions", po::value<VectorOfStrings>(&functions)->default_value(functions), "comma-separated list of functions to test; if empty, test all functions we can")
            ("skip-functions", po::value<VectorOfStrings>(&skip_functions)->default_value(skip_functions), "comma-separated list of functions to not test; this is in addition to a hard-coded list inside the test");

        po::variables_map vm;
        po::store(po::parse_command_line(argc, argv, desc), vm);
        po::notify(vm);

        if (iteration_too_slow_seconds <= iteration_timeout_seconds)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "--iteration-too-slow ({}) must be greater than --iteration-timeout ({}); the slow threshold needs slack above the timeout for the function to notice cancellation",
                iteration_too_slow_seconds, iteration_timeout_seconds);

        for (int pi = 0; pi < P_COUNT; ++pi)
        {
            Problem p = static_cast<Problem>(pi);
            if (std::count(ignore_problems.v.begin(), ignore_problems.v.end(), problemInfo(p).first) != 0)
                ignore_problem.at(pi) = true;
        }
    }
};

/// Errors that are reluctantly allowed for IExecutableFunction::execute, but indicate that the
/// function probably unnecessarily does typechecking at execution time instead of analysis time.
/// This doesn't apply when any of the arguments has type Dynamic/Variant/Object.
const std::unordered_set<int> late_typecheck_errors = {
    ErrorCodes::BAD_TYPE_OF_FIELD,
    ErrorCodes::ILLEGAL_COLUMN,
    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
    ErrorCodes::NO_COMMON_TYPE,
    ErrorCodes::NOT_IMPLEMENTED,
    ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
    ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION,
    ErrorCodes::TYPE_MISMATCH,
    ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
    ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
};

const std::unordered_set<std::string_view> excluded_functions = {
    /// Avoid depending on environment (e.g. current query, configuration, settings).
    "aiGenerate",
    "aiClassify",
    "aiFilter",
    "aiExtract",
    "aiTranslate",
    "aiRedact",
    "aiEmbed",
    "aiSimilarity",
    "naiveBayesClassifier",
    "predictXGBoost",
    "transactionLatestSnapshot",
    "transactionOldestSnapshot",
    "showCertificate",
    "getClientHTTPHeader",
    "queryID",
    "currentQueryID",
    "initialQueryID",
    "initialQueryStartTime",
    "joinGet",
    "joinGetOrNull",
    "arrayJoin",
    "getSetting",
    "getSettingOrDefault",
    "getMergeTreeSetting",
    "getServerSetting",
    "getServerPort",
    "serverUUID",
    "generateSnowflakeID",
    "serverTimezone",
    "tcpPort",
    "hostName",
    "timeSeriesIdToTags",
    "timeSeriesTagsGroupToTags",
    "timeSeriesIdToTagsGroup",
    "timeSeriesStoreTags",
    "timeSeriesStoreTagsWithoutMetricName",
    "timeSeriesReplaceTag",
    "timeSeriesCopyTag",
    "timeSeriesCopyTags",
    "timeSeriesExtractTag",
    "timeSeriesGroupToSamplingKey",
    "timeSeriesGroupToTags",
    "timeSeriesIdToGroup",
    "timeSeriesIdToGroupWithoutMetricName",
    "timeSeriesJoinTags",
    "timeSeriesRemoveAllTagsExcept",
    "timeSeriesRemoveTag",
    "timeSeriesRemoveTags",
    "timeSeriesTagsToGroup",
    "timeSeriesThrowDuplicateSeriesIf",
    "timeSeriesFromGrid",
    "timeSeriesRange",
    "timeSeriesSliceSortedArray",
    "timeSeriesDownsampleSortedArray",
    "getMacro",
    "currentProfiles",
    "defaultProfiles",
    "enabledProfiles",
    "__filterContains",
    "generateSerialID",
    "zookeeperSessionUptime",
    "lemmatize",

    /// These need custom TLD list config.
    "cutToFirstSignificantSubdomainCustom",
    "cutToFirstSignificantSubdomainCustomRFC",
    "cutToFirstSignificantSubdomainCustomWithWWW",
    "cutToFirstSignificantSubdomainCustomWithWWWRFC",
    "firstSignificantSubdomainCustom",
    "firstSignificantSubdomainCustomRFC",
    "fuzzQuery",

    /// Avoid aggregate functions (for no strong reason).
    "initializeAggregation",
    "finalizeAggregation",
    "intersectAggregations",
    "arrayReduce",
    "arrayReduceInRanges",

    "numericIndexedVectorShortDebugString",
    "numericIndexedVectorAllValueSum",
    "numericIndexedVectorCardinality",
    "numericIndexedVectorPointwiseGreaterEqual",
    "numericIndexedVectorPointwiseGreater",
    "numericIndexedVectorPointwiseLess",
    "numericIndexedVectorPointwiseEqual",
    "numericIndexedVectorPointwiseAdd",
    "numericIndexedVectorGetValue",
    "numericIndexedVectorToMap",
    "numericIndexedVectorPointwiseSubtract",
    "numericIndexedVectorPointwiseNotEqual",
    "numericIndexedVectorPointwiseLessEqual",
    "numericIndexedVectorPointwiseMultiply",
    "numericIndexedVectorBuild",
    "numericIndexedVectorPointwiseDivide",

    "bitmapContains",
    "bitmapXor",
    "bitmapOr",
    "bitmapAnd",
    "bitmapAndnotCardinality",
    "bitmapOrCardinality",
    "bitmapCardinality",
    "bitmapBuild",
    "bitmapMin",
    "bitmapAndCardinality",
    "bitmapAndnot",
    "bitmapXorCardinality",
    "bitmapTransform",
    "subBitmap",
    "bitmapSubsetInRange",
    "bitmapMax",
    "bitmapHasAny",
    "bitmapToArray",
    "bitmapHasAll",
    "bitmapSubsetLimit",

    /// Avoid sleeping.
    "sleep",
    "sleepEachRow",

    /// Avoid IO.
    "file",
    "filesystemAvailable",
    "filesystemCapacity",
    "filesystemUnreserved",

    /// Lambdas are not supported.
    "mapFilter",

    /// Sets are not supported.
    "in",
    "globalIn",
    "notIn",
    "globalNotIn",
    "nullIn",
    "globalNullIn",
    "notNullIn",
    "globalNotNullIn",
    "inIgnoreSet",
    "globalInIgnoreSet",
    "notInIgnoreSet",
    "globalNotInIgnoreSet",
    "nullInIgnoreSet",
    "globalNullInIgnoreSet",
    "notNullInIgnoreSet",
    "globalNotNullInIgnoreSet",

    /// Avoid dictionaries for now.
    "regionHierarchy",
    "regionIn",
    "regionToArea",
    "regionToCity",
    "regionToContinent",
    "regionToCountry",
    "regionToDistrict",
    "regionToName",
    "regionToPopulation",
    "regionToTopContinent",
    "dictGet",
    "dictGetAll",
    "dictGetChildren",
    "dictGetDate",
    "dictGetDateOrDefault",
    "dictGetDateTime",
    "dictGetDateTimeOrDefault",
    "dictGetDescendants",
    "dictGetFloat32",
    "dictGetFloat32OrDefault",
    "dictGetFloat64",
    "dictGetFloat64OrDefault",
    "dictGetHierarchy",
    "dictGetIPv4",
    "dictGetIPv4OrDefault",
    "dictGetIPv6",
    "dictGetIPv6OrDefault",
    "dictGetInt16",
    "dictGetInt16OrDefault",
    "dictGetInt32",
    "dictGetInt32OrDefault",
    "dictGetInt64",
    "dictGetInt64OrDefault",
    "dictGetInt8",
    "dictGetInt8OrDefault",
    "dictGetOrDefault",
    "dictGetOrNull",
    "dictGetString",
    "dictGetStringOrDefault",
    "dictGetUInt16",
    "dictGetUInt16OrDefault",
    "dictGetUInt32",
    "dictGetUInt32OrDefault",
    "dictGetUInt64",
    "dictGetUInt64OrDefault",
    "dictGetUInt8",
    "dictGetUInt8OrDefault",
    "dictGetUUID",
    "dictGetUUIDOrDefault",
    "dictHas",
    "dictIsIn",

    /// Avoid covering lots of non-function-related code (e.g. output formats).
    "formatRow",
    "formatRowNoNewline",
    "formatQuery",
    "formatQueryOrNull",
    "formatQuerySingleLine",
    "formatQuerySingleLineOrNull",
    "normalizeQuery",
    "normalizeQueryKeepNames",
    "normalizedQueryHashKeepNames",
    "structureToProtobufSchema",
    "structureToCapnProtoSchema",
    "generateRandomStructure",

    /// Needs query context.
    "__applyFilter",

    /// Slow, especially in TSAN build.
    "addressToLineWithInlines",
};

/// For these functions, IFunctionBase::prepare may throw (for no good reason).
const std::unordered_set<std::string_view> functions_with_checks_in_prepare = {
    "CAST",
    "_CAST",
    "accurateCast",
    "accurateCastOrNull",
};

/// Normally, we expect a deterministic function to return the same result on the same arguments
/// even if we change some of these arguments from non-const to const.
/// These functions are weird exceptions to this rule.
const std::unordered_set<std::string_view> functions_with_const_dependent_semantics = {
    /// Different semantics: const string is type name, non-const string is example value.
    "getTypeSerializationStreams",
};

struct ArgConstraints
{
    /// If the value is [U]Int{8,16,32,64,128,256} (possibly inside Nullable, LowCardinality, etc),
    /// it must be no greater than this value.
    std::optional<Int64> integer_at_most;

    [[nodiscard]] auto toTuple() const { return std::make_tuple(integer_at_most); }
    bool operator<(const ArgConstraints & rhs) const { return toTuple() < rhs.toTuple(); }

    [[nodiscard]] bool isUnconstrained() const
    {
        return toTuple() == ArgConstraints().toTuple();
    }
};

/// Limits on some arguments of some functions, to avoid them using lots of memory or time.
/// E.g. avoid calling randomStringUTF8(1000000000000) because it would try to generate a 1 TB string.
const std::unordered_map<std::string_view, std::vector<std::pair</*arg_idx*/ size_t, ArgConstraints>>>
function_arg_constraints = {
    {"randomStringUTF8", {{0, {.integer_at_most = 50}}}},
    {"arrayWithConstant", {{0, {.integer_at_most = 20}}}},
    {"arrayResize", {{1, {.integer_at_most = 1000}}}},
    /// `isProbablePrime` runs Miller-Rabin on UInt128/UInt256, which can take seconds per row under
    /// sanitizer + ThreadFuzzer instrumentation - long enough for the stress test's stop timeout to
    /// classify the worker as stuck. The cap forces the function through its fast bitmap/UInt64 path.
    {"isProbablePrime", {{0, {.integer_at_most = 1000}}}},
};

constexpr size_t MEMORY_LIMIT_BYTES_PER_THREAD = 256 << 20;

size_t generateRandomNumberOfArgs()
{
    uint64_t n = thread_local_rng() % 16;
    //// Usually 1 or 2 args, sometimes 0, sometimes 3-7.
    if (n < 5)
        return 1;
    else if (n < 10)
        return 2;
    else if (n < 11)
        return 0;
    else
        return n - 11 + 3;
}

ContextMutablePtr makeContext()
{
    ContextPtr global_context = getContext().context;
    ContextMutablePtr context = Context::createCopy(global_context);
    context->setSetting("allow_suspicious_low_cardinality_types", 1);
    context->setSetting("allow_nlp_functions", 1);
    context->setSetting("allow_deprecated_error_prone_window_functions", 1);
    context->setSetting("allow_not_comparable_types_in_comparison_functions", 1);
    context->setSetting("allow_experimental_time_time64_type", 1);
    context->setSetting("allow_introspection_functions", 1);
    context->setSetting("allow_experimental_full_text_index", 1);
    context->setSetting("enable_ipcrypt", 1);
    return context;
}

/// Function that we might be able to test. At this point, we don't know what the types of arguments are.
struct FunctionInfo
{
    String name;
    FunctionOverloadResolverPtr overload_resolver;

    std::vector<std::pair</*arg_idx*/ size_t, ArgConstraints>> hard_constraints {};
};

std::vector<std::atomic<UInt64>> reported_problems; // function idx -> bitmask of Problem enum values

Options options;
LoggerPtr logger;
std::vector<FunctionInfo> testable_functions;

void listTestableFunctions()
{
    chassert(testable_functions.empty());
    Strings all_names;
    if (options.functions.v.empty())
        all_names = FunctionFactory::instance().getAllNames();
    else
        all_names = options.functions.v;
    ContextMutablePtr context = makeContext();

    size_t num_excluded = 0;
    for (const String & name : all_names)
    {
        if ((options.functions.v.empty() && excluded_functions.contains(name)) ||
            std::count(options.skip_functions.v.begin(), options.skip_functions.v.end(), name) != 0)
        {
            ++num_excluded;
            continue;
        }

        FunctionOverloadResolverPtr resolver;
        try
        {
            resolver = FunctionFactory::instance().get(name, context);
        }
        catch (Exception &)
        {
            LOG_ERROR(logger, "Failed to create function {}. Please either make it work with this test or add it to `excluded_functions`.", name);
            throw;
        }

        if (options.avoid_reusing_overload_resolver)
            resolver.reset();

        testable_functions.push_back(FunctionInfo {.name = name, .overload_resolver = resolver});

        auto it = function_arg_constraints.find(name);
        if (it != function_arg_constraints.end())
            testable_functions.back().hard_constraints = it->second;
    }

    reported_problems = std::vector<std::atomic<UInt64>>(testable_functions.size());

    LOG_INFO(logger, "testable functions: {} / {}; excluded: {}", testable_functions.size(), all_names.size(), num_excluded);
}

enum Stat
{
    S_OVERLOAD_ATTEMPTS = 0,
    S_OVERLOAD_OK,
    S_EXEC_ROW_ATTEMPTS,
    S_EXEC_ROW_OK,
    S_NONDEFAULT_NULL,
    S_TIME_TOTAL_NS,
    S_TIME_MAX_NS,
    S_MEMORY_BALANCE,
    S_MEMORY_PEAK,
    S_MEMORY_LIMIT_EXCEEDED,
    S_MEMORY_LEAKS,
    S_QUERY_CANCELLED,

    S_COUNT,
};

class FunctionStats
{
public:
    size_t function_idx = size_t(-1);

    [[nodiscard]] Int64 get(Stat idx) const
    {
        return counters[idx];
    }

    void add(Stat idx, Int64 val)
    {
        chassert(!(which_stats_use_max & (1ul << idx)));
        counters.at(idx) += val;
    }

    void max(Stat idx, Int64 val)
    {
        which_stats_use_max |= 1ul << idx;
        counters.at(idx) = std::max(counters.at(idx), val);
    }

    /// The error string should include function name (usually through operation.describe()).
    void reportProblem(Problem p, String error)
    {
        chassert(!error.empty());
        if (problems.at(p).empty() || problems[p].size() > error.size())
        {
            if (problems[p].empty() && !options.ignore_problem.at(p))
            {
                UInt64 bit = 1ull << static_cast<size_t>(p);
                UInt64 m = reported_problems.at(function_idx).fetch_or(bit);
                if (!(m & bit))
                    LOG_ERROR(logger, "{}: {}\n", problemInfo(Problem(p)).first, error);
            }

            problems[p] = error;
        }
    }

    [[nodiscard]] bool hasProblem(Problem p) const
    {
        return !problems.at(p).empty();
    }

    [[nodiscard]] const String & getProblemError(Problem p) const
    {
        return problems.at(p);
    }

    void merge(const FunctionStats & s)
    {
        chassert(function_idx == size_t(-1) || function_idx == s.function_idx);
        UInt64 mask_diff = which_stats_use_max ^ s.which_stats_use_max;
        UInt64 mask_union = which_stats_use_max | s.which_stats_use_max;
        for (size_t i = 0; i < counters.size(); ++i)
        {
            if (counters[i] && s.counters[i]) chassert(!(mask_diff & (1ul << i)));
            if (mask_union & (1ul << i))
                counters[i] = std::max(counters[i], s.counters[i]);
            else
                counters[i] += s.counters[i];
        }
        which_stats_use_max = mask_union;

        for (size_t i = 0; i < problems.size(); ++i)
            if (!s.problems.at(i).empty() && (problems.at(i).empty() || problems[i].size() > s.problems[i].size()))
                problems[i] = s.problems[i];
    }

private:
    std::array<Int64, S_COUNT> counters {};
    /// If the problem occurred at least once, this String has an error message from one of the occurrences.
    /// Otherwise the String is empty.
    std::array<String, P_COUNT> problems {};

    /// Bit mask telling which elements of `counters` should be aggregated using max instead of sum.
    /// Autodetected based on which method was called for each stat.
    /// (If neither method was called, it doesn't matter how we aggregate the value because it's 0.)
    UInt64 which_stats_use_max = 0;
    static_assert(S_COUNT <= 64, "mask doesn't fit in UInt64");
};

/// What a thread is currently doing. Written only by the thread itself.
/// Watchdog thread may periodically collect copies of this struct from all threads.
struct Operation
{
    enum class Step
    {
        None,
        GeneratingArguments,
        ResolvingOverload,
        ExecutingFunctionInBulk,
        ExecutingFunctionOnOneRow,
        ReExecutingFunctionOnOneRow,
    };

    std::chrono::steady_clock::time_point iteration_start_time;
    Step step = Step::None;
    size_t function_idx = UINT64_MAX;
    /// Function, argument types and constness. Values of const args. Random columns for non-const args.
    ColumnsWithTypeAndName args;
    size_t cur_row_idx = 0; // if ExecutingFunctionOnOneRow or ReExecutingFunctionOnOneRow
    std::vector<size_t> args_became_const; // for ReExecutingFunctionOnOneRow


    static String genName(size_t i)
    {
        if (i < 26)
            return String(1, char('a' + i));
        return fmt::format("c{}", i);
    }

    /// 3 modes for what to do with non-const columns in `args`:
    ///  * row has value: use argument values for that row index
    ///  * row has no value, out_need_array_join is nullptr: use default value
    ///  * row has no value, out_need_array_join is not nullptr: use columns name genName(i) and expect the caller to add a corresponding ARRAY JOIN to the query
    String formatFunctionCall(std::optional<size_t> row, bool * out_need_array_join = nullptr) const
    {
        WriteBufferFromOwnString buf;
        writeString(testable_functions.at(function_idx).name, buf);

        writeString("(", buf);
        for (size_t i = 0; i < args.size(); ++i)
        {
            const auto & arg = args[i];

            if (i != 0)
                writeString(", ", buf);

            bool is_const = arg.column->isConst();

            if (!is_const && !row.has_value() && out_need_array_join)
            {
                *out_need_array_join = true;
                writeString(genName(i), buf);
                continue;
            }

            if (!is_const)
                writeString("materialize(", buf);
            writeString("CAST(", buf);

            try
            {
                /// Make a non-const non-sparse etc column (for ISerialization) with one value.
                MutableColumnPtr mutable_column = arg.column->cloneEmpty();
                if (is_const || row.has_value())
                    mutable_column->insertRangeFrom(*arg.column, row.value_or(0), 1);
                else
                    arg.type->insertDefaultInto(*mutable_column);
                ColumnPtr column = std::move(mutable_column);
                column = column->convertToFullIfWrapped();

                auto serialization = arg.type->getDefaultSerialization();
                serialization->serializeTextQuoted(*column, /*row_num=*/ 0, buf, FormatSettings());
            }
            catch (...)
            {
                /// This happens for invalid enum values.
                writeString(" <failed to format value: ", buf);
                writeString(getCurrentExceptionMessage(false), buf);
                writeString(">", buf);
            }

            writeString(" AS ", buf);
            writeString(arg.type->getName(), buf);

            writeString(")", buf); // CAST(
            if (!is_const)
                writeString(")", buf); // materialize(
        }
        writeString(")", buf);
        return std::move(buf.str());
    }

    /// Returns a string that fits in the sentence "... while {}", e.g. "executing function: SELECT f(42)".
    /// If `multirow_query_only`, returns just the query (without "executing function: ") and includes
    /// an ARRAY JOIN with all rows even if `step` is ExecutingFunctionOnOneRow.
    [[nodiscard]] String describe(bool multirow_query_only = false) const
    {
        WriteBufferFromOwnString buf;

        std::optional<size_t> row;
        bool need_array_join = false;
        bool only_constants = true;
        if (multirow_query_only)
        {
            only_constants = false;
        }
        else
        {
            switch (step)
            {
                case Step::None:
                    return "unknown";
                case Step::GeneratingArguments:
                    writeString("picking arguments for function ", buf);
                    writeString(testable_functions.at(function_idx).name, buf);
                    return std::move(buf.str());
                case Step::ResolvingOverload:
                    writeString("resolving overload", buf);
                    break;
                case Step::ExecutingFunctionInBulk:
                    writeString("executing", buf);
                    only_constants = false;
                    break;
                case Step::ExecutingFunctionOnOneRow:
                    writeString("executing", buf);
                    row = cur_row_idx;
                    break;
                case Step::ReExecutingFunctionOnOneRow:
                    if (args_became_const.empty())
                    {
                        writeString("re-resolving and re-executing", buf);
                    }
                    else
                    {
                        writeString("re-executing after making arguments {", buf);
                        bool first = true;
                        for (size_t idx : args_became_const)
                        {
                            if (!first)
                                writeString(", ", buf);
                            first = false;
                            writeIntText(idx + 1, buf);
                        }
                        writeString("} const", buf);
                    }
                    row = cur_row_idx;
                    break;
            }
            writeString(": ", buf);
        }

        writeString("SELECT ", buf);
        writeString(formatFunctionCall(row, only_constants ? nullptr : &need_array_join), buf);

        if (need_array_join)
        {
            writeString(" FROM system.one ARRAY JOIN ", buf);
            bool first = true;
            for (size_t i = 0; i < args.size(); ++i)
            {
                const auto & arg = args[i];
                if (arg.column->isConst())
                    continue;
                if (!first)
                    writeString(", ", buf);
                first = false;

                writeString("CAST(", buf);

                String array_type_name;
                try
                {
                    /// Wrap the column value in array.
                    DataTypePtr array_type = make_intrusive<DataTypeArray>(arg.type);
                    array_type_name = array_type->getName();
                    ColumnPtr column = arg.column->convertToFullIfWrapped();
                    MutableColumnPtr mutable_column = IColumn::mutate(std::move(column));
                    MutableColumnPtr offsets_column = ColumnArray::ColumnOffsets::create();
                    offsets_column->insert(UInt64(mutable_column->size()));
                    ColumnPtr array_column = ColumnArray::create(std::move(mutable_column), std::move(offsets_column));

                    auto serialization = array_type->getDefaultSerialization();
                    serialization->serializeTextQuoted(*array_column, /*row_num=*/ 0, buf, FormatSettings());
                }
                catch (...)
                {
                    writeString(" <failed to format value: ", buf);
                    writeString(getCurrentExceptionMessage(false), buf);
                    writeString(">", buf);
                }

                writeString(" AS ", buf);
                writeString(array_type_name, buf);
                writeString(") AS ", buf);
                writeString(genName(i), buf);
            }
        }

        writeString(";", buf);

        return std::move(buf.str());
    }
};

String valueToString(const DataTypePtr & type, const ColumnPtr & column, size_t row_idx)
{
    WriteBufferFromOwnString buf;
    try
    {
        auto serialization = type->getDefaultSerialization();
        serialization->serializeTextQuoted(*column->convertToFullColumnIfConst(), /*row_num=*/ row_idx, buf, FormatSettings());
    }
    catch (...)
    {
        writeString(" <failed to format value: ", buf);
        writeString(getCurrentExceptionMessage(false), buf);
        writeString(">", buf);
    }
    return std::move(buf.str());
}

/// Returns empty string on success, or a non-empty error description on failure.
String reportResults(const std::vector<FunctionStats> & function_stats, size_t stuck_threads)
{
    FunctionStats totals;
    /// Names should fit in sentences "functions with {}".
    std::map<String, std::vector<String>> function_lists;
    std::vector<std::pair<Int64, String>> by_time_max;
    std::vector<std::pair<Int64, String>> by_time_total;
    std::vector<std::pair<Int64, String>> by_memory_peak;

    /// Collect detailed error messages for unignored problems.
    /// Maps problem category name -> list of error messages.
    std::map<String, std::vector<String>> unignored_errors;

    for (size_t i = 0; i < testable_functions.size(); ++i)
    {
        const String & name = testable_functions[i].name;
        const FunctionStats & stats = function_stats.at(i);
        totals.merge(stats);

        for (int pi = 0; pi < P_COUNT; ++pi)
        {
            Problem p = static_cast<Problem>(pi);
            if (stats.hasProblem(p))
            {
                function_lists[problemInfo(p).first].push_back(name);

                if (!options.ignore_problem.at(p))
                    unignored_errors[problemInfo(p).first].push_back(stats.getProblemError(p));
            }
        }

        if (stats.get(S_OVERLOAD_OK) == 0)
            function_lists["no valid overload found"].push_back(name);
        else if (stats.get(S_EXEC_ROW_OK) == 0)
            function_lists["no successful execution"].push_back(name);

        by_time_max.emplace_back(stats.get(S_TIME_MAX_NS), name);
        by_time_total.emplace_back(stats.get(S_TIME_TOTAL_NS), name);

        if (stats.get(S_MEMORY_LIMIT_EXCEEDED) != 0)
            function_lists["memory limit exceeded"].push_back(name);
        else
            by_memory_peak.emplace_back(stats.get(S_MEMORY_PEAK) , name);

        if (stats.get(S_QUERY_CANCELLED) != 0)
            function_lists["query cancelled by timeout"].push_back(name);

        if (stats.get(S_MEMORY_LEAKS) != 0)
            function_lists["unbalanced memory"].push_back(name);
    }

    String function_counts;
    for (const auto & [name, list] : function_lists)
        function_counts += fmt::format("\n    {}: {}", name, list.size());

    LOG_INFO(logger, R"(Total stats:
  stuck threads: {}
  overload resolution success: {} / {}
  execution rows success: {} / {}
  slowest iteration: {:.3f}s
  max memory usage: {:.3f} MiB
  number of functions with... (categories may overlap):{})",
        stuck_threads,
        totals.get(S_OVERLOAD_OK), totals.get(S_OVERLOAD_ATTEMPTS),
        totals.get(S_EXEC_ROW_OK), totals.get(S_EXEC_ROW_ATTEMPTS),
        static_cast<double>(totals.get(S_TIME_MAX_NS)) / 1e9,
        static_cast<double>(totals.get(S_MEMORY_PEAK)) / static_cast<double>(1ul << 20),
        function_counts);

    for (auto & [name, list] : function_lists)
    {
        std::sort(list.begin(), list.end());
        const size_t limit = 30;
        bool truncate = list.size() > limit;
        if (truncate)
            list.resize(limit);
        LOG_INFO(logger, "functions with {}: {}{}", name, list, truncate ? "..." : "");
    }
    auto print_top_few = [](std::string_view what, double unit_value, std::string_view unit_name, std::vector<std::pair<Int64, String>> & list)
    {
        std::sort(list.begin(), list.end(), std::greater());
        const size_t limit = 30;
        if (list.size() > limit)
            list.resize(limit);
        String out;
        for (size_t i = 0; i < list.size(); ++i)
        {
            if (i != 0)
                out += ", ";
            out += fmt::format("{} ({:.3f} {})", list[i].second, static_cast<double>(list[i].first) / unit_value, unit_name);
        }
        LOG_INFO(logger, "top by {}: {}", what, out);
    };
    print_top_few("max time", 1e9, "s", by_time_max);
    print_top_few("total time", 1e9, "s", by_time_total);
    print_top_few("memory peak", 1 << 20, "MiB", by_memory_peak);

    String failure_details;

    if (stuck_threads != 0)
        failure_details += fmt::format("{} threads got stuck\n", stuck_threads);

    for (const auto & [category, errors] : unignored_errors)
    {
        if (category == problemInfo(P_TIMEOUT_NOT_HONORED).first)
            failure_details += fmt::format("\n{} (max_execution_time={}s, too-slow threshold={}s):\n",
                category, options.iteration_timeout_seconds, options.iteration_too_slow_seconds);
        else
            failure_details += fmt::format("\n{}:\n", category);
        for (const auto & error : errors)
            failure_details += fmt::format("  {}\n", error);
    }

    return failure_details;
}

/// Quirk in string vs enum comparison when the string value is not in the enum:
/// for non-const strings it does string comparison, but for const string
/// the comparison result is just 0.
///   select '' as x, 0::Enum8('a' = 0) as y, x < y, materialize(x) < y
///      ┌─x─┬─y─┬─less(x, y)─┬─less(materialize(x), y)─┐
///   1. │   │ a │          0 │                       1 │
///      └───┴───┴────────────┴─────────────────────────┘
/// Currently we suppress the error about this in this test, but it would be nice to fix the function instead.
bool isStringEnumComparisonQuirk(const String & function_name, const ColumnsWithTypeAndName & args)
{
    static const std::unordered_set<String> names = {"less", "greater", "lessOrEquals", "greaterOrEquals"};
    if (!names.contains(function_name) || args.size() != 2)
        return false;
    bool found_const_string = false;
    bool found_enum = false;
    for (const auto & arg : args)
    {
        bool has_string = false;
        auto apply = [&](const IDataType & type)
        {
            has_string |= isStringOrFixedString(type);
            found_enum |= isEnum(type);
        };
        /// The string and enum may be inside a tuple, nullable, low-cardinality, maybe other things.
        forEachInTypeTree(*arg.type, apply);
        found_const_string |= has_string && arg.column->isConst();
    }
    return found_const_string && found_enum;
}

bool isAnyArgumentNullable(const ColumnsWithTypeAndName & args)
{
    bool found_nullable = false;
    for (const auto & arg : args)
    {
        auto apply = [&](const IDataType & type)
        {
            found_nullable |= type.isNullable();
        };
        forEachInTypeTree(*arg.type, apply);
    }
    return found_nullable;
}

/// Check if a type can contain NaN or incomparable values in nested form.
/// Field-level comparisons (accurateLess etc.) handle NaN differently from IColumn::compareAt
/// (which uses nan_direction_hint), and Variant/Dynamic discriminators have different ordering.
bool typeCanHaveNanOrIncomparableFields(const DataTypePtr & type)
{
    bool found = false;
    auto check = [&](const IDataType & t)
    {
        /// Field-level comparison (accurateLess etc.) can disagree with IColumn::compareAt for:
        /// - Float: NaN handling (nan_direction_hint in IColumn vs special NaN logic in Field)
        /// - Variant/Dynamic/Object: type-specific comparison in IColumn not replicated in Field
        /// - IPv4/IPv6: different comparison semantics
        /// - Decimal/DateTime64: accurateLess/accurateEquals ignore scale (see TODO in FieldAccurateComparison.cpp)
        found |= isFloat(t) || isVariant(t) || isDynamic(t) || isObject(t) || isIPv4(t) || isIPv6(t)
            || isDecimal(t) || isDateTime64(t);
    };
    forEachInTypeTree(*type, check);
    return found;
}

/// With a scale other than 0, `floor`, `ceil` and `trunc` of floats are not exactly idempotent: `floor(0.29, 2)` is 0.28, because
/// `0.29 * 100` is less than 29. They implement `getPossibleResults` for this reason.
bool isInexactRounding(const String & function_name, const ColumnsWithTypeAndName & args)
{
    static const std::unordered_set<String> rounding_functions = {"floor", "ceil", "trunc"};
    return args.size() == 2 && rounding_functions.contains(function_name) && isFloat(removeLowCardinalityAndNullable(args[0].type))
        && args[1].column->getInt(0) != 0;
}

bool isAnyArgumentDynamicallyTyped(const ColumnsWithTypeAndName & args)
{
    bool found = false;
    for (const auto & arg : args)
    {
        auto apply = [&](const IDataType & type)
        {
            found |= isVariant(type) || isDynamic(type) || isObject(type);
        };
        forEachInTypeTree(*arg.type, apply);
    }
    return found;
}

/// `IColumnDummy::isDefaultAt` throws. A dummy (`Nothing`) column holds no values, so its rows count as default.
bool isDefaultOrDummyAt(const IColumn & column, size_t n)
{
    if (column.isDummy())
        return true;
    if (const auto * tuple = typeid_cast<const ColumnTuple *>(&column))
        return std::ranges::all_of(tuple->getColumns(), [n](const auto & element) { return isDefaultOrDummyAt(*element, n); });
    return column.isDefaultAt(n);
}

#if defined(ADDRESS_SANITIZER)
/// ASan frees fake frames leaked by exceptions only at the next fake-frame allocation after `__asan_handle_no_return`,
/// and only those below it. Called from the worker loop, this frees the frames of all previous iterations.
NO_INLINE void allocateAsanFakeFrame()
{
    char anchor = 0;
    __asan_address_is_poisoned(&anchor);
}

ALWAYS_INLINE void collectAsanFakeStackGarbage()
{
    __asan_handle_no_return();
    allocateAsanFakeFrame();
}
#else
void collectAsanFakeStackGarbage() {}
#endif

}

struct FunctionsStressTestThread;

thread_local FunctionsStressTestThread constinit * current_stress_thread = nullptr;

struct FunctionsStressTestThread
{
    size_t thread_idx{};
    std::thread thread;
    std::condition_variable thread_stop_cv;
    std::atomic<bool> thread_should_stop {false};
    bool thread_stopped = false;

    /// If true, we should print information about the current operation asap.
    /// We can't do it directly from sanitizer callback because memory allocations are not allowed in there.
    bool got_sanitizer_error = false;

    std::optional<ThreadStatus> thread_status;
    ThreadGroupPtr thread_group;

    ContextMutablePtr context;

    std::vector<FunctionStats> function_stats; // parallel to testable_functions

    /// Stash of random types + columns to use. Just for speed, to avoid generating new ones every time.
    /// (I didn't check whether generating new ones every time would actually be slow.)
    std::map<ArgConstraints, std::vector<ColumnWithTypeAndName>> random_values;

    /// Some outputs of previously executed functions, to be used as inputs later.
    /// E.g. to sometimes pass the output of toString(DateTime) as input to toDateTime(String),
    /// because toDateTime(String) would ~never succeed on randomly generated strings.
    std::vector<ColumnWithTypeAndName> additional_random_values;

    /// Result of overload resolution.
    FunctionOverloadResolverPtr resolver;
    FunctionBasePtr resolved_function;
    ExecutableFunctionPtr executable_function;
    DataTypePtr result_type;

    /// Result of function execution.
    ColumnsWithTypeAndName valid_args; // rows of `args` on which the function didn't throw
    ColumnPtr result;

    /// Set by checkAndFixupColumn (stress-test path) if any executed column - the bulk result or
    /// any per-row result before it is merged - had a Decimal/DateTime64/Time64 scale diverging
    /// from its declared type. Read at the stash site to skip stashing such a producer's result.
    bool result_scale_divergent = false;

    /// Protects `operation`.
    /// Locked by watchdog thread when reading other threads' `operation` values (without mutating them).
    /// Correspondingly, must be locked by this thread when mutating `operation`, but not necessarily
    /// when reading it.
    std::mutex mutex;

    Operation operation;

    /// `QueryStatusPtr` of the iteration currently in flight. Published under
    /// `active_query_mutex` by the worker at the start of each iteration and cleared at
    /// the end. Read by the signal listener thread in `request_shutdown` to cancel the
    /// in-flight query without touching the worker's `Context` (which has no
    /// synchronization around `process_list_elem`).
    std::mutex active_query_mutex;
    QueryStatusPtr active_query_status TSA_GUARDED_BY(active_query_mutex);

    /// Call before mutating `operation`.
    [[nodiscard]] std::unique_lock<std::mutex> lockMutex()
    {
        if (got_sanitizer_error)
            logCurrentOperation();
        got_sanitizer_error = false;
        return std::unique_lock(mutex);
    }

    /// Randomize settings that affect function behavior to increase test coverage.
    void randomizeSettings() const
    {
        /// Only randomize occasionally to amortize the cost.
        if (thread_local_rng() % 10 != 0)
            return;

        /// Boolean settings to randomize.
        static constexpr std::array<std::string_view, 16> bool_settings = {{
            "decimal_check_overflow",
            "enable_extended_results_for_datetime_functions",
            "allow_nonconst_timezone_arguments",
            "use_legacy_to_time",
            "function_locate_has_mysql_compatible_argument_order",
            "function_concat_appends_elements_to_arrays_and_tuples",
            "allow_simdjson",
            "splitby_max_substrings_includes_remaining_string",
            "least_greatest_legacy_null_behavior",
            "cast_keep_nullable",
            "cast_ipv4_ipv6_default_on_conversion_error",
            "enable_named_columns_in_function_tuple",
            "function_json_value_return_type_allow_nullable",
            "function_json_value_return_type_allow_complex",
            "use_variant_as_common_type",
            "geo_distance_returns_float64_on_float64_arguments",
        }};

        for (auto setting : bool_settings)
            context->setSetting(setting, static_cast<UInt64>(thread_local_rng() % 2));

        /// UInt64 settings with a few values.
        context->setSetting("function_visible_width_behavior", static_cast<UInt64>(thread_local_rng() % 2));

        /// Enum settings (must be set as strings).
        static constexpr std::array<std::string_view, 3> date_time_overflow_behaviors = {{"ignore", "throw", "saturate"}};
        context->setSetting("date_time_overflow_behavior", String(date_time_overflow_behaviors[thread_local_rng() % 3]));
    }

    void run()
    {
        thread_status.emplace();
        chassert(current_thread == &*thread_status);
        context = makeContext();
        /// Per-iteration `max_execution_time`. Picked up by `ProcessList::insert` below and
        /// tracked by the `CancellationChecker` singleton; when it expires,
        /// `QueryStatus::is_killed` flips to true and `CurrentThread::isQueryCanceled()`
        /// starts returning true on this thread. An iteration whose wall-clock duration
        /// exceeds `options.iteration_too_slow_seconds` (no matter how it terminated:
        /// success, MLE, cancellation, etc.) is reported as `P_TIMEOUT_NOT_HONORED`. The
        /// remedy depends on the function: poll `CurrentThread::isQueryCanceled` between
        /// iterations, make the per-iteration work cheaper, or reject the offending input
        /// shape inside the function itself.
        context->setSetting("max_execution_time", options.iteration_timeout_seconds);
        thread_group = std::make_shared<ThreadGroup>(context, 0, [&] { logCurrentOperation(); });
        CurrentThread::attachToGroup(thread_group);

        function_stats.resize(testable_functions.size());
        for (size_t i = 0; i < function_stats.size(); ++i)
            function_stats[i].function_idx = i;
        current_stress_thread = this;
        auto current_stress_thread_guard = make_scope_guard([&]
        {
            chassert(current_stress_thread == this);
            current_stress_thread = nullptr;
        });

        while (!thread_should_stop.load(std::memory_order_relaxed))
        {
            collectAsanFakeStackGarbage();

            /// Pick random function, biased toward less-tested functions.
            /// Pick two random candidates and choose the one with fewer iterations.
            size_t a = thread_local_rng() % testable_functions.size();
            size_t b = thread_local_rng() % testable_functions.size();
            size_t function_idx = function_stats[a].get(S_OVERLOAD_ATTEMPTS) <= function_stats[b].get(S_OVERLOAD_ATTEMPTS) ? a : b;
            FunctionStats & stats = function_stats[function_idx];

            {
                auto lock = lockMutex();
                chassert(operation.step == Operation::Step::None);
                operation.iteration_start_time = std::chrono::steady_clock::now();
                operation.function_idx = function_idx;
                operation.step = Operation::Step::GeneratingArguments;
            }

            thread_status->memory_tracker.resetCounters(); // reset the peak
            thread_status->memory_tracker.setHardLimit(MEMORY_LIMIT_BYTES_PER_THREAD);
            thread_status->untracked_memory.store(0);

            randomizeSettings();

            /// Wire each iteration to its own `QueryStatus` / `ProcessListEntry` so the
            /// `CancellationChecker` enforces `max_execution_time` (set above), and publish
            /// the `QueryStatusPtr` under `active_query_mutex` so `request_shutdown` can
            /// call `cancelQuery` on it directly. We do not touch the worker's `Context`
            /// from the listener thread: `Context::process_list_elem` / `has_process_list_elem`
            /// are not synchronized, but `QueryStatus::cancelQuery` takes its own
            /// `cancel_mutex` so cross-thread cancellation through the `QueryStatusPtr` is
            /// safe.
            context->setCurrentQueryId(""); // generate a fresh random query id
            auto process_list_entry = context->getProcessList().insert(
                /*query_=*/"", /*normalized_query_hash=*/0, /*ast=*/nullptr, context,
                /*watch_start_nanoseconds=*/clock_gettime_ns(), /*is_internal=*/true);
            QueryStatusPtr query_status = process_list_entry->getQueryStatus();
            context->setProcessListElement(query_status);
            {
                std::lock_guard active_query_lock(active_query_mutex);
                active_query_status = query_status;
            }
            SCOPE_EXIT({
                {
                    std::lock_guard active_query_lock(active_query_mutex);
                    active_query_status.reset();
                }
                context->setProcessListElement(nullptr);
                process_list_entry.reset();
            });

            auto handle_unexpected_exception = [&]
            {
                String msg = fmt::format("{} {}", operation.describe(), getCurrentExceptionMessage(true));
                stats.reportProblem(P_UNEXPECTED_ERROR, msg);
            };

            try
            {
                if (tryGenerateRandomOverload() && executeFunction())
                {
                    stats.add(S_EXEC_ROW_OK, result->size());

                    try
                    {
                        checkFunctionExecutionResults();
                    }
                    catch (Exception & e)
                    {
                        if (isOuterGuardError(e.code()))
                            throw;

                        /// The validation infrastructure (sorting, Field comparisons,
                        /// monotonicity checks, row-by-row re-execution) can throw
                        /// various exceptions that are not bugs in the tested functions.
                        stats.reportProblem(P_VALIDATION_INFRASTRUCTURE, fmt::format("exception during validation: {} {}", operation.describe(), getCurrentExceptionMessage(false)));
                    }
                }
            }
            catch (Exception & e)
            {
                if (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
                {
                    stats.add(S_MEMORY_LIMIT_EXCEEDED, 1);
                }
                else if (e.code() == ErrorCodes::QUERY_WAS_CANCELLED || e.code() == ErrorCodes::TIMEOUT_EXCEEDED)
                {
                    /// The iteration's `QueryStatus::is_killed` was flipped either by the
                    /// `CancellationChecker` once `max_execution_time` expired (cancel
                    /// reason `TIMEOUT`, surfaces as `TIMEOUT_EXCEEDED`) or by
                    /// `request_shutdown` cancelling on shutdown (reason
                    /// `CANCELLED_BY_USER`, surfaces as `QUERY_WAS_CANCELLED`). Both are
                    /// guards we set up ourselves.
                    stats.add(S_QUERY_CANCELLED, 1);
                }
                else if (e.code() == ErrorCodes::LOGICAL_ERROR && e.message().contains("incorrect data types"))
                {
                    /// Known issue: some arithmetic functions (plus, minus, etc.) accept types in
                    /// getReturnTypeImpl but fail in executeImpl with LowCardinality arguments.
                    /// Treat as a late typecheck rather than a truly unexpected error.
                    stats.reportProblem(P_LATE_TYPECHECK, fmt::format("{} {}", operation.describe(), getCurrentExceptionMessage(false)));
                }
                else
                {
                    handle_unexpected_exception();
                }
            }
            catch (...) // Ok: handle_unexpected_exception logs all details
            {
                handle_unexpected_exception();
            }
            if (current_thread != &*thread_status)
            {
                LOG_FATAL(logger, "current_thread changed while {}", operation.describe());
                std::abort();
            }
            if (current_thread->getThreadGroup() != thread_group)
            {
                LOG_FATAL(logger, "ThreadGroup changed while {}", operation.describe());
                std::abort();
            }

            auto end_time = std::chrono::steady_clock::now();
            Int64 ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end_time - operation.iteration_start_time).count();
            stats.add(S_TIME_TOTAL_NS, ns);

            /// If the iteration ran longer than `iteration_too_slow_seconds`, the function
            /// ignored cancellation: either it never checks `CurrentThread::isQueryCanceled`
            /// or it kept running long after `QueryStatus::is_killed` was set. Independent
            /// of how the iteration terminated (success, MLE, cancelled, etc.).
            const Int64 too_slow_threshold_ns
                = static_cast<Int64>(options.iteration_too_slow_seconds * 1e9);
            if (ns >= too_slow_threshold_ns && !stats.hasProblem(P_TIMEOUT_NOT_HONORED))
                stats.reportProblem(P_TIMEOUT_NOT_HONORED,
                    fmt::format("iteration ran for {:.3}s: {}",
                                static_cast<double>(ns) / 1e9, operation.describe()));

            Int64 log_threshold_ns = 10'000'000'000L;
            if (ns >= log_threshold_ns && stats.get(S_TIME_MAX_NS) < log_threshold_ns)
            {
                {
                    auto lock = lockMutex();
                    /// Print all rows.
                    operation.step = std::min(operation.step, Operation::Step::ExecutingFunctionInBulk);
                }
                LOG_INFO(logger, "testing function took {:.3}s: {}", static_cast<double>(ns) / 1e9, operation.describe());
            }
            stats.max(S_TIME_MAX_NS, ns);

            Int64 memory_balance = thread_status->memory_tracker.get() + thread_status->untracked_memory.load();
            Int64 memory_peak = thread_status->memory_tracker.getPeak();

            stats.add(S_MEMORY_BALANCE, memory_balance);
            stats.max(S_MEMORY_PEAK, memory_peak);
            if (memory_balance != 0)
                stats.add(S_MEMORY_LEAKS, 1);

            executable_function.reset();
            resolved_function.reset();
            resolver.reset();
            valid_args.clear();
            result.reset();
            result_scale_divergent = false;

            {
                auto lock = lockMutex();
                operation = Operation();
            }
        }

        /// We mutate `context->setCurrentQueryId()` per iteration but never refresh
        /// `ThreadStatus::query_id`, so detach before destroying `thread_status` to
        /// keep the destructor's id-vs-context invariant happy.
        CurrentThread::detachFromGroupIfNotDetached();
        thread_status.reset(); // must be done from this thread

        {
            auto lock = lockMutex();
            chassert(operation.step == Operation::Step::None);
            thread_stopped = true;
        }
        thread_stop_cv.notify_all();
    }

    void logCurrentOperation() const
    {
        LOG_ERROR(logger, "(while {})", operation.describe());
    }

    FunctionOverloadResolverPtr getOverloadResolver(const FunctionInfo & function_info) const
    {
        if (function_info.overload_resolver)
            return function_info.overload_resolver;
        return FunctionFactory::instance().get(function_info.name, context);
    }

    bool tryGenerateRandomOverload()
    {
        const FunctionInfo & function_info = testable_functions[operation.function_idx];
        FunctionStats & stats = function_stats[operation.function_idx];
        resolver = getOverloadResolver(function_info);
        size_t num_args = resolver->isVariadic() ? generateRandomNumberOfArgs() : resolver->getNumberOfArguments();
        ColumnNumbers always_const_args = resolver->getArgumentsThatAreAlwaysConstant();
        ColumnsWithTypeAndName args;
        for (size_t i = 0; i < num_args; ++i)
        {
            bool always_const = std::find(always_const_args.begin(), always_const_args.end(), i) != always_const_args.end();
            ArgConstraints constraints;
            for (const auto & [idx, c] : function_info.hard_constraints)
                if (idx == i)
                    constraints = c;
            args.push_back(pickRandomArg(constraints, always_const));
        }

        stats.add(S_OVERLOAD_ATTEMPTS, 1);

        {
            auto lock = lockMutex();
            operation.step = Operation::Step::ResolvingOverload;
            operation.args = args;
        }

        ColumnsWithTypeAndName args_without_non_const_columns = operation.args;
        for (auto & arg : args_without_non_const_columns)
        {
            if (!arg.column->isConst())
                arg.column.reset();
        }

        try
        {
            resolved_function = resolver->build(args_without_non_const_columns);
        }
        catch (Exception & e)
        {
            if (isOuterGuardError(e.code()))
                throw;

            return false;
        }

        if (resolved_function->isDeterministic() && !resolved_function->isDeterministicInScopeOfQuery())
            throw Exception(ErrorCodes::INCORRECT_DATA, "isDeterministic is true, but isDeterministicInScopeOfQuery is false");
        if (resolver->isDeterministic() && !resolved_function->isDeterministic())
            throw Exception(ErrorCodes::INCORRECT_DATA, "isDeterministic is true for IFunctionOverloadResolver but not for IFunctionBase");
        if (resolver->isDeterministicInScopeOfQuery() && !resolved_function->isDeterministicInScopeOfQuery())
            throw Exception(ErrorCodes::INCORRECT_DATA, "isDeterministicInScopeOfQuery is true for IFunctionOverloadResolver but not for IFunctionBase");

        try
        {
            executable_function = resolved_function->prepare(args_without_non_const_columns);
        }
        catch (Exception & e)
        {
            if (isOuterGuardError(e.code()))
                throw;
            if (!functions_with_checks_in_prepare.contains(function_info.name))
                stats.reportProblem(P_EXCEPTION_IN_PREPARE, fmt::format("{} exception: {}", operation.describe(), getCurrentExceptionMessage(true)));
            return false;
        }

        result_type = resolved_function->getResultType();
        stats.add(S_OVERLOAD_OK, 1);

        return true;
    }

    /// Random type and a column with plenty of random values of that type.
    ColumnWithTypeAndName generateRandomTypeAndColumn(const ArgConstraints & constraints)
    {
        ColumnWithTypeAndName res;
        res.name = fmt::format("c{}", thread_local_rng());

        /// Generate simple types more often because most functions don't support complex types.
        bool allow_complex_types = thread_local_rng() % 2 == 0;
        String type_name = FunctionGenerateRandomStructure::generateRandomDataType(thread_local_rng, /*allow_suspicious_lc_types=*/ true, allow_complex_types);
        /// `generateRandomStructure` does not know this type.
        if (type_name == "Float32" && thread_local_rng() % 2 == 0)
            type_name = "BFloat16";
        res.type = DataTypeFactory::instance().get(type_name);

        res.column = fillColumnWithRandomData(res.type, options.rows_per_batch, /*max_array_length=*/ 4, /*max_string_length=*/ 80, thread_local_rng, /*fuzzy=*/ true);

        if (constraints.integer_at_most.has_value())
        {
            /// res = if(abs(res) > limit, 0, res)
            /// abs() is applied so that large negative values are clamped too: a large negative value is
            /// just as dangerous as a large positive one (e.g. a large negative arrayResize size pads the
            /// array from the front), and the one-sided `res > limit` check would let it through.
            /// (0 instead of limit or random just because it's less code)
            /// (why not use min2? because it always returns Float64)

            ColumnWithTypeAndName mask;
            try
            {
                /// comparand = abs(res)
                auto abs_func = FunctionFactory::instance().get("abs", context)->build({res});
                ColumnWithTypeAndName comparand;
                comparand.type = abs_func->getResultType();
                comparand.column = abs_func->execute({res}, comparand.type, options.rows_per_batch, false);
                comparand.name = "abs";

                /// mask = greater(abs(res), limit)
                ColumnsWithTypeAndName args {comparand};
                args.emplace_back(ColumnConst::create(ColumnUInt64::create(1, *constraints.integer_at_most), options.rows_per_batch), make_intrusive<DataTypeUInt64>(), "limit");
                auto func = FunctionFactory::instance().get("greater", context)->build(args);
                mask.type = func->getResultType();
                mask.column = func->execute(args, mask.type, options.rows_per_batch, false);
                mask.name = "mask";
            }
            catch (Exception & e)
            {
                if (isOuterGuardError(e.code()))
                    throw;
                /// Presumably the type is not numeric, leave the column as is.
                chassert(!mask.column);
            }

            if (mask.column)
            {
                /// res = if(mask, 0, res)
                ColumnsWithTypeAndName args = {
                    mask,
                    ColumnWithTypeAndName(res.type->createColumnConstWithDefaultValue(options.rows_per_batch), res.type, "zero"),
                    res};
                auto func = FunctionFactory::instance().get("if", context)->build(args);
                auto new_type = func->getResultType();
                auto new_column = func->execute(args, new_type, options.rows_per_batch, false);

                /// if(..., LowCardinality(T), LowCardinality(T)) returns T.
                /// In all other cases if(..., U, U) should return U.
                if (!new_type->equals(*res.type))
                {
                    bool ok = false;
                    if (const auto * lc = typeid_cast<const DataTypeLowCardinality *>(res.type.get()))
                    {
                        if (lc->getDictionaryType()->equals(*new_type))
                        {
                            new_type = make_intrusive<DataTypeLowCardinality>(new_type);
                            auto lc_col = new_type->createColumn();
                            assert_cast<ColumnLowCardinality &>(*lc_col).insertRangeFromFullColumn(*new_column, 0, new_column->size());
                            new_column = std::move(lc_col);
                            ok = true;
                        }
                    }
                    if (!ok)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "unexpected return type from if({}, {}, {}): {}", args[0].type->getName(), args[1].type->getName(), args[2].type->getName(), new_type->getName());
                }

                res.column = new_column;
                res.type = new_type;
            }
        }

        if (res.column)
            checkAndFixupColumn(res.column, res.type.get(), options.rows_per_batch, nullptr);

        return res;
    }

    /// Random type and maybe constant value.
    ColumnWithTypeAndName pickRandomArg(const ArgConstraints & constraints, bool always_const)
    {
        ColumnWithTypeAndName res;
        if (constraints.isUnconstrained() && !additional_random_values.empty() && thread_local_rng() % 8 == 0)
        {
            res = additional_random_values[thread_local_rng() % additional_random_values.size()];
        }
        else
        {
            /// Cache generated types and values for speed. (I didn't check whether this helps.)
            auto & candidates = random_values[constraints];
            if (candidates.size() < 128)
                candidates.push_back(generateRandomTypeAndColumn(constraints));
            auto & candidate_ref = candidates[thread_local_rng() % candidates.size()];
            /// Sometimes update cached values with freshly generated ones.
            if (thread_local_rng() % 16 == 0)
                candidate_ref = generateRandomTypeAndColumn(constraints);
            res = candidate_ref;
        }

        if (always_const || thread_local_rng() % 2 == 0)
        {
            /// Const value.
            auto new_col = res.column->cloneEmpty();
            new_col->insertFrom(*res.column, thread_local_rng() % res.column->size());
            res.column = ColumnConst::create(std::move(new_col), options.rows_per_batch);
        }
        return res;
    }

    void checkAndFixupColumn(ColumnPtr & column, const IDataType * data_type, size_t expected_rows, FunctionStats * stats)
    {
        if (!column)
            throw Exception(ErrorCodes::INCORRECT_DATA, "function returned nullptr column");
        if (column->size() != expected_rows)
            throw Exception(ErrorCodes::INCORRECT_DATA, "function returned unexpected number of rows: {} instead of {}", column->size(), expected_rows);
        if (!columnMatchesType(*column, *data_type))
            throw Exception(ErrorCodes::INCORRECT_DATA, "function returned column of unexpected type: {} instead of {}", column->getName(), data_type->getName());

        /// On the stress-test path (stats != nullptr), also detect a Decimal/DateTime64/Time64
        /// scale that diverges from the declared type. getDataType() is scale-blind, so such a
        /// column passes the check above; reusing it as another function's argument surfaces as a
        /// misattributed LOGICAL_ERROR in an innocent consumer (arrayPushBack -> writeSlice, #108517).
        /// This runs on both the bulk result and every per-row result before it is merged, so a
        /// per-row divergence (row0 scale 3, row1 scale 7) is caught before insertRangeFrom (a raw
        /// memcpy that does not rescale) hides it inside a merged column that matches the declared
        /// scale. Attribute to the producing function and remember so the stash site skips it.
        if (stats && !columnMatchesType(*column, *data_type, /*strict_decimal_scale=*/ true))
        {
            result_scale_divergent = true;
            stats->reportProblem(P_SCALE_DIVERGENT_RESULT, fmt::format(
                "function returned {} with a scale that diverges from its declared type; {}",
                column->getName(), operation.describe()));
        }

        auto apply = [&](IColumn & col)
        {
            if (auto * nullable = typeid_cast<ColumnNullable *>(&col))
            {
                const auto & null_map = nullable->getNullMapData();
                const auto & nested = nullable->getNestedColumn();
                if (!typeid_cast<const ColumnNothing *>(&nested))
                {
                    MutableColumnPtr fixed_nested;
                    for (size_t i = 0; i < null_map.size(); ++i)
                    {
                        /// Note: this is incorrect (?) for nullable enums, where the IColumn's
                        /// "default" value (0) is different from the IDataType's "default" value
                        /// (first enumerand) and may not be a valid enum value.
                        if (null_map[i] && !isDefaultOrDummyAt(nested, i))
                        {
                            if (stats)
                                stats->add(S_NONDEFAULT_NULL, 1);

                            if (options.avoid_nondefault_null)
                            {
                                if (!fixed_nested)
                                {
                                    fixed_nested = nested.cloneEmpty();
                                }
                                if (i > fixed_nested->size())
                                    fixed_nested->insertRangeFrom(nested, fixed_nested->size(), i - fixed_nested->size());
                                fixed_nested->insertDefault();
                            }
                        }
                    }
                    if (fixed_nested)
                    {
                        fixed_nested->insertRangeFrom(nested, fixed_nested->size(), null_map.size() - fixed_nested->size());
                        nullable->getNestedColumnPtr() = std::move(fixed_nested);
                    }
                }
            }
        };
        MutableColumnPtr mutable_column = IColumn::mutate(std::move(column));
        apply(*mutable_column);
        mutable_column->forEachMutableSubcolumnRecursively([&](IColumn & col) { apply(col); });
        column = std::move(mutable_column);
    }

    /// Run function on multiple rows together and separately. Sometimes run it multiple times,
    /// sometimes with different constness of args. Check determinism across such repeated runs.
    /// If the function succeeded on one or more rows, leaves the inputs and outputs for those rows
    /// in `valid_args` and `result` and returns true.
    bool executeFunction()
    {
        const FunctionInfo & function_info = testable_functions[operation.function_idx];
        FunctionStats & stats = function_stats[operation.function_idx];
        bool is_deterministic = resolved_function->isDeterministic();

        stats.add(S_EXEC_ROW_ATTEMPTS, options.rows_per_batch);

        /// Try to execute on all rows at once.

        {
            auto lock = lockMutex();
            operation.step = Operation::Step::ExecutingFunctionInBulk;
        }

        std::exception_ptr bulk_exception;
        chassert(!result && valid_args.empty());
        try
        {
            result = executable_function->execute(operation.args, result_type, options.rows_per_batch, /*dry_run=*/ false);
        }
        catch (Exception & e)
        {
            if (isOuterGuardError(e.code()))
                throw;
            bulk_exception = std::current_exception();
        }
        catch (...)
        {
            bulk_exception = std::current_exception();
        }

        if (!bulk_exception)
            checkAndFixupColumn(result, result_type.get(), options.rows_per_batch, &stats);

        /// If bulk run succeeded, sometimes still proceed to single-row runs to check that the outputs match.
        if (!bulk_exception && thread_local_rng() % 16 != 0)
        {
            valid_args = operation.args;
            return true;
        }

        /// Execute on each row separately.

        MutableColumns mutable_valid_args;
        MutableColumnPtr mutable_result;
        std::optional<size_t> any_failed_row;
        for (size_t row_idx = 0; row_idx < options.rows_per_batch; ++row_idx)
        {
            {
                auto lock = lockMutex();
                operation.step = Operation::Step::ExecutingFunctionOnOneRow;
                operation.cur_row_idx = row_idx;
            }

            ColumnsWithTypeAndName row_args = operation.args;
            for (auto & arg : row_args)
            {
                auto new_col = arg.column->cloneEmpty();
                new_col->insertRangeFrom(*arg.column, row_idx, 1);
                arg.column = std::move(new_col);
            }
            ColumnPtr row_result;
            try
            {
                row_result = executable_function->execute(row_args, result_type, /*input_rows_count=*/ 1, /*dry_run=*/ false);
            }
            catch (Exception & e)
            {
                if (isOuterGuardError(e.code()))
                    throw;

                if (late_typecheck_errors.contains(e.code()) && !isAnyArgumentDynamicallyTyped(row_args) && !stats.hasProblem(P_LATE_TYPECHECK))
                    stats.reportProblem(P_LATE_TYPECHECK, fmt::format("{}: {}", operation.describe(), getCurrentExceptionMessage(true)));

                if (!bulk_exception)
                    stats.reportProblem(P_BULK_SUCCESS_BUT_ROW_ERROR, fmt::format("single-row query: {} multi-row query: {}; exception: {}", operation.describe(), operation.describe(true), getCurrentExceptionMessage(true)));

                /// `Nothing` has no values, so an exception for a row of this type does not break the property.
                if (!operation.args.empty() && !isNothing(operation.args[0].type)
                    && isSameTypeWithTimeZones(*result_type, *operation.args[0].type))
                {
                    if (resolved_function->isIdempotent(operation.args))
                        stats.reportProblem(P_BROKEN_IDEMPOTENCE, fmt::format("{} exception: {}", operation.describe(), getCurrentExceptionMessage(true)));
                    if (resolved_function->isInvolution(operation.args))
                        stats.reportProblem(P_BROKEN_INVOLUTION, fmt::format("{} exception: {}", operation.describe(), getCurrentExceptionMessage(true)));
                }

                any_failed_row = row_idx;
                continue;
            }

            checkAndFixupColumn(row_result, result_type.get(), 1, &stats);

            /// Check that the value from single-row run matches the value from multi-row run.
            if (resolved_function->isDeterministicInScopeOfQuery() && !bulk_exception)
            {
                /// Inconvenience: constness of the result might depend on the input values or number of rows.
                /// This is unusual, and this test currently reports it by default, but probably
                /// doesn't cause actual problems.
                ///
                /// Result can even be const in the bulk run and non-const in the single-row run:
                ///   select dumpColumnStructure(less(toFixedString('S', 1), materialize(cast(if(number=0,null,0) as Nullable(Enum16('a'=0)))))) from numbers(2);
                /// says const, but if you change numbers(2) to numbers(1) it becomes non-const.
                int compare_result = 1;
                if (result->isConst() != row_result->isConst())
                {
                    stats.reportProblem(P_DATA_DEPENDENT_CONST, fmt::format("{}", operation.describe()));

                    ColumnPtr left_column = result;
                    size_t left_idx = row_idx;
                    if (const ColumnConst * c = typeid_cast<const ColumnConst *>(left_column.get()))
                    {
                        left_column = c->getDataColumnPtr();
                        left_idx = 0;
                    }
                    compare_result = left_column->compareAt(left_idx, 0, *row_result->convertToFullColumnIfConst(), /*nan_direction_hint=*/ -1);
                }
                else
                {
                    compare_result = result->compareAt(row_idx, 0, *row_result, /*nan_direction_hint=*/ -1);
                }

                if (compare_result != 0)
                    stats.reportProblem(P_BROKEN_DETERMINISM, fmt::format("different result when executed on one row vs multiple rows: {} vs {}; single-row query: {} multi-row query (error in row {}): {}", valueToString(result_type, row_result, 0), valueToString(result_type, result, row_idx), operation.describe(), row_idx + 1, operation.describe(true)));
            }

            /// Sometimes re-run the function, possibly making more of the args const and
            /// re-resolving overload. Check that return type doesn't change and no exception is thrown
            /// (even for nondeterministic functions we expect this level of determinism).
            /// If the function is deterministic, additionally check that the return value matches.
            if (thread_local_rng() % 32 == 0)
            {
                {
                    auto lock = lockMutex();
                    operation.step = Operation::Step::ReExecutingFunctionOnOneRow;
                    operation.args_became_const.clear();
                }

                bool can_change_constness = !functions_with_const_dependent_semantics.contains(function_info.name);
                std::vector<size_t> args_became_const;

                ColumnsWithTypeAndName new_args = row_args;
                ColumnsWithTypeAndName new_args_without_non_const_columns;
                for (size_t idx = 0; idx < new_args.size(); ++idx)
                {
                    auto & arg = new_args[idx];

                    if (can_change_constness && !arg.column->isConst() && thread_local_rng() % 2 == 0)
                    {
                        arg.column = ColumnConst::create(arg.column, 1);
                        args_became_const.push_back(idx);
                    }

                    auto arg_without_non_const_column = arg;
                    if (!arg.column->isConst())
                        arg_without_non_const_column.column.reset();
                    new_args_without_non_const_columns.push_back(std::move(arg_without_non_const_column));
                }

                if (!args_became_const.empty())
                {
                    auto lock = lockMutex();
                    operation.args_became_const = args_became_const;
                }

                /// Changing arg constness may change result type to LowCardinality, e.g. if one arg
                /// is low-cardinality and all other args became const.
                auto unwrap_type = [](DataTypePtr type) -> DataTypePtr
                {
                    if (const DataTypeLowCardinality * lc = typeid_cast<const DataTypeLowCardinality *>(type.get()))
                        type = lc->getDictionaryType();
                    return type;
                };
                auto unwrap_column = [](const ColumnPtr & column) -> ColumnPtr
                {
                    return column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality();
                };

                ExecutableFunctionPtr new_executable_function;
                ColumnPtr new_result;

                try
                {
                    auto new_resolver = getOverloadResolver(function_info);
                    auto new_resolved_function = new_resolver->build(new_args_without_non_const_columns);
                    auto new_result_type = new_resolved_function->getResultType();

                    if (is_deterministic && !unwrap_type(new_result_type)->equals(*unwrap_type(result_type)))
                        stats.reportProblem(P_BROKEN_DETERMINISM, fmt::format("result type changed: {} to {}; while {}", result_type->getName(), new_result_type->getName(), operation.describe()));

                    new_executable_function = new_resolved_function->prepare(new_args_without_non_const_columns);
                    new_result = new_executable_function->execute(new_args, result_type, /*input_rows_count=*/ 1, /*dry_run=*/ false);
                }
                catch (Exception & e)
                {
                    if (isOuterGuardError(e.code()))
                        throw;

                    /// Known quirk: when useDefaultImplementationForNulls() and
                    /// useDefaultImplementationForConstants() are both true,
                    ///   f(const null, non-const)
                    /// doesn't run the underlying function (just returns const null), but
                    ///   f(const null, const)
                    /// runs the underlying function (then returns const null anyway).
                    /// Combined with the quirk where lots of functions do typechecking at execution
                    /// time, this means that making args const can make the function fail.
                    /// Ignore this for now.
                    bool ok = false;
                    if (new_executable_function &&
                        new_executable_function->useDefaultImplementationForConstants() &&
                        new_executable_function->useDefaultImplementationForNulls() &&
                        late_typecheck_errors.contains(e.code()))
                        ok = true;

                    if (!ok && !args_became_const.empty())
                    {
                        stats.reportProblem(P_CONST_DEPENDENT_CHECKS, fmt::format("{}", operation.describe()));
                        ok = true;
                    }

                    if (!ok)
                        throw;
                }

                if (new_result && is_deterministic && unwrap_column(new_result)->compareAt(0, 0, *unwrap_column(row_result), /*nan_direction_hint=*/ -1) != 0)
                {
                    bool ignore = !args_became_const.empty() && isStringEnumComparisonQuirk(function_info.name, new_args);
                    if (!ignore)
                        stats.reportProblem(P_BROKEN_DETERMINISM, fmt::format("different result on the same input: {} vs {}; while {}",
                            valueToString(unwrap_type(result_type), unwrap_column(row_result), 0),
                            valueToString(unwrap_type(result_type), unwrap_column(new_result), 0), operation.describe()));
                }
            }

            /// Avoid insertRangeFrom between columns of different constness (if the function is
            /// being weird and returning different constness for different rows).
            row_result = row_result->convertToFullIfWrapped();
            if (!mutable_result)
            {
                chassert(mutable_valid_args.empty());
                for (auto & arg : row_args)
                    mutable_valid_args.push_back(IColumn::mutate(std::move(arg.column)));
                mutable_result = IColumn::mutate(std::move(row_result));
            }
            else
            {
                chassert(mutable_valid_args.size() == row_args.size());
                for (size_t i = 0; i < row_args.size(); ++i)
                    mutable_valid_args[i]->insertRangeFrom(*row_args[i].column, 0, 1);
                mutable_result->insertRangeFrom(*row_result, 0, 1);
            }
        }
        chassert(any_failed_row.has_value() == (!mutable_result || mutable_result->size() != options.rows_per_batch));

        if (bulk_exception && !any_failed_row.has_value())
        {
            {
                auto lock = lockMutex();
                operation.step = Operation::Step::ExecutingFunctionInBulk;
            }
            String message;
            try
            {
                std::rethrow_exception(bulk_exception);
            }
            catch (Exception &)
            {
                message = fmt::format("{} exception: {}", operation.describe(), getCurrentExceptionMessage(true));
            }
            if (isAnyArgumentNullable(operation.args))
                stats.reportProblem(P_BROKEN_NULLABLE_INPUT, message);
            else
                stats.reportProblem(P_BULK_ERROR_BUT_ROW_SUCCESS, message);
        }

        if (mutable_result)
        {
            chassert(!mutable_result->empty());
            valid_args = operation.args;
            for (size_t i = 0; i < valid_args.size(); ++i)
                valid_args[i].column = std::move(mutable_valid_args[i]);
            result = std::move(mutable_result);

            return true;
        }
        else
        {
            return false;
        }
    }

    static void getPermutationToSortColumn(const DataTypePtr & type, const ColumnPtr & col, IColumnPermutation & perm, EqualRanges & equal_ranges, FunctionStats & stats, const Operation & operation)
    {
        perm.resize(col->size());
        iota(perm.data(), perm.size(), size_t{0});
        EqualRanges nontrivial_equal_ranges {{0, col->size()}};
        col->updatePermutation(
            IColumn::PermutationSortDirection::Ascending, IColumn::PermutationSortStability::Unstable,
            /*limit=*/ 0, /*nan_direction_hint=*/ -1, perm, nontrivial_equal_ranges);
        std::sort(nontrivial_equal_ranges.begin(), nontrivial_equal_ranges.end(), [](const auto & a, const auto & b) { return a.from < b.from; });

        /// updatePermutation omits single-element ranges. Let's add them back for convenience.
        equal_ranges.clear();
        size_t prev = 0;
        for (const auto & range : nontrivial_equal_ranges)
        {
            chassert(range.from >= prev);
            chassert(range.to > range.from + 1);
            for (size_t i = prev; i < range.from; ++i)
                equal_ranges.emplace_back(i, i + 1);
            equal_ranges.push_back(range);
            prev = range.to;
        }
        chassert(prev <= col->size());
        for (size_t i = prev; i < col->size(); ++i)
            equal_ranges.emplace_back(i, i + 1);

        for (const auto & range : equal_ranges)
        {
            for (size_t row = range.from; row + 1 < range.to; ++row)
            {
                int cmp = col->compareAt(perm[row], perm[row + 1], *col, /*nan_direction_hint=*/ -1);
                if (cmp != 0)
                    stats.reportProblem(P_UNEXPECTED_ERROR, fmt::format("updatePermutation said {} == {}, but compareAt said first {} second; {}", valueToString(type, col, perm[row]), valueToString(type, col, perm[row] + 1), cmp < 0 ? "<" : ">", operation.describe()));
            }
            if (range.to < col->size())
            {
                size_t row = range.to - 1;
                int cmp = col->compareAt(perm[row], perm[row + 1], *col, /*nan_direction_hint=*/ -1);
                if (cmp >= 0)
                    stats.reportProblem(P_UNEXPECTED_ERROR, fmt::format("updatePermutation said {} < {}, but compareAt said first {} second; {}", valueToString(type, col, perm[row]), valueToString(type, col, perm[row + 1]), cmp == 0 ? "==" : ">", operation.describe()));
            }
        }
    }

    /// Checks `isIdempotent`, `isInvolution` and `getPossibleResults` by a second call with `result` as the first argument.
    void checkSecondCall(FunctionStats & stats)
    {
        const bool idempotent = resolved_function->isIdempotent(valid_args);
        const bool involution = resolved_function->isInvolution(valid_args);
        if (!idempotent && !involution)
            return;

        const size_t num_rows = result->size();
        Operation second_operation = operation;
        auto & second_args = second_operation.args;
        /// The result type can depend on which of the arguments are constant, so keep it as in the first call.
        second_args[0].column = result->convertToFullColumnIfConst();
        if (valid_args[0].column->isConst())
            second_args[0].column = ColumnConst::create(second_args[0].column->cut(0, 1), num_rows);
        second_args[0].type = result_type;

        const auto report = [&](Problem problem, size_t row, const String & error)
        {
            stats.reportProblem(problem, fmt::format("{}; SELECT {}; SELECT {};", error, operation.formatFunctionCall(row), second_operation.formatFunctionCall(row)));
        };

        if (idempotent)
        {
            if (const auto possible_results = resolved_function->getPossibleResults(second_args, num_rows))
            {
                for (size_t row = 0; row < num_rows; ++row)
                {
                    if (!possible_results->getBool(row))
                    {
                        report(P_BROKEN_IDEMPOTENCE, row, "getPossibleResults says that the result is not possible");
                        break;
                    }
                }
            }
        }

        const bool check_idempotence = idempotent && !isInexactRounding(resolved_function->getName(), valid_args);
        if (!check_idempotence && !involution)
            return;

        DataTypePtr second_type;
        ColumnPtr second_result;
        try
        {
            auto args_without_non_const_columns = second_args;
            for (auto & arg : args_without_non_const_columns)
                if (!arg.column->isConst())
                    arg.column.reset();

            const auto second_function = getOverloadResolver(testable_functions[operation.function_idx])->build(args_without_non_const_columns);
            second_type = second_function->getResultType();
            second_result = second_function->prepare(args_without_non_const_columns)->execute(second_args, second_type, num_rows, /*dry_run=*/ false);
        }
        catch (Exception & e)
        {
            if (isOuterGuardError(e.code()))
                throw;
            report(involution ? P_BROKEN_INVOLUTION : P_BROKEN_IDEMPOTENCE, 0, fmt::format("the second call failed: {}", getCurrentExceptionMessage(true)));
            return;
        }

        second_result = second_result->convertToFullColumnIfConst();
        const auto check = [&](Problem problem, const DataTypePtr & expected_type, const ColumnPtr & expected)
        {
            if (!isSameTypeWithTimeZones(*second_type, *expected_type))
            {
                report(problem, 0, fmt::format("the second call returned the type {} instead of {}", second_type->getName(), expected_type->getName()));
                return;
            }

            const auto full_expected = expected->convertToFullColumnIfConst();
            for (size_t row = 0; row < num_rows; ++row)
            {
                const auto value = valueToString(second_type, second_result, row);
                const auto expected_value = valueToString(expected_type, full_expected, row);
                /// `compareAt` does not distinguish `0.` and `-0.`, but the text does.
                if (value != expected_value || second_result->compareAt(row, row, *full_expected, /*nan_direction_hint=*/ -1) != 0)
                {
                    report(problem, row, fmt::format("the second call returned {} instead of {}", value, expected_value));
                    return;
                }
            }
        };

        if (check_idempotence)
            check(P_BROKEN_IDEMPOTENCE, result_type, result);
        if (involution)
            check(P_BROKEN_INVOLUTION, valid_args[0].type, valid_args[0].column);
    }

    void checkFunctionExecutionResults()
    {
        {
            auto lock = lockMutex();
            /// For formatFunctionCall.
            operation.args = valid_args;
            operation.step = Operation::Step::ExecutingFunctionInBulk;
            operation.cur_row_idx = 0;
        }
        FunctionStats & stats = function_stats[operation.function_idx];

        /// A Decimal/DateTime64/Time64 column whose scale diverges from its declared type is
        /// structurally inconsistent (getDataType() is scale-blind, so it passes checkAndFixupColumn's
        /// type check). Reusing it as another function's argument surfaces as a misattributed
        /// LOGICAL_ERROR in an innocent consumer such as arrayPushBack -> writeSlice (issue #108517).
        /// result_scale_divergent was set by checkAndFixupColumn on the bulk result and on every
        /// per-row result before merging, so a per-row divergence is caught even though the merged
        /// column may end up matching the declared scale. Never stash such a producer's result. This
        /// is the complete cut of the propagation path: generated random arguments are always
        /// scale-consistent (built via type->createColumn()), so additional_random_values is the only
        /// place a divergent column can enter as an argument.
        ///
        /// Maybe add result to additional_random_values.
        if (!result_scale_divergent && thread_local_rng() % 8 == 0 && result->byteSize() < (16ul << 10))
        {
            ColumnPtr column = result;
            if (column->size() != options.rows_per_batch)
            {
                /// Repeat some values to get to the standard number of rows.
                chassert(!column->empty());
                chassert(column->size() < options.rows_per_batch);
                auto indices_col = ColumnUInt64::create(options.rows_per_batch);
                auto & indices = indices_col->getData();
                for (size_t i = 0; i < options.rows_per_batch; ++i)
                    indices[i] = i < column->size() ? i : thread_local_rng() % column->size();
                column = column->index(*indices_col, 0);
                chassert(column->size() == options.rows_per_batch);
            }
            ColumnWithTypeAndName c(column, result_type, fmt::format("c{}", thread_local_rng()));
            if (additional_random_values.size() < 128)
                additional_random_values.push_back(std::move(c));
            else
                additional_random_values[thread_local_rng() % additional_random_values.size()] = std::move(c);
        }

        bool injective = resolved_function->isInjective(valid_args);
        bool resolver_injective = resolver->isInjective(valid_args);
        if (resolver_injective != injective)
        {
            /// Skip isInjective mismatch for Dynamic/Variant/Object types: the adaptors intentionally
            /// return false (conservative) because injectivity of the underlying function does not hold
            /// on the mixed-type domain, and the resolver lacks full type information before build().
            /// A result type admitting at most one value is skipped for the same reason: it is known
            /// only after build(), so the resolver can still claim what the built function declines.
            /// So is a built function declining over an argument that can be NULL: the default implementation
            /// for NULLs maps such rows to NULL or to `f(default)`, which only the built function sees.
            bool built_declines_over_null = resolver_injective && !injective
                && std::ranges::any_of(valid_args, [](const auto & arg) { return isNullableOrLowCardinalityNullable(arg.type); });
            if (!isAnyArgumentDynamicallyTyped(valid_args) && !isNothing(removeNullable(result_type)) && !built_declines_over_null)
            {
                stats.reportProblem(P_UNEXPECTED_ERROR, fmt::format("isInjective mismatch between IFunctionOverloadResolver ({}) and IFunctionBase ({}); {}", resolver_injective, injective, operation.describe()));
            }
        }

        checkSecondCall(stats);

        bool has_monotonicity = resolved_function->hasInformationAboutMonotonicity();

        if (injective && !result_type->isComparableForEquality())
            stats.reportProblem(P_UNEXPECTED_ERROR, fmt::format("function says it's injective, but its return type is not comparable for equality; {}", operation.describe()));
        if (has_monotonicity && !result_type->isComparable())
            stats.reportProblem(P_UNEXPECTED_ERROR, fmt::format("function says it has monotonicity, but its return type is not comparable", operation.describe()));
        for (const auto & arg : valid_args)
        {
            if (arg.column->isConst())
                continue;
            if (injective && !arg.type->isComparableForEquality())
                stats.reportProblem(P_UNEXPECTED_ERROR, fmt::format("function says it's injective, but its argument type is not comparable for equality", operation.describe()));
            if (has_monotonicity && !arg.type->isComparable())
                stats.reportProblem(P_UNEXPECTED_ERROR, fmt::format("function says it has monotonicity, but its argument type is not comparable", operation.describe()));
        }

        if (injective && !stats.hasProblem(P_BROKEN_INJECTIVITY))
        {
            /// In principle, the result of injective function could be comparable only for equality,
            /// and we wouldn't be able to sort here.
            /// But thankfully ordered comparison is implemented for all relevant types, and we can always sort.
            IColumnPermutation perm;
            EqualRanges equal_ranges;
            getPermutationToSortColumn(result_type, result, perm, equal_ranges, stats, operation);
            for (const auto & range : equal_ranges)
            {
                for (size_t row = range.from; row + 1 < range.to; ++row)
                {
                    for (const auto & arg : valid_args)
                    {
                        if (!arg.column->isConst() && arg.column->compareAt(perm[row], perm[row + 1], *arg.column, /*nan_direction_hint=*/ -1) != 0)
                        {
                            stats.reportProblem(P_BROKEN_INJECTIVITY, fmt::format("return value {} on different inputs: SELECT {}, {};", valueToString(result_type, result, perm[row]), operation.formatFunctionCall(perm[row]), operation.formatFunctionCall(perm[row + 1])));
                            break;
                        }
                    }
                }
            }
        }

        size_t num_rows = result->size();
        bool result_type_has_nan_or_incomparable = typeCanHaveNanOrIncomparableFields(result_type);
        if (has_monotonicity && num_rows > 1)
        {
            size_t num_nonconst_args = 0;
            size_t nonconst_arg_idx = 0;
            for (size_t i = 0; i < valid_args.size(); ++i)
            {
                if (!valid_args[i].column->isConst())
                {
                    ++num_nonconst_args;
                    nonconst_arg_idx = i;
                }
            }
            bool is_always_monotonic = false;
            if (num_nonconst_args == 1)
            {
                auto arg = valid_args[nonconst_arg_idx];
                IColumnPermutation perm;
                EqualRanges equal_ranges;
                getPermutationToSortColumn(arg.type, arg.column, perm, equal_ranges, stats, operation);
                for (int attempt = 0; attempt < 10; ++attempt)
                {
                    /// Pick a random pair of distinct row indices.
                    size_t start = thread_local_rng() % (num_rows - 1);
                    size_t end = thread_local_rng() % (num_rows - 1);
                    if (end < start)
                        std::swap(start, end);
                    ++end;

                    bool left_infinite = start == 0;
                    bool right_infinite = end + 1 == num_rows;
                    Field start_field = left_infinite ? Field(NEGATIVE_INFINITY) : (*arg.column)[perm[start]];
                    Field end_field = right_infinite ? Field(POSITIVE_INFINITY) : (*arg.column)[perm[end]];
                    IFunctionBase::Monotonicity mono = resolved_function->getMonotonicityForRange(*arg.type, start_field, end_field);
                    is_always_monotonic |= mono.is_always_monotonic;
                    if (is_always_monotonic && !mono.is_monotonic)
                        stats.reportProblem(P_BROKEN_MONOTONICITY, fmt::format("is_always_monotonic is true on some ranges, but is_monotonic is false on some ranges; {}", operation.describe()));
                    if (!mono.is_monotonic)
                        continue;

                    auto monotonicity_call_description = [&]
                    {
                        return fmt::format("getMonotonicityForRange({}, {})", left_infinite ? "-inf" : valueToString(arg.type, arg.column, perm[start]), right_infinite ? "+inf" : valueToString(arg.type, arg.column, perm[end]));
                    };

                    for (size_t row = start; row + 1 <= end; ++row)
                    {
                        int cmp = result->compareAt(perm[row], perm[row + 1], *result, /*nan_direction_hint=*/ -1);

                        /// Check that Field comparison works the same way as IColumn::compareAt.
                        {
                            Field lhs = (*result)[perm[row]];
                            Field rhs = (*result)[perm[row + 1]];
                            if (!lhs.isNull() && !rhs.isNull())
                            {
                                bool field_less = accurateLess(lhs, rhs);
                                bool field_greater = accurateLess(rhs, lhs);
                                bool field_equal = accurateEquals(lhs, rhs);
                                bool field_leq = accurateLessOrEqual(lhs, rhs);
                                bool field_geq = accurateLessOrEqual(rhs, lhs);
                                if (field_less != (cmp < 0) || field_greater != (cmp > 0) || field_equal != (cmp == 0) || field_leq != (cmp <= 0) || field_geq != (cmp >= 0))
                                {
                                    /// IColumn::compareAt uses nan_direction_hint and type-specific logic
                                    /// that Field-level comparisons (accurateLess etc.) don't support.
                                    /// Report under a separate category for such types.
                                    Problem p = result_type_has_nan_or_incomparable ? P_FIELD_COMPARISON_INCONSISTENCY : P_UNEXPECTED_ERROR;
                                    stats.reportProblem(p, fmt::format("Field comparison inconsistent with IColumn comparison: compareAt says {} {} {} (type: {}), but accurateLess etc say: less={}, greater={}, equal={}, leq={}, geq={}", valueToString(result_type, result, perm[row]), cmp < 0 ? "<" : cmp > 0 ? ">" : "==", valueToString(result_type, result, perm[row + 1]), result_type->getName(), field_less, field_greater, field_equal, field_leq, field_geq));
                                }
                            }
                        }

                        if (cmp == 0)
                        {
                            /// For strict monotonicity, equal outputs are only a problem if inputs are different.
                            /// Equal inputs naturally produce equal outputs even for strictly monotonic functions.
                            int input_cmp = arg.column->compareAt(perm[row], perm[row + 1], *arg.column, /*nan_direction_hint=*/ -1);
                            if (mono.is_strict && input_cmp != 0)
                                stats.reportProblem(P_BROKEN_MONOTONICITY, fmt::format("{} said strictly monotonic, but f({}) = {} == {} = f({}); {}", monotonicity_call_description(), valueToString(arg.type, arg.column, perm[row]), valueToString(result_type, result, perm[row]), valueToString(result_type, result, perm[row + 1]), valueToString(arg.type, arg.column, perm[row + 1]), operation.describe()));
                        }
                        else
                        {
                            if ((cmp > 0) == mono.is_positive)
                                stats.reportProblem(P_BROKEN_MONOTONICITY, fmt::format("{} said {} monotonicity, but f({}) = {} {} {} = f({}); {}", monotonicity_call_description(), mono.is_positive ? "positive" : "negative", valueToString(arg.type, arg.column, perm[row]), valueToString(result_type, result, perm[row]), cmp > 0 ? ">" : "<", valueToString(result_type, result, perm[row + 1]), valueToString(arg.type, arg.column, perm[row + 1]), operation.describe()));
                        }
                    }
                }
                /// TODO: maybe also test FunctionWithOptionalConstArg from KeyCondition
            }
        }

        if (resolved_function->hasInformationAboutPreimage())
        {
            /// TODO: FieldIntervalPtr getPreimage(const IDataType & /*type*/, const Field & /*point*/);
        }
    }
};

extern "C" {
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wmissing-prototypes"
#pragma clang diagnostic ignored "-Wreserved-identifier"
void __tsan_on_report(void * /*report*/) // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
{
    if (current_stress_thread)
        current_stress_thread->got_sanitizer_error = true;
}
#pragma clang diagnostic pop
}

namespace
{

#if defined(OS_LINUX)
/// `sa_sigaction`, `sigemptyset`, `sigaddset` and `errno` are recursive macros in glibc.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
std::atomic<uintptr_t> stack_capture_thread{0};
std::atomic<bool> stack_captured{false};
StackTrace captured_stack{NoCapture{}};

void captureStackOfStuckThread(int, siginfo_t *, void * context)
{
    DENY_ALLOCATIONS_IN_SCOPE;
    if (reinterpret_cast<uintptr_t>(pthread_self()) != stack_capture_thread.load(std::memory_order_acquire))
        return;
    auto saved_errno = errno;
    captured_stack = StackTrace(*reinterpret_cast<const ucontext_t *>(context));
    stack_captured.store(true, std::memory_order_release);
    errno = saved_errno;
}

std::optional<StackTrace> collectStackTrace(std::thread & thread, std::chrono::seconds timeout)
{
    struct sigaction sa{};
    sa.sa_sigaction = captureStackOfStuckThread;
    sa.sa_flags = SA_SIGINFO | SA_RESTART;
    sigemptyset(&sa.sa_mask);
    for (int sig : {STACK_TRACE_SERVICE_SIGNAL, SIGUSR1, SIGUSR2, SIGTSTP})
        sigaddset(&sa.sa_mask, sig);
    /// Stays installed: a late delivery must find this handler, not the default action (terminate).
    if (sigaction(STACK_TRACE_SERVICE_SIGNAL, &sa, nullptr) != 0)
        return std::nullopt;

    pthread_t handle = thread.native_handle();
    stack_captured.store(false);
    stack_capture_thread.store(reinterpret_cast<uintptr_t>(handle), std::memory_order_release);
    SCOPE_EXIT({ stack_capture_thread.store(0, std::memory_order_release); });
    if (pthread_kill(handle, STACK_TRACE_SERVICE_SIGNAL) != 0)
        return std::nullopt;

    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!stack_captured.load(std::memory_order_acquire))
    {
        if (std::chrono::steady_clock::now() >= deadline)
            return std::nullopt;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return captured_stack;
}

/// Uses only primitives that never build or wait for the symbol index: the stuck thread may hold it.
String formatStackTrace(const StackTrace & stack_trace)
{
    const SymbolIndex * symbol_index = SymbolIndex::instanceIfInitialized();
    String res;
    for (size_t i = stack_trace.getOffset(); i < stack_trace.getSize(); ++i)
    {
        const void * frame = stack_trace.getFramePointers()[i];
        const auto resolved = StackTrace::tryResolveAddress(frame);
        const SymbolIndex::Symbol * symbol = symbol_index ? symbol_index->findSymbolByAddress(frame) : nullptr;
        String address = resolved.address ? fmt::format("{}", resolved.address) : "<unknown>";
        if (resolved.kind == StackTrace::AddressKind::OtherObject)
            address += fmt::format(" in {}", resolved.object);
        res += fmt::format("\n{}. {} {}", i, address, symbol ? demangle(symbol_index->getSymbolNameCString(*symbol)) : "?");
    }
    return res;
}
#pragma clang diagnostic pop
#endif

}

TEST(FunctionsStress, stress)
{
    chassert(!logger);

    /// Set up console logging so that LOG_ERROR output is visible in the test log.
    /// Without this, the root logger has a nullptr channel and all messages are silently discarded.
    Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel);
    Poco::Logger::root().setChannel(channel);
    Poco::Logger::root().setLevel("information");

    logger = getLogger("stress");

    /// (This makes exception stack traces much faster, and this test spends a lot of time throwing and catching exceptions.)
    updatePHDRCache();
#if defined(OS_LINUX)
    /// Built before the workers start: the stuck-thread report only reads it.
    SymbolIndex::instance();
#endif

    options.parse(getTestCommandLineOptions().argc, getTestCommandLineOptions().argv);

    int num_threads = options.num_threads;
    if (num_threads <= 0)
    {
        if (hasAsyncSignalSafeUnwind())
            num_threads = std::thread::hardware_concurrency();
        else
            /// In TSAN build, with too many threads, this test gets >30s stalls on lock
            /// contention in glibc's dl_iterate_phdr when unwinding stacks.
            num_threads = 16;
    }
    if (num_threads <= 0)
        num_threads = 1;
    /// Use heap-allocated `FunctionsStressTestThread` (via `std::unique_ptr`) so that we can
    /// intentionally leak the state of stuck workers. If a worker thread gets stuck in some
    /// runaway operation (e.g. an infinite loop in a tested function), we cannot safely destroy
    /// its `FunctionsStressTestThread` from the main thread:
    ///   * The worker is still using `context`, `thread_group`, `function_stats`, `valid_args`,
    ///     `result`, `mutex`, `operation`, etc. — destroying any of them would race with the
    ///     worker (use-after-free).
    ///   * `~ThreadStatus` would run on the main thread, fire `prev.thread_id == curr.thread_id`
    ///     in `RUsageCounters::incrementProfileEvents`, and abort. See issue #103750.
    ///   * `~std::thread` on a still-joinable `std::thread` calls `std::terminate`.
    /// For stuck workers we instead `detach` the `std::thread` and `release` the `unique_ptr`,
    /// leaving the heap-allocated state alive forever. The test is failing anyway, so this leak
    /// only persists until the test process exits.
    ///
    /// The actual `unique_ptr` release for stuck workers is deferred until after the signal
    /// listener thread has stopped — see the cleanup pass at the bottom of this function.
    /// `request_shutdown` (the signal listener callback) reads `threads`, so mutating the
    /// `unique_ptr` slots concurrently would be a data race.
    std::vector<std::unique_ptr<FunctionsStressTestThread>> threads(static_cast<size_t>(num_threads));
    for (auto & t : threads)
        t = std::make_unique<FunctionsStressTestThread>();
    const std::chrono::seconds stop_timeout(30);

    auto request_shutdown = [&]
        {
            /// `threads` is only mutated after `signal_listener_thread` has been stopped and
            /// joined, so all entries are non-null while the listener is alive. The `if (t)`
            /// guard is purely defensive.
            for (auto & t : threads)
            {
                if (!t)
                    continue;
                t->thread_should_stop.store(true);
                /// Trip the per-iteration `QueryStatus::is_killed` flag so any
                /// cancellation-aware code inside the running function returns immediately
                /// rather than waiting for the natural `max_execution_time` to elapse. We
                /// cancel through the worker's published `QueryStatusPtr`, not through its
                /// `Context`: `Context::process_list_elem` / `has_process_list_elem` are
                /// not synchronized, while `QueryStatus::cancelQuery` takes its own
                /// `cancel_mutex` and is safe to call from another thread.
                QueryStatusPtr query_status;
                {
                    std::lock_guard active_query_lock(t->active_query_mutex);
                    query_status = t->active_query_status;
                }
                if (query_status)
                    query_status->cancelQuery(CancelReason::CANCELLED_BY_USER);
            }
        };

    /// Print stack trace and function name on crash.
    HandledSignals::instance().setupTerminateHandler();
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    /// Print test results before quitting on ctrl-C.
    HandledSignals::instance().setupCommonTerminateRequestSignalHandlers();
    SignalListener signal_listener(nullptr, logger, [&](int, bool) { request_shutdown(); });
    std::thread signal_listener_thread([&] { signal_listener.run(); });

    /// `CancellationChecker` is the singleton that enforces `max_execution_time` by flipping
    /// `QueryStatus::is_killed` once the deadline of any registered query passes. In the real
    /// server it runs as a `BackgroundSchedulePool` task (see `Server.cpp`). Here we spin up a
    /// dedicated thread that runs the same `workerFunction` for the lifetime of the test.
    /// `workerFunction` clears the stop flag on its way out, so calling `terminateThread` here
    /// does not leave the singleton permanently dead for any later test in the same binary.
    std::thread cancellation_checker_thread([] { CancellationChecker::getInstance().workerFunction(); });
    SCOPE_EXIT({
        CancellationChecker::getInstance().terminateThread();
        cancellation_checker_thread.join();
    });

    tryRegisterFunctions();
    listTestableFunctions();
    absl::SetMinLogLevel(absl::LogSeverityAtLeast::kFatal);


    LOG_INFO(logger, "Will run in {} threads on {} functions for {} seconds, iteration timeout {}s, too-slow threshold {}s",
        threads.size(), testable_functions.size(),
        options.duration_seconds, options.iteration_timeout_seconds, options.iteration_too_slow_seconds);

    for (size_t i = 0; i < threads.size(); ++i)
    {
        threads[i]->thread_idx = i;
        threads[i]->thread = std::thread([t = threads[i].get()] { t->run(); });
    }

    signal_listener.waitForTerminationRequest(std::chrono::seconds(options.duration_seconds));

    for (auto & t : threads)
        t->thread_should_stop.store(true);

    LOG_INFO(logger, "Waiting for threads to stop for up to {} seconds", stop_timeout.count());

    std::vector<FunctionStats> total_stats(testable_functions.size());
    for (size_t i = 0; i < total_stats.size(); ++i)
        total_stats[i].function_idx = i;
    size_t stuck_threads = 0;

    /// Indices of workers that turned out to be stuck. We detach their `std::thread` immediately
    /// (so its destructor doesn't `std::terminate`), but defer the `unique_ptr` release until
    /// after `signal_listener_thread` has been joined. `request_shutdown` reads `threads`, so
    /// any concurrent mutation would be a data race.
    std::vector<size_t> stuck_indices;
    [[maybe_unused]] bool stack_collected_once = false;

    auto deadline = std::chrono::steady_clock::now() + stop_timeout;
    for (size_t i = 0; i < threads.size(); ++i)
    {
        auto & t = threads[i];
        std::optional<Operation> stuck_operation;
        [[maybe_unused]] bool stack_requested = false;
        [[maybe_unused]] std::optional<StackTrace> stuck_stack;
        {
            std::unique_lock lock(t->mutex);
            t->thread_stop_cv.wait_until(lock, deadline, [&] { return t->thread_stopped; });
            if (!t->thread_stopped)
            {
                stuck_operation = t->operation;
#if defined(OS_LINUX)
                /// Captured under `t->mutex`, so the worker cannot leave the step copied above.
                if (!stack_collected_once && hasAsyncSignalSafeUnwind())
                {
                    stack_collected_once = true;
                    stack_requested = true;
                    stuck_stack = collectStackTrace(t->thread, std::chrono::seconds(10));
                }
#endif
            }
        }
        if (stuck_operation.has_value())
        {
            String age;
            if (stuck_operation->step != Operation::Step::None)
                age = fmt::format(" for {:.1f}s", std::chrono::duration<double>(std::chrono::steady_clock::now() - stuck_operation->iteration_start_time).count());
            LOG_ERROR(logger, "Thread is stuck{} while {}", age, stuck_operation->describe());
#if defined(OS_LINUX)
            if (stuck_stack && stuck_stack->getSize() > stuck_stack->getOffset())
                LOG_ERROR(logger, "Stack trace of the stuck thread:{}", formatStackTrace(*stuck_stack));
            else if (stuck_stack)
                LOG_ERROR(logger, "Could not unwind the stack of the stuck thread");
            else if (stack_requested)
                LOG_ERROR(logger, "The stuck thread did not answer the stack trace request within 10 seconds");
#endif
            ++stuck_threads;
            /// Detach the still-joinable `std::thread` so its destructor doesn't `std::terminate`.
            /// Detaching mutates only `t->thread`, which `request_shutdown` does not read, so it
            /// is safe to do here while the signal listener is still alive.
            t->thread.detach();
            stuck_indices.push_back(i);
        }
        else
        {
            t->thread.join();
            for (size_t j = 0; j < testable_functions.size(); ++j)
                total_stats[j].merge(t->function_stats[j]);
        }
    }

    String failure_details = reportResults(total_stats, stuck_threads);

    /// Stop and join the signal listener BEFORE releasing the `unique_ptr` slots for stuck
    /// workers. While the listener is alive it can fire `request_shutdown`, which iterates
    /// `threads` and reads each `unique_ptr`. Releasing concurrently would be a data race.
    writeSignalIDtoSignalPipe(SignalListener::StopThread);
    signal_listener_thread.join();
    HandledSignals::instance().reset();

    /// Now that no other thread can read `threads`, release the stuck workers' `unique_ptr`s.
    /// The heap-allocated state stays alive forever so the still-running stuck workers can keep
    /// using it safely; the test process is about to exit so the leak is bounded.
    for (size_t i : stuck_indices)
    {
        [[maybe_unused]] auto * leaked = threads[i].release();
    }

    ASSERT_TRUE(failure_details.empty()) << failure_details;
}

// TODO:
// * generateRandom and GenerateRandomStructure support for Interval types and JSON; also add it to appendFuzzyRandomString
// * better float/double distribution in generateRandom
// * maybe test constant folding
// * sanity check that the two known monotonicity bugs are found
// * maybe fix SerializationMap outputting invalid SQL: {k: v} instead of map(k, v)
// * maybe fix SerializationTuple outputting non-tuple SQL for single-element tuples: (x) instead of tuple(x) or (x,)
// * investigate memory tracker imbalance

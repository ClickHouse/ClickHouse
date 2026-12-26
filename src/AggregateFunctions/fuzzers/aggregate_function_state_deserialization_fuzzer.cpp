#include <base/types.h>

#include <IO/NullWriteBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeAggregateFunction.h>

#include <Common/Arena.h>
#include <Common/MemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Interpreters/Context.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/registerAggregateFunctions.h>

#include <Parsers/ParserDataType.h>
#include <Parsers/parseQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/SecretArguments.h>

#include <base/scope_guard.h>

#include <iostream>

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance()), true);

/// This fuzzer supports its own arguments:
/// - `-max_parser_depth=N` sets the maximum parser depth (default: 150 for debug/sanitizer, 300 otherwise)
/// - `-max_parser_backtracks=N` sets the maximum parser backtracks (default: DBMS_DEFAULT_MAX_PARSER_BACKTRACKS)
/// - `-max_query_size=N` sets the maximum query size (default: DBMS_DEFAULT_MAX_QUERY_SIZE)
/// These arguments must be passed after `-ignore_remaining_args=1` to avoid interference with libFuzzer options.

using namespace DB;

extern "C" int LLVMFuzzerInitialize(int * argc, char *** argv);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

static ContextMutablePtr context;

#if defined(SANITIZER) || !defined(NDEBUG)
    static size_t max_parser_depth = 150;
#else
    static size_t max_parser_depth = 300;
#endif
static size_t max_parser_backtracks = DBMS_DEFAULT_MAX_PARSER_BACKTRACKS;
static size_t max_query_size = DBMS_DEFAULT_MAX_QUERY_SIZE;

// Helper function to check if this is a merge run
static bool isMerge(int argc, char ** argv)
{
    for (int i = 1; i < argc; ++i)
    {
        std::string_view arg{argv[i]};
        if (std::string_view{arg.begin(), std::ranges::find(arg, '=')} == "-ignore_remaining_args")
            break;
        if (std::string_view{arg.begin(), std::ranges::find(arg, '=')} == "-merge")
            return true;
    }
    return false;
}

// Helper function to parse settings from command line arguments
static NameToNameMap parseSettingsFromArgs(int argc, char ** argv)
{
    NameToNameMap settings;
    bool ignore_remaining = false;

    for (int i = 1; i < argc; ++i)
    {
        std::string arg{argv[i]};

        if (!ignore_remaining)
        {
            // Check for -ignore_remaining_args
            if (arg.starts_with("-ignore_remaining_args"))
            {
                ignore_remaining = true;
                continue;
            }
        }
        else
        {
            // Parse settings after -ignore_remaining_args
            size_t eq_pos = arg.find('=');
            if (eq_pos != std::string::npos)
            {
                // Skip leading dashes to get the setting name
                size_t key_start = 0;
                while (key_start < arg.length() && arg[key_start] == '-')
                    ++key_start;

                std::string key = arg.substr(key_start, eq_pos - key_start);
                std::string value = arg.substr(eq_pos + 1);
                settings[key] = value;
            }
        }
    }

    return settings;
}


extern "C" int LLVMFuzzerInitialize(int *argc, char ***argv)
{
    if (context)
        return true;

    // Check if this is a merge run and skip initialization if so
    if (isMerge(*argc, *argv))
        return 0;

    auto settings = parseSettingsFromArgs(*argc, *argv);
    auto parse_setting = [&settings](const std::string & key, size_t & out)
    {
        if (auto it = settings.find(key); it != settings.end())
        {
            try
            {
                size_t pos = 0;
                uint64_t val = std::stoul(it->second, &pos);
                if (pos != it->second.size())
                {
                    std::cerr << "Invalid value for " << key << ": " << it->second << std::endl;
                    exit(1);
                }
                out = static_cast<size_t>(val);
            }
            catch (const std::exception & e)
            {
                std::cerr << "Invalid value for " << key << ": " << it->second << " (" << e.what() << ")" << std::endl;
                exit(1);
            }
        }
    };

    parse_setting("max_parser_depth", max_parser_depth);
    parse_setting("max_parser_backtracks", max_parser_backtracks);
    parse_setting("max_query_size", max_query_size);

    static SharedContextHolder shared_context = Context::createShared();
    context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();

    MainThreadStatus::getInstance();

    registerAggregateFunctions();

    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    try
    {
        total_memory_tracker.resetCounters();
        total_memory_tracker.setHardLimit(128_MiB);
        CurrentThread::get().memory_tracker.resetCounters();
        CurrentThread::get().memory_tracker.setHardLimit(128_MiB);

        /// The input format is as follows:
        /// - the aggregate function name on the first line, possible with parameters, then data types of the arguments,
        ///   example: quantile(0.5), Float64
        /// - the serialized aggregation state,
        /// - optionally, a second serialized state right after the first one.
        /// The states are read and written with the version of the type, as a column of this type does. The first state
        /// is merged with itself, and with the second one in both orders, each time into a new state. The first state and
        /// the merged ones are serialized and finalized, as `finalizeAggregation` does.

        /// Compile the code as follows:
        ///   mkdir build_asan_fuzz
        ///   cd build_asan_fuzz
        ///   CC=clang CXX=clang++ cmake -D SANITIZE=address -D ENABLE_FUZZING=1 -D WITH_COVERAGE=1 ..
        ///
        /// The corpus is located here:
        /// https://github.com/ClickHouse/fuzz-corpus/tree/main/aggregate_function_state_deserialization
        ///
        /// The fuzzer can be run as follows:
        ///   ../../../build_asan_fuzz/src/DataTypes/fuzzers/aggregate_function_state_deserialization corpus -jobs=64 -rss_limit_mb=8192

        DB::ReadBufferFromMemory in(data, size);

        String args;
        readStringUntilNewlineInto(args, in);
        assertChar('\n', in);

        DataTypePtr type;
        try
        {
            /// Parse the aggregate function specification with depth limits
            /// This uses the same parseQuery infrastructure as other parsers with proper depth limiting
            ParserDataType parser;
            String full_type_spec = fmt::format("AggregateFunction({})", args);

            ASTPtr ast = parseQuery(parser,
                                  full_type_spec.data(),
                                  full_type_spec.data() + full_type_spec.size(),
                                  "data type",
                                  max_query_size,
                                  max_parser_depth,
                                  max_parser_backtracks);

            /// Check AST depth to ensure it doesn't exceed our limits
            /// This follows the pattern used in other fuzzers
            ast->checkDepth(max_parser_depth);

            /// Now get the DataType from the parsed AST
            type = DataTypeFactory::instance().get(ast);
        }
        catch (const Exception &)
        {
            /// If parsing fails due to depth limits or other parsing errors,
            /// this is the expected behavior - ClickHouse will throw proper exceptions
            return 0;
        }

        const auto & aggregate_type = assert_cast<const DataTypeAggregateFunction &>(*type);
        AggregateFunctionPtr func = aggregate_type.getFunction();
        const size_t version = aggregate_type.getVersion();

        Arena arena;
        VectorWithMemoryTracking<AggregateDataPtr> places;
        places.reserve(5); /// so that registering a created state never allocates
        SCOPE_EXIT({
            for (auto * place : places)
                func->destroy(place);
        });

        auto create_state = [&]
        {
            AggregateDataPtr place = arena.alignedAlloc(func->sizeOfData(), func->alignOfData());
            func->create(place);
            places.push_back(place);
            return place;
        };

        auto deserialize_state = [&]
        {
            AggregateDataPtr place = create_state();
            func->deserialize(place, in, version, &arena);
            return place;
        };

        NullWriteBuffer out;

        auto attempt = [](auto && step)
        {
            try
            {
                step();
            }
            catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: a malformed state is rejected with an exception.
            {
            }
        };

        auto serialize_and_finalize = [&](AggregateDataPtr place)
        {
            attempt([&] { func->serialize(place, out, version); });
            MutableColumnPtr result = func->getResultType()->createColumn();
            func->insertMergeResultInto(place, *result, &arena);
        };

        auto merge_into_new = [&](ConstAggregateDataPtr lhs, ConstAggregateDataPtr rhs)
        {
            AggregateDataPtr merged = create_state();
            func->merge(merged, lhs, &arena);
            func->merge(merged, rhs, &arena);
            serialize_and_finalize(merged);
        };

        AggregateDataPtr first = deserialize_state();
        attempt([&] { merge_into_new(first, first); });
        serialize_and_finalize(first);

        if (!in.eof())
        {
            AggregateDataPtr second = deserialize_state();
            attempt([&] { merge_into_new(first, second); });
            attempt([&] { merge_into_new(second, first); });
        }
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: malformed input is rejected with an exception.
    {
    }

    return 0;
}

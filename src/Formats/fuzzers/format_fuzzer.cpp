#include "config.h"

#include <base/clickhouseGetEnv.h>
#include <base/types.h>

#include <Core/Settings.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>

#include <Formats/registerFormats.h>
#include <Formats/FormatFactory.h>
#include <Processors/Formats/ISchemaReader.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>

#include <Processors/Formats/IInputFormat.h>
#include <Processors/Executors/PullingPipelineExecutor.h>

#include <Common/MemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>

#include <Interpreters/Context.h>
#include <Interpreters/parseColumnsListForTableFunction.h>

#include <AggregateFunctions/registerAggregateFunctions.h>

#include <Parsers/SecretArguments.h>

#include <iostream>
#include <Common/MapWithMemoryTracking.h>

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance()), true);

using namespace DB;

static ContextMutablePtr getContext()
{
    static SharedContextHolder shared_context = Context::createShared();
    static ContextMutablePtr context = Context::createGlobal(shared_context.get());
    return context;
}


static std::string env_format_name;

static bool isMerge(int argc, const char * const * argv)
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

static std::string getFormatNameFromEnv()
{
    if (const char * name = clickhouseGetEnv("FORMAT_NAME"))
        return std::string(name);

    return "";
}

extern "C" int LLVMFuzzerInitialize(const int * argc, char *** argv);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

#if USE_VORTEX || USE_DWARF_PARSER
/// Defined in the root package of the Rust workspace, `contrib/rust-contrib-workspace`.
extern "C" void ch_rust_abort_on_panic();
#endif

// Helper function to parse settings from command line arguments
static MapWithMemoryTracking<std::string, std::string> parseSettingsFromArgs(int argc, char ** argv)
{
    MapWithMemoryTracking<std::string, std::string> settings;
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

extern "C" int LLVMFuzzerInitialize(const int * argc, char *** argv)
{
    // If it's a merge coordinator don't initialize anything
    if (isMerge(*argc, *argv))
        return 0;

#if USE_VORTEX || USE_DWARF_PARSER
    /// The Rust readers turn a panic into an exception, and the fuzzer ignores exceptions. With the hook a panic aborts,
    /// so the fuzzer reports it as a crash.
    ch_rust_abort_on_panic();
#endif

    getContext()->makeGlobalContext();
    /// The fuzzer must reach the expressions of `Values`.
    getContext()->allowExpressionsInInputData();

    Settings settings;
    for (const auto & [key, value] : parseSettingsFromArgs(*argc, *argv))
    {
        try
        {
            settings.set(key, value);
        }
        catch (const std::exception & e)
        {
            std::cerr << "Warning: Failed to set setting '" << key << "' to '" << value << "': " << e.what() << std::endl;
        }
    }
    getContext()->setSettings(settings);

    env_format_name = getFormatNameFromEnv();

    MainThreadStatus::getInstance();

    registerAggregateFunctions();
    registerFormats();

    /// Without the format in the build every input throws `UNKNOWN_FORMAT`, which is swallowed below.
    if (!env_format_name.empty())
        FormatFactory::instance().checkFormatName(env_format_name);

    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    try
    {
        total_memory_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1_GiB);
        CurrentThread::get().memory_tracker.resetCounters();
        CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

        /// The input format is as follows:
        /// - format name on the first line,
        /// - table structure on the second line,
        /// - the data for the rest of the input.

        /** The corpus was generated as follows:

        i=0; find ../../../../tests/queries -name '*.sql' |
            xargs -I{} bash -c "tr '\n' ' ' <{}; echo" |
            rg -o -i 'CREATE TABLE\s+\w+\s+\(.+?\) ENGINE' |
            sed -r -e 's/CREATE TABLE\s+\w+\s+\((.+?)\) ENGINE/\1/i' | sort | uniq |
            while read line; do
                i=$((i+1));
                clickhouse-local --query "SELECT name FROM system.formats ORDER BY rand() LIMIT 1" >> $i;
                echo "$line" >> $i;
                echo $RANDOM >> $i;
                echo $i;
            done
        */

        /** And:

        for format in $(clickhouse-client --query "SELECT name FROM system.formats WHERE is_output"); do
            echo $format;
            echo $format >> $format;
            echo "WatchID Int64, JavaEnable Int16, Title String, GoodEvent Int16, EventTime DateTime, EventDate Date, CounterID Int32, ClientIP Int32, RegionID Int32, UserID Int64, CounterClass Int16, OS Int16, UserAgent Int16, URL String, Referer String, IsRefresh Int16, RefererCategoryID Int16, RefererRegionID Int32, URLCategoryID Int16, URLRegionID Int32, ResolutionWidth Int16, ResolutionHeight Int16, ResolutionDepth Int16, FlashMajor Int16, FlashMinor Int16, FlashMinor2 String, NetMajor Int16, NetMinor Int16, UserAgentMajor Int16, UserAgentMinor String, CookieEnable Int16, JavascriptEnable Int16, IsMobile Int16, MobilePhone Int16, MobilePhoneModel String, Params String, IPNetworkID Int32, TraficSourceID Int16, SearchEngineID Int16, SearchPhrase String, AdvEngineID Int16, IsArtifical Int16, WindowClientWidth Int16, WindowClientHeight Int16, ClientTimeZone Int16, ClientEventTime DateTime, SilverlightVersion1 Int16, SilverlightVersion2 Int16, SilverlightVersion3 Int32, SilverlightVersion4 Int16, PageCharset String, CodeVersion Int32, IsLink Int16, IsDownload Int16, IsNotBounce Int16, FUniqID Int64, OriginalURL String, HID Int32, IsOldCounter Int16, IsEvent Int16, IsParameter Int16, DontCountHits Int16, WithHash Int16, HitColor String, LocalEventTime DateTime, Age Int16, Sex Int16, Income Int16, Interests Int16, Robotness Int16, RemoteIP Int32, WindowName Int32, OpenerName Int32, HistoryLength Int16, BrowserLanguage String, BrowserCountry String, SocialNetwork String, SocialAction String, HTTPError Int16, SendTiming Int32, DNSTiming Int32, ConnectTiming Int32, ResponseStartTiming Int32, ResponseEndTiming Int32, FetchTiming Int32, SocialSourceNetworkID Int16, SocialSourcePage String, ParamPrice Int64, ParamOrderID String, ParamCurrency String, ParamCurrencyID Int16, OpenstatServiceName String, OpenstatCampaignID String, OpenstatAdID String, OpenstatSourceID String, UTMSource String, UTMMedium String, UTMCampaign String, UTMContent String, UTMTerm String, FromTag String, HasGCLID Int16, RefererHash Int64, URLHash Int64, CLID Int32" >> $format;
            clickhouse-client --query "SELECT * FROM hits LIMIT 10 FORMAT $format" >> $format || rm $format;
        done

        */

        /// Compile the code as follows:
        ///   mkdir build_asan_fuzz
        ///   cd build_asan_fuzz
        ///   CC=clang CXX=clang++ cmake -D SANITIZE=address -D ENABLE_FUZZING=1 -D WITH_COVERAGE=1 ..
        ///
        /// The corpus is in `s3://clickhouse-builds/fuzzer/corpus/`, and the seed sets imported into it
        /// (including the old https://github.com/ClickHouse/fuzz-corpus) are built by `tests/fuzz/seeds/make_seeds.py`.
        ///
        /// The fuzzer can be run as follows:
        ///   ../../../build_asan_fuzz/src/Formats/fuzzers/format_fuzzer corpus -jobs=64 -rss_limit_mb=8192

        DB::ReadBufferFromMemory in(data, size);

        String format = env_format_name;
        if (format.empty())
        {
            readStringUntilNewlineInto(format, in);
            assertChar('\n', in);
        }

        Block header;
        if (format == "DWARF" && size >= 4 && memcmp(data, "\x7f""ELF", 4) == 0)
        {
            auto schema_reader = FormatFactory::instance().getSchemaReader(format, in, getContext());
            for (const auto & col : schema_reader->readSchema())
                header.insert(ColumnWithTypeAndName(col.type->createColumn(), col.type, col.name));
        }
        else
        {
            String structure;
            readStringUntilNewlineInto(structure, in);
            assertChar('\n', in);

            ColumnsDescription description = parseColumnsListFromString(structure, getContext());
            auto columns_info = description.getOrdinary();

            for (const auto & info : columns_info)
            {
                ColumnWithTypeAndName column;
                column.name = info.name;
                column.type = info.type;
                column.column = column.type->createColumn();
                header.insert(std::move(column));
            }
        }
        InputFormatPtr input_format = getContext()->getInputFormat(format, in, header, 13 /* small block size */);

        QueryPipeline pipeline(Pipe(std::move(input_format)));
        PullingPipelineExecutor executor(pipeline);
        Block res;
        while (executor.pull(res))
            ;
    }
    catch (...)
    {
        // Ok
    }

    return 0;
}

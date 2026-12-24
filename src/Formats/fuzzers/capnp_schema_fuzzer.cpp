#include <base/types.h>

#include <Formats/CapnProtoSchema.h>
#include <Formats/FormatSchemaInfo.h>
#include <Formats/FormatSettings.h>

#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <cstdlib>
#include <filesystem>
#include <string_view>

/// Compiles a Cap'n Proto schema given as a string, the way a schema in the `format_schema` setting with
/// `format_schema_source` = 'string' is compiled, and converts the message to a ClickHouse table structure,
/// the way schema inference does it. The first line of the input is the name of the message, the rest is the schema.

using namespace DB;

namespace
{

String schema_directory;

}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    MainThreadStatus::getInstance();

    /// Every distinct schema is stored in a file of the schema cache directory, keep only a few of them.
    String directory_template = (std::filesystem::temp_directory_path() / "capnp_schema_fuzzer.XXXXXX").string();
    if (!mkdtemp(directory_template.data()))
        std::abort();
    schema_directory = directory_template;
    FormatSchemaInfo::setCacheMaxEntries(100);

    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    std::string_view input(reinterpret_cast<const char *>(data), size);
    size_t end_of_line = input.find('\n');
    if (end_of_line == std::string_view::npos)
        return 0;

    String message_name(input.substr(0, end_of_line));
    String schema(input.substr(end_of_line + 1));

    try
    {
        FormatSchemaInfo schema_info(
            FormatSettings::FORMAT_SCHEMA_SOURCE_STRING,
            schema,
            message_name,
            "CapnProto",
            /*require_message=*/ true,
            /*is_server=*/ true,
            schema_directory);

        CapnProtoSchemaParser parser;
        const auto & message_schema = parser.getMessageSchema(schema_info);
        try
        {
            capnProtoSchemaToCHSchema(message_schema, /*skip_unsupported_fields=*/ true);
        }
        catch (...) // NOLINT(bugprone-empty-catch) Ok: unsupported schemas throw.
        {
        }
        capnProtoSchemaToCHSchema(message_schema, /*skip_unsupported_fields=*/ false);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: invalid and unsupported schemas throw.
    {
    }

    return 0;
}

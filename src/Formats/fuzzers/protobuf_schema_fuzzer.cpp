#include <base/types.h>

#include <Formats/ProtobufSerializer.h>

#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <google/protobuf/compiler/importer.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include <string_view>

/// Compiles the input as a `.proto` file, the way a schema given in the `format_schema` setting is compiled,
/// and converts every message of it to a ClickHouse table structure, the way schema inference does it.

using namespace DB;

namespace
{

constexpr std::string_view schema_file_name = "schema.proto";

/// Serves the input as the only file. Imports of other files fail, as imports of missing files do.
class InMemorySourceTree : public google::protobuf::compiler::SourceTree
{
public:
    explicit InMemorySourceTree(std::string_view content_) : content(content_) {}

    google::protobuf::io::ZeroCopyInputStream * Open(absl::string_view filename) override
    {
        if (filename != schema_file_name)
            return nullptr;
        return new google::protobuf::io::ArrayInputStream(content.data(), static_cast<int>(content.size()));
    }

private:
    std::string_view content;
};

class IgnoreErrors : public google::protobuf::compiler::MultiFileErrorCollector
{
public:
    void RecordError(absl::string_view, int, int, absl::string_view) override {}
};

void convertMessage(const google::protobuf::Descriptor * message_descriptor, bool skip_unsupported_fields, bool oneof_presence, size_t depth = 0)
{
    /// Nested declarations are walked only to reach more messages, the conversion has a depth check of its own.
    if (depth > 100)
        return;

    try
    {
        protobufSchemaToCHSchema(message_descriptor, skip_unsupported_fields, oneof_presence);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: unsupported schemas throw.
    {
    }

    for (int i = 0; i < message_descriptor->nested_type_count(); ++i)
        convertMessage(message_descriptor->nested_type(i), skip_unsupported_fields, oneof_presence, depth + 1);
}

}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    MainThreadStatus::getInstance();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    /// `ArrayInputStream` takes the size as an `int`.
    if (size > (1 << 20))
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    InMemorySourceTree source_tree({reinterpret_cast<const char *>(data), size});
    IgnoreErrors errors;
    google::protobuf::compiler::Importer importer(&source_tree, &errors);
    const auto * file_descriptor = importer.Import(std::string(schema_file_name));
    if (!file_descriptor)
        return 0;

    for (int i = 0; i < file_descriptor->message_type_count(); ++i)
    {
        convertMessage(file_descriptor->message_type(i), /*skip_unsupported_fields=*/ true, /*oneof_presence=*/ false);
        convertMessage(file_descriptor->message_type(i), /*skip_unsupported_fields=*/ false, /*oneof_presence=*/ true);
    }

    return 0;
}

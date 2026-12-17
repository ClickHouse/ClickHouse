#include <Processors/Formats/Impl/Vortex/VortexBlockOutputFormat.h>

#if USE_VORTEX

#include <Core/SettingsEnums.h>
#include <Formats/FormatEncodingRunner.h>
#include <Formats/FormatFactory.h>
#include <IO/WriteBuffer.h>
#include <Processors/Formats/Impl/ArrowBatchRowLimit.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowCData.h>
#include <base/scope_guard.h>
#include <Processors/Port.h>
#include <Common/Exception.h>
#include <Common/isValidUTF8.h>
#include <Common/threadPoolCallbackRunner.h>

#include <shared_mutex>

#include <vortex_ffi.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_WRITE_TO_OSTREAM;
extern const int INCORRECT_DATA;
}

/// What the write callback needs. The callback only runs on the thread inside
/// `vortex_ffi_writer_write` or `vortex_ffi_writer_finish`, so there is nothing here to synchronize.
struct VortexWriteContext
{
    WriteBuffer * out = nullptr;
    std::exception_ptr exception;
};

extern "C" int32_t vortexFFIWriteCallback(void * context, const uint8_t * data, uint64_t length);
extern "C" int32_t vortexFFIWriteCallback(void * context, const uint8_t * data, uint64_t length)
{
    auto * ctx = static_cast<VortexWriteContext *>(context);
    try
    {
        ctx->out->write(reinterpret_cast<const char *>(data), length);
        return 0;
    }
    catch (...)
    {
        ctx->exception = std::current_exception();
        return 1;
    }
}

extern "C" void vortexFFIWriterNotifyCallback(void * context, FFI_VortexTaskQueue queue);
extern "C" void vortexFFIWriterNotifyCallback(void * context, FFI_VortexTaskQueue /* queue */)
{
    static_cast<VortexBlockOutputFormat *>(context)->onNotify();
}

[[noreturn]] static void throwVortexError(char * error, const std::exception_ptr & callback_exception)
{
    String message = error ? String(error) : "unknown error";
    if (error)
        vortex_ffi_free_string(error);
    if (callback_exception)
        std::rethrow_exception(callback_exception);
    throw Exception(ErrorCodes::CANNOT_WRITE_TO_OSTREAM, "Error while writing Vortex file: {}", message);
}

/// Vortex takes the values of a `Utf8` array on trust.
static void checkStringsAreValidUTF8(const ::ArrowArray & array, const ::ArrowSchema & schema, const String & column_name)
{
    if (std::string_view(schema.format) == "u" && array.length > 0)
    {
        const auto * offsets = static_cast<const int32_t *>(array.buffers[1]) + array.offset;
        const auto * bytes = static_cast<const UInt8 *>(array.buffers[2]);
        const int64_t rows = array.length;
        const int32_t begin = offsets[0];
        const int32_t end = offsets[rows];
        if (begin != end)
        {
            /// The values are valid one by one iff their concatenation is valid and none starts inside a code point.
            bool valid = UTF8::isValidUTF8(bytes + begin, end - begin);
            for (int64_t row = 1; valid && row < rows; ++row)
                valid = offsets[row] == end || (bytes[offsets[row]] & 0xC0) != 0x80;
            if (!valid)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Cannot write a value of column `{}` that is not valid UTF-8 to the Vortex `Utf8` type. "
                    "Set `output_format_vortex_string_as_string = 0` to write `String` columns as `Binary`",
                    column_name);
        }
    }

    for (int64_t i = 0; i < array.n_children; ++i)
        checkStringsAreValidUTF8(*array.children[i], *schema.children[i], column_name);
}

static FormatSettings getArrowFormatSettings(const FormatSettings & format_settings)
{
    FormatSettings result = format_settings;
    /// The mapping to Arrow is the one of Vortex, not of the `Arrow` format: no `output_format_arrow_*` setting applies
    /// (`output_format_arrow_date_as_uint16`, which older compatibility values enable, would turn `Date` into a number).
    result.arrow = FormatSettings{}.arrow;
    result.arrow.output_unsupported_types = FormatSettings::ArrowUnsupportedTypes::THROW;
    /// A chunk is handed to Vortex as Arrow record batches, which have the same 32-bit offset limit.
    result.arrow.output_max_record_batch_bytes = format_settings.arrow.output_max_record_batch_bytes;
    result.arrow.output_string_as_string = format_settings.vortex.output_string_as_string;
    /// There is no fixed-width binary type on the Vortex side, so `FixedString` is written as `Binary`.
    result.arrow.output_fixed_string_as_fixed_byte_array = false;
    result.arrow.output_fixed_string_as_string = false;
    /// As a plain `U32` a `DateTime` would come back as a number; as a timestamp with second
    /// precision it survives the round trip, arriving as `DateTime64(0)`.
    result.arrow.output_datetime_as_timestamp = true;
    /// The `Nothing` type (`SELECT NULL`) has a counterpart of its own: the Vortex `Null` type.
    result.arrow.output_nothing_as_null = true;
    result.arrow.low_cardinality_as_dictionary = false;
    return result;
}

static FFI_VortexCompression toVortexCompression(FormatSettings::VortexCompression compression)
{
    switch (compression)
    {
        case FormatSettings::VortexCompression::DEFAULT: return FFI_VortexCompression::Default;
        case FormatSettings::VortexCompression::COMPACT: return FFI_VortexCompression::Compact;
    }
}

VortexBlockOutputFormat::VortexBlockOutputFormat(
    WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_, FormatEncodingRunnerPtr encoding_runner_)
    : IOutputFormat(header_, out_)
    , encoding_runner(std::move(encoding_runner_))
    , format_settings(format_settings_)
    , arrow_format_settings(getArrowFormatSettings(format_settings_))
{
}

VortexBlockOutputFormat::~VortexBlockOutputFormat()
{
    if (writer)
        vortex_ffi_writer_free(writer);
    /// Waits for the threads inside `runTasks`. The scheduled ones will find the shutdown.
    if (tasks_shutdown)
        tasks_shutdown->shutdown();
    if (runtime)
        vortex_ffi_runtime_free(runtime);
}

void VortexBlockOutputFormat::onNotify() noexcept
{
    /// At the limit the running threads take the new task themselves. The thread that writes is one of `max_threads`.
    size_t running = running_threads.load();
    while (running + 1 < encoding_runner->maxThreads())
    {
        if (!running_threads.compare_exchange_weak(running, running + 1))
            continue;

        bool scheduled = false;
        try
        {
            scheduled = encoding_runner->trySchedule([this, shutdown = tasks_shutdown]
            {
                std::shared_lock lock(*shutdown, std::try_to_lock);
                if (lock.owns_lock())
                    runTasks();
            });
        }
        catch (...)
        {
            setBackgroundException(std::current_exception());
        }

        /// Without a thread the thread that writes runs the task inside the library.
        if (!scheduled)
            running_threads.fetch_sub(1);
        return;
    }
}

void VortexBlockOutputFormat::runTasks() noexcept
{
    try
    {
        while (true)
        {
            char * error = nullptr;
            int64_t tasks = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::CPU, /* max_tasks */ 16, &error);
            if (tasks >= 0)
            {
                const int64_t io_tasks = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::IO, /* max_tasks */ 16, &error);
                tasks = io_tasks < 0 ? io_tasks : tasks + io_tasks;
            }
            if (tasks < 0)
                throwVortexError(error, {});
            if (tasks == 0)
                break;
        }
    }
    catch (...)
    {
        setBackgroundException(std::current_exception());
    }

    /// Leave first and look again after. A task queued in between is seen here or by its own `onNotify`.
    running_threads.fetch_sub(1);
    if (vortex_ffi_runtime_pending(runtime, FFI_VortexTaskQueue::CPU) > 0
        || vortex_ffi_runtime_pending(runtime, FFI_VortexTaskQueue::IO) > 0)
        onNotify();
}

void VortexBlockOutputFormat::setBackgroundException(std::exception_ptr exception) noexcept
{
    std::lock_guard lock(background_exception_mutex);
    if (!background_exception)
        background_exception = std::move(exception);
}

void VortexBlockOutputFormat::rethrowBackgroundException()
{
    std::lock_guard lock(background_exception_mutex);
    if (background_exception)
        std::rethrow_exception(background_exception);
}

void VortexBlockOutputFormat::initWriter()
{
    const auto & header = getPort(PortKind::Main).getHeader();
    VectorWithMemoryTracking<FFI_VortexColumnCompression> column_compressions;
    UnorderedSetWithMemoryTracking<size_t> seen_columns;
    for (const auto & [name, preset] : format_settings.vortex.output_compression_by_column)
    {
        const size_t index = header.getPositionByName(name);
        if (!seen_columns.insert(index).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate column '{}' in output_format_vortex_compression_by_column", name);
        column_compressions.push_back({index, toVortexCompression(SettingFieldVortexCompressionTraits::fromString(preset))});
    }

    ::ArrowSchema c_schema{};
    ArrowIPC::exportSchemaToC(header.getNames(), header.getDataTypes(), arrow_format_settings, c_schema);
    /// The library takes the schema over (it moves the struct out without marking ours released), so it is
    /// released here only when an exception comes before it is handed over.
    bool handed_over = false;
    SCOPE_EXIT({
        if (!handed_over)
            c_schema.release(&c_schema);
    });

    write_context = std::make_unique<VortexWriteContext>();
    write_context->out = &out;

    /// Kept for the next writer, which `resetFormatterImpl` makes for every file.
    if (!runtime && format_settings.vortex.parallel_encoding && encoding_runner->maxThreads() > 1)
    {
        tasks_shutdown = std::make_shared<ShutdownHelper>();
        /// The thread that writes runs the tasks as well while it waits in the library.
        runtime = vortex_ffi_runtime_new(this, vortexFFIWriterNotifyCallback);
    }

    FFI_VortexWriterOptions options{
        .compression = toVortexCompression(format_settings.vortex.output_compression),
        .column_compressions = column_compressions.data(),
        .num_column_compressions = column_compressions.size()};

    char * error = nullptr;
    handed_over = true;
    writer = vortex_ffi_writer_create(runtime, write_context.get(), vortexFFIWriteCallback, &c_schema, &options, &error);
    if (!writer)
        throwVortexError(error, write_context->exception);
}

void VortexBlockOutputFormat::consume(Chunk chunk)
{
    const size_t num_rows = chunk.getNumRows();
    if (!num_rows)
        return;

    if (!writer)
        initWriter();
    rethrowBackgroundException();

    const auto & header = getPort(PortKind::Main).getHeader();
    const Names names = header.getNames();
    const DataTypes types = header.getDataTypes();
    Columns columns = chunk.detachColumns();
    for (auto & column : columns)
        column = column->convertToFullColumnIfConst()->convertToFullColumnIfSparse()->convertToFullColumnIfReplicated();

    /// Arrow record batches have a 32-bit offset limit, so a chunk too large for one batch is written as several.
    size_t begin = 0;
    do
    {
        size_t rows = maxRowsFittingOneArrowBatch(
            columns,
            types,
            begin,
            num_rows,
            arrow_format_settings.arrow.output_fixed_string_as_fixed_byte_array,
            arrow_format_settings.arrow.output_max_record_batch_bytes);
        /// A row that does not fit on its own cannot be represented at all; let the export reject it.
        rows = std::min(std::max<size_t>(rows, 1), num_rows - begin);

        ::ArrowArray c_array{};
        ::ArrowSchema c_schema{};
        /// The library takes both over (it moves the structs out without marking ours released), so they are
        /// released here only when an exception comes before they are handed over.
        bool handed_over = false;
        SCOPE_EXIT({
            if (!handed_over && c_array.release)
                c_array.release(&c_array);
            if (!handed_over && c_schema.release)
                c_schema.release(&c_schema);
        });
        ArrowIPC::exportSchemaToC(names, types, arrow_format_settings, c_schema);
        ArrowIPC::exportRecordBatchToC(columns, types, arrow_format_settings, begin, begin + rows, c_array);
        begin += rows;

        if (format_settings.vortex.output_string_as_string)
        {
            for (int64_t i = 0; i < c_array.n_children; ++i)
                checkStringsAreValidUTF8(*c_array.children[i], *c_schema.children[i], names[i]);
        }

        char * error = nullptr;
        handed_over = true;
        if (vortex_ffi_writer_write(writer, &c_array, &c_schema, &error) != 0)
            throwVortexError(error, write_context->exception);
    } while (begin < num_rows);
}

void VortexBlockOutputFormat::finalizeImpl()
{
    /// Not a single row came through, but the file still has to be a valid one with the header's
    /// schema in it.
    if (!writer)
        initWriter();

    char * error = nullptr;
    if (vortex_ffi_writer_finish(writer, &error) != 0)
        throwVortexError(error, write_context->exception);
    rethrowBackgroundException();
}

void VortexBlockOutputFormat::resetFormatterImpl()
{
    /// The same formatter may be asked for another file into the same buffer - this is how
    /// `MessageQueueSink` formats every message - and finishing the previous one has already
    /// consumed the Rust writer.
    if (writer)
    {
        vortex_ffi_writer_free(writer);
        writer = nullptr;
    }
    write_context.reset();
}

void registerOutputFormatVortex(FormatFactory & factory);
void registerOutputFormatVortex(FormatFactory & factory)
{
    factory.registerOutputFormatWithEncodingRunner(
        "Vortex",
        [](WriteBuffer & buf,
           const Block & sample,
           const FormatSettings & format_settings,
           FormatFilterInfoPtr /* format_filter_info */,
           FormatEncodingRunnerPtr encoding_runner) -> OutputFormatPtr
        {
            return std::make_shared<VortexBlockOutputFormat>(
                buf, std::make_shared<const Block>(sample), format_settings, std::move(encoding_runner));
        });
    factory.markFormatHasNoAppendSupport("Vortex");
    factory.markOutputFormatNotTTYFriendly("Vortex");
    factory.setContentType("Vortex", "application/octet-stream");
}

}

#else

namespace DB
{
class FormatFactory;
void registerOutputFormatVortex(FormatFactory &);
void registerOutputFormatVortex(FormatFactory &)
{
}
}

#endif

#include <Storages/SizeSplittingSink.h>

#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Storages/PartitionedSink.h>
#include <boost/algorithm/string/replace.hpp>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Setting
{
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsUInt64 output_file_size_limit;
    extern const SettingsUInt64 output_format_compression_level;
    extern const SettingsUInt64 output_format_compression_zstd_window_log;
    extern const SettingsSnappyMode snappy_mode;
}

size_t getOutputFileSizeLimit(const ASTPtr & query, const ContextPtr & context)
{
    const size_t limit = context->getSettingsRef()[Setting::output_file_size_limit];
    if (!limit)
        return 0;
    const auto * insert = dynamic_cast<const ASTInsertQuery *>(query.get());
    return insert && insert->table_function ? limit : 0;
}

namespace
{

class SizeSplittingSink final : public SinkToStorage
{
public:
    SizeSplittingSink(SharedHeader header, String path_, SplitFileOutput output_)
        : SinkToStorage(std::move(header)), path(std::move(path_)), destination(std::move(output_))
    {
    }

    ~SizeSplittingSink() override;
    String getName() const override { return "SizeSplittingSink"; }
    void consume(Chunk & chunk) override;
    void onFinish() override;
    void onPipelineFinished() override;

private:
    String nextPath();
    void startFile();
    void finishFile();

    const String path;
    const SplitFileOutput destination;
    size_t index = 0;
    SplitFileOutput::File file;
    std::unique_ptr<WriteBuffer> compressor;
    OutputFormatPtr writer;
};

SizeSplittingSink::~SizeSplittingSink()
{
    /// An exception can interrupt opening a file, writing a block or finalizing the format.
    if (writer)
        writer->cancel();
    if (compressor)
        compressor->cancel();
    if (file.buffer)
        file.buffer->cancel();
}

String SizeSplittingSink::nextPath()
{
    const size_t number = index++;
    if (path.contains(SplitFileOutput::FILE_ID_WILDCARD))
        return boost::replace_all_copy(path, SplitFileOutput::FILE_ID_WILDCARD, std::to_string(number));
    if (!number)
        return path;

    /// Same placement as `s3_create_new_file_on_insert`, including compound extensions.
    const auto slash = path.rfind('/');
    const auto dot = path.find('.', slash == String::npos ? 0 : slash + 1);
    String result = path;
    result.insert(dot == String::npos ? path.size() : dot, "." + std::to_string(number));
    return result;
}

void SizeSplittingSink::startFile()
{
    do
    {
        file = destination.open_file(nextPath());
    }
    while (!file.buffer);

    const auto & settings = destination.context->getSettingsRef();
    if (destination.compression != CompressionMethod::None)
    {
        compressor = wrapWriteBufferWithCompressionMethod(
            file.buffer.get(), destination.compression,
            static_cast<int>(settings[Setting::output_format_compression_level]),
            static_cast<int>(settings[Setting::output_format_compression_zstd_window_log]),
            settings[Setting::snappy_mode], DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0,
            /* compress_empty */ true, settings[Setting::max_generic_compression_threads]);
    }

    /// Parallel formatting could still be writing to the buffer when we check its size.
    writer = FormatFactory::instance().getOutputFormat(
        destination.format, compressor ? *compressor : *file.buffer, getHeader(), destination.context, destination.format_settings);
    if (file.initial_size)
        writer->doNotWritePrefix();
}

void SizeSplittingSink::consume(Chunk & chunk)
{
    if (isCancelled() || !chunk.getNumRows())
        return;
    /// Open lazily so an empty input or an exact boundary never touches the next name.
    if (!writer)
        startFile();

    writer->write(getHeader().cloneWithColumns(chunk.getColumns()));
    /// Some formats (e.g. `Pretty`) also write from their own thread. Release the lock before finalizing.
    size_t bytes;
    {
        auto lock = writer->lockWriting();
        bytes = file.initial_size + file.buffer->count();
    }
    if (bytes >= destination.limit)
        finishFile();
}

void SizeSplittingSink::finishFile()
{
    writer->flush();
    writer->finalize();
    if (compressor)
        compressor->finalize();
    else
        file.buffer->finalize();
    writer.reset();
    compressor.reset();
    file.buffer.reset();
}

void SizeSplittingSink::onFinish()
{
    if (writer && !isCancelled())
        finishFile();
}

void SizeSplittingSink::onPipelineFinished()
{
    /// As for `StorageFileSink`, `timeout_overflow_mode = 'break'` can finish successfully without `onFinish`.
    if (writer && isCancelled() && stage != Stage::Exception)
        finishFile();
}

class PartitionedSizeSplittingSink final : public PartitionedSink
{
public:
    PartitionedSizeSplittingSink(
        const std::shared_ptr<IPartitionStrategy> & strategy, SharedHeader header, String path_, SplitFileOutput destination_)
        : PartitionedSink(strategy, destination_.context, std::move(header)), path(std::move(path_)), destination(std::move(destination_))
    {
    }

    SinkPtr createSinkForPartition(const String & partition_id) override
    {
        /// A partition value must not introduce a file number placeholder of its own.
        validatePartitionKey(partition_id, true);
        return std::make_shared<SizeSplittingSink>(
            std::make_shared<const Block>(partition_strategy->getFormatHeader()),
            partition_strategy->getPathForWrite(path, partition_id), destination);
    }

    void onPipelineFinished() override
    {
        if (isCancelled() && stage != Stage::Exception)
            PartitionedSink::onFinish();
    }

private:
    const String path;
    const SplitFileOutput destination;
};

}

SinkPtr SplitFileOutput::createSink(SharedHeader header, const String & path, const std::shared_ptr<IPartitionStrategy> & partition_strategy) &&
{
    if (path.contains(PartitionedSink::PARTITION_ID_WILDCARD) && (!partition_strategy || !path.contains(FILE_ID_WILDCARD)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Splitting output with {{_partition_id}} requires PARTITION BY and {{_file_id}}");
    if (partition_strategy)
        return std::make_shared<PartitionedSizeSplittingSink>(partition_strategy, std::move(header), path, std::move(*this));
    return std::make_shared<SizeSplittingSink>(std::move(header), path, std::move(*this));
}

}

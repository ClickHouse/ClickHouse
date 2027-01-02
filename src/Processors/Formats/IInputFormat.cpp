#include <algorithm>
#include <optional>
#include <Processors/Formats/IInputFormat.h>
#include <IO/ReadBuffer.h>
#include <IO/UTFConvertingReadBuffer.h>
#include <IO/WithFileName.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <IO/VarInt.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{


ChunkInfoRowNumbers::ChunkInfoRowNumbers(size_t row_num_offset_, std::optional<IColumnFilter> applied_filter_)
    : row_num_offset(row_num_offset_), applied_filter(std::move(applied_filter_)) { }

ChunkInfoRowNumbers::Ptr ChunkInfoRowNumbers::clone() const
{
    auto res = std::make_shared<ChunkInfoRowNumbers>(row_num_offset);
    if (applied_filter.has_value())
        res->applied_filter.emplace(applied_filter->begin(), applied_filter->end());
    return res;
}

std::optional<size_t> getNumRowsOfBuckets(const VectorWithMemoryTracking<FileBucketInfoPtr> & buckets)
{
    size_t rows = 0;
    for (const auto & bucket : buckets)
    {
        const auto bucket_rows = bucket->getNumRows();
        if (!bucket_rows)
            return std::nullopt;
        rows += *bucket_rows;
    }
    return rows;
}

IInputFormat::IInputFormat(SharedHeader header, ReadBuffer * in_) : ISource(std::move(header)), in(in_)
{
    column_mapping = std::make_shared<ColumnMapping>();
}

Chunk IInputFormat::generate()
{
    try
    {
        Chunk res = read();
        return res;
    }
    catch (Exception & e)
    {
        auto file_name = getFileNameFromReadBuffer(getReadBuffer());
        if (!file_name.empty())
            e.addMessage(fmt::format("(in file/uri {})", file_name));
        throw;
    }
}

void IInputFormat::resetParser()
{
    if (in)
        in->ignoreAll();

    // those are protected attributes from ISource (I didn't want to propagate resetParser up there)
    finished = false;
    got_exception = false;

    getPort().getInputPort().reopen();
}

ReadBuffer & IInputFormat::wrapReadBufferForBOMIfNeeded(ReadBuffer & in_)
{
    if (need_utf_bom_detection && !typeid_cast<UTFConvertingReadBuffer *>(&in_))
    {
        auto utf_buf = std::make_unique<UTFConvertingReadBuffer>(in_, utf_replace_invalid_sequences);
        auto * res = utf_buf.get();
        addBuffer(std::move(utf_buf));
        return *res;
    }
    return in_;
}

void IInputFormat::setReadBuffer(ReadBuffer & in_)
{
    in = &wrapReadBufferForBOMIfNeeded(in_);
}

Chunk IInputFormat::getChunkForCount(size_t rows)
{
    const auto & header = getPort().getHeader();
    return cloneConstWithDefault(Chunk{header.getColumns(), 0}, rows);
}

void IInputFormat::resetOwnedBuffers()
{
    owned_buffers.clear();
}

void IInputFormat::onFinish()
{
    resetReadBuffer();
}

void IInputFormat::setBucketsToRead(const FileBucketInfoPtr & /*buckets_to_read*/)
{
}

void IInputFormat::reportSkippedUnknownField(std::string_view field_name)
{
    if (!skipped_unknown_field_callback || reported_skipped_unknown_fields.size() > max_reported_skipped_unknown_fields
        || std::ranges::find(reported_skipped_unknown_fields, field_name) != reported_skipped_unknown_fields.end())
        return;
    reported_skipped_unknown_fields.emplace_back(field_name);
    skipped_unknown_field_callback(field_name);
}

void IInputFormat::reportSkippedUnknownFieldsOfColumnMapping()
{
    const auto & indexes = column_mapping->column_indexes_for_input_fields;
    for (size_t i = 0; i < indexes.size(); ++i)
        if (!indexes[i])
            reportSkippedUnknownField(column_mapping->names_of_columns[i]);
}

}

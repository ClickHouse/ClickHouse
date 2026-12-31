#include <Storages/MergeTree/MergeTask.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Defines.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Transforms/ColumnGathererTransform.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Common/assert_cast.h>

#include <deque>
#include <boost/noncopyable.hpp>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// One part's existing rows, a block at a time as the rewrite reaches them: `_row_exists` from `pipeline` when the part
/// has one, minus the rows `delete_bitmap` kills.
class PartRowExists : private boost::noncopyable
{
public:
    PartRowExists(std::optional<QueryPipeline> pipeline_, size_t rows_count_, ConstDeleteBitmapPtr delete_bitmap_)
        : pipeline(std::move(pipeline_)), rows_count(rows_count_), delete_bitmap(std::move(delete_bitmap_))
    {
        if (pipeline)
            executor.emplace(*pipeline);
    }

    /// Whether the part has a row at `cursor`.
    bool hasRow()
    {
        while (position == block_row_exists.size())
        {
            if (!executor)
            {
                if (cursor == rows_count)
                    return false;
                block_row_exists.assign(std::min<size_t>(rows_count - cursor, DEFAULT_BLOCK_SIZE), UInt8(1));
            }
            else
            {
                Chunk chunk;
                if (!executor->pull(chunk))
                    return false;
                if (!chunk.hasRows())
                    continue;
                const auto column = chunk.getColumns().front()->convertToFullIfWrapped();
                const auto & row_exists = assert_cast<const ColumnUInt8 &>(*column).getData();
                block_row_exists.assign(row_exists.begin(), row_exists.end());
            }
            if (delete_bitmap)
                delete_bitmap->clearInFilter(cursor, block_row_exists.size(), block_row_exists.data());
            position = 0;
        }
        return true;
    }

    bool rowExists() const { return block_row_exists[position]; }

    void nextRow()
    {
        ++position;
        ++cursor;
    }

    /// The next row of the part that a row source stands for.
    size_t cursor = 0;

private:
    std::optional<QueryPipeline> pipeline;
    std::optional<PullingPipelineExecutor> executor;
    const size_t rows_count;
    const ConstDeleteBitmapPtr delete_bitmap;
    IColumn::Filter block_row_exists;
    size_t position = 0;
};

}

size_t MergeTask::rewriteRowsSources(
    ReadBuffer & in,
    WriteBuffer & out,
    std::vector<QueryPipeline> row_exists_per_part,
    std::unique_ptr<ReadBuffer> ttl_skip_flags,
    const MergeTask::GlobalRuntimeContext & global_ctx)
{
    const auto & source_parts = global_ctx.future_part->parts;
    const auto & delete_bitmaps = global_ctx.delete_bitmap_snapshot;
    /// A deque: `emplace_back` never moves an element, and a `PartRowExists` can't move, as its executor refers to its pipeline.
    std::deque<PartRowExists> parts;
    if (!row_exists_per_part.empty() || delete_bitmaps)
    {
        for (size_t part_index = 0; part_index < source_parts.size(); ++part_index)
            parts.emplace_back(
                row_exists_per_part.empty() ? std::nullopt : std::optional(std::move(row_exists_per_part[part_index])),
                source_parts[part_index]->rows_count,
                delete_bitmaps ? delete_bitmaps->bitmapAt(source_parts[part_index]->info) : nullptr);
    }
    size_t num_kept_row_sources = 0;

    auto write_row_source = [&](RowSourcePart row_source)
    {
        if (out.count() % DEFAULT_BLOCK_SIZE == 0)
            global_ctx.checkOperationIsNotCanceled();
        writeBinary(row_source.data, out);
    };

    /// Writes a skipped row source for each dropped row of the part from its cursor on, until the next kept row.
    auto write_dropped_input_rows = [&](size_t part_index)
    {
        auto & part = parts[part_index];
        for (; part.hasRow() && !part.rowExists(); part.nextRow())
            write_row_source(RowSourcePart(part_index, /*skip_flag=*/ true));
    };

    while (!in.eof())
    {
        RowSourcePart row_source;
        readBinary(row_source.data, in);
        if (row_source.getSourceNum() >= global_ctx.future_part->parts.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "rows_sources of a vertical merge refers to part {} of a merge of {} parts",
                row_source.getSourceNum(), global_ctx.future_part->parts.size());

        if (!parts.empty())
        {
            const size_t part_index = row_source.getSourceNum();
            write_dropped_input_rows(part_index);
            auto & part = parts[part_index];
            if (!part.hasRow())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "rows_sources of a vertical merge refers to row {} of part {}, past its last row",
                    part.cursor, part_index);
            part.nextRow();
        }

        if (ttl_skip_flags && !row_source.getSkipFlag())
        {
            if (ttl_skip_flags->eof())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "rows_sources of a vertical merge holds more emitted rows than TTLTransform emitted");

            UInt8 skip = 0;
            readBinary(skip, *ttl_skip_flags);
            row_source.setSkipFlag(skip);
        }

        num_kept_row_sources += !row_source.getSkipFlag();
        write_row_source(row_source);
    }

    for (size_t part_index = 0; part_index < parts.size(); ++part_index)
    {
        write_dropped_input_rows(part_index);
        if (parts[part_index].hasRow())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "rows_sources of a vertical merge ends at row {} of part {}, which has more rows",
                parts[part_index].cursor, part_index);
    }

    if (ttl_skip_flags && !ttl_skip_flags->eof())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "rows_sources of a vertical merge holds fewer emitted rows than TTLTransform emitted");

    return num_kept_row_sources;
}

}

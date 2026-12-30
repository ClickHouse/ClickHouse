#include <Storages/ObjectStorage/StreamPieceBuilder.h>

#include <Columns/IColumn.h>
#include <Core/Streaming/StreamPieceInfo.h>
#include <Processors/Formats/IInputFormat.h>
#include <Common/Exception.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

StreamPieceBuilder::StreamPieceBuilder(size_t piece_rows_)
    : piece_rows(piece_rows_)
{
    chassert(piece_rows > 0);
}

void StreamPieceBuilder::add(const String & path, Chunk chunk)
{
    if (path != current_path)
    {
        finishFile();
        current_path = path;
    }

    const size_t num_rows = chunk.getNumRows();
    if (num_rows == 0)
        return;

    const auto row_numbers_info = chunk.getChunkInfos().get<ChunkInfoRowNumbers>();
    if (!row_numbers_info)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The format of file {} does not give the row numbers that deduplication of a stream read needs", path);

    VectorWithMemoryTracking<UInt64> row_numbers;
    row_numbers.reserve(num_rows);
    if (const auto & applied_filter = row_numbers_info->applied_filter)
    {
        for (size_t i = 0; i < applied_filter->size(); ++i)
            if ((*applied_filter)[i])
                row_numbers.push_back(row_numbers_info->row_num_offset + i);
    }
    else
    {
        for (size_t i = 0; i < num_rows; ++i)
            row_numbers.push_back(row_numbers_info->row_num_offset + i);
    }

    if (row_numbers.size() != num_rows)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "A chunk of file {} has {} rows and {} row numbers", path, num_rows, row_numbers.size());

    /// A piece that gets rows after it was finished would be returned twice with the same token.
    for (size_t i = 0; i < num_rows; ++i)
    {
        if (last_row_number && row_numbers[i] <= *last_row_number)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The rows of file {} are not read in the order of the file (row {} after row {}), "
                "which deduplication of a stream read needs",
                path, row_numbers[i], *last_row_number);
        last_row_number = row_numbers[i];
    }

    const auto columns = chunk.detachColumns();
    size_t begin = 0;
    while (begin < num_rows)
    {
        const UInt64 piece = row_numbers[begin] / piece_rows;
        size_t end = begin + 1;
        while (end < num_rows && row_numbers[end] / piece_rows == piece)
            ++end;

        if (current_piece && *current_piece != piece)
            finishPiece();
        current_piece = piece;

        if (begin == 0 && end == num_rows)
        {
            current_parts.emplace_back(columns, num_rows);
        }
        else
        {
            Columns part;
            part.reserve(columns.size());
            for (const auto & column : columns)
                part.push_back(column->cut(begin, end - begin));
            current_parts.emplace_back(std::move(part), end - begin);
        }

        begin = end;
    }
}

void StreamPieceBuilder::finishFile()
{
    finishPiece();
    current_path.clear();
    last_row_number.reset();
}

void StreamPieceBuilder::finishPiece()
{
    if (!current_piece)
        return;

    Chunk piece;
    if (current_parts.size() == 1)
    {
        piece = std::move(current_parts.front());
    }
    else
    {
        size_t num_rows = 0;
        for (const auto & part : current_parts)
            num_rows += part.getNumRows();

        MutableColumns columns = current_parts.front().cloneEmptyColumns();
        for (size_t i = 0; i < columns.size(); ++i)
        {
            columns[i]->reserve(num_rows);
            for (const auto & part : current_parts)
                columns[i]->insertRangeFrom(*part.getColumns()[i], 0, part.getNumRows());
        }
        piece.setColumns(std::move(columns), num_rows);
    }

    piece.getChunkInfos().add(std::make_shared<StreamPieceInfo>(current_path + ":" + toString(*current_piece)));
    ready.push_back(std::move(piece));

    current_parts.clear();
    current_piece.reset();
}

std::optional<Chunk> StreamPieceBuilder::takeReady()
{
    if (ready.empty())
        return std::nullopt;

    Chunk piece = std::move(ready.front());
    ready.pop_front();
    return piece;
}

}

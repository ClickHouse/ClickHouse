#pragma once

#include <Processors/Chunk.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <optional>

namespace DB
{

/// Cuts the rows read from files into pieces that do not depend on the chunks of the reader:
/// a piece is the rows of one file whose row numbers in the file are in `[k * piece_rows, (k + 1) * piece_rows)`.
/// Each piece is one chunk with `StreamPieceInfo`, whose token is the path of the file and `k`.
class StreamPieceBuilder
{
public:
    explicit StreamPieceBuilder(size_t piece_rows_);

    /// The next rows of the file. The chunk must have `ChunkInfoRowNumbers`, and the rows of a file must come in the order of the file.
    void add(const String & path, Chunk chunk);

    /// The file that was read has no more rows.
    void finishFile();

    /// A complete piece, if there is one.
    std::optional<Chunk> takeReady();

private:
    void finishPiece();

    const size_t piece_rows;

    String current_path;
    std::optional<UInt64> current_piece;
    /// The parts of the current piece, in the order of the file.
    VectorWithMemoryTracking<Chunk> current_parts;
    std::optional<UInt64> last_row_number;

    DequeWithMemoryTracking<Chunk> ready;
};

}

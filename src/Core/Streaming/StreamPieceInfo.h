#pragma once

#include <Processors/Chunk.h>
#include <Common/Exception.h>
#include <base/types.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The number of rows of a file in one piece. A change of it changes the tokens: a refresh that is retried
/// after the change does not find what the failed attempt has inserted.
inline constexpr size_t STREAM_PIECE_ROWS = 65536;

/// Marks a chunk as one piece of a stream source: the same rows of the source get the same token
/// on every read, whatever the chunks of the reader are. An insert makes a deduplication token of it.
/// The rows of a piece may be transformed or filtered on the way, but a piece is never split or merged with another one.
struct StreamPieceInfo final : public ChunkInfoCloneable<StreamPieceInfo>
{
    explicit StreamPieceInfo(String token_) : token(std::move(token_)) {}
    StreamPieceInfo(const StreamPieceInfo &) = default;

    [[nodiscard]] Ptr merge(const Ptr & /* right */) const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pieces of a stream cannot be merged");
    }

    /// Identifies the piece in its source.
    String token;
};

}

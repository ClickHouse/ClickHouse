#pragma once

#include <Processors/ISimpleTransform.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageIDMaybeEmpty.h>
#include <Core/SettingsEnums.h>
#include <Common/HashTable/Hash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>


namespace DB
{

class RestoreChunkInfosTransform final : public ISimpleTransform
{
public:
    RestoreChunkInfosTransform(Chunk::ChunkInfoCollection chunk_infos_, SharedHeader header_);

    String getName() const override { return "RestoreChunkInfosTransform"; }

    void transform(Chunk & chunk) override;

private:
    Chunk::ChunkInfoCollection chunk_infos;
};


class InsertDependenciesBuilder;
using InsertDependenciesBuilderConstPtr = std::shared_ptr<const InsertDependenciesBuilder>;

class AddDeduplicationInfoTransform final : public ISimpleTransform
{
    InsertDependenciesBuilderConstPtr insert_dependencies;
    StorageIDMaybeEmpty root_view_id;
    std::string user_token;
    size_t block_number = 0;
    /// Every chunk is a piece of a stream source (see `StreamPieceInfo`), and the token of a chunk is
    /// `user_token` with the token of its piece, so that it does not depend on the chunks of the insert.
    const bool token_from_stream_pieces = false;
    /// The hashes of the tokens of the pieces: the rows of a piece that came twice would be deduplicated as inserted before.
    UnorderedSetWithMemoryTracking<UInt128, UInt128Hash> stream_piece_tokens;
public:
    explicit AddDeduplicationInfoTransform(SharedHeader header_);

    AddDeduplicationInfoTransform(
        InsertDependenciesBuilderConstPtr insert_dependencies_,
        StorageIDMaybeEmpty root_view_id_,
        std::string user_token_,
        SharedHeader header_,
        bool token_from_stream_pieces_ = false);

    String getName() const override { return "AddDeduplicationInfoTransform"; }

    void transform(Chunk & chunk) override;
};


struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

class SelectPartitionTransform final : public ISimpleTransform
{
    std::string partition_id;
    StorageMetadataPtr metadata_snapshot;
    ContextPtr context;

public:
    SelectPartitionTransform(std::string partition_id_, StorageMetadataPtr metadata_snapshot_, ContextPtr contex_, SharedHeader header_);

    String getName() const override { return "SelectPartitionTransform"; }

    void transform(Chunk &) override;
};


class UpdateDeduplicationInfoWithViewIDTransform final : public ISimpleTransform
{
public:
    UpdateDeduplicationInfoWithViewIDTransform(StorageIDMaybeEmpty view_id_, SharedHeader header_);

    String getName() const override { return "UpdateDeduplicationInfoWithViewIDTransform"; }

    void transform(Chunk & chunk) override;

private:
    StorageIDMaybeEmpty view_id;
    size_t block_number = 0;
};


}

#pragma once

#include <map>

#include <Storages/MergeTree/MergeTreeDataPartWriterOnDisk.h>
#include <Storages/MergeTree/ColumnsSubstreams.h>
#include <DataTypes/Serializations/ISerialization.h>


namespace DB
{

/// Writes data part in compact format.
class MergeTreeDataPartWriterCompact : public MergeTreeDataPartWriterOnDisk
{
    using Base = MergeTreeDataPartWriterOnDisk;

public:
    MergeTreeDataPartWriterCompact(
        const String & data_part_name_,
        const String & logger_name_,
        const SerializationByName & serializations_,
        MutableDataPartStoragePtr data_part_storage_,
        const MergeTreeIndexGranularityInfo & index_granularity_info_,
        const MergeTreeSettingsPtr & storage_settings_,
        const NamesAndTypesList & columns_list,
        const StorageMetadataPtr & metadata_snapshot_,
        const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
        const String & marks_file_extension,
        const CompressionCodecPtr & default_codec,
        const MergeTreeWriterSettings & settings,
        MergeTreeIndexGranularityPtr index_granularity_);

    void write(const Block & block, const IColumnPermutation * permutation, Block * permuted_columns_cache) override;

    void finalizeIndexGranularity() final;
    void fillChecksums(MergeTreeDataPartChecksums & checksums, NameSet & checksums_to_remove) final;
    void finish(bool sync) override;
    void cancel() noexcept override;

    size_t getNumberOfOpenStreams() const override { return 1; }

private:
    /// Finish serialization of the data. Flush rows in buffer to disk, compute checksums.
    void fillDataChecksums(MergeTreeDataPartChecksums & checksums);
    void finishDataSerialization(bool sync);

    void fillIndexGranularity(size_t index_granularity_for_block, size_t rows_in_block) override;

    /// Write block of rows into .bin file and marks in .mrk files
    /// `block_bytes` is the uncompressed size of the block estimated by `getBlockSizeForGranularity`.
    /// The estimated sizes of the granules of the block, to split it into stripes (see `writeDataBlock`).
    std::vector<size_t> getGranulesBytes(const Block & block, size_t block_bytes, const Granules & granules, size_t max_granules_per_stripe) const;

    void writeDataBlock(const Block & block, size_t block_bytes, const Granules & granules);

    /// Write a stripe: the given granules of the block, column after column.
    void writeStripe(const Block & block, const Granules & granules, bool set_vector_dimensions);

    /// Write block of rows into .bin file and marks in .mrk files, primary index in .idx file
    /// and skip indices in their corresponding files.
    void writeDataBlockPrimaryIndexAndSkipIndices(const Block & block, size_t block_bytes, const Granules & granules);

    void addToChecksums(MergeTreeDataPartChecksums & checksums);

    void addStreams(const NameAndTypePair & name_and_type) override;

    ISerialization::SerializeBinaryBulkSettings getSerializationSettings() const override;

    Block header;

    /** Simplified SquashingTransform. The original one isn't suitable in this case
      *  as it can return smaller block from buffer without merging it with larger block if last is enough size.
      * But in compact parts we should guarantee, that written block is larger or equals than index_granularity.
      */
    class ColumnsBuffer
    {
    public:
        /// `bytes` is the size of the added columns estimated by `getBlockSizeForGranularity`.
        /// The columns of the first block are kept as they are, without a copy: they may be shared with the block
        /// of the caller, and a block that forms a whole stripe is often buffered alone and then written as is.
        /// They are copied (by `IColumn::mutate`) only when the rows of the next block have to be appended.
        void add(Columns && columns, size_t bytes);
        [[nodiscard]] size_t size() const;
        [[nodiscard]] size_t bytes() const { return accumulated_bytes; }
        Columns releaseColumns();
    private:
        Columns accumulated_columns;
        /// Tracked incrementally to avoid recomputing the size of the whole buffer: `IColumn::byteSize`
        /// does not count the states of `AggregateFunction` columns, so the size is estimated by serializing them.
        size_t accumulated_bytes = 0;
    };

    struct CompleteGranules
    {
        /// The number of complete granules, starting from the current mark, that the first `rows` rows form.
        size_t num_granules = 0;
        /// The number of rows in these granules (less than `rows` if the last granule is not complete yet).
        size_t rows = 0;
    };

    CompleteGranules getCompleteGranules(size_t rows) const;

    /// Whether the buffered rows should be written as a stripe now.
    bool shouldWriteStripe(size_t rows, size_t bytes) const;

    ColumnsBuffer columns_buffer;

    /// hashing_buf -> compressed_buf -> plain_hashing -> plain_file
    std::unique_ptr<WriteBufferFromFileBase> plain_file;
    HashingWriteBuffer plain_hashing;

    /// Compressed stream which allows to write with codec.
    struct CompressedStream
    {
        CompressedWriteBuffer compressed_buf;
        HashingWriteBuffer hashing_buf;

        CompressedStream(WriteBuffer & buf, const CompressionCodecPtr & codec)
            : compressed_buf(buf, codec)
            , hashing_buf(compressed_buf) {}
    };

    using CompressedStreamPtr = std::shared_ptr<CompressedStream>;

    /// Create compressed stream for every different codec. All streams write to
    /// a single file on disk.
    /// Use std::map for deterministic iteration order — the order affects
    /// the uncompressed_hash computation in addToChecksums.
    std::map<UInt64, CompressedStreamPtr> streams_by_codec;

    /// Stream for each column's substreams path (look at addStreams).
    std::unordered_map<String, CompressedStreamPtr> compressed_streams;

    /// If marks are uncompressed, the data is written to 'marks_file_hashing' for hash calculation and then to the 'marks_file'.
    std::unique_ptr<WriteBufferFromFileBase> marks_file;
    std::unique_ptr<HashingWriteBuffer> marks_file_hashing;

    /// If marks are compressed, the data is written to 'marks_source_hashing' for hash calculation,
    /// then to 'marks_compressor' for compression,
    /// then to 'marks_file_hashing' for calculation of hash of compressed data,
    /// then finally to 'marks_file'.
    std::unique_ptr<CompressedWriteBuffer> marks_compressor;
    std::unique_ptr<HashingWriteBuffer> marks_source_hashing;
};

}

#pragma once

#include <memory>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Formats/MarkInCompressedFile.h>
#include <Storages/MergeTree/SkippingIndexCache.h>


namespace DB
{

class VectorSimilarityIndexCache;

size_t getIndexStreamFileSize(
    const IMergeTreeDataPartInfoForReader & data_part_info,
    const String & stream_name,
    const String & extension);

class MergeTreeIndexReader
{
public:
    using StreamMap = std::map<MergeTreeIndexSubstream::Type, MergeTreeReaderStream *>;

    MergeTreeIndexReader(
        MergeTreeIndexPtr index_,
        MergeTreeDataPartInfoForReaderPtr data_part_info_,
        size_t marks_count_,
        const MarkRanges & all_mark_ranges_,
        MarkCache * mark_cache,
        UncompressedCache * uncompressed_cache,
        VectorSimilarityIndexCache * vector_similarity_index_cache,
        SkippingIndexCache * skipping_index_cache,
        MergeTreeReaderSettings settings_,
        /// Only readers whose caller tolerates a cancellation exception may pass true: a throw
        /// from the marks read is reported as a corrupt part by readers that validate or load parts.
        bool interruptible_marks_read_);
    virtual ~MergeTreeIndexReader();

    void read(
        size_t mark,
        const IMergeTreeIndexCondition * condition,
        MergeTreeIndexGranulePtr & granule,
        const MarkRanges * readable_ranges,
        const IndexReadTask * index_read_task);
    void read(size_t mark, size_t current_granule_num, MergeTreeIndexBulkGranulesPtr & granules);

    /// Read up to `max_granules` consecutive granules starting from the index mark `mark_begin` using bulk
    /// deserialization, and append them to `granules` under the numbers starting from `first_granule_num`.
    /// Returns the number of granules read. It is less than `max_granules` when the granules hold enough
    /// values for one batch, see `IMergeTreeIndexBulkGranules::deserializeBinaryBulk`.
    [[nodiscard]] size_t readRange(size_t mark_begin, size_t max_granules, size_t first_granule_num, IMergeTreeIndexBulkGranules & granules);

    void adjustRightMark(size_t right_mark);
    void prefetchBeginOfRange(size_t from_mark, Priority priority);
    const StreamMap & getStreams() { return streams; }
    /// The granule the last read of a kept reader deserialized into, reused by the next task of the part instead of creating
    /// one per task. Every read deserializes into it before it is used, as the marks of one call already did.
    MergeTreeIndexGranulePtr & getReusableGranule() { return reusable_granule; }

private:
    MergeTreeIndexPtr index;
    MergeTreeDataPartInfoForReaderPtr data_part_info;
    size_t marks_count;
    MarkRanges all_mark_ranges;
    MarkCache * mark_cache;
    UncompressedCache * uncompressed_cache;
    VectorSimilarityIndexCache * vector_similarity_index_cache;
    SkippingIndexCache * skipping_index_cache;
    MergeTreeReaderSettings settings;
    const bool interruptible_marks_read;
    const bool is_vector_similarity_index;

    /// Empty if the part is not Active: such parts are removed soon, so their granules are not cached.
    String cache_key_prefix;
    /// Only the block number changes between lookups.
    SkippingIndexCacheKey skipping_index_cache_key;
    std::shared_ptr<SkippingIndexCacheCell> current_block;

    StreamMap streams;
    std::vector<std::unique_ptr<MergeTreeReaderStream>> stream_holders;

    uint8_t version = 0;
    size_t stream_mark = 0;
    MergeTreeIndexGranulePtr reusable_granule;

    void initStreamIfNeeded();
    void loadGranule(
        MergeTreeIndexGranulePtr & res,
        size_t mark,
        const IMergeTreeIndexCondition * condition,
        const MarkRanges * readable_ranges,
        const IndexReadTask * index_read_task);
    MergeTreeIndexGranules loadBlockOfGranules(size_t block_number);
};

}

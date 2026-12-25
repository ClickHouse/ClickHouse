#pragma once

#include <memory>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/MergeTreeIndexPrefetch.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Formats/MarkInCompressedFile.h>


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
        MergeTreeReaderSettings settings_,
        /// Only readers whose caller tolerates a cancellation exception may pass true: a throw
        /// from the marks read is reported as a corrupt part by readers that validate or load parts.
        bool interruptible_marks_read_,
        /// Set only for the analysis on data read with `use_skip_indexes_prefetch`, see `IndexPrefetchBudget`.
        IndexPrefetchBudget * prefetch_budget_);
    virtual ~MergeTreeIndexReader();

    void read(
        size_t mark,
        const IMergeTreeIndexCondition * condition,
        MergeTreeIndexGranulePtr & granule,
        const MarkRanges * readable_ranges,
        const IndexReadTask * index_read_task);
    void read(size_t mark, size_t current_granule_num, MergeTreeIndexBulkGranulesPtr & granules);
    void adjustRightMark(size_t right_mark);
    /// Starts reading the granule at `from_mark` (see `IMergeTreeIndexGranule::prefetchWithMultipleStreams`). The next
    /// `read` of that mark consumes the prefetch, a read of another mark drops it.
    void prefetchBeginOfRange(size_t from_mark, const IMergeTreeIndexCondition * condition, Priority priority);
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
    MergeTreeReaderSettings settings;
    const bool interruptible_marks_read;
    IndexPrefetchBudget * const prefetch_budget;
    const bool is_vector_similarity_index;

    StreamMap streams;
    std::vector<std::unique_ptr<MergeTreeReaderStream>> stream_holders;

    uint8_t version = 0;
    size_t stream_mark = 0;
    MergeTreeIndexGranulePtr reusable_granule;

    /// The granule that started the reads of `prefetchBeginOfRange`, and the slots of the reads it does not keep itself.
    /// Declared last: the granule may hold streams that refer to the members above.
    size_t prefetched_mark = 0;
    std::vector<IndexPrefetchSlot> prefetch_slots;
    MergeTreeIndexGranulePtr prefetched_granule;

    void initStreamIfNeeded();
    MergeTreeIndexDeserializationState makeDeserializationState(
        const IMergeTreeIndexCondition * condition, const MarkRanges * readable_ranges, const IndexReadTask * index_read_task) const;
};

}

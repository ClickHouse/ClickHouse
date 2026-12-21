#pragma once

#include <memory>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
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
        bool interruptible_marks_read_);
    virtual ~MergeTreeIndexReader();

    void read(
        size_t mark,
        const IMergeTreeIndexCondition * condition,
        MergeTreeIndexGranulePtr & granule,
        const MarkRanges * readable_ranges,
        const IndexReadTask * index_read_task);
    void read(size_t mark, size_t current_granule_num, MergeTreeIndexBulkGranulesPtr & granules);
    void adjustRightMark(size_t right_mark);
    void prefetchBeginOfRange(size_t from_mark, Priority priority);
    const StreamMap & getStreams() { return streams; }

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
    const bool is_vector_similarity_index;

    StreamMap streams;
    std::vector<std::unique_ptr<MergeTreeReaderStream>> stream_holders;

    uint8_t version = 0;
    size_t stream_mark = 0;

    /// Added to the profile events once, when the reader is destroyed: an increment per granule costs about as much as
    /// reading a small granule.
    size_t granules_read = 0;
    /// The first granule, which opens the streams, is timed apart; the others are sampled at `skip_index_read_time_sample_rate`.
    UInt64 sample_threshold = 0;
    UInt64 first_granule_nanoseconds = 0;
    UInt64 sampled_nanoseconds = 0;

    [[nodiscard]] bool isTimedGranule() const;
    void addReadTime(UInt64 nanoseconds);

    void initStreamIfNeeded();
};

}

#pragma once

#include <memory>
#include <atomic>
#include <mutex>
#include <Common/UnorderedMapWithMemoryTracking.h>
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
        const IndexReadTask * index_read_task,
        bool text_index_read_postings = true);
    void read(size_t mark, size_t current_granule_num, MergeTreeIndexBulkGranulesPtr & granules);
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
    MergeTreeReaderSettings settings;
    const bool interruptible_marks_read;
    const bool is_vector_similarity_index;

    StreamMap streams;
    std::vector<std::unique_ptr<MergeTreeReaderStream>> stream_holders;

    uint8_t version = 0;
    size_t stream_mark = 0;
    MergeTreeIndexGranulePtr reusable_granule;

    void initStreamIfNeeded();
};

/// The text index granules of one part, shared by its read tasks that evaluate the skip indexes over their own ranges.
/// Each is analyzed once, over the ranges of the part, without reading postings, and every task reads the postings of
/// its own rows (see `MergeTreeIndexGranuleText::readPostingsForRows`). The analysis looks the tokens up in the dictionary
/// of the part and may scan it for patterns, which costs the same over any rows: the tasks of a part, which start
/// together, would all do it at once, and over the rows of one task the scan for patterns is skipped as too costly.
struct TextIndexGranulesOfPart
{
    /// Held while the granules are built.
    std::mutex mutex;
    /// Set once the granules are built: they are only read after that, without the mutex.
    std::atomic<bool> ready = false;
    /// By the name of the index. An index without an entry is not evaluated over the part, e.g. a part without its file.
    UnorderedMapWithMemoryTracking<String, MergeTreeIndexGranulePtr> granules;
};

}

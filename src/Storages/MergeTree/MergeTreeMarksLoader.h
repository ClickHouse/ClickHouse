#pragma once

#include <IO/ReadSettings.h>
#include <Storages/MarkCache.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

#include <atomic>
#include <future>
#include <optional>

namespace DB
{

struct MergeTreeIndexGranularityInfo;
struct MarkRanges;
using MarksPtr = MarkCache::MappedPtr;
class Threadpool;
class ReadBuffer;

/// Reads the ranges of a marks file that marks which are loaded on demand miss
/// (see `MarksInCompressedFile::isLoadedOnDemand`). Thread safe.
class MergeTreeMarksFileReader
{
public:
    MergeTreeMarksFileReader(MergeTreeDataPartInfoForReaderPtr data_part_reader_, const String & mrk_path_, const ReadSettings & read_settings_);

    /// Reads from the file the blocks that the marks [begin, end) need and that `marks` do not have yet.
    void loadMissingMarks(const MarksInCompressedFile & marks, size_t begin, size_t end) const;

    /// The same for the marks of the rows of `ranges` and for the row after every range, with `num_columns_in_mark`
    /// marks in a row. The blocks that are close to each other in the file are read together, so the ranges take
    /// as few reads as possible.
    void loadMissingMarks(const MarksInCompressedFile & marks, const MarkRanges & ranges, size_t num_columns_in_mark) const;

    /// Whether `loadMissingMarks` has anything to read for these ranges.
    [[nodiscard]] bool hasMissingMarks(const MarksInCompressedFile & marks, const MarkRanges & ranges, size_t num_columns_in_mark) const;

private:
    const MergeTreeDataPartInfoForReaderPtr data_part_reader;
    const String mrk_path;
    const ReadSettings read_settings;

    void readFileRange(const MarksInCompressedFile & marks, MarksInCompressedFile::FileRange missing_range) const;
};

using MergeTreeMarksFileReaderPtr = std::shared_ptr<const MergeTreeMarksFileReader>;

/// Class that helps to get marks by indexes.
/// Always thread safe.
/// Marks can be shared between several threads
/// that read columns from the same file.
class MergeTreeMarksGetter
{
public:
    /// `mark_cache_` and `cache_key_` tell where `marks_` are cached, if they are. They are needed only for marks
    /// that are decoded on demand: such marks grow while they are read, and the cache has to know their size.
    /// `file_reader_` is for marks that are loaded on demand: it reads the blocks with the marks that are asked for.
    MergeTreeMarksGetter(
        MarkCache::MappedPtr marks_, size_t num_columns_in_mark_, MarkCache * mark_cache_ = nullptr, MarkCache::Key cache_key_ = {},
        MergeTreeMarksFileReaderPtr file_reader_ = nullptr);

    [[nodiscard]] MarkInCompressedFile getMark(size_t row_index, size_t column_index) const;

    /// Tells which ranges of rows the marks will be asked for. Marks that are loaded on demand are read from the file
    /// for all these ranges at once, instead of a read for every mark that is not loaded when it is asked for.
    void loadMarksOfRanges(const MarkRanges & ranges) const;
    [[nodiscard]] size_t getNumColumns() const { return num_columns_in_mark; }

private:
    const MarkCache::MappedPtr marks;
    const size_t num_columns_in_mark;
    MarkCache * const mark_cache;
    const MarkCache::Key cache_key;
    const MergeTreeMarksFileReaderPtr file_reader;
    const bool decoded_on_demand;
    const bool loaded_on_demand;

    /// Tells the cache that `marks` have grown, or replaces them in the cache with the bit-packed marks.
    void updateCache() const;
    /// For a read or a decoding of marks that has failed: what was loaded or decoded before the failure stays in the
    /// marks, so the cache has to know about it, and the caller throws the exception of the failure on. If the update
    /// fails too, it is logged, and a later user of the marks makes it (see `MarksInCompressedFile::requestCacheUpdate`).
    void updateCacheAfterFailure() const noexcept;
};

using MergeTreeMarksGetterPtr = std::unique_ptr<const MergeTreeMarksGetter>;

/// Marks stored as a byte range of a file rather than as a marks file of their own: compressed blocks of non-adaptive
/// marks, whatever the part's mark type.
struct MergeTreeMarksSlice
{
    size_t begin = 0;
    size_t end = 0;
};

/// Class that helps to load marks on demand.
/// Thread safe, but locks while loading marks.
class MergeTreeMarksLoader
{
public:
    /// `decode_all_marks_` is for a caller that wants all the marks to be ready, such as prewarming of the mark cache:
    /// the marks of a compressed file are decoded as a whole instead of being decoded on demand.
    MergeTreeMarksLoader(
        MergeTreeDataPartInfoForReaderPtr data_part_reader_,
        MarkCache * mark_cache_,
        const String & mrk_path,
        size_t marks_count_,
        const MergeTreeIndexGranularityInfo & index_granularity_info_,
        bool save_marks_in_cache_,
        const ReadSettings & read_settings_,
        ThreadPool * load_marks_threadpool_,
        size_t num_columns_in_mark_,
        bool use_streaming_compression_,
        bool decode_all_marks_ = false,
        std::optional<MergeTreeMarksSlice> slice_ = {});

    ~MergeTreeMarksLoader();

    void startAsyncLoad();
    /// The same for a reader of the rows of `ranges`. If the marks are loaded on demand, the job reads the marks of
    /// these ranges from the file too, so that the reads of the marks files of the streams of a reader overlap,
    /// as the loads of whole files do.
    void startAsyncLoad(const MarkRanges & ranges);
    /// For a reader that goes on to other rows with the marks it has loaded: if they are loaded on demand, a job
    /// reads the marks of `ranges` that are missing, for the same reason. A reader that needs a mark before the job
    /// has read it waits for the range of the file that the job has claimed, or reads the mark itself.
    void startAsyncLoadOfRanges(const MarkRanges & ranges);
    MergeTreeMarksGetterPtr loadMarks();
    size_t getNumColumns() const { return num_columns_in_mark; }

private:
    const MergeTreeDataPartInfoForReaderPtr data_part_reader;
    MarkCache * const mark_cache;
    const String mrk_path;
    const size_t marks_count;
    const MergeTreeIndexGranularityInfo & index_granularity_info;
    const bool save_marks_in_cache;
    const ReadSettings read_settings;
    const size_t num_columns_in_mark;
    const bool use_streaming_compression;
    const bool decode_all_marks;
    const std::optional<MergeTreeMarksSlice> slice;

    std::mutex load_mutex;
    MarkCache::MappedPtr marks;
    /// Created when marks that are loaded on demand are met.
    MergeTreeMarksFileReaderPtr file_reader;

    /// The decompressed marks and their format, or the marks of a compressed file kept in memory as it is.
    struct OpenedMarks
    {
        std::unique_ptr<ReadBuffer> reader;
        bool adaptive = false;
        size_t mark_size = 0;
        String path_for_errors;
        /// Set instead of `reader` when the marks are decoded on demand from the file in memory,
        /// or when they are loaded on demand from the file.
        MarkCache::MappedPtr retained_marks;
    };
    /// Opens the marks file, or the slice of it.
    OpenedMarks openMarksReader();
    MarkCache::Key getCacheKey() const;
    MergeTreeMarksFileReaderPtr getFileReader();
    MergeTreeMarksGetterPtr makeGetter();
    MarkCache::MappedPtr loadMarksImpl();
    MarkCache::MappedPtr loadMarksSync();
    std::future<MarkCache::MappedPtr> loadMarksAsync();

    std::future<MarkCache::MappedPtr> future;
    /// The ranges whose marks the asynchronous job loads, if the marks are loaded on demand.
    std::shared_ptr<const MarkRanges> ranges_to_load_asynchronously;
    /// The jobs of `startAsyncLoadOfRanges`. The destructor waits for them, as it waits for `future`.
    VectorWithMemoryTracking<std::future<void>> range_futures;

    /// Tells the cache that marks which are loaded on demand have grown, or replaces them in the cache with the
    /// bit-packed marks, as `MergeTreeMarksGetter` does after it has read a mark: a job that loads marks does it
    /// itself, because its reader may never ask for a mark.
    void updateCache(const MarkCache::MappedPtr & loaded_marks) const;
    /// The same as `MergeTreeMarksGetter::updateCacheAfterFailure`.
    void updateCacheAfterFailure(const MarkCache::MappedPtr & loaded_marks) const noexcept;
    ThreadPool * load_marks_threadpool;
    std::atomic<bool> is_canceled{false};
};

using MergeTreeMarksLoaderPtr = std::shared_ptr<MergeTreeMarksLoader>;

class IMergeTreeDataPart;
struct MergeTreeSettings;

/// Adds computed marks for part to the marks cache.
void addMarksToCache(const IMergeTreeDataPart & part, const PlainMarksByName & cached_marks, MarkCache * mark_cache);

/// Removes cached marks for all columns from part.
void removeMarksFromCache(const IMergeTreeDataPart & part, MarkCache * mark_cache);

/// Returns the list of columns suitable for prewarming of mark cache according to settings.
Names getColumnsToPrewarmMarks(const MergeTreeSettings & settings, const NamesAndTypesList & columns_list);

}

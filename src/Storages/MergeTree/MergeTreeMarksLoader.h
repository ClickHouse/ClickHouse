#pragma once

#include <IO/ReadSettings.h>
#include <Storages/MarkCache.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Common/ThreadPool_fwd.h>

#include <atomic>
#include <future>

namespace DB
{

struct MergeTreeIndexGranularityInfo;
using MarksPtr = MarkCache::MappedPtr;
class Threadpool;

/// Class that helps to get marks by indexes.
/// Always thread safe.
/// Marks can be shared between several threads
/// that read columns from the same file.
class MergeTreeMarksGetter
{
public:
    /// `mark_cache_` and `cache_key_` tell where `marks_` are cached, if they are. They are needed only for marks
    /// that are decoded on demand: such marks grow while they are read, and the cache has to know their size.
    MergeTreeMarksGetter(
        MarkCache::MappedPtr marks_, size_t num_columns_in_mark_, MarkCache * mark_cache_ = nullptr, MarkCache::Key cache_key_ = {});

    [[nodiscard]] MarkInCompressedFile getMark(size_t row_index, size_t column_index) const;
    [[nodiscard]] size_t getNumColumns() const { return num_columns_in_mark; }

private:
    const MarkCache::MappedPtr marks;
    const size_t num_columns_in_mark;
    MarkCache * const mark_cache;
    const MarkCache::Key cache_key;
    const bool decoded_on_demand;

    /// Tells the cache that `marks` have grown, or replaces them in the cache with the bit-packed marks.
    void updateCache() const;
};

using MergeTreeMarksGetterPtr = std::unique_ptr<const MergeTreeMarksGetter>;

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
        bool decode_all_marks_ = false);

    ~MergeTreeMarksLoader();

    void startAsyncLoad();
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

    std::mutex load_mutex;
    MarkCache::MappedPtr marks;

    MarkCache::Key getCacheKey() const;
    MergeTreeMarksGetterPtr makeGetter() const;
    MarkCache::MappedPtr loadMarksSync();
    std::future<MarkCache::MappedPtr> loadMarksAsync();
    MarkCache::MappedPtr loadMarksImpl();

    std::future<MarkCache::MappedPtr> future;
    ThreadPool * load_marks_threadpool;
    std::atomic<bool> is_canceled{false};
};

using MergeTreeMarksLoaderPtr = std::shared_ptr<MergeTreeMarksLoader>;

class IMergeTreeDataPart;
struct MergeTreeSettings;
class IDataPartStorage;
struct MergeTreeDataPartChecksums;

/// If a marks file expected by a part is missing on disk, logs the part's columns and its checksums and
/// on-disk listings, then throws a typed NO_FILE_IN_DATA_PART naming the part, the file and whether it is
/// listed in the checksums. Returns (no throw) when the file is actually present. Call only from the error
/// path of a marks read so a successful load pays nothing and a file vanishing mid-read is still diagnosed.
void throwIfMarksFileMissing(
    const IDataPartStorage & data_part_storage,
    const MergeTreeDataPartChecksums & checksums,
    const NamesAndTypesList & columns,
    const String & part_name,
    const String & mrk_path);

/// Adds computed marks for part to the marks cache.
void addMarksToCache(const IMergeTreeDataPart & part, const PlainMarksByName & cached_marks, MarkCache * mark_cache);

/// Removes cached marks for all columns from part.
void removeMarksFromCache(const IMergeTreeDataPart & part, MarkCache * mark_cache);

/// Returns the list of columns suitable for prewarming of mark cache according to settings.
Names getColumnsToPrewarmMarks(const MergeTreeSettings & settings, const NamesAndTypesList & columns_list);

}

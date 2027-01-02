#pragma once

#include <Disks/IDisk.h>

#include <Storages/FileLog/Buffer_fwd.h>
#include <Storages/FileLog/FileLogDirectoryWatcher.h>

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Storages/IStorage.h>
#include <Common/SettingsChanges.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <atomic>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>

namespace re2
{
class RE2;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class FileLogDirectoryWatcher;
struct FileLogSettings;

class StorageFileLog final : public IStorage, WithContext
{
public:
    StorageFileLog(
        const StorageID & table_id_,
        ContextPtr context_,
        const ColumnsDescription & columns_,
        const String & path_,
        const String & metadata_base_path_,
        const String & format_name_,
        std::unique_ptr<FileLogSettings> settings,
        const String & comment,
        LoadingStrictnessLevel mode);

    using Files = std::vector<String>;

    std::string getName() const override { return "FileLog"; }

    bool noPushingToViewsOnInserts() const override { return true; }

    void startup() override;
    void shutdown(bool is_drop) override;
    /// Stops reading, which is all that the shutdown does.
    void stopBackgroundWrites() override;
    bool hasBackgroundWrites() const override { return true; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    void drop() override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;
    void alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    const auto & getFormatName() const { return format_name; }

    enum class FileStatus : uint8_t
    {
        OPEN, /// First time open file after table start up.
        NO_CHANGE,
        UPDATED,
        REMOVED,
    };

    struct FileContext
    {
        FileStatus status = FileStatus::OPEN;
        UInt64 inode{};
        std::optional<std::ifstream> reader = std::nullopt;
        /// The last attempt to open the file failed for a reason of the file itself (missing, not readable).
        bool open_failed = false;
    };

    struct FileMeta
    {
        String file_name;
        UInt64 last_writen_position = 0;
        UInt64 last_open_end = 0;
        /// Since the table was loaded, not stored on disk.
        UInt64 num_records_read = 0;
        bool operator!() const { return file_name.empty(); }
    };

    using InodeToFileMeta = std::unordered_map<UInt64, FileMeta>;
    using FileNameToContext = std::unordered_map<String, FileContext>;

    struct FileInfos
    {
        InodeToFileMeta meta_by_inode;
        FileNameToContext context_by_name;
        /// File names without path.
        Names file_names;
    };

    auto & getFileInfos() { return file_infos; }

    String getFullMetaPath(const String & file_name) const { return std::filesystem::path(metadata_base_path) / file_name; }
    String getFullDataPath(const String & file_name) const { return std::filesystem::path(root_data_path) / file_name; }

    static UInt64 getInode(const String & file_name);

    void openFilesAndSetPos();

    /// Used in FileLogSource when finish generating all blocks.
    /// Each stream responsible for close its files and store meta.
    void closeFilesAndStoreMeta(size_t start, size_t end);

    /// Used in FileLogSource after generating every block
    void storeMetas(size_t start, size_t end);

    static void assertStreamGood(const std::ifstream & reader);

    template <typename K, typename V>
    static V & findInMap(std::unordered_map<K, V> & map, const K & key)
    {
        if (auto it = map.find(key); it != map.end())
            return it->second;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The key {} doesn't exist.", key);
    }

    void increaseStreams();
    void reduceStreams();

    void wakeUp();

    /// The next read of `file_name` starts at `offset`, or at its current end if `offset` is not set;
    /// without `file_name`, every file is read again from the beginning.
    void resetReadPosition(const std::optional<String> & file_name, std::optional<UInt64> offset);

    const auto & getFileLogSettings() const { return filelog_settings; }

    /// Read state of one file, shown in `system.filelog_files`.
    struct FileStatistics
    {
        String file_name;
        UInt64 offset = 0;
        UInt64 num_records_read = 0;
        UInt64 last_poll_time = 0;
        /// All files of a failed round share one copy of the message.
        std::shared_ptr<const String> last_exception;
        UInt64 last_exception_time = 0;
        bool stuck = false;
        bool open_failed = false;
    };
    using InodeToFileStatistics = UnorderedMapWithMemoryTracking<UInt64, FileStatistics>;

    InodeToFileStatistics getFileStatistics() const;

    /// A file smaller than its stored offset was truncated in place and is read again from its start.
    static UInt64 getReadOffset(UInt64 stored_offset, UInt64 file_size) { return file_size < stored_offset ? 0 : stored_offset; }

    const LoggerPtr & getLog() const { return log; }

    void setReadMoreAfterSkippedRecords() { read_more_after_skipped_records = true; }

    /// The file name matches the globs of `path`, if any.
    bool fileNameMatches(const String & file_name) const;

private:
    friend class ReadFromStorageFileLog;

    ContextMutablePtr filelog_context;
    std::unique_ptr<FileLogSettings> filelog_settings;

    const String path;
    bool path_is_directory = true;

    /// If path argument of the table is a regular file, it equals to user_files_path
    /// otherwise, it equals to user_files_path/ + path_argument/, e.g. path
    String root_data_path;
    String metadata_base_path;

    /// Set when the file name of `path` has globs.
    std::shared_ptr<const re2::RE2> file_name_matcher;

    FileInfos file_infos;

    const String format_name;
    LoggerPtr log;

    DiskPtr disk;

    uint64_t milliseconds_to_wait;

    /// In order to avoid data race, using a naive trick to forbid execute two select
    /// simultaneously, although read is not useful in this engine. Using an atomic
    /// variable to records current unfinishing streams, then if have unfinishing streams,
    /// later select should forbid to execute.
    std::atomic<int> running_streams = 0;

    std::mutex mutex;
    bool has_new_events = false;
    std::condition_variable cv;

    std::mutex file_infos_mutex;

    /// Separate from `file_infos_mutex`, which a read round holds for its whole duration.
    mutable std::mutex file_statistics_mutex;
    InodeToFileStatistics file_statistics TSA_GUARDED_BY(file_statistics_mutex);

    /// Written by openFilesAndSetPos under file_infos_mutex, read by threadFunc without it.
    std::atomic<bool> has_files_to_reopen = false;

    /// Set by a stream that stopped after skipping broken records before the end of its files.
    std::atomic<bool> read_more_after_skipped_records = false;

    struct TaskContext
    {
        BackgroundSchedulePoolTaskHolder holder;
        std::atomic<bool> stream_cancelled {false};
        explicit TaskContext(BackgroundSchedulePoolTaskHolder&& task_) : holder(std::move(task_))
        {
        }
    };
    std::shared_ptr<TaskContext> task;

    std::unique_ptr<FileLogDirectoryWatcher> directory_watch;

    /// Written under `file_infos_mutex`. The background task, its only writer after the constructor, reads it without the mutex.
    bool path_loaded = false;

    /// Finds the files of `path` and starts to watch its directory. Can be called again after it has thrown.
    void loadPath();
    bool tryLoadPath();

    void loadFiles();

    void loadMetaFiles(bool attach);

    /// The directory watcher reports when the file is removed, renamed or replaced (not a change of a symlink's target).
    bool isTrackedByDirectoryEvents(const String & file_name) const;

    void threadFunc();
    void increaseWaitTime();

    size_t getPollMaxBatchSize() const;
    size_t getMaxBlockSize() const;
    size_t getPollTimeoutMillisecond() const;

    bool streamToViews(VectorWithMemoryTracking<UInt64> & round_inodes);
    bool checkDependencies(const StorageID & table_id);

    void syncFileStatistics();
    void eraseFileStatistics(UInt64 inode);
    void setFileProgress(UInt64 inode, const FileMeta & meta);
    void setFilePolled(UInt64 inode);
    void setFileOpenFailed(UInt64 inode, String error);
    void setFileOpened(UInt64 inode);
    void setFilesException(VectorWithMemoryTracking<UInt64> inodes, String exception);
    void setFilesConsuming(const VectorWithMemoryTracking<UInt64> & inodes);

    bool updateFileInfos();

    /// Apply a "file `file_name` now refers to a regular file with `inode`" event
    /// (shared by `DW_ITEM_ADDED` and `DW_ITEM_MOVED_TO` branches).
    /// If the name was previously tracked with a different inode (delete+recreate
    /// or rename-over), cleans up the stale `meta_by_inode` entry and removes the
    /// stale on-disk meta file, guarded by filename ownership: we only drop the
    /// stale entry if it still claims this `file_name`, so that a rename pair
    /// re-assigning the old inode to a different filename earlier in the batch
    /// is not clobbered. Leaves `context_by_name[file_name]` at `{OPEN, inode}`
    /// and pushes the name into `file_names` exactly once.
    void onFileAppeared(const String & file_name, UInt64 inode);

    /// The file is read under another name that still has it (a hard link).
    bool isReadUnderOtherName(const String & file_name, UInt64 inode) const;

    size_t getTableDependentCount() const;

    /// Used in shutdown()
    void serialize() const;
    /// Used in FileSource closeFileAndStoreMeta(file_name).
    void serialize(UInt64 inode, const FileMeta & file_meta) const;
    /// Writes the meta file of `file_meta` to a temporary path and returns that path.
    String writeTemporaryMeta(UInt64 inode, const FileMeta & file_meta) const;

    void deserialize();
    void checkOffsetIsValid(const String & filename, UInt64 offset) const;

    struct ReadMetadataResult
    {
        FileMeta metadata;
        UInt64 inode = 0;
    };
    ReadMetadataResult readMetadata(const String & filename) const;

    static VirtualColumnsDescription createVirtuals(StreamingHandleErrorMode handle_error_mode);
};

/// Resolves a relative `path` against `user_files_path`, unless it is already inside `user_files_path` from the working directory.
String resolveFileLogPath(const String & path, const String & user_files_path);

}

#pragma once

#include <Storages/FileLog/DirectoryWatcherBase.h>

#include <Common/Logger_fwd.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace DB
{
class Exception;
class StorageFileLog;

class FileLogDirectoryWatcher
{
public:
    struct EventInfo
    {
        DirectoryWatcherBase::DirectoryEventType type;
        std::string callback;
        uint64_t cookie = 0;
    };

    /// Events are accumulated as a flat chronologically-ordered sequence so that
    /// consumers see the cross-name order matching the kernel-emitted order
    /// (within a single batch). The previous per-name aggregation was an
    /// `unordered_map`, which dropped global ordering and made rename pairs
    /// (`DW_ITEM_MOVED_FROM` on one name + `DW_ITEM_MOVED_TO` on another)
    /// race against unrelated events on a third name.
    using Events = std::vector<std::pair<std::string, EventInfo>>;

    struct Error
    {
        bool has_error = false;
        std::string error_msg = {};
    };

    /// `read_files_` maps the inodes of the files the table reads when the watcher is created to the names it reads them
    /// under, including the names that the globs of the path exclude.
    FileLogDirectoryWatcher(
        const std::string & path_, StorageFileLog & storage_, std::unordered_map<uint64_t, std::string> read_files_, ContextPtr context_);
    ~FileLogDirectoryWatcher() = default;

    Events getEventsAndReset();

    Error getErrorAndReset();

    [[nodiscard]] const std::string & getPath() const;

    /// The kernel has dropped the watch, e.g. because the directory was deleted: no event comes anymore.
    [[nodiscard]] bool isWatchRemoved() const { return watch_removed; }

private:
    friend class DirectoryWatcherBase;
    void onItemAdded(const DirectoryWatcherBase::DirectoryEvent & ev);
    void onItemRemoved(const DirectoryWatcherBase::DirectoryEvent & ev);
    void onItemModified(const DirectoryWatcherBase::DirectoryEvent & ev);
    void onItemMovedFrom(const DirectoryWatcherBase::DirectoryEvent & ev);
    void onItemMovedTo(const DirectoryWatcherBase::DirectoryEvent & ev);
    void onError(const Exception &);
    /// Hands the events of one watcher pass to `getEventsAndReset` together.
    void commitEvents();

    const std::string path;

    StorageFileLog & storage;

    /// Used only by the watcher thread on macOS, which watches only the files the table may read.
    const std::unordered_map<uint64_t, std::string> read_files;

    /// Note, in order to avoid data race found by fuzzer, put events before dw,
    /// such that when this class destruction, dw will be destructed before events.
    /// The data race is because dw create a separate thread to monitor file events
    /// and put into events, then if we destruct events first, the monitor thread still
    /// running, it may access events during events destruction, leads to data race.
    /// And we should put other members before dw as well, because all of them can be
    /// accessed in thread created by dw.
    Events events;
    /// Events of the current watcher pass, used only by the watcher thread.
    Events pending;

    /// Dedup state for repeated `DW_ITEM_MODIFIED` events within a single
    /// batch. The original aggregation stored this per-name in `FileEvents`;
    /// with a flat event list we keep it as a side set, cleared together with
    /// `events` on `getEventsAndReset`.
    std::unordered_set<std::string> modified_seen;

    LoggerPtr log;

    std::mutex mutex;

    Error error;

    std::atomic<bool> watch_removed = false;

    std::unique_ptr<DirectoryWatcherBase> dw;
};
}

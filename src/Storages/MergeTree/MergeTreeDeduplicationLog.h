#pragma once
#include <base/StringViewHash.h>
#include <Core/Types.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Disks/IDisk.h>
#include <functional>
#include <map>
#include <list>
#include <mutex>
#include <string>
#include <unordered_map>

namespace DB
{

/// Description of dedupliction log
struct MergeTreeDeduplicationLogNameDescription
{
    /// Path to log
    std::string path;

    /// How many entries we have in log
    size_t entries_count{};
};

/// Simple string-key HashTable with fixed size based on STL containers.
/// Preserves order using linked list and remove elements
/// on overflow in FIFO order.
template <typename V>
class LimitedOrderedHashMap
{
private:
    struct ListNode
    {
        std::string key;
        V value;
    };
    using Queue = std::list<ListNode>;
    using IndexMap = std::unordered_map<std::string_view, typename Queue::iterator, StringViewHash>;

    Queue queue;
    IndexMap map;
    size_t max_size;
public:
    using iterator = typename Queue::iterator;
    using const_iterator = typename Queue::const_iterator;
    using reverse_iterator = typename Queue::reverse_iterator;
    using const_reverse_iterator = typename Queue::const_reverse_iterator;

    explicit LimitedOrderedHashMap(size_t max_size_)
        : max_size(max_size_)
    {}

    [[nodiscard]] bool contains(const std::string & key) const
    {
        return map.find(key) != map.end();
    }

    [[nodiscard]] V get(const std::string & key) const
    {
        return map.at(key)->value;
    }

    [[nodiscard]] size_t size() const
    {
        return queue.size();
    }

    void setMaxSize(size_t max_size_)
    {
        max_size = max_size_;
        while (size() > max_size)
        {
            map.erase(queue.front().key);
            queue.pop_front();
        }
    }

    bool erase(const std::string & key)
    {
        auto it = map.find(key);
        if (it == map.end())
            return false;

        auto queue_itr = it->second;
        map.erase(it);
        queue.erase(queue_itr);

        return true;
    }

    bool insert(const std::string & key, const V & value)
    {
        auto it = map.find(key);
        if (it != map.end())
            return false;

        if (size() == max_size)
        {
            map.erase(queue.front().key);
            queue.pop_front();
        }

        ListNode elem{key, value};
        auto itr = queue.insert(queue.end(), elem);
        map.emplace(itr->key, itr);
        return true;
    }

    void clear()
    {
        map.clear();
        queue.clear();
    }

    iterator begin() { return queue.begin(); }
    [[nodiscard]] const_iterator begin() const { return queue.cbegin(); }
    iterator end() { return queue.end(); }
    [[nodiscard]] const_iterator end() const { return queue.cend(); }

    reverse_iterator rbegin() { return queue.rbegin(); }
    [[nodiscard]] const_reverse_iterator rbegin() const { return queue.crbegin(); }
    reverse_iterator rend() { return queue.rend(); }
    [[nodiscard]] const_reverse_iterator rend() const { return queue.crend(); }
};

/// Fixed-size log for deduplication in non-replicated MergeTree.
/// Stores records on disk for zero-level parts in human-readable format:
///  operation   part_name       partition_id_check_sum
///  1           88_18_18_0      88_10619499460461868496_9553701830997749308
///  2           77_14_14_0      77_15147918179036854170_6725063583757244937
///  2           77_15_15_0      77_14977227047908934259_8047656067364802772
///  1           77_20_20_0      77_15147918179036854170_6725063583757244937
/// Also stores them in memory in hash table with limited size.
class MergeTreeDeduplicationLog
{
public:
    /// `may_write_shared_state_`, when set, is consulted immediately before every write to the
    /// shared on-disk state: appending records and rotating / dropping outdated logs, both
    /// during `load` and in the steady-state `addPart` / `dropPart` paths. Used under
    /// `leader_election`, where the log directory is shared between server processes and only
    /// a node whose lease is still fresh may rewrite it: the caller's entry-point lease check
    /// can go stale by the time the log mutation runs (a reload can outlast the lease, a
    /// heartbeat can stall mid-INSERT), and on object storage without append support every
    /// append finalizes and rotates whole log files, so a stale writer would clobber the log
    /// files the next leader is writing.
    MergeTreeDeduplicationLog(
        const std::string & logs_dir_,
        size_t deduplication_window_,
        const MergeTreeDataFormatVersion & format_version_,
        DiskPtr disk_,
        std::function<bool()> may_write_shared_state_ = {});

    struct AddPartResult
    {
        MergeTreePartInfo part_info;
        std::string block_id;
    };
    /// Add part into in-memory hash table and to disk
    /// Return empty block_id and part info if insertion was successful.
    /// Otherwise, in case of duplicate, return block_id with the collision and previous part name with same hash (useful for logging)
    std::vector<AddPartResult> addPart(const std::vector<std::string> & block_id, const MergeTreePartInfo & part);

    /// The read-only half of `addPart`: return the conflicts an `addPart` with these block ids
    /// would return, without writing anything. Under `leader_election` the insert path checks
    /// for duplicates with this before publishing the part and calls `addPart` only after the
    /// fenced commit succeeded, so a publish rejected by the leader fence cannot leave durable
    /// block ids of a failed `INSERT` behind for the next leader to deduplicate retries against.
    std::vector<AddPartResult> getDuplicates(const std::vector<std::string> & block_ids);

    /// Whether at least one of the block ids is already present, so `addPart` would report a duplicate.
    bool containsAny(const std::vector<std::string> & block_ids);

    /// Remove all covered parts from in memory table and add DROP records to the disk.
    /// Without `include_covered_parts`, only the entries of exactly this part are removed.
    /// Under `leader_election` this is also the reconciliation primitive: right after `load`,
    /// the new leader calls it with the range of every active *empty* covering part — such a
    /// part means all data in its range was dropped, so any surviving block id in it belongs
    /// to a `DROP`/`DETACH`/`TRUNCATE`/`REPLACE PARTITION` whose deduplication-log `DROP`
    /// records were never written (the previous leader died, or its lease went stale, between
    /// retiring the partition and updating the log).
    /// With `sync_to_disk`, every record written so far is fsynced before returning, even if there was nothing to remove:
    /// the covered records may have been evicted from the window by newer records, and the eviction is durable only if they are.
    /// A failure to sync is propagated. After such a failure, every later call with `sync_to_disk` throws,
    /// because the removal may not be durable.
    void dropPart(const MergeTreePartInfo & drop_part_info, bool sync_to_disk = false, bool include_covered_parts = true);

    /// The parts that the block ids in memory belong to, each once.
    std::vector<MergeTreePartInfo> getPartInfos() const;

    /// Load history from disk. Ignores broken logs, unless `throw_on_broken_log` is set: then an error
    /// reading any log propagates, because a partial history can silently drop a retried insert (a missing
    /// `DROP` record) or let it be duplicated (a missing `ADD` record). Used on a `leader_election`
    /// takeover, which retries on the next heartbeat instead of enabling writes with a partial history.
    void load(bool throw_on_broken_log = false);

    void setDeduplicationWindowSize(size_t deduplication_window_);

    void shutdown();

    /// Stop the log and cancel the open writer WITHOUT finalizing it. Called on leadership
    /// loss under `leader_election`: on object storage without append support the writer
    /// points at the next numbered log file in `WriteMode::Rewrite`, so finalizing it later
    /// (from `shutdown`, the destructor, or when the reload on a future leadership
    /// reacquisition replaces this object) would overwrite a log file the intervening leader
    /// already owns, losing deduplication history. Idempotent, like `shutdown`.
    void discard();

    ~MergeTreeDeduplicationLog();
private:
    const std::string logs_dir;
    /// Size of deduplication window
    size_t deduplication_window;

    /// See the constructor comment. Empty for tables that own their data outright.
    const std::function<bool()> may_write_shared_state;

    /// How often we create new logs. Not very important,
    /// default value equals deduplication_window * 2
    size_t rotate_interval;
    const MergeTreeDataFormatVersion format_version;

    /// Current log number. Always growing number.
    size_t current_log_number = 0;

    /// All existing logs in order of their numbers
    std::map<size_t, MergeTreeDeduplicationLogNameDescription> existing_logs;

    /// In memory hash-table
    LimitedOrderedHashMap<MergeTreePartInfo> deduplication_map;

    /// Writer to the current log file
    std::unique_ptr<WriteBufferFromFileBase> current_writer;

    /// Overall mutex because we can have a lot of concurrent inserts
    mutable std::mutex state_mutex;

    /// Disk where log is stored
    DiskPtr disk;
    const bool disk_supports_writing_with_append;

    bool stopped{false};

    /// A durable removal (`dropPart` with `sync_to_disk`) did not complete: its records are already removed from memory,
    /// but they may be lost on disk, and syncing the log again does not prove otherwise. Further durable removals fail.
    bool durable_drop_failed{false};

    /// Some records written by this process may be lost on disk: a log failed to be flushed or synced, and its writer
    /// was canceled. Durable removals fail then, because they rely on all the records written so far being durable.
    bool records_may_be_lost{false};

    /// Start new log
    void rotate();

    /// Remove all old logs with non-needed records for deduplication_window
    void dropOutdatedLogs();

    /// Execute both previous methods if needed
    void rotateAndDropIfNeeded();

    /// The same after writing records, when a failure must not be reported as a failure of the operation
    void rotateAndDropIfNeededAfterWrite();

    /// Make sure `current_writer` can accept records, opening or replacing it if it cannot.
    /// The writer is opened lazily on the first written record: finalizing an appending writer
    /// that has written nothing leaves a phantom blob in the log file's metadata on object storages.
    void prepareToWrite();

    /// Load single log from disk. In case of corruption throws exceptions
    size_t loadSingleLog(const std::string & path);

    /// For a shared log, on `load`: skip the log number that a former leader may still be uploading,
    /// and publish an empty log with the next number. See the comment in the implementation.
    void skipLogNumberOfFormerLeader();

    /// For a shared log, on `load`: remove the empty logs before the newest one, which the takeovers leave behind.
    void dropEmptyLogsOfFormerLeaders();

    /// Which mutation of the shared on-disk state the lease check in front of it guards. Only
    /// selects which test failpoints are armed — the lease check itself is the same everywhere.
    enum class WriteStage : uint8_t
    {
        /// Nothing has been written by the current call yet.
        FirstRecordOfBatch,
        /// Appending another record of a `dropPart` batch whose earlier records are already written.
        NextRecordOfBatch,
        /// Rotating / dropping whole log files after a record of this batch was written. On
        /// object storage without append support this finalizes the current numbered log file
        /// and opens the next one with `WriteMode::Rewrite`, so it is a separate window in which
        /// a stale writer could clobber the log sequence the next leader already owns.
        RotationAfterRecord,
    };

    /// Throw `TABLE_IS_READ_ONLY` if `may_write_shared_state` is set and reports the lease as
    /// no longer fresh. Called immediately before every mutation of the shared on-disk state —
    /// per record inside `dropPart` and again before every rotation, because each of its records
    /// can rotate whole shared log files on object storage without append support. The `ADD`
    /// records of one `addPart` call are fenced once before and once after the batch, so that
    /// they become durable all together or not at all (see `addPart`).
    void assertMayWriteSharedState(WriteStage stage = WriteStage::FirstRecordOfBatch) const;
};

}

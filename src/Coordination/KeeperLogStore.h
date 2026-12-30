#pragma once
#include <libnuraft/log_store.hxx>
#include <Core/Types.h>
#include <Common/SharedMutex.h>
#include <Coordination/Changelog.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/Keeper4LWInfo.h>
#include <base/defines.h>

#include <functional>

namespace DB
{

/// Wrapper around Changelog class. Implements RAFT log storage.
class KeeperLogStore : public nuraft::log_store
{
public:
    KeeperLogStore(LogFileSettings log_file_settings, FlushSettings flush_settings, ReadAheadSettings readahead_settings, KeeperContextPtr keeper_context);

    /// Read log storage from filesystem starting from last_commited_log_index
    void init(uint64_t last_commited_log_index, uint64_t logs_to_keep, bool load_last_commited_entry = false);

    uint64_t start_index() const override;

    uint64_t next_slot() const override;

    /// return last entry from log
    nuraft::ptr<nuraft::log_entry> last_entry() const override;

    /// Append new entry to log
    uint64_t append(nuraft::ptr<nuraft::log_entry> & entry) override;

    /// Remove all entries starting from index and write entry into index position
    void write_at(uint64_t index, nuraft::ptr<nuraft::log_entry> & entry) override;

    /// Return entries between [start, end).
    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> log_entries(uint64_t start, uint64_t end) override;

    static constexpr int32_t NO_PEER_ID = -1;

    /// Return entries between [start, end) with total size limited by batch_size_hint_in_bytes.
    /// peer_id identifies the follower peer; NO_PEER_ID disables read-ahead.
    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>
    log_entries_ext(uint64_t start, uint64_t end, int64_t batch_size_hint_in_bytes, int32_t peer_id) override TSA_NO_THREAD_SAFETY_ANALYSIS;

    /// Return entry at index
    nuraft::ptr<nuraft::log_entry> entry_at(uint64_t index) override;

    /// for_commit=true routes through the commit read-ahead reader under a SHARED changelog_lock,
    /// unlike entry_at which requires the exclusive lock.
    nuraft::ptr<nuraft::log_entry> entry_at_ext(uint64_t index, bool for_commit) override TSA_NO_THREAD_SAFETY_ANALYSIS;

    bool is_conf(uint64_t index) override;

    /// Term if the index
    uint64_t term_at(uint64_t index) override;

    /// Serialize entries in interval [index, index + cnt). Throws if the log does not have all of them.
    nuraft::ptr<nuraft::buffer> pack(uint64_t index, int32_t cnt) override TSA_NO_THREAD_SAFETY_ANALYSIS;

    /// Apply serialized entries starting from index
    void apply_pack(uint64_t index, nuraft::buffer & pack) override;

    /// Entries from last_log_index can be removed from memory and from disk
    bool compact(uint64_t last_log_index) override;

    /// Remove all entries, the next one gets index last_log_index + 1
    bool discard_all(uint64_t last_log_index) override;

    /// Called with the argument of every `discard_all` after the entries are removed
    void setDiscardAllCallback(std::function<void(uint64_t)> callback);

    /// Call fsync to the stored data
    bool flush() override;

    /// Flush logstore and call shutdown of background thread in changelog
    bool flushChangelogAndShutdown();

    /// Current log storage size
    uint64_t size() const;

    uint64_t last_durable_index() override;

    /// Wait until all appended logs are durable, without requesting a flush (see `end_of_append_batch`)
    void waitAllLogsDurable();

    /// Flush batch of appended entries
    void end_of_append_batch(uint64_t start_index, uint64_t count) override;

    /// Get entry with latest config in logstore
    nuraft::ptr<nuraft::log_entry> getLatestConfigChange() const;

    void setRaftServer(const nuraft::ptr<nuraft::raft_server> & raft_server);

    void getKeeperLogInfo(KeeperLogInfo & log_info) const;

    std::vector<KeeperChangelogStatus> getChangelogsStatus() const;

    /// Test-only: forwards to Changelog::getReaderDecodedBytesForTests.
    size_t getReaderDecodedBytesForTests(int32_t reader_id) const;

    /// Test-only: forwards to Changelog::hasCommitReaderForTests.
    bool hasCommitReaderForTests() const;

    /// Test-only: forwards to Changelog::setForceSerialStartupReadForTesting.
    void setForceSerialStartupReadForTesting(bool value);

private:
    mutable SharedMutex changelog_lock;
    LoggerPtr log;
    Changelog changelog TSA_GUARDED_BY(changelog_lock);
    std::function<void(uint64_t)> discard_all_callback;
};

}

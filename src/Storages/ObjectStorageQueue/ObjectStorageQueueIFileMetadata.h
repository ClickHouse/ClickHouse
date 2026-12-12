#pragma once
#include <optional>
#include <Core/Types.h>
#include <Common/logger_useful.h>
#include <Common/ZooKeeper/ZooKeeper.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

class ZooKeeperWithFaultInjection;

/// A base class to work with single file metadata in keeper.
/// Metadata can have type Ordered or Unordered.
class ObjectStorageQueueIFileMetadata
{
public:
    struct FileStatus
    {
        explicit FileStatus(const std::string & path_) : path(path_) {}

        enum class State : uint8_t
        {
            Processing,
            Processed,
            Failed,
            None
        };

        void setProcessingEndTime();
        /// Set how much time it took to list this object from s3.
        void setGetObjectTime(size_t elapsed_ms);
        void onProcessing();
        /// Called with the state which keeper has for the file, when this server failed to take
        /// it for processing. The state was not set through this file status, but a `Failed`
        /// state can still come from a node which this server created.
        void onStateObservedInKeeper(State observed_state);
        void onProcessed();
        void reset();
        void onFailed(const std::string & exception);
        void updateState(State state_);

        std::string getException() const;

        std::mutex processing_lock;

        const std::string path;
        std::atomic<State> state = State::None;
        std::atomic<size_t> processed_rows = 0;
        std::atomic<time_t> processing_start_time = 0;
        std::atomic<time_t> processing_end_time = 0;
        std::atomic<size_t> retries = 0;
        std::atomic<UInt64> get_object_time_ms = 0;
        std::atomic<uint64_t> generation{0};  /// Incremented on every state transition, for eviction race detection
        /// Non-zero only while `state` is a `Processing` state which was read from keeper instead
        /// of being set by the processor which holds the file: the time of that observation.
        std::atomic<time_t> processing_observed_in_keeper_time = 0;

    private:
        /// Forget everything the previous state left behind: the data of the processing
        /// attempt of this server (rows, timings, exception) and `processing_observed_in_keeper_time`.
        void resetAttempt();

        mutable std::mutex last_exception_mutex;
        std::string last_exception;
    };
    using FileStatusPtr = std::shared_ptr<FileStatus>;

    /// Helper structure for storing the flag of presence or absence of a node in the keeper.
    struct PartitionLastProcessedFileInfo
    {
        /// Flag if node exists. For existing node need to call `set`, for non-existing - `create`.
        bool exists;
        /// Last processed path for this partition.
        std::string file_path;
    };

    /// Used only in Ordered mode with partitioning (HIVE or REGEX mode).
    /// Key: <processed_node_path>/<partition_key>
    /// Value: last processed file info
    /// Explanation:
    ///    Used to collect `requests` list via preparePartitionProcessedRequests
    ///    to set values for each <processed_node_path>/<partition_key>.
    using PartitionLastProcessedFileInfoMap = std::unordered_map<std::string, PartitionLastProcessedFileInfo>;

    struct LastProcessedFileInfo
    {
        /// Last processed path for some hive partition.
        std::string file_path;
        /// Position of record in `requests` list with keeper commands.
        /// Used to avoid double creation of Keeper node with same path.
        /// Instead more actual record overrides old one in the `requests` list.
        size_t index;
    };

    /// Used only in Ordered mode.
    /// Key: <processed_node_path> (without <hive_part>)
    /// Value: last processed file info
    /// Explanation:
    ///    Used to collect `requests` list via prepareProcessedRequests
    ///    to set values for each <processed_node_path>.
    using LastProcessedFileInfoMap = std::unordered_map<std::string, LastProcessedFileInfo>;
    using LastProcessedFileInfoMapPtr = std::shared_ptr<LastProcessedFileInfoMap>;

    explicit ObjectStorageQueueIFileMetadata(
        const std::string & path_,
        const std::string & zookeeper_name_,
        const std::string & processing_node_path_,
        const std::string & processed_node_path_,
        const std::string & failed_node_path_,
        FileStatusPtr file_status_,
        size_t max_loading_retries_,
        std::atomic<UInt64> & loading_retries_ref_,
        std::atomic<size_t> & metadata_ref_count_,
        bool use_persistent_processing_nodes_,
        const std::atomic<size_t> & processing_state_cache_ttl_seconds_,
        LoggerPtr log_);

    virtual ~ObjectStorageQueueIFileMetadata();

    /// Get path from current file metadata.
    [[nodiscard]] const std::string & getPath() const { return path; }
    /// Get maximum number of retries for file processing.
    [[nodiscard]] size_t getMaxTries() const { return max_loading_retries; }
    /// Get file status.
    /// File status is an in-memory processing info of the file, containing:
    /// number of processed rows, processing time, exception, etc.
    FileStatusPtr getFileStatus() { return file_status; }

    [[nodiscard]] const std::string & getProcessingPath() const { return processing_node_path; }
    [[nodiscard]] const std::string & getProcessorInfo() const { return processor_info; }

    static std::string generateProcessingID();

    enum class PathState
    {
        /// The path has been successfully processed.
        Processed,
        /// The path has permanently failed; the failure message is populated.
        Failed,
        /// The path has not been processed yet (or its status is unknown).
        Unknown,
    };

    /// Check Keeper to determine whether this file has already been processed or failed.
    /// Sets `failure_message` when the result is `Failed`.
    /// If `retries_out` is non-null and the result is `Failed`, it is set to the retry
    /// count stored in Keeper (from either the terminal failed node or a live `.retriable`
    /// marker) so callers can revalidate a lowered `loading_retries` limit even when their
    /// own in-memory cache is cold (e.g. after a restart or on a different replica).
    /// If `is_terminal_out` is non-null and the result is `Failed`, it is set to true when
    /// the failure came from the terminal `/failed/<hash>` node (permanent, not retryable
    /// regardless of a later-raised `loading_retries`) and false when it came from a live
    /// `.retriable` marker (still eligible for the live retry-limit comparison).
    virtual PathState getPathState(
        std::string & failure_message, UInt64 * retries_out, bool * is_terminal_out, Coordination::Stat * retriable_stat_out) const = 0;

    /// Cheap check for a fresh file (state == None): only probes the live
    /// `.retriable` marker (a single Keeper read), which nothing in the
    /// downstream claim path (claim-multi / claim loop) checks on its own.
    /// Does NOT recheck processed/failed terminal nodes - the downstream
    /// claim path already does that cheaply as part of its own Keeper call.
    /// Returns true if the marker's stored retry count is at or above the
    /// current `loading_retries` limit (file should not be claimed).
    bool isRetriableMarkerExhausted() const;

    /// Called when isRetriableMarkerExhausted() returns true: atomically converts the
    /// exhausted `.retriable` marker into a terminal `/failed/<hash>` node, so the file
    /// becomes visible to and cleanable by failed_files_ttl_sec / SYSTEM DROP S3QUEUE
    /// FAILED FILES instead of remaining stuck forever (neither retryable nor cleanable).
    /// Best-effort: returns false (and leaves nothing changed) on any Keeper error or a
    /// concurrent race with another replica doing the same terminalization - safe to call
    /// again on the next attempt at this file regardless of the outcome.
    bool tryTerminalizeExhaustedRetriableMarker() const;

    [[nodiscard]] const std::string & getFailedNodePath() const { return failed_node_path; }
    [[nodiscard]] const std::string & getProcessedNodePath() const { return processed_node_path; }

    /// Populate the `.retriable` marker cache from a batched lookup done by the
    /// caller (see addClearRetriableRequestIfExists()), so success-path cleanup
    /// for this file does not need its own Keeper read. `std::nullopt` means the
    /// marker does not exist.
    void setRetriableNodeStat(std::optional<Coordination::Stat> stat) const { retriable_node_stat_cache = stat; }

    [[nodiscard]] virtual bool useBucketsForProcessing() const { return false; }
    [[nodiscard]] virtual size_t getBucket() const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Buckets are not supported"); }

    /// Try set file as Processing.
    bool trySetProcessing();
    /// Reset processing
    /// (file will not be set neither as Failed nor Processed,
    /// simply Processing state will be cancelled).
    void resetProcessing();

    /// Prepare keeper requests, required to set file as Processed.
    /// `created_nodes` is a helper index for hive partitioning case,
    /// keeps values and indexes of already inserted commands
    /// to avoid double creation with the same path.
    void prepareProcessedRequests(Coordination::Requests & requests,
        LastProcessedFileInfoMapPtr created_nodes = nullptr);
    /// Prepare keeper requests, required to set file as Failed.
    void prepareFailedRequests(
        Coordination::Requests & requests,
        const std::string & exception_message,
        bool reduce_retry_count);

    /// Prepare keeper requests to save partition last processed files (for HIVE or REGEX partitioning modes).
    virtual void preparePartitionProcessedMap(PartitionLastProcessedFileInfoMap & /* file_map */) {}

    struct SetProcessingResponseIndexes
    {
        size_t processed_path_doesnt_exist_idx = 0;
        size_t failed_path_doesnt_exist_idx = 0;
        size_t create_processing_node_idx = 0;
    };
    /// Prepare requests, required to set file as processing.
    std::optional<SetProcessingResponseIndexes> prepareSetProcessingRequests(
        Coordination::Requests & requests,
        const std::string & processing_id);
    /// Prepare requests, required to reset file's processing state.
    /// `clear_retriable`: also remove a live `.retriable` marker in the same multi.
    /// Only safe when the file is known to have succeeded (e.g. a bucket's non-max
    /// Processed file in ordered mode) - never set this for an actual failure reset,
    /// or a file that is still genuinely retry-pending would lose its retry count.
    virtual void prepareResetProcessingRequests(Coordination::Requests & requests, bool clear_retriable);

    /// Do some work after prepared requests to set file as Processed succeeded.
    void finalizeProcessed();
    /// Do some work after prepared requests to set file as Failed succeeded.
    void finalizeFailed(const std::string & exception_message);
    /// Do some work after prepared requests reset processing without marking as failed.
    void finalizeResetProcessing();

    /// Whether prepareFailedRequests just reset processing
    /// without actually marking the file as failed.
    [[nodiscard]] bool wasProcessingResetWithoutFailure() const { return processing_reset_without_failure; }
    /// Whether the file was given up on for good (see `permanently_failed`).
    [[nodiscard]] bool wasPermanentlyFailed() const { return permanently_failed; }
    /// Do some work after prepared requests to set file as Processing succeeded.
    /// `file_state` is a file state,
    /// which we find out after unsuccessfully attempting to set file as processing.
    void afterSetProcessing(bool success, std::optional<FileStatus::State> file_state);

    void setUncertainCommit() { uncertain_commit = true; }

    /// A struct, representing information stored in keeper for a single file.
    struct NodeMetadata
    {
        std::string file_path; /// Ignored in hive partitioning case, subnodes hive_path=>file_name used instead.
        UInt64 last_processed_timestamp = 0;
        std::string last_exception;
        UInt64 retries = 0;

        [[nodiscard]] std::string toString() const;
        static NodeMetadata fromString(const std::string & metadata_str);
    };

protected:
    /// Returns a single-component Keeper node name for the given file path.
    /// Raw file paths contain '/' and cannot be used directly as Keeper node names,
    /// so SipHash64 of the path is used instead.
    static std::string getNodeName(const std::string & path);

    virtual std::pair<bool, FileStatus::State> setProcessingImpl() = 0;
    virtual void prepareProcessedRequestsImpl(Coordination::Requests & requests,
        LastProcessedFileInfoMapPtr created_nodes) = 0;

    virtual SetProcessingResponseIndexes prepareProcessingRequestsImpl(Coordination::Requests &,
        const std::string &)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method prepareProcesingRequestsImpl is not implemented");
    }
    virtual void prepareFailedRequestsImpl(Coordination::Requests & requests, bool retriable);

    virtual void debugFinalizeProcessed();
    virtual void debugFinalizeFailed();
    virtual void debugFinalizeResetProcessing();

    /// Whether the cached file status alone already tells that the file
    /// must not be processed, so keeper does not have to be asked at all.
    [[nodiscard]] bool hasNonProcessableState() const;

    const std::string path;
    const std::string zookeeper_name;
    const std::string node_name;
    const FileStatusPtr file_status;
    const size_t max_loading_retries;
    /// Live reference to the table-level loading_retries setting, so that claim-time,
    /// exhausted-marker, and commit-time failure decisions honor an
    /// ALTER TABLE ... MODIFY SETTING made while this file metadata object already exists
    /// (`max_loading_retries` above is the construction-time snapshot).
    std::atomic<UInt64> & loading_retries_ref;
    const std::atomic<size_t> & metadata_ref_count;
    const bool use_persistent_processing_nodes;
    const std::atomic<size_t> & processing_state_cache_ttl_seconds;
    const std::string processing_node_path;
    const std::string processed_node_path;
    const std::string failed_node_path;

    NodeMetadata node_metadata;
    LoggerPtr log;

    /// Whether processing node was created by us.
    bool created_processing_node = false;
    /// Set when a commit failed after a ZooKeeper retry (possible "failed after operation"):
    /// the multi-op may have succeeded in ZK but the connection was lost before we received
    /// the response. In this case the destructor must check ownership before removing the
    /// processing node rather than asserting it.
    bool uncertain_commit = false;
    /// Whether prepareFailedRequests just reset processing without actually
    /// marking the file as failed (when reduce_retry_count was false).
    bool processing_reset_without_failure = false;
    /// Whether prepareFailedRequests gave up on the file for good, i.e. created
    /// the terminal /failed node rather than a retriable one (retries exhausted,
    /// or retries are disabled altogether).
    bool permanently_failed = false;
    /// Id of the processor, which is put into processing node.
    /// Can be used to check if processing node was created by us or by someone else.
    std::string processor_info;

    /// Cached result of a batched `.retriable` marker existence check done by the
    /// caller (ObjectStorageQueueSource::prepareCommitRequests) before its commit
    /// loop, so per-file success-path cleanup does not repeat a synchronous Keeper
    /// read for every file. Unset means "not checked by the caller" - callers that
    /// don't populate it (or paths outside the batched commit loop) get a direct
    /// fallback read instead, so correctness never depends on the cache being warm.
    /// Outer optional: whether the batched lookup checked this file at all
    /// Outer optional: cached state (nullopt = unpopulated).
    /// Inner optional: retriable marker path if present.
    mutable std::optional<std::optional<Coordination::Stat>> retriable_node_stat_cache;

    /// If a live `.retriable` marker exists for this file, add its removal to
    /// `requests` (with the version from the cache set via setRetriableNodeStat(),
    /// or from a direct read if the cache was never populated). Shared by every
    /// success-path cleanup site (prepareProcessedRequestsImpl in both Unordered
    /// and Ordered mode, and prepareResetProcessingRequests's clear_retriable path)
    /// to avoid repeating the same tryGet-then-conditionally-remove logic. A no-op
    /// when failed_node_path is empty (exclusive mode, which never tracks retries
    /// via Keeper).
    void addClearRetriableRequestIfExists(Coordination::Requests & requests) const;

    bool checkProcessingOwnership(std::shared_ptr<ZooKeeperWithFaultInjection> zk_client);

    static NodeMetadata createNodeMetadata(const std::string & path, const std::string & exception = {}, size_t retries = 0);

    static std::string getProcessorInfo(const std::string & processor_id);
};

}

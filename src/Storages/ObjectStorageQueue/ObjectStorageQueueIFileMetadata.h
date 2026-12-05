#pragma once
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

        std::string getException() const;

        std::mutex processing_lock;

        const std::string path;
        std::atomic<State> state = State::None;
        std::atomic<size_t> processed_rows = 0;
        std::atomic<time_t> processing_start_time = 0;
        std::atomic<time_t> processing_end_time = 0;
        std::atomic<size_t> retries = 0;
        std::atomic<UInt64> get_object_time_ms = 0;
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
        /// Keeper version observed when the partition was first seen in this commit; the `set` is
        /// conditional on it, so a concurrent pointer advance fails the commit instead.
        int version = -1;
        /// False when the pointer is already strictly ahead of every file of this batch in the
        /// partition: writing the batch's max would regress the pointer, so the node is untouched.
        bool rewrite = true;
        /// The raw value of the partition pointer observed in keeper when it was first seen in
        /// this commit (empty when the node does not exist). Files whose own pointer is already
        /// strictly ahead of them can never be re-read, so this value decides whether the loss
        /// of their rows in a destination-less batch must be made visible (Failed).
        std::string observed_pointer;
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
    virtual PathState getPathState(std::string & failure_message) const = 0;

    /// Whether the processed pointer is already strictly ahead of this file, so it can no
    /// longer be re-read: in a destination-less batch the loss of its rows must then be made
    /// visible. No-op for metadata types without a processed pointer (unordered, exclusive).
    virtual bool isOvertakenByProcessedPointer() const { return false; }

    /// Snapshot of the processed pointer for a destination-less commit: whether the pointer is
    /// strictly ahead of the file, plus the bucket node's version and value (nullopt: absent).
    struct ProcessedPointerSnapshot
    {
        bool overtaken = false;
        std::optional<int32_t> bucket_version;
        /// The value (max processed file) of the bucket node: a file with no partition entry
        /// is hidden by it.
        std::optional<std::string> bucket_value;
    };
    virtual ProcessedPointerSnapshot getProcessedPointerSnapshot() const { return {}; }

    [[nodiscard]] const std::string & getFailedNodePath() const { return failed_node_path; }
    [[nodiscard]] const std::string & getProcessedNodePath() const { return processed_node_path; }
    /// The bucket-level processed pointer node. The default is the (possibly partitioned)
    /// processed node, which equals it when partitioning produces no key; ordered overrides it.
    [[nodiscard]] virtual const std::string & getProcessedBucketPath() const { return processed_node_path; }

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
    /// Permanently fail this file (Failed node, processing node removed, no pointer writes)
    /// without the retry bookkeeping of `prepareFailedRequests`.
    void prepareFailedRequestsNoRetry(Coordination::Requests & requests, const std::string & exception_message);

    /// Prepare keeper requests to save partition last processed files (for HIVE or REGEX
    /// partitioning modes). When `advance` is false the partition pointers are only observed,
    /// never written: a destination-less batch must not hide the files it returns for a re-read.
    virtual void preparePartitionProcessedMap(PartitionLastProcessedFileInfoMap & /* file_map */, bool /* advance */) {}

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
    virtual void prepareResetProcessingRequests(Coordination::Requests & requests);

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
    /// Message recorded when a file is failed because it was overtaken by the processed pointer before its
    /// commit, while its reader had no destination (no materialized views), so its rows were not persisted.
    static inline const std::string OvertakenWithoutPersistenceMessage =
        "File was overtaken by the processed pointer before its commit while its reader had no destination "
        "(no materialized views): its rows were not persisted anywhere";
    /// Recorded when a destination-less commit lost the race with a concurrent commit that
    /// advanced the processed pointer between its pointer snapshot and its Keeper commit.
    static inline const std::string RaceLostMessage =
        "The processed pointer was advanced by a concurrent commit between this batch's pointer "
        "snapshot and its Keeper commit, while its reader had no destination (no materialized "
        "views): the rows were not persisted anywhere, so the file is marked failed";
    /// Whether the file must be finalized as Failed due to OvertakenWithoutPersistence (the reader had no
    /// destination, so its rows were discarded instead of being inserted into views).
    [[nodiscard]] bool wasOvertakenWithoutPersistence() const { return overtaken_without_persistence.load(); }
    void markOvertakenWithoutPersistence() { overtaken_without_persistence = true; }
    /// Whether the file's processing was reset while it is still readable: its commit batch had no
    /// destination (rows not persisted) and its own processed pointer is still behind it, so the
    /// file was returned to the queue for a re-read instead of being consumed.
    [[nodiscard]] bool wasReturnedForReread() const { return returned_for_reread; }
    void markReturnedForReread() { returned_for_reread = true; }
    /// Whether the rows of the current commit batch were persisted by their reader (views or query output).
    /// Set per batch before the processed requests are prepared; read by the ordered overtaken check.
    void setCommitRowsPersisted(bool rows_persisted) { commit_rows_persisted = rows_persisted; }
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
    /// Whether the file was overtaken by the processed pointer before its commit while its reader had no
    /// destination (no views), so it must be finalized as Failed instead of Processed.
    std::atomic<bool> overtaken_without_persistence{false};
    /// Whether the file was returned to the queue (processing reset, pointer still behind it)
    /// after a destination-less commit, so it must be finalized as reset instead of Processed.
    bool returned_for_reread = false;
    /// Rows of the current commit batch were persisted by the reader (see setCommitRowsPersisted).
    bool commit_rows_persisted = true;
    /// Whether prepareFailedRequests gave up on the file for good, i.e. created
    /// the terminal /failed node rather than a retriable one (retries exhausted,
    /// or retries are disabled altogether).
    bool permanently_failed = false;
    /// Id of the processor, which is put into processing node.
    /// Can be used to check if processing node was created by us or by someone else.
    std::string processor_info;

    bool checkProcessingOwnership(std::shared_ptr<ZooKeeperWithFaultInjection> zk_client);

    static NodeMetadata createNodeMetadata(const std::string & path, const std::string & exception = {}, size_t retries = 0);

    static std::string getProcessorInfo(const std::string & processor_id);
};

}

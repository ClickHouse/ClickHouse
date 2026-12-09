#pragma once
#include <Storages/ObjectStorageQueue/ObjectStorageQueueIFileMetadata.h>
#include <filesystem>
#include <Common/logger_useful.h>

namespace DB
{

class ObjectStorageQueueUnorderedFileMetadata : public ObjectStorageQueueIFileMetadata
{
public:
    using Bucket = size_t;

    explicit ObjectStorageQueueUnorderedFileMetadata(
        const std::string & zk_path,
        const std::string & path_,
        FileStatusPtr file_status_,
        size_t max_loading_retries_,
        std::atomic<UInt64> & loading_retries_ref_,
        std::atomic<size_t> & metadata_ref_count_,
        bool use_persistent_processing_nodes_,
        const std::atomic<size_t> & processing_state_cache_ttl_seconds_,
        const std::string & zookeeper_name_,
        LoggerPtr log_);

    static std::vector<std::string> getMetadataPaths() { return {"processed", "failed", "processing", "persistent_processing"}; }

    /// Return vector of indexes of filtered paths.
    static void filterOutProcessedAndFailed(
        std::vector<std::string> & paths,
        const std::string & zk_path_,
        const std::string & zookeeper_name_,
        LoggerPtr log_);

    PathState getPathState(
        std::string & failure_message, UInt64 * retries_out, bool * is_terminal_out, Coordination::Stat * retriable_stat_out = nullptr) const override;

private:
    std::pair<bool, FileStatus::State> setProcessingImpl() override;
    void prepareProcessedRequestsImpl(Coordination::Requests & requests, LastProcessedFileInfoMapPtr created_nodes) override;
    SetProcessingResponseIndexes prepareProcessingRequestsImpl(
        Coordination::Requests & requests,
        const std::string & processing_id) override;
};

}

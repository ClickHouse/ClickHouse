#include <base/pathToString.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueUnorderedFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Interpreters/Context.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNEXPECTED_ZOOKEEPER_ERROR;
}

ObjectStorageQueueUnorderedFileMetadata::ObjectStorageQueueUnorderedFileMetadata(
    const std::string & zk_path,
    const std::string & path_,
    FileStatusPtr file_status_,
    size_t max_loading_retries_,
    std::atomic<UInt64> & loading_retries_ref_,
    std::atomic<size_t> & metadata_ref_count_,
    bool use_persistent_processing_nodes_,
    const std::atomic<size_t> & processing_state_cache_ttl_seconds_,
    const std::string & zookeeper_name_,
    LoggerPtr log_)
    : ObjectStorageQueueIFileMetadata(
        path_,
        zookeeper_name_,
        /* processing_node_path */zkutil::joinZooKeeperPath(zk_path, "processing", getNodeName(path_)),
        /* processed_node_path */zkutil::joinZooKeeperPath(zk_path, "processed", getNodeName(path_)),
        /* failed_node_path */zkutil::joinZooKeeperPath(zk_path, "failed", getNodeName(path_)),
        file_status_,
        max_loading_retries_,
        loading_retries_ref_,
        metadata_ref_count_,
        use_persistent_processing_nodes_,
        processing_state_cache_ttl_seconds_,
        log_)
{
    LOG_TEST(log, "Path: {}, node_name: {}, max_loading_retries: {}, "
             "processed_path: {}, processing_path: {}, failed_path: {}",
             path, node_name, max_loading_retries,
             processed_node_path, processing_node_path, failed_node_path);
}

ObjectStorageQueueUnorderedFileMetadata::SetProcessingResponseIndexes
ObjectStorageQueueUnorderedFileMetadata::prepareProcessingRequestsImpl(
    Coordination::Requests & requests,
    const std::string & processing_id)
{
    auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
    processor_info = getProcessorInfo(processing_id);

    SetProcessingResponseIndexes result;

    /// 1. Check processed node does not exist
    result.processed_path_doesnt_exist_idx = requests.size();
    zkutil::addCheckNotExistsRequest(requests, *zk_client, processed_node_path);

    /// 2. Check failed node does not exist
    result.failed_path_doesnt_exist_idx = requests.size();
    zkutil::addCheckNotExistsRequest(requests, *zk_client, failed_node_path);

    /// 3. Create processing node
    result.create_processing_node_idx = requests.size();
    requests.push_back(
        zkutil::makeCreateRequest(
            processing_node_path,
            processor_info,
            zkutil::CreateMode::Persistent));

    return result;
}

std::pair<bool, ObjectStorageQueueIFileMetadata::FileStatus::State> ObjectStorageQueueUnorderedFileMetadata::setProcessingImpl()
{
    Coordination::Requests requests;
    auto result = prepareProcessingRequestsImpl(requests, generateProcessingID());

    Coordination::Responses responses;
    Coordination::Error code = {};

    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
    zk_retry.retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        std::string data;
        /// If it is a retry, we could have failed after actually successfully executing the requests.
        /// So here we check if we succeeded by checking `processor_info` of the processing node.
        if (zk_retry.isRetry() && zk_client->tryGet(processing_node_path, data))
        {
            chassert(!data.empty());
            if (data == processor_info)
            {
                LOG_TRACE(log, "Considering operation as succeeded");
                code = Coordination::Error::ZOK;
                return;
            }
        }
        code = zk_client->tryMulti(requests, responses);
    });

    if (code == Coordination::Error::ZOK)
    {
        return std::pair{true, FileStatus::State::None};
    }

    auto has_request_failed = [&](size_t request_index)
    {
        return responses[request_index]->error != Coordination::Error::ZOK;
    };

    if (has_request_failed(result.processed_path_doesnt_exist_idx))
        return {false, FileStatus::State::Processed};

    if (has_request_failed(result.failed_path_doesnt_exist_idx))
        return {false, FileStatus::State::Failed};

    if (has_request_failed(result.create_processing_node_idx))
        return {false, FileStatus::State::Processing};

    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Failed to set file processing, last error: {}", code);
}

void ObjectStorageQueueUnorderedFileMetadata::prepareProcessedRequestsImpl(
    Coordination::Requests & requests,
    LastProcessedFileInfoMapPtr /* created_nodes */)
{
    requests.push_back(zkutil::makeRemoveRequest(processing_node_path, -1));
    requests.push_back(
        zkutil::makeCreateRequest(
            processed_node_path, node_metadata.toString(), zkutil::CreateMode::Persistent));

    /// A prior failed attempt may have left a live `.retriable` marker with a nonzero
    /// retry count. Left behind, it would outlive this success and resurface with a
    /// stale retry count if the path is ever reprocessed (e.g. after `/processed`
    /// expires via TTL/limit). Fold its removal into this same multi so it is cleared
    /// atomically with success - not a separate request that could race or be skipped.
    addClearRetriableRequestIfExists(requests);
}

void ObjectStorageQueueUnorderedFileMetadata::filterOutProcessedAndFailed(
    std::vector<std::string> & paths,
    const std::string & zk_path_,
    const std::string & zookeeper_name_,
    LoggerPtr log_)
{
    std::vector<std::string> check_paths;
    for (const auto & path : paths)
    {
        const auto node_name = getNodeName(path);
        check_paths.push_back(zkutil::joinZooKeeperPath(zk_path_, "processed", node_name));
        check_paths.push_back(zkutil::joinZooKeeperPath(zk_path_, "failed", node_name));
    }

    zkutil::ZooKeeper::MultiTryGetResponse responses;
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log_).retryLoop([&]
    {
        responses = ObjectStorageQueueMetadata::getZooKeeper(log_, zookeeper_name_)->tryGet(check_paths);
    });

    auto check_code = [&](auto code, const std::string & path)
    {
        if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
            throw zkutil::KeeperException::fromPath(code, path);
    };

    std::vector<std::string> result;
    for (size_t i = 0; i < responses.size();)
    {
        check_code(responses[i].error, check_paths[i]);
        check_code(responses[i + 1].error, check_paths[i]);

        if (responses[i].error == Coordination::Error::ZNONODE
            && responses[i + 1].error == Coordination::Error::ZNONODE)
        {
            result.push_back(std::move(paths[i / 2]));
        }
        else
        {
            LOG_TEST(log_, "Skipping file {}: {}",
                     paths[i / 2],
                     responses[i].error == Coordination::Error::ZOK ? "Processed" : "Failed");
        }
        i += 2;
    }
    paths = std::move(result);
}

ObjectStorageQueueIFileMetadata::PathState ObjectStorageQueueUnorderedFileMetadata::getPathState(
    std::string & failure_message, UInt64 * retries_out, bool * is_terminal_out, Coordination::Stat * retriable_stat_out) const
{
    /// Check the terminal failed node and the retriable failed-marker together.
    /// A live `.retriable` node still holds retry state (the retry count), so its
    /// presence must not be treated as "no failed state left" - only the absence
    /// of BOTH forms means the failure was actually cleaned up externally.
    const std::string retriable_node_path = failed_node_path + ".retriable";
    const std::vector<std::string> paths = {processed_node_path, failed_node_path, retriable_node_path};

    zkutil::ZooKeeper::MultiTryGetResponse responses;
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        responses = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->tryGet(paths);
    });

    if (responses.size() != paths.size())
        throw Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
            "Unexpected size of Keeper response: expected {}, got {}",
            paths.size(), responses.size());

    for (size_t i = 0; i < responses.size(); ++i)
    {
        const auto err = responses[i].error;
        if (err != Coordination::Error::ZOK && err != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(err, paths[i]);
    }

    if (responses[0].error == Coordination::Error::ZOK)
        return PathState::Processed;

    if (responses[1].error == Coordination::Error::ZOK)
    {
        if (!responses[1].data.empty())
        {
            const auto metadata = NodeMetadata::fromString(responses[1].data);
            failure_message = metadata.last_exception;
            if (retries_out)
                *retries_out = metadata.retries;
        }
        /// The terminal /failed/<hash> node exists - permanent, not retryable
        /// regardless of a later-raised retry limit.
        if (is_terminal_out)
            *is_terminal_out = true;
        return PathState::Failed;
    }

    if (responses[2].error == Coordination::Error::ZOK)
    {
        /// Only the retriable marker exists (terminal node not yet created, or already
        /// swept while the retriable state is still live). Retry state is still held in
        /// Keeper, so this must be reported as Failed, not Unknown - otherwise the caller
        /// would treat it as "cleaned up externally" and grant an extra processing attempt.
        if (!responses[2].data.empty())
        {
            const auto metadata = NodeMetadata::fromString(responses[2].data);
            failure_message = metadata.last_exception;
            if (retries_out)
                *retries_out = metadata.retries;
        }
        /// Live `.retriable` marker only - not yet terminalized, still eligible for
        /// the live retry-limit comparison.
        if (is_terminal_out)
            *is_terminal_out = false;
        if (retriable_stat_out)
            *retriable_stat_out = responses[2].stat;
        return PathState::Failed;
    }

    return PathState::Unknown;
}

}

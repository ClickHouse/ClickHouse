#include <Storages/ObjectStorageQueue/ObjectStorageQueueIFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/FailPoint.h>
#include <Common/getRandomASCIIString.h>
#include <Common/SipHash.h>
#include <Common/CurrentThread.h>
#include <Common/DNSResolver.h>
#include <Core/Field.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Poco/JSON/JSON.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <base/scope_guard.h>


namespace ProfileEvents
{
    extern const Event ObjectStorageQueueProcessedFiles;
    extern const Event ObjectStorageQueueFailedFiles;
    extern const Event ObjectStorageQueueTrySetProcessingRequests;
    extern const Event ObjectStorageQueueTrySetProcessingSucceeded;
    extern const Event ObjectStorageQueueTrySetProcessingFailed;
    extern const Event ObjectStorageQueueExclusiveModeProcessingErrors;
};

namespace DB
{

namespace FailPoints
{
    extern const char object_storage_queue_skip_one_file_in_batch[];
    extern const char object_storage_queue_pause_before_retriable_terminalization[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{
    time_t now()
    {
        return std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    }
}

void ObjectStorageQueueIFileMetadata::FileStatus::setProcessingEndTime()
{
    processing_end_time = now();
}

void ObjectStorageQueueIFileMetadata::FileStatus::setGetObjectTime(size_t elapsed_ms)
{
    get_object_time_ms = elapsed_ms;
}

void ObjectStorageQueueIFileMetadata::FileStatus::resetAttempt()
{
    ++generation;
    processing_start_time = {};
    processing_end_time = {};
    processed_rows = 0;
    processing_observed_in_keeper_time = 0;
    std::lock_guard lock(last_exception_mutex);
    last_exception = {};
}

void ObjectStorageQueueIFileMetadata::FileStatus::onProcessing()
{
    resetAttempt();
    processing_start_time = now();
    state = FileStatus::State::Processing;
}

void ObjectStorageQueueIFileMetadata::FileStatus::onStateObservedInKeeper(State observed_state)
{
    if (observed_state == FileStatus::State::Processing)
    {
        /// Keep the data of the last attempt of this server (processed rows, timings, exception):
        /// the file is held by a processor which does not share this file status, so there is
        /// nothing to show instead of it, and the marker tells the two apart.
        processing_observed_in_keeper_time = now();
        state = observed_state;
        return;
    }

    /// The file was committed as `Processed` or `Failed` by whoever held it. A state we did
    /// not have before is not what the last attempt of this server ended with, so neither
    /// its data nor the marker of the state it replaces may be shown next to it.
    if (state.exchange(observed_state) != observed_state)
        resetAttempt();
}

void ObjectStorageQueueIFileMetadata::FileStatus::onProcessed()
{
    ++generation;
    /// This server committed the file, so it is not held by anyone anymore.
    processing_observed_in_keeper_time = 0;
    state = FileStatus::State::Processed;
    chassert(processing_end_time);
}

void ObjectStorageQueueIFileMetadata::FileStatus::onFailed(const std::string & exception)
{
    ++generation;
    processing_observed_in_keeper_time = 0;
    state = FileStatus::State::Failed;
    if (!processing_end_time)
        setProcessingEndTime();
    std::lock_guard lock(last_exception_mutex);
    last_exception = exception;
}

void ObjectStorageQueueIFileMetadata::FileStatus::reset()
{
    ++generation;
    state = FileStatus::State::None;
    processing_start_time = {};
    processing_observed_in_keeper_time = {};
    processing_end_time = {};
    processed_rows = 0;
    retries = 0;
}

void ObjectStorageQueueIFileMetadata::FileStatus::updateState(State state_)
{
    ++generation;
    state = state_;
}

std::string ObjectStorageQueueIFileMetadata::FileStatus::getException() const
{
    std::lock_guard lock(last_exception_mutex);
    return last_exception;
}

std::string ObjectStorageQueueIFileMetadata::NodeMetadata::toString() const
{
    Poco::JSON::Object json;
    json.set("file_path", file_path);
    json.set("last_processed_timestamp", now());
    json.set("last_exception", last_exception);
    json.set("retries", retries);
    json.set("processor_id", ""); /// Remains for compatibility

    std::ostringstream oss;     // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    oss.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(json, oss);
    return oss.str();
}

ObjectStorageQueueIFileMetadata::NodeMetadata ObjectStorageQueueIFileMetadata::NodeMetadata::fromString(const std::string & metadata_str)
{
    Poco::JSON::Parser parser;
    auto json = parser.parse(metadata_str).extract<Poco::JSON::Object::Ptr>();
    chassert(json);

    NodeMetadata metadata;
    metadata.file_path = json->getValue<String>("file_path");
    metadata.last_processed_timestamp = json->getValue<UInt64>("last_processed_timestamp");
    metadata.last_exception = json->getValue<String>("last_exception");
    metadata.retries = json->getValue<UInt64>("retries");
    return metadata;
}

ObjectStorageQueueIFileMetadata::ObjectStorageQueueIFileMetadata(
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
    LoggerPtr log_)
    : path(path_)
    , zookeeper_name(zookeeper_name_)
    , node_name(getNodeName(path_))
    , file_status(file_status_)
    , max_loading_retries(max_loading_retries_)
    , loading_retries_ref(loading_retries_ref_)
    , metadata_ref_count(metadata_ref_count_)
    , use_persistent_processing_nodes(use_persistent_processing_nodes_)
    , processing_state_cache_ttl_seconds(processing_state_cache_ttl_seconds_)
    , processing_node_path(processing_node_path_)
    , processed_node_path(processed_node_path_)
    , failed_node_path(failed_node_path_)
    , node_metadata(createNodeMetadata(path))
    , log(log_)
{
}

ObjectStorageQueueIFileMetadata::~ObjectStorageQueueIFileMetadata()
{
    auto component_guard = Coordination::setCurrentComponent("ObjectStorageQueueIFileMetadata::~ObjectStorageQueueIFileMetadata");
    if (created_processing_node)
    {
        std::string current_exception;
        if (file_status->getException().empty())
        {
            if (std::current_exception())
            {
                current_exception = getCurrentExceptionMessage(true);
                file_status->onFailed(current_exception);
            }
            else if (!processing_node_path.empty())
                file_status->onFailed("Unprocessed exception");
            else if (file_status->state.load() != FileStatus::State::Failed)
            {
                LOG_WARNING(log, "File {} will NOT be marked as 'Failed' and will remain in '{}' state.",
                            path, file_status->state.load());
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueueExclusiveModeProcessingErrors);
            }
        }
        else
        {
            chassert(file_status->state == FileStatus::State::Failed);
        }

        /// Empty in case of exclusive mode only, where we do not store state in keeper.
        if (processing_node_path.empty())
            return;

        LOG_TEST(log, "Removing processing node in destructor for file: {} "
                 "(state: {}, exception: {})",
                 path, file_status->state.load(), current_exception);
        try
        {
            Coordination::Error code = {};
            auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
            zk_retry.retryLoop([&]
            {
                auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
                if (zk_retry.isRetry() || uncertain_commit)
                {
                    /// It is possible that we fail "after operation",
                    /// e.g. we successfully removed the node, but did not get confirmation,
                    /// but then if we retry - we can remove a newly recreated node,
                    /// therefore avoid this with this check.
                    if (!checkProcessingOwnership(zk_client))
                    {
                        LOG_TEST(log, "Will not remove processing node, ownership changed");
                        code = Coordination::Error::ZOK;
                        return;
                    }
                }
                else
                {
                    chassert(checkProcessingOwnership(zk_client));
                }
                code = zk_client->tryRemove(processing_node_path);
            });

            if (code == Coordination::Error::ZOK)
                return;

            if (Coordination::isHardwareError(code))
            {
                LOG_WARNING(log, "Keeper session expired and retries did not help. "
                            "Will rely on automatic processing node cleanup");
                return;
            }

            LOG_WARNING(
                log, "Unexpected error while removing processing node: {} (path: {})",
                code, processing_node_path);

            chassert(false);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
}

std::string ObjectStorageQueueIFileMetadata::getNodeName(const std::string & path)
{
    /// Since with are dealing with paths in object storage which can have "/",
    /// we cannot create a zookeeper node with the name equal to path.
    /// Therefore we use a hash of the path as a node name.

    SipHash path_hash;
    path_hash.update(path);
    return toString(path_hash.get64());
}

ObjectStorageQueueIFileMetadata::NodeMetadata ObjectStorageQueueIFileMetadata::createNodeMetadata(
    const std::string & path,
    const std::string & exception,
    size_t retries)
{
    /// Create a metadata which will be stored in a node named as getNodeName(path).

    /// Since node name is just a hash we want to know to which file it corresponds,
    /// so we keep "file_path" in nodes data.
    /// "last_processed_timestamp" is needed for TTL metadata nodes enabled by tracked_file_ttl_sec.
    /// "last_exception" is kept for introspection, should also be visible in system.s3(azure)queue_log if it is enabled.
    /// "retries" is kept for retrying the processing enabled by loading_retries.
    NodeMetadata metadata;
    metadata.file_path = path;
    metadata.last_processed_timestamp = now();
    metadata.last_exception = exception;
    metadata.retries = retries;
    return metadata;
}

std::string ObjectStorageQueueIFileMetadata::getProcessorInfo(const std::string & processor_id)
{
    /// Add information which will be useful for debugging just in case.
    Poco::JSON::Object json;
    json.set("hostname", DNSResolver::instance().getHostName());
    json.set("processor_id", processor_id);

    std::ostringstream oss; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    oss.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(json, oss);
    return oss.str();
}

std::string ObjectStorageQueueIFileMetadata::generateProcessingID()
{
    return getRandomASCIIString(10);
}

bool ObjectStorageQueueIFileMetadata::checkProcessingOwnership(std::shared_ptr<ZooKeeperWithFaultInjection> zk_client)
{
    if (processor_info.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Processor info is not set");

    std::string data;
    /// No retries, because they must be done on a higher level.
    if (!zk_client->tryGet(processing_node_path, data))
        return false;

    LOG_TEST(
        log, "Processing node {} has processor: {}, current processor: {}",
        processing_node_path, data, processor_info);

    return data == processor_info;
}

bool ObjectStorageQueueIFileMetadata::isRetriableMarkerExhausted() const
{
    /// Exclusive mode does not use Keeper for failed/retriable state tracking
    /// (failed_node_path is empty there; retries are tracked purely in-memory),
    /// so skip the Keeper round-trip entirely instead of querying a meaningless path.
    if (failed_node_path.empty())
        return false;

    std::string data;
    bool exists = false;
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        exists = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->tryGet(
            failed_node_path + ".retriable", data);
    });

    if (!exists)
        return false;

    UInt64 retries = 0;
    if (!data.empty())
        retries = NodeMetadata::fromString(data).retries;

    return retries >= loading_retries_ref.load();
}

bool ObjectStorageQueueIFileMetadata::tryTerminalizeExhaustedRetriableMarker() const
{
    /// isRetriableMarkerExhausted() found a `.retriable` marker whose stored retry count is
    /// already at or above the current `loading_retries` (most commonly because the setting
    /// was lowered after the marker was written). Nothing can ever clear that marker through
    /// the normal failure path - prepareFailedRequestsImpl only terminalizes it when a *new*
    /// attempt fails, and this exhausted marker is never allowed a new attempt. Do it here
    /// instead, so the file becomes a normal terminal /failed/<hash> node - visible to and
    /// cleanable by both failed_files_ttl_sec and SYSTEM DROP S3QUEUE FAILED FILES.
    ///
    /// Best-effort: the caller denies processing this round regardless of the outcome here -
    /// the file is exhausted either way - so a failed/raced attempt is not fatal, it just
    /// leaves the terminalization for the next time this file is looked at.
    ///
    /// Exclusive mode does not use Keeper for failed/retriable state tracking (failed_node_path
    /// is empty there; retries are tracked purely in-memory), so there is no `.retriable` marker
    /// to terminalize - skip the Keeper round-trip entirely, mirroring isRetriableMarkerExhausted().
    if (failed_node_path.empty())
        return false;

    FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_before_retriable_terminalization);

    auto retrieable_failed_node_path = failed_node_path + ".retriable";

    Coordination::Stat retriable_stat;
    std::string data;
    bool exists = false;
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        exists = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->tryGet(
            retrieable_failed_node_path, data, &retriable_stat);
    });

    if (!exists)
    {
        /// Already resolved concurrently (e.g. another replica terminalized it, or TTL/SYSTEM
        /// DROP already removed it after it became a terminal node) - nothing to do.
        return false;
    }

    /// The marker read above may be a newer generation than the one isRetriableMarkerExhausted() saw
    /// (another replica can terminalize it, TTL-expire the terminal node and fail a new attempt in between),
    /// so verify that this very payload is exhausted before turning it into a terminal failure.
    UInt64 marker_retries = 0;
    if (!data.empty())
        marker_retries = NodeMetadata::fromString(data).retries;
    const auto current_max_loading_retries = loading_retries_ref.load();
    if (marker_retries < current_max_loading_retries)
    {
        LOG_TEST(log, "Retriable marker for {} is not exhausted ({} < {}), not terminalizing it",
                 path, marker_retries, current_max_loading_retries);
        return false;
    }

    Coordination::Responses responses;
    Coordination::Error code = {};
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
    zk_retry.retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        Coordination::Requests requests;
        /// Another processor may still be running an attempt started under the old retry limit.
        zkutil::addCheckNotExistsRequest(requests, *zk_client, processing_node_path);
        requests.push_back(zkutil::makeRemoveRequest(retrieable_failed_node_path, retriable_stat.version));
        requests.push_back(zkutil::makeCreateRequest(failed_node_path, data, zkutil::CreateMode::Persistent));
        code = zk_client->tryMulti(requests, responses);
    });

    if (code == Coordination::Error::ZOK)
    {
        LOG_INFO(log, "Terminalized exhausted retriable marker for file {} into a terminal failed node", path);
        return true;
    }

    if (Coordination::isHardwareError(code))
    {
        LOG_WARNING(log, "Keeper session expired terminalizing the exhausted retriable marker for {}; "
                    "will retry on a later attempt", path);
        return false;
    }

    /// Multi is atomic: on any other error neither request was applied. Most likely a
    /// concurrent modification by another replica doing the same terminalization - benign,
    /// a later attempt re-reads the (by then presumably terminal) state.
    LOG_TEST(log, "Could not terminalize exhausted retriable marker for {}: concurrent modification "
             "(code: {}); will retry on a later attempt", path, code);
    return false;
}

bool ObjectStorageQueueIFileMetadata::hasNonProcessableState() const
{
    const auto state = file_status->state.load();

    if (state == FileStatus::State::Processed)
        return true;

    if (state == FileStatus::State::Failed)
        return file_status->retries && file_status->retries >= loading_retries_ref.load();

    if (state == FileStatus::State::Processing)
    {
        const auto observed_at = file_status->processing_observed_in_keeper_time.load();
        /// A processor of this table holds the file and will update the state itself.
        if (!observed_at)
            return true;

        /// The file is held by another processor. Unlike `Processed` and `Failed`, this state
        /// is not backed by a persistent node in keeper: its owner can release the file without
        /// committing it, e.g. it can die, and nothing would reset the cached state. So trust
        /// the observation only for a limited time, otherwise the file would never be retried.
        const auto ttl = processing_state_cache_ttl_seconds.load();
        return ttl && now() < observed_at + static_cast<time_t>(ttl);
    }

    return false;
}

bool ObjectStorageQueueIFileMetadata::trySetProcessing()
{
    /// An optimization for local parallel processing.
    /// Taken before reading or revalidating the cached state, so that two local consumers
    /// cannot reset the shared status of a file while the other one is processing it.
    std::unique_lock processing_lock(file_status->processing_lock, std::defer_lock);
    if (!processing_lock.try_lock())
        return {};

    auto state = file_status->state.load();
    if (state == FileStatus::State::Failed)
    {
        /// Revalidate against Keeper: the cache already thinks this file Failed and
        /// locally-tracked retries may be exhausted, but this could be stale info -
        /// another replica may have cleaned the failure up via TTL or SYSTEM DROP.
        /// We always compare against Keeper's live retry count, not the local cache,
        /// so a lowered `loading_retries` is honored immediately.
        std::string failure_message;
        UInt64 keeper_retries = 0;
        bool is_terminal = false;
        auto path_state = getPathState(failure_message, &keeper_retries, &is_terminal, nullptr);

        if (path_state == PathState::Failed)
        {
            /// In Keeper-backed modes (`!failed_node_path.empty()`), `is_terminal` is true
            /// only when a permanent `/failed/<hash>` node already exists. Never allow a
            /// later-raised `loading_retries` to treat an already-terminal failure as retryable.
            if (!failed_node_path.empty() && is_terminal)
            {
                LOG_TEST(log, "File {} has terminal failed state in Keeper (retries: {})",
                         path, keeper_retries);
                return false;
            }
            const auto current_max_loading_retries = loading_retries_ref.load();
            if (keeper_retries >= current_max_loading_retries)
            {
                /// The cache's own hot-path Failed state agrees with Keeper that retries
                /// are exhausted. If a live `.retriable` marker still exists (e.g. retries
                /// were lowered while this file was already cached as Failed), terminalize
                /// it now so failed_files_ttl_sec / SYSTEM DROP can pick it up - otherwise
                /// it would remain a `.retriable` node forever, invisible to both.
                tryTerminalizeExhaustedRetriableMarker();
                LOG_TEST(log, "File {} has confirmed failed state in Keeper (retries: {}/{})",
                         path, keeper_retries, current_max_loading_retries);
                return false;
            }
            /// Keeper's live retry count is under the current limit: allow processing
            /// to proceed below (covers e.g. a cold cache observing an in-progress retry).
            /// Sync the cached count with the live one (under `processing_lock`), otherwise
            /// `hasNonProcessableState` below would reject the file by a stale exhausted count.
            file_status->retries.store(keeper_retries);
        }
        else if (path_state == PathState::Unknown)
        {
            /// No failed state left in Keeper - reset cache and allow processing.
            LOG_TRACE(log, "File {} failed node was cleaned up externally, resetting cache state", path);
            (*file_status).reset();
        }
        else if (path_state == PathState::Processed)
        {
            /// File is already processed - update cache and skip.
            LOG_TEST(log, "File {} is already processed in Keeper, updating cache", path);
            /// Drops the data of the old failed attempt (retries, timings, exception), so it is not shown next to `Processed`.
            file_status->onStateObservedInKeeper(FileStatus::State::Processed);
            return false;
        }
    }
    else if (state == FileStatus::State::None)
    {
        /// Fresh file: skip the full Keeper revalidation above (the downstream
        /// claim path already cheaply rechecks processed/failed). Only the live
        /// `.retriable` marker is worth a dedicated check here, since nothing
        /// else probes it and a newly-lowered `loading_retries` must still be
        /// honored immediately even with a cold cache after a restart.
        if (isRetriableMarkerExhausted())
        {
            if (tryTerminalizeExhaustedRetriableMarker())
            {
                /// The .retriable marker was just converted into a terminal /failed/<hash>
                /// node. Reflect that in the local cache too, otherwise this entry stays
                /// stuck at State::None -- which does not self-heal in unordered mode, since
                /// filterOutProcessedAndFailed() strips terminal failures before
                /// getFileMetadata() runs again, and cache-reconciliation only prunes
                /// State::Failed rows.
                file_status->updateState(FileStatus::State::Failed);
            }
            LOG_TEST(log, "File {} has a retriable marker in Keeper with retries "
                     "at or above the current limit", path);
            return false;
        }
    }

    /// Under the lock, as `prepareSetProcessingRequests` does: a processor of this server
    /// takes the file and sets its state while holding the lock, so a check made before
    /// taking it can miss that and go on to ask keeper about a file we are processing.
    if (hasNonProcessableState())
    {
        LOG_TEST(log, "File {} has non-processable state `{}` (retries: {}/{})",
                 path, file_status->state.load(), file_status->retries.load(), loading_retries_ref.load());
        return false;
    }

    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueTrySetProcessingRequests);

    auto [success, file_state] = setProcessingImpl();
    afterSetProcessing(success, file_state);

    LOG_TEST(log, "File {} has state `{}`: will {}process", path, file_state, success ? "" : "not ");
    return success;
}

std::optional<ObjectStorageQueueIFileMetadata::SetProcessingResponseIndexes>
ObjectStorageQueueIFileMetadata::prepareSetProcessingRequests(Coordination::Requests & requests, const std::string & processing_id)
{
    std::unique_lock processing_lock(file_status->processing_lock, std::defer_lock);
    bool processing_lock_acquired = processing_lock.try_lock();

    /// Test-only: simulate the file being grabbed by another consumer (a processing-lock conflict).
    /// ONCE, so it skips the first file after being enabled, exercising the batch compaction path.
    fiu_do_on(FailPoints::object_storage_queue_skip_one_file_in_batch, { processing_lock_acquired = false; });

    if (!processing_lock_acquired)
    {
        /// This is possible in case on the same server
        /// there are more than one S3(Azure)Queue table processing the same keeper path.
        LOG_TEST(log, "File {} is being processed by another table on this server or"
                 " another process insert thread in case parallel_insert = 1", path);
        return std::nullopt;
    }

    auto state = file_status->state.load();
    if (state == FileStatus::State::Failed)
    {
        /// Revalidate against Keeper: the cache already thinks this file Failed and
        /// locally-tracked retries may be exhausted, but this could be stale info -
        /// another replica may have cleaned the failure up via TTL or SYSTEM DROP.
        /// We always compare against Keeper's live retry count, not the local cache,
        /// so a lowered `loading_retries` is honored immediately.
        std::string failure_message;
        UInt64 keeper_retries = 0;
        bool is_terminal = false;
        auto path_state = getPathState(failure_message, &keeper_retries, &is_terminal, nullptr);

        if (path_state == PathState::Failed)
        {
            /// In Keeper-backed modes (`!failed_node_path.empty()`), `is_terminal` is true
            /// only when a permanent `/failed/<hash>` node already exists. Never allow a
            /// later-raised `loading_retries` to treat an already-terminal failure as retryable.
            if (!failed_node_path.empty() && is_terminal)
            {
                LOG_TEST(log, "File {} has terminal failed state in Keeper (retries: {})",
                         path, keeper_retries);
                return std::nullopt;
            }
            const auto current_max_loading_retries = loading_retries_ref.load();
            if (keeper_retries >= current_max_loading_retries)
            {
                /// The cache's own hot-path Failed state agrees with Keeper that retries
                /// are exhausted. If a live `.retriable` marker still exists (e.g. retries
                /// were lowered while this file was already cached as Failed), terminalize
                /// it now so failed_files_ttl_sec / SYSTEM DROP can pick it up - otherwise
                /// it would remain a `.retriable` node forever, invisible to both.
                tryTerminalizeExhaustedRetriableMarker();
                LOG_TEST(log, "File {} has confirmed failed state in Keeper (retries: {}/{})",
                         path, keeper_retries, current_max_loading_retries);
                return std::nullopt;
            }
            /// Keeper's live retry count is under the current limit: allow processing
            /// to proceed below (covers e.g. a cold cache observing an in-progress retry).
            /// Sync the cached count with the live one (under `processing_lock`), otherwise
            /// `hasNonProcessableState` below would reject the file by a stale exhausted count.
            file_status->retries.store(keeper_retries);
        }
        else if (path_state == PathState::Unknown)
        {
            /// No failed state left in Keeper - reset cache and allow processing.
            LOG_TRACE(log, "File {} failed node was cleaned up externally, resetting cache state", path);
            (*file_status).reset();
        }
        else if (path_state == PathState::Processed)
        {
            /// File is already processed - update cache and skip.
            LOG_TEST(log, "File {} is already processed in Keeper, updating cache", path);
            /// Drops the data of the old failed attempt (retries, timings, exception), so it is not shown next to `Processed`.
            file_status->onStateObservedInKeeper(FileStatus::State::Processed);
            return std::nullopt;
        }
    }
    else if (state == FileStatus::State::None)
    {
        /// Fresh file: skip the full Keeper revalidation above (the downstream
        /// claim-multi below already cheaply rechecks processed/failed). Only the
        /// live `.retriable` marker is worth a dedicated check here, since nothing
        /// else probes it and a newly-lowered `loading_retries` must still be
        /// honored immediately even with a cold cache after a restart.
        if (isRetriableMarkerExhausted())
        {
            if (tryTerminalizeExhaustedRetriableMarker())
            {
                /// The .retriable marker was just converted into a terminal /failed/<hash>
                /// node. Reflect that in the local cache too, otherwise this entry stays
                /// stuck at State::None -- which does not self-heal in unordered mode, since
                /// filterOutProcessedAndFailed() strips terminal failures before
                /// getFileMetadata() runs again, and cache-reconciliation only prunes
                /// State::Failed rows.
                file_status->updateState(FileStatus::State::Failed);
            }
            LOG_TEST(log, "File {} has a retriable marker in Keeper with retries "
                     "at or above the current limit", path);
            return std::nullopt;
        }
    }

    /// Checked after the Keeper revalidation above (same order as `trySetProcessing`): a cache-hot
    /// `Failed` file with exhausted retries must reach `getPathState()` and
    /// `tryTerminalizeExhaustedRetriableMarker()` first, otherwise a stale cache and
    /// exhausted `.retriable` markers are never healed on the hash-ring path.
    if (hasNonProcessableState())
    {
        LOG_TEST(log, "File {} has non-processable state `{}` (retries: {}/{})",
                path, file_status->state.load(), file_status->retries.load(), loading_retries_ref.load());
        return std::nullopt;
    }

    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueTrySetProcessingRequests);
    return prepareProcessingRequestsImpl(requests, processing_id);
}

void ObjectStorageQueueIFileMetadata::afterSetProcessing(bool success, std::optional<FileStatus::State> file_state)
{
    if (success)
    {
        chassert(!file_state.has_value() || *file_state == FileStatus::State::None);
        chassert(!processor_info.empty());

        created_processing_node = true;
        file_status->onProcessing();
        ProfileEvents::increment(ProfileEvents::ObjectStorageQueueTrySetProcessingSucceeded);
    }
    else
    {
        chassert(!created_processing_node);
        ProfileEvents::increment(ProfileEvents::ObjectStorageQueueTrySetProcessingFailed);

        if (file_state.has_value() && file_state.value() != FileStatus::State::None)
        {
            LOG_TEST(log, "Updating state of {} from {} to {}", path, file_status->state.load(), file_state.value());
            file_status->onStateObservedInKeeper(file_state.value());
        }
    }
}

void ObjectStorageQueueIFileMetadata::resetProcessing()
{
    chassert(created_processing_node);
    SCOPE_EXIT({
        created_processing_node = false;
    });

    auto state = file_status->state.load();
    if (state != FileStatus::State::Processing)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot reset non-processing state: {}", state);

    SCOPE_EXIT({
        (*file_status).reset();
    });

    Coordination::Requests requests;
    prepareResetProcessingRequests(requests, /* clear_retriable */false);

    Coordination::Responses responses;
    Coordination::Error code = {};
    auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
    zk_retry.retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        if (zk_retry.isRetry())
        {
            /// It is possible that we fail "after operation",
            /// e.g. we successfully removed the node, but did not get confirmation,
            /// but then if we retry - we can remove a newly recreated node,
            /// therefore avoid this with this check.
            if (!checkProcessingOwnership(zk_client))
            {
                LOG_TEST(log, "Will not remove processing node, ownership changed");
                code = Coordination::Error::ZOK;
                return;
            }
        }
        else
        {
            chassert(checkProcessingOwnership(zk_client));
        }
        code = zk_client->tryMulti(requests, responses);
    });

    if (code == Coordination::Error::ZOK)
        return;

    if (Coordination::isHardwareError(code))
    {
        LOG_WARNING(log, "Keeper session expired and retries did not help. "
                    "Will rely on automatic processing node cleanup");
        return;
    }

    const auto failed_path = responses[0]->error != Coordination::Error::ZOK
        ? requests[0]->getPath()
        : requests[1]->getPath();

    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Failed to reset processing for file {}: (code: {}, path: {})",
        path, code, failed_path);
}

void ObjectStorageQueueIFileMetadata::prepareResetProcessingRequests(Coordination::Requests & requests, bool clear_retriable)
{
    LOG_TEST(log, "Resetting processing for {}", path);
    requests.push_back(zkutil::makeRemoveRequest(processing_node_path, -1));

    /// Only reached for a file known to have succeeded (a bucket's non-max Processed
    /// file in ordered mode), which never goes through prepareProcessedRequestsImpl and
    /// would otherwise leave a stale `.retriable` marker (with its old retry count)
    /// behind forever.
    if (clear_retriable)
        addClearRetriableRequestIfExists(requests);
}

void ObjectStorageQueueIFileMetadata::addClearRetriableRequestIfExists(Coordination::Requests & requests) const
{
    /// Exclusive mode never tracks retries via Keeper (failed_node_path is empty
    /// there), so there is nothing to check or clear.
    if (failed_node_path.empty())
        return;

    /// retriable_node_stat_cache is a nested optional: the outer optional
    /// records whether this file was checked at all by the caller's batched
    /// lookup, and the inner optional records whether the marker existed.
    /// Only an unchecked cache (outer nullopt) triggers the fallback read - a
    /// known "checked, marker absent" result (outer has_value(), inner
    /// nullopt) must NOT re-read Keeper, or the whole point of batching is
    /// defeated for the common case where no marker exists.
    std::optional<Coordination::Stat> stat;
    if (retriable_node_stat_cache.has_value())
    {
        stat = *retriable_node_stat_cache;
    }
    else
    {
        /// Cache not populated by the caller (e.g. called outside
        /// ObjectStorageQueueSource's batched commit loop) - fall back to a
        /// direct read so correctness never depends on the cache being warm.
        Coordination::Stat direct_stat;
        std::string data;
        bool exists = false;
        ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
        {
            exists = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name)->tryGet(
                failed_node_path + ".retriable", data, &direct_stat);
        });
        if (exists)
            stat = direct_stat;
    }

    if (stat)
        requests.push_back(zkutil::makeRemoveRequest(failed_node_path + ".retriable", stat->version));
}

void ObjectStorageQueueIFileMetadata::prepareProcessedRequests(Coordination::Requests & requests,
    LastProcessedFileInfoMapPtr created_nodes)
{
    LOG_TRACE(log, "Setting file {} as processed (keeper path: {})", path, processed_node_path);

    try
    {
        prepareProcessedRequestsImpl(requests, created_nodes);
    }
    catch (...)
    {
        auto full_exception = fmt::format(
            "Exception while setting file as failed: {}",
            getCurrentExceptionMessage(true));

        file_status->onFailed(full_exception);
        throw;
    }
}

void ObjectStorageQueueIFileMetadata::prepareFailedRequests(
    Coordination::Requests & requests,
    const std::string & exception_message,
    bool reduce_retry_count)
{
    LOG_TRACE(
        log,
        "Setting file {} as failed "
        "(keeper path: {}, reduce retry count: {}, exception: {})",
        path, failed_node_path, reduce_retry_count, exception_message);

    node_metadata.last_exception = exception_message;

    if (!reduce_retry_count)
    {
        processing_reset_without_failure = true;
        prepareResetProcessingRequests(requests, /* clear_retriable */false);
        return;
    }

    try
    {
        prepareFailedRequestsImpl(requests, /* retriable */loading_retries_ref.load() != 0);
    }
    catch (...)
    {
        auto full_exception = fmt::format(
            "First exception: {}, exception while setting file as failed: {}",
            exception_message, getCurrentExceptionMessage(true));

        file_status->onFailed(full_exception);
        throw;
    }
}

void ObjectStorageQueueIFileMetadata::finalizeProcessed()
{
    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueProcessedFiles);

    SCOPE_EXIT({
        file_status->onProcessed();
        created_processing_node = false;

        LOG_TRACE(log, "Set file {} as processed (rows: {})", path, file_status->processed_rows.load());
    });

#ifdef DEBUG_OR_SANITIZER_BUILD
    debugFinalizeProcessed();
#endif
}

void ObjectStorageQueueIFileMetadata::debugFinalizeProcessed()
{
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        chassert(
            !zk_client->exists(processing_node_path),
            fmt::format("Expected path {} not to exist while finalizing {}", processing_node_path, path));

        chassert(
            !zk_client->exists(failed_node_path),
            fmt::format("Expected path {} not to exist while finalizing {}", failed_node_path, path));

        /// NOTE: we don't check that processed_node_path exists here because the cleanup thread
        /// may have already removed it (e.g. when `s3queue_tracked_files_limit` is reached).
    });
}

void ObjectStorageQueueIFileMetadata::finalizeResetProcessing()
{
    SCOPE_EXIT({
        (*file_status).reset();
        created_processing_node = false;
    });

    LOG_TRACE(log, "File {} processing was reset for retry (rows: {})", path, file_status->processed_rows.load());

#ifdef DEBUG_OR_SANITIZER_BUILD
    debugFinalizeResetProcessing();
#endif
}

void ObjectStorageQueueIFileMetadata::debugFinalizeResetProcessing()
{
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        chassert(
            !zk_client->exists(processing_node_path),
            fmt::format("Expected path {} not to exist after reset for {}", processing_node_path, path));
    });
}

void ObjectStorageQueueIFileMetadata::finalizeFailed(const std::string & exception_message)
{
    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueFailedFiles);

    SCOPE_EXIT({
        file_status->onFailed(exception_message);
        created_processing_node = false;

        LOG_TRACE(log, "Set file {} as failed (rows: {})", path, file_status->processed_rows.load());
    });

#ifdef DEBUG_OR_SANITIZER_BUILD
    debugFinalizeFailed();
#endif
}

void ObjectStorageQueueIFileMetadata::debugFinalizeFailed()
{
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        chassert(
            !zk_client->exists(processing_node_path),
            fmt::format("Expected path {} not to exist while finalizing {}", processing_node_path, path));

        chassert(
            zk_client->exists(failed_node_path) || zk_client->exists(failed_node_path + ".retriable"),
            fmt::format("Expected path {} to exist while finalizing {}", failed_node_path, path));

    });
}

void ObjectStorageQueueIFileMetadata::prepareFailedRequestsImpl(
    Coordination::Requests & requests,
    bool retriable)
{
    if (!retriable)
    {
        LOG_TEST(log, "File {} failed to process and will not be retried. ({})", path, failed_node_path);

        permanently_failed = true;

        /// Remove Processing node.
        requests.push_back(zkutil::makeRemoveRequest(processing_node_path, -1));
        /// Remove a live `.retriable` marker left by an earlier attempt (e.g. loading_retries lowered to 0).
        addClearRetriableRequestIfExists(requests);
        /// Create Failed node.
        requests.push_back(zkutil::makeCreateRequest(failed_node_path, node_metadata.toString(), zkutil::CreateMode::Persistent));
        return;
    }

    /// Instead of creating a persistent /failed/node_hash node
    /// we create a persistent /failed/node_hash.retriable node.
    /// This allows us to make less zookeeper requests as we avoid checking
    /// the number of already done retries in trySetProcessing.

    auto retrieable_failed_node_path = failed_node_path + ".retriable";

    /// Extract the number of already done retries from node_hash.retriable node if it exists.
    Coordination::Stat retriable_failed_node_stat;
    std::string res;
    bool has_failed_before = false;
    ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
    {
        auto zk_client = ObjectStorageQueueMetadata::getZooKeeper(log, zookeeper_name);
        has_failed_before = zk_client->tryGet(retrieable_failed_node_path, res, &retriable_failed_node_stat);
    });
    if (has_failed_before)
        file_status->retries = node_metadata.retries = NodeMetadata::fromString(res).retries + 1;
    else
        chassert(!file_status->retries && !node_metadata.retries);

    const auto current_max_loading_retries = loading_retries_ref.load();
    LOG_TRACE(
        log,
        "File {} failed at try {}/{}, "
        "retries node exists: {} (failed node path: {})",
        path, node_metadata.retries, current_max_loading_retries, has_failed_before, failed_node_path);

    if (node_metadata.retries >= current_max_loading_retries)
    {
        LOG_TEST(log, "File {} failed to process and will not be retried. ({})", path, failed_node_path);

        permanently_failed = true;

        /// Remove Processing node.
        requests.push_back(zkutil::makeRemoveRequest(processing_node_path, -1));
        /// Remove /failed/node_hash.retriable node.
        requests.push_back(zkutil::makeRemoveRequest(retrieable_failed_node_path, retriable_failed_node_stat.version));
        /// Create a persistent node /failed/node_hash.
        requests.push_back(zkutil::makeCreateRequest(failed_node_path, node_metadata.toString(), zkutil::CreateMode::Persistent));
    }
    else
    {
        /// Remove Processing node.
        requests.push_back(zkutil::makeRemoveRequest(processing_node_path, -1));

        if (node_metadata.retries == 0)
        {
            /// Create /failed/node_hash.retriable node.
            requests.push_back(
                zkutil::makeCreateRequest(
                    retrieable_failed_node_path, node_metadata.toString(), zkutil::CreateMode::Persistent));
        }
        else
        {
            /// Update retries count.
            requests.push_back(
                zkutil::makeSetRequest(
                    retrieable_failed_node_path, node_metadata.toString(), retriable_failed_node_stat.version));
        }
    }
}

}

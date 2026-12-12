#include <Coordination/tests/gtest_coordination_common.h>

#if USE_NURAFT

#include <Coordination/WriteBufferFromNuraftBuffer.h>
#include <Coordination/KeeperStateMachine.h>

#include <Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Plain/MetadataStorageFromPlainObjectStorage.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>

#include <Common/tests/gtest_global_context.h>

#include <Poco/AutoPtr.h>
#include <Poco/Util/MapConfiguration.h>

namespace DB::CoordinationSetting
{
    extern const CoordinationSettingsBool use_lsmt_storage;
    extern const CoordinationSettingsBool storage_memory_only;
}

DB::KeeperContextPtr makeKeeperContext(bool use_lsmt_storage, std::shared_ptr<DB::CoordinationSettings> settings)
{
    if (!settings)
        settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::use_lsmt_storage] = use_lsmt_storage;
    /// These tests don't set a data disk; the on-disk LSMT path is covered by gtest_keeper_storage.
    (*settings)[DB::CoordinationSetting::storage_memory_only] = true;
    /// Intentionally minimal: callers add setLocalLogsPreprocessed/disks/digest as they need them.
    return std::make_shared<DB::KeeperContext>(true, settings);
}

INSTANTIATE_TEST_SUITE_P(
    Storage,
    CoordinationTest,
    /// use_lsmt_storage
    ::testing::Values(false, true),
    [](const ::testing::TestParamInfo<bool> & param_info) { return param_info.param ? "LSMT" : "Mem"; });

INSTANTIATE_TEST_SUITE_P(
    Storage,
    CoordinationTestWithCompression,
    ::testing::Values(
        StorageTypeAndCompression{.use_lsmt_storage = false, .enable_compression = false},
        StorageTypeAndCompression{.use_lsmt_storage = false, .enable_compression = true},
        StorageTypeAndCompression{.use_lsmt_storage = true, .enable_compression = true}
    ),
    [](const ::testing::TestParamInfo<StorageTypeAndCompression> & param_info) { return std::string(param_info.param.use_lsmt_storage ? "LSMT" : "Mem") + (param_info.param.enable_compression ? "Compressed" : "Uncompressed"); });

LogEntryPtr getLogEntry(const std::string & s, size_t term)
{
    DB::WriteBufferFromNuraftBuffer bufwriter;
    writeText(s, bufwriter);
    return nuraft::cs_new<nuraft::log_entry>(term, bufwriter.getBuffer());
}

void waitDurableLogs(nuraft::log_store & log_store)
{
    while (log_store.last_durable_index() != log_store.next_slot() - 1)
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

void assertFileDeleted(std::string path)
{
    for (size_t i = 0; i < 100; ++i)
    {
        if (!fs::exists(path))
            return;

        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    FAIL() << "File " << path << " was not removed";
}

nuraft::ptr<nuraft::log_entry>
getLogEntryFromZKRequest(size_t term, int64_t session_id, int64_t /*zxid*/, const Coordination::ZooKeeperRequestPtr & request)
{
    /// (zxid is unused: the serialized entry has a placeholder zxid, like the dispatchers produce;
    ///  the real zxid is patched in by the leader or defaulted to the log idx on commit.)
    DB::KeeperRequestBatch batch;
    auto & request_for_session = batch.requests.emplace_back();
    request_for_session.session_id = session_id;
    request_for_session.request = request;
    auto buffers = DB::KeeperStateMachine::serializeRequestBatch(batch, /*log_entry_version=*/ thread_local_rng() % 2);
    return nuraft::cs_new<nuraft::log_entry>(term, buffers.at(0));
}

void addNode(DB::KeeperStorage & storage, const std::string & path, const std::string & data, int64_t ephemeral_owner, DB::ACLId acl_id, int64_t seq_num)
{
    DB::KeeperNodeStats stats;
    if (ephemeral_owner)
        stats.makeEphemeral(ephemeral_owner);
    if (seq_num)
        stats.setSeqNum(seq_num);
    stats.acl_id = acl_id;
    storage.nodes_storage->addCommittedNodeIfNotExists(path, stats, data, /*update_parent_num_children=*/true, /*out_digest=*/nullptr);
}

Coordination::ACLs getUncommittedACLs(DB::KeeperStorage & storage, std::string_view path)
{
    Coordination::ACLId acl_id = 0;
    DB::KeeperNodeStats stats;
    if (storage.nodes_storage->getUncommittedNodeSimple(path, &stats, /*out_data=*/nullptr))
        acl_id = stats.acl_id;
    return storage.acl_map.convertNumber(acl_id);
}

bool committedNodeExists(DB::KeeperStorage & storage, std::string_view path)
{
    return storage.nodes_storage->getCommittedNodeSimple(path, /*out_stats=*/nullptr, /*out_data=*/nullptr);
}

std::string committedNodeData(DB::KeeperStorage & storage, std::string_view path)
{
    std::string data;
    if (!storage.nodes_storage->getCommittedNodeSimple(path, /*out_stats=*/nullptr, &data))
        data = "<NO NODE>";
    return data;
}

std::string uncommittedNodeData(DB::KeeperStorage & storage, std::string_view path)
{
    std::string data;
    if (!storage.nodes_storage->getUncommittedNodeSimple(path, /*out_stats=*/nullptr, &data))
        data = "<NO NODE>";
    return data;
}

std::pair<std::shared_ptr<DB::DiskObjectStorage>, std::shared_ptr<TestLocalObjectStorage>> createLocalObjectStorageDisk(
    const std::string & meta_path, const std::string & obj_path, bool plain_metadata, DB::DiskPtr meta_disk)
{
    auto obj_storage = std::make_shared<TestLocalObjectStorage>(
        DB::LocalObjectStorageSettings("ObjectStorageDisk", obj_path, false));
    std::unordered_map<DB::Location, DB::LocationInfo> cluster_locations = {{"main", {true, true, ""}}};
    auto cluster = std::make_shared<DB::ClusterConfiguration>("ObjectStorageDisk", std::move(cluster_locations));
    auto router = std::make_shared<DB::ObjectStorageRouter>(
        std::unordered_map<DB::Location, DB::ObjectStoragePtr>{{"main", obj_storage}});
    DB::MetadataStoragePtr metadata_storage;
    if (plain_metadata)
        metadata_storage = std::make_shared<DB::MetadataStorageFromPlainObjectStorage>(obj_storage, "", 0);
    else
        metadata_storage = std::make_shared<DB::MetadataStorageFromDisk>(
            meta_disk ? meta_disk : std::make_shared<DB::DiskLocal>("ObjectStorageMetadataDisk", meta_path),
            "",
            obj_storage->createKeyGenerator(),
            /*persist_removal_queue_=*/false,
            /*removal_log_compaction_threshold_=*/static_cast<size_t>(0));
    Poco::AutoPtr<Poco::Util::MapConfiguration> config_ptr(new Poco::Util::MapConfiguration);
    getContext().context->setConfig(config_ptr);
    auto disk = std::make_shared<DB::DiskObjectStorage>("ObjectStorageDisk", cluster, metadata_storage, router, /*wrapped_disk=*/nullptr, *config_ptr, "");
    return {disk, obj_storage};
}

#endif

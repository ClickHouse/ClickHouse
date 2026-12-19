#include "config.h"

#if USE_NURAFT

#include <Coordination/tests/gtest_coordination_common.h>

#include <Coordination/InMemoryLogStore.h>
#include <Coordination/SummingStateMachine.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperDispatcher.h>
#include <Coordination/KeeperRequestDispatcher.h>
#include <Coordination/KeeperRequestDispatcherOld.h>
#include <Coordination/KeeperServer.h>
#include <Common/ZooKeeper/KeeperOverDispatcher.h>
#include <Coordination/KeeperConstants.h>
#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/KeeperStorage.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/Types.h>
#include <Coordination/KeeperLogStore.h>
#include <Coordination/KeeperStateMachine.h>
#include <Coordination/KeeperStateManager.h>
#include <Coordination/KeeperReconfiguration.h>
#include <Coordination/RaftServerConfig.h>

#include <Coordination/WriteBufferFromNuraftBuffer.h>
#include <Coordination/ReadBufferFromNuraftBuffer.h>

#include <Coordination/LoggerWrapper.h>

#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperIO.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/scope_guard_safe.h>
#include <Common/Stopwatch.h>

#include <Poco/Util/XMLConfiguration.h>

#include <future>
#include <limits>
#include <thread>
#include <vector>

namespace ProfileEvents
{
    extern const Event KeeperLogStoreAppend;
    extern const Event KeeperSnapshotCreations;
    extern const Event KeeperSnapshotWriteMicroseconds;
}

namespace DB::CoordinationSetting
{
    extern const CoordinationSettingsInt64 snapshot_zstd_compression_level;
    extern const CoordinationSettingsUInt64 write_snapshot_version;
    extern const CoordinationSettingsUInt64 write_log_entry_version;
    extern const CoordinationSettingsUInt64 max_request_queue_bytes_size;
    extern const CoordinationSettingsUInt64 max_response_queue_bytes_size;
    extern const CoordinationSettingsMilliseconds operation_timeout_ms;
}

namespace DB::ErrorCodes
{
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int TIMEOUT_EXCEEDED;
    extern const int NOT_IMPLEMENTED;
}

namespace CurrentMetrics
{
    extern const Metric KeeperAliveConnections;
}

TEST(CoordinationSettingsValidation, RejectZeroBatchSizes)
{
    auto load = [](const std::string & xml)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(xml);
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
    };

    /// A zero max_requests_batch_size caused an infinite append-entries loop in a multi-node
    /// setup, because it defaults max_requests_append_size to zero too. See issue #84099.
    EXPECT_THROW(
        load("<clickhouse><keeper_server><coordination_settings>"
             "<max_requests_batch_size>0</max_requests_batch_size>"
             "</coordination_settings></keeper_server></clickhouse>"),
        DB::Exception);

    /// max_requests_append_size feeds NuRaft's max_append_size_ directly and must not be zero either.
    EXPECT_THROW(
        load("<clickhouse><keeper_server><coordination_settings>"
             "<max_requests_append_size>0</max_requests_append_size>"
             "</coordination_settings></keeper_server></clickhouse>"),
        DB::Exception);

    /// Non-zero values are accepted.
    EXPECT_NO_THROW(
        load("<clickhouse><keeper_server><coordination_settings>"
             "<max_requests_batch_size>1</max_requests_batch_size>"
             "<max_requests_append_size>1</max_requests_append_size>"
             "</coordination_settings></keeper_server></clickhouse>"));
}

TEST(CoordinationSettingsValidation, RemoteDiskStreamingRequiresChunks)
{
    auto load = [](const std::string & chunk_size_setting)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(
            "<clickhouse><keeper_server><coordination_settings>"
            "<snapshot_transfer_remote_disk_streaming>true</snapshot_transfer_remote_disk_streaming>"
            + chunk_size_setting + "</coordination_settings></keeper_server></clickhouse>");
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
    };

    /// The default zero chunk size sends the whole snapshot as one object, so streaming would not bound memory.
    EXPECT_THROW(load(""), DB::Exception);
    EXPECT_THROW(load("<snapshot_transfer_chunk_size>0</snapshot_transfer_chunk_size>"), DB::Exception);
    EXPECT_NO_THROW(load("<snapshot_transfer_chunk_size>4096</snapshot_transfer_chunk_size>"));
}

TEST(CoordinationSettingsValidation, SnapshotNodesPerChunk)
{
    auto load = [](const std::string & value)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(
            "<clickhouse><keeper_server><coordination_settings><snapshot_nodes_per_chunk>" + value
            + "</snapshot_nodes_per_chunk></coordination_settings></keeper_server></clickhouse>");
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
    };

    /// One frame per handful of nodes is rejected; 0 writes one frame.
    EXPECT_NO_THROW(load("0"));
    EXPECT_NO_THROW(load("1000"));
    EXPECT_THROW(load("1"), DB::Exception);
    EXPECT_THROW(load("999"), DB::Exception);
}

TEST(CoordinationSettingsValidation, SnapshotLoadThreads)
{
    auto load = [](const std::string & value)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(
            "<clickhouse><keeper_server><coordination_settings><snapshot_load_threads>" + value
            + "</snapshot_load_threads></coordination_settings></keeper_server></clickhouse>");
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
    };

    EXPECT_NO_THROW(load("0"));
    EXPECT_NO_THROW(load("256"));
    EXPECT_THROW(load("257"), DB::Exception);
}

TEST(CoordinationSettingsValidation, CommitProfilerRequiresSamplingProfiler)
{
    auto load = [](const std::string & xml)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(xml);
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
    };

    constexpr auto config = "<clickhouse><keeper_server><coordination_settings>"
                            "<commit_profiler_real_time_period_ns>1000000</commit_profiler_real_time_period_ns>"
                            "</coordination_settings></keeper_server></clickhouse>";

#if defined(MEMORY_SANITIZER)
    /// The sampling profiler is unavailable under `MemorySanitizer`, so accepting this setting
    /// would make the configured Keeper commit profiler silently do nothing.
    EXPECT_THROW(load(config), DB::Exception);
#else
    EXPECT_NO_THROW(load(config));
#endif
}

TEST(CoordinationSettingsValidation, WriteSnapshotVersionHotReload)
{
    auto ctx = std::make_shared<DB::KeeperContext>(true, std::make_shared<DB::CoordinationSettings>());
    EXPECT_EQ(ctx->getWriteSnapshotVersion(), DB::SnapshotVersion::V8);

    /// write_snapshot_version is hot-reloadable: a valid update takes effect.
    auto updated = std::make_shared<DB::CoordinationSettings>();
    (*updated)[DB::CoordinationSetting::write_snapshot_version] = 9;
    ctx->updateSettings(updated);
    EXPECT_EQ(ctx->getWriteSnapshotVersion(), DB::SnapshotVersion::V9);

    /// An out-of-range update is rejected and the previous value stays in effect.
    auto too_old = std::make_shared<DB::CoordinationSettings>();
    (*too_old)[DB::CoordinationSetting::write_snapshot_version] = 3;
    EXPECT_THROW(ctx->updateSettings(too_old), DB::Exception);
    EXPECT_EQ(ctx->getWriteSnapshotVersion(), DB::SnapshotVersion::V9);

    auto too_new = std::make_shared<DB::CoordinationSettings>();
    (*too_new)[DB::CoordinationSetting::write_snapshot_version] = DB::MAX_SUPPORTED_SNAPSHOT_VERSION + 1;
    EXPECT_THROW(ctx->updateSettings(too_new), DB::Exception);
    EXPECT_EQ(ctx->getWriteSnapshotVersion(), DB::SnapshotVersion::V9);
}

TEST(CoordinationKeeperContext, WaitLocalLogsPreprocessedOrShutdown)
{
    const auto make_context = []
    { return std::make_shared<DB::KeeperContext>(true, std::make_shared<DB::CoordinationSettings>()); };

    /// The caller is a thread of the Raft event loop, so the wait has to end on its own deadline
    /// and report that the logs are still not preprocessed.
    {
        auto ctx = make_context();
        Stopwatch watch;
        EXPECT_FALSE(ctx->waitLocalLogsPreprocessedOrShutdown(50));
        EXPECT_GE(watch.elapsedMilliseconds(), 50);
    }

    /// Already preprocessed: returns without waiting, and says so.
    {
        auto ctx = make_context();
        ctx->setLocalLogsPreprocessed();
        Stopwatch watch;
        EXPECT_TRUE(ctx->waitLocalLogsPreprocessedOrShutdown(60000));
        EXPECT_LT(watch.elapsedMilliseconds(), 1000);
    }

    /// Shutdown ends the wait as well, but that is not the same thing as the logs being
    /// preprocessed: reporting true here would have the caller log `preprocessed=true` for a
    /// replay that never finished.
    {
        auto ctx = make_context();
        ctx->setShutdownCalled();
        Stopwatch watch;
        EXPECT_FALSE(ctx->waitLocalLogsPreprocessedOrShutdown(60000));
        EXPECT_LT(watch.elapsedMilliseconds(), 1000);
    }
}

TEST(CoordinationSettingsParse, NuraftSnapshotSyncCtxTimeout)
{
    auto load = [](const std::string & xml)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(xml);
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
        return settings[DB::CoordinationSetting::nuraft_snapshot_sync_ctx_timeout_ms].totalMilliseconds();
    };

    /// The default must stay 0, which is what `raft_server::get_snapshot_sync_ctx_timeout` treats as
    /// "derive from raft_limits_response_limit * heart_beat_interval_ms". Anything else would change
    /// the snapshot-install budget of every existing installation on upgrade.
    EXPECT_EQ(load("<clickhouse><keeper_server><coordination_settings>"
                   "</coordination_settings></keeper_server></clickhouse>"),
              0);

    /// A bare number in the config is milliseconds, which is the unit
    /// `raft_params::snapshot_sync_ctx_timeout_` expects. Had the setting been declared with a
    /// coarser unit, the same config would mean a budget 1000 times larger.
    EXPECT_EQ(load("<clickhouse><keeper_server><coordination_settings>"
                   "<nuraft_snapshot_sync_ctx_timeout_ms>60000</nuraft_snapshot_sync_ctx_timeout_ms>"
                   "</coordination_settings></keeper_server></clickhouse>"),
              60000);

    /// The setting itself is unbounded, so an operator can configure more milliseconds than the
    /// int32 `raft_params::snapshot_sync_ctx_timeout_` can hold. Such a value survives parsing and
    /// must be narrowed by `buildRaftParams` rather than wrapping - covered by the tests below.
    EXPECT_GT(load("<clickhouse><keeper_server><coordination_settings>"
                   "<nuraft_snapshot_sync_ctx_timeout_ms>3000000000</nuraft_snapshot_sync_ctx_timeout_ms>"
                   "</coordination_settings></keeper_server></clickhouse>"),
              std::numeric_limits<int32_t>::max());
}

TEST(CoordinationSettingsParse, SnapshotZstdCompressionLevel)
{
    auto load = [](const std::string & xml)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(xml);
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
        return static_cast<Int64>(settings[DB::CoordinationSetting::snapshot_zstd_compression_level]);
    };

    EXPECT_EQ(
        load("<clickhouse><keeper_server><coordination_settings>"
             "</coordination_settings></keeper_server></clickhouse>"),
        DB::DEFAULT_KEEPER_SNAPSHOT_ZSTD_COMPRESSION_LEVEL);
    EXPECT_EQ(
        load("<clickhouse><keeper_server><coordination_settings>"
             "<snapshot_zstd_compression_level>-5</snapshot_zstd_compression_level>"
             "</coordination_settings></keeper_server></clickhouse>"),
        -5);
}

/// The composition that actually reaches NuRaft: config text -> setting -> `raft_params` field.
/// Parsing and narrowing are pinned separately below, but only this test would notice the timeout
/// being handed over in the wrong unit or bypassing the narrowing.
TEST(CoordinationSettingsParse, BuildRaftParams)
{
    auto build = [](const std::string & xml)
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = DB::ConfigHelper::createFromXMLString(xml);
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
        return DB::buildRaftParams(settings, getLogger("CoordinationSettingsParse"));
    };

    /// 0 is what makes `raft_server::get_snapshot_sync_ctx_timeout` fall back to
    /// `raft_limits_response_limit * heart_beat_interval_`, i.e. today's behaviour.
    EXPECT_EQ(build("<clickhouse><keeper_server><coordination_settings>"
                    "</coordination_settings></keeper_server></clickhouse>")
                  .snapshot_sync_ctx_timeout_,
              0);

    /// Milliseconds all the way through: 60000 in the config must be 60000 in `raft_params`, not
    /// 60 and not 60000000.
    EXPECT_EQ(build("<clickhouse><keeper_server><coordination_settings>"
                    "<nuraft_snapshot_sync_ctx_timeout_ms>60000</nuraft_snapshot_sync_ctx_timeout_ms>"
                    "</coordination_settings></keeper_server></clickhouse>")
                  .snapshot_sync_ctx_timeout_,
              60000);

    /// The field is an int32, so an operator value beyond its range must be narrowed here rather
    /// than wrapping to a negative timeout.
    EXPECT_EQ(build("<clickhouse><keeper_server><coordination_settings>"
                    "<nuraft_snapshot_sync_ctx_timeout_ms>3000000000</nuraft_snapshot_sync_ctx_timeout_ms>"
                    "</coordination_settings></keeper_server></clickhouse>")
                  .snapshot_sync_ctx_timeout_,
              std::numeric_limits<int32_t>::max());

    /// Neighbouring millisecond settings go through the same conversion, so pin one of them too.
    EXPECT_EQ(build("<clickhouse><keeper_server><coordination_settings>"
                    "<heart_beat_interval_ms>250</heart_beat_interval_ms>"
                    "</coordination_settings></keeper_server></clickhouse>")
                  .heart_beat_interval_,
              250);
}

/// Every `nuraft::raft_params` field Keeper configures from an unbounded setting is narrowed by this
/// function, so a value that does not fit must be reported and capped instead of wrapping to a
/// negative timeout or gap.
TEST(CoordinationSettingsParse, ValueOrMaxInt32)
{
    auto log = getLogger("CoordinationSettingsParse");

    EXPECT_EQ(DB::getValueOrMaxInt32AndLogWarning(0, "test", log), 0);
    EXPECT_EQ(DB::getValueOrMaxInt32AndLogWarning(60000, "test", log), 60000);
    EXPECT_EQ(
        DB::getValueOrMaxInt32AndLogWarning(std::numeric_limits<int32_t>::max(), "test", log),
        std::numeric_limits<int32_t>::max());

    /// Above the range it caps rather than wrapping negative.
    EXPECT_EQ(
        DB::getValueOrMaxInt32AndLogWarning(
            static_cast<uint64_t>(std::numeric_limits<int32_t>::max()) + 1, "test", log),
        std::numeric_limits<int32_t>::max());
    EXPECT_EQ(DB::getValueOrMaxInt32AndLogWarning(3000000000, "test", log), std::numeric_limits<int32_t>::max());
    EXPECT_EQ(
        DB::getValueOrMaxInt32AndLogWarning(std::numeric_limits<uint64_t>::max(), "test", log),
        std::numeric_limits<int32_t>::max());
}

TEST_P(CoordinationTest, RaftServerConfigParse)
{
    auto parse = Coordination::RaftServerConfig::parse;
    using Cfg = std::optional<DB::RaftServerConfig>;

    EXPECT_EQ(parse(""), std::nullopt);
    EXPECT_EQ(parse("="), std::nullopt);
    EXPECT_EQ(parse("=;"), std::nullopt);
    EXPECT_EQ(parse("=;;"), std::nullopt);
    EXPECT_EQ(parse("=:80"), std::nullopt);
    EXPECT_EQ(parse("server."), std::nullopt);
    EXPECT_EQ(parse("server.=:80"), std::nullopt);
    EXPECT_EQ(parse("server.-5=1:2"), std::nullopt);
    EXPECT_EQ(parse("server.1=host;-123"), std::nullopt);
    EXPECT_EQ(parse("server.1=host:999"), (Cfg{{1, "host:999"}}));
    EXPECT_EQ(parse("server.1=host:999;learner"), (Cfg{{1, "host:999", true}}));
    EXPECT_EQ(parse("server.1=host:999;participant"), (Cfg{{1, "host:999", false}}));
    EXPECT_EQ(parse("server.1=host:999;learner;25"), (Cfg{{1, "host:999", true, 25}}));

    EXPECT_EQ(parse("server.1=127.0.0.1:80"), (Cfg{{1, "127.0.0.1:80"}}));
    EXPECT_EQ(
        parse("server.1=2001:0db8:85a3:0000:0000:8a2e:0370:7334:80"),
        (Cfg{{1, "2001:0db8:85a3:0000:0000:8a2e:0370:7334:80"}}));
}

TEST_P(CoordinationTest, RaftServerClusterConfigParse)
{
    auto parse = Coordination::parseRaftServers;
    using Cfg = DB::RaftServerConfig;
    using Servers = DB::RaftServers;

    EXPECT_EQ(parse(""), Servers{});
    EXPECT_EQ(parse(","), Servers{});
    EXPECT_EQ(parse("1,2"), Servers{});
    EXPECT_EQ(parse("server.1=host:80,server.1=host2:80"), Servers{});
    EXPECT_EQ(parse("server.1=host:80,server.2=host:80"), Servers{});
    EXPECT_EQ(
        parse("server.1=host:80,server.2=host:81"),
        (Servers{Cfg{1, "host:80"}, Cfg{2, "host:81"}}));
}

TEST_P(CoordinationTest, ReconfigPriorityUpdateSerialize)
{
    auto config = std::make_shared<nuraft::cluster_config>();
    config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(1, 0, "host:80", "", false, 1));
    config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(2, 0, "host:81", "", false, 1));

    auto updates = DB::joiningToClusterUpdates(config, "server.2=host:81;participant;5");
    ASSERT_EQ(updates.size(), 1);
    EXPECT_EQ(DB::serializeClusterConfig(config, updates), "server.2=host:81;participant;5\nserver.1=host:80;participant;1");
}

TEST_P(CoordinationTest, BuildTest)
{
    DB::InMemoryLogStore store;
    DB::SummingStateMachine machine;
    EXPECT_EQ(1, 1);
}

TEST_P(CoordinationTest, BufferSerde)
{
    Coordination::ZooKeeperRequestPtr request = Coordination::ZooKeeperRequestFactory::instance().get(Coordination::OpNum::Get);
    request->xid = 3;
    dynamic_cast<Coordination::ZooKeeperGetRequest &>(*request).path = "/path/value";

    const auto test_serde = [&](bool use_xid_64)
    {
        size_t xid_size = use_xid_64 ? sizeof(int64_t) : sizeof(int32_t);
        DB::WriteBufferFromNuraftBuffer wbuf;
        request->write(wbuf, use_xid_64);
        auto nuraft_buffer = wbuf.getBuffer();
        EXPECT_EQ(nuraft_buffer->size(), 24 + xid_size);

        DB::ReadBufferFromNuraftBuffer rbuf(nuraft_buffer);

        int32_t length = {};
        Coordination::read(length, rbuf);
        EXPECT_EQ(length + sizeof(length), nuraft_buffer->size());

        int64_t xid = 0;
        if (use_xid_64)
        {
            Coordination::read(xid, rbuf);
        }
        else
        {
            int32_t xid_32 = 0;
            Coordination::read(xid_32, rbuf);
            xid = xid_32;
        }

        EXPECT_EQ(xid, request->xid);

        Coordination::OpNum opnum = {};
        Coordination::read(opnum, rbuf);

        Coordination::ZooKeeperRequestPtr request_read = Coordination::ZooKeeperRequestFactory::instance().get(opnum);
        request_read->xid = xid;
        request_read->readImpl(rbuf);

        EXPECT_EQ(request_read->getOpNum(), Coordination::OpNum::Get);
        EXPECT_EQ(request_read->xid, 3);
        EXPECT_EQ(dynamic_cast<Coordination::ZooKeeperGetRequest &>(*request_read).path, "/path/value");
    };

    {
        SCOPED_TRACE("32bit XID");
        test_serde(/*use_xid_64=*/false);
    }
    {
        SCOPED_TRACE("64bit XID");
        test_serde(/*use_xid_64=*/true);
    }
}

TEST_P(CoordinationTest, ContainerCreateSerde)
{
    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = "/container";
    request->is_container = true;
    EXPECT_EQ(request->getOpNum(), Coordination::OpNum::CreateContainer);

    DB::WriteBufferFromNuraftBuffer wbuf;
    request->write(wbuf, /*use_xid_64=*/true);
    auto nuraft_buffer = wbuf.getBuffer();

    DB::ReadBufferFromNuraftBuffer rbuf(nuraft_buffer);
    int32_t length = 0;
    Coordination::read(length, rbuf);
    int64_t xid = 0;
    Coordination::read(xid, rbuf);
    Coordination::OpNum opnum = {};
    Coordination::read(opnum, rbuf);
    EXPECT_EQ(opnum, Coordination::OpNum::CreateContainer);

    auto request_read = Coordination::ZooKeeperRequestFactory::instance().get(opnum);
    request_read->readImpl(rbuf);
    auto & create_read = dynamic_cast<Coordination::ZooKeeperCreateRequest &>(*request_read);
    EXPECT_TRUE(create_read.is_container);
    EXPECT_FALSE(create_read.is_sequential);
    EXPECT_FALSE(create_read.is_ephemeral);
    EXPECT_FALSE(create_read.include_ttl);
}

TEST_P(CoordinationTest, ContainerCreateModeMismatchRejected)
{
    /// An opnum/create-mode mismatch must be rejected, not silently accepted as both a
    /// container and a sequential node — that would diverge the Raft log across replicas.
    DB::WriteBufferFromNuraftBuffer wbuf;
    Coordination::write(std::string{"/container"}, wbuf); /// path
    Coordination::write(std::string{}, wbuf);             /// data
    Coordination::write(Coordination::ACLs{}, wbuf);      /// acls
    Coordination::write(static_cast<int32_t>(2), wbuf);   /// CreateMode::PERSISTENT_SEQUENTIAL

    auto request_read = Coordination::ZooKeeperRequestFactory::instance().get(Coordination::OpNum::CreateContainer);
    DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
    EXPECT_THROW(request_read->readImpl(rbuf), Coordination::Exception);
}

TEST_P(CoordinationTest, Create2WithContainerFlagRejected)
{
    /// A Create2 opnum carrying the CONTAINER flag must be rejected: getOpNum() prioritizes
    /// include_stats over is_container, so this combination would otherwise validate and log
    /// as Create2 (gated by CREATE_WITH_STATS) while still creating a container node (gated
    /// separately by CREATE_CONTAINER) — bypassing the CreateContainer feature-flag gate.
    DB::WriteBufferFromNuraftBuffer wbuf;
    Coordination::write(std::string{"/container"}, wbuf); /// path
    Coordination::write(std::string{}, wbuf);             /// data
    Coordination::write(Coordination::ACLs{}, wbuf);      /// acls
    Coordination::write(static_cast<int32_t>(4), wbuf);   /// CreateMode::CONTAINER

    auto request_read = Coordination::ZooKeeperRequestFactory::instance().get(Coordination::OpNum::Create2);
    DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
    EXPECT_THROW(request_read->readImpl(rbuf), Coordination::Exception);
}

TEST_P(CoordinationTest, PlainCreateWithContainerFlagRejected)
{
    DB::WriteBufferFromNuraftBuffer wbuf;
    Coordination::write(std::string{"/container"}, wbuf); /// path
    Coordination::write(std::string{}, wbuf);             /// data
    Coordination::write(Coordination::ACLs{}, wbuf);      /// acls
    Coordination::write(static_cast<int32_t>(4), wbuf);   /// CreateMode::CONTAINER

    auto request_read = Coordination::ZooKeeperRequestFactory::instance().get(Coordination::OpNum::Create);
    DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
    EXPECT_THROW(request_read->readImpl(rbuf), Coordination::Exception);
}

TEST_P(CoordinationTest, CreateRequestDoesNotPreallocateOversizedACLs)
{
    /// Invariant: memory must track bytes actually read, not the declared element count.
    {
        Coordination::ACLs acls;
        acls.push_back(Coordination::ACL{Coordination::ACL::All, "world", "anyone"});
        acls.push_back(Coordination::ACL{Coordination::ACL::Read, "digest", "user:hash"});

        DB::WriteBufferFromNuraftBuffer wbuf;
        Coordination::write(std::string{"/node"}, wbuf);
        Coordination::write(std::string{"data"}, wbuf);
        Coordination::write(acls, wbuf);
        Coordination::write(static_cast<int32_t>(0), wbuf);

        auto request_read = Coordination::ZooKeeperRequestFactory::instance().get(Coordination::OpNum::Create);
        DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
        request_read->readImpl(rbuf);
        auto & create_read = dynamic_cast<Coordination::ZooKeeperCreateRequest &>(*request_read);
        ASSERT_EQ(create_read.acls.size(), 2);
        EXPECT_EQ(create_read.acls[0].permissions, Coordination::ACL::All);
        EXPECT_EQ(create_read.acls[0].scheme, "world");
        EXPECT_EQ(create_read.acls[0].id, "anyone");
        EXPECT_EQ(create_read.acls[1].permissions, Coordination::ACL::Read);
        EXPECT_EQ(create_read.acls[1].scheme, "digest");
        EXPECT_EQ(create_read.acls[1].id, "user:hash");
    }

    {
        /// Declared ACL count is above the pre-allocation bound, but no element bytes follow.
        /// The reservation must stay bounded by the cap, not by the declared count.
        DB::WriteBufferFromNuraftBuffer wbuf;
        Coordination::write(std::string{"/node"}, wbuf);
        Coordination::write(std::string{}, wbuf);
        Coordination::write(static_cast<int32_t>(2 * Coordination::MAX_ARRAY_PREALLOCATION), wbuf);

        auto request_read = Coordination::ZooKeeperRequestFactory::instance().get(Coordination::OpNum::Create);
        DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
        EXPECT_THROW(request_read->readImpl(rbuf), DB::Exception);
        auto & create_read = dynamic_cast<Coordination::ZooKeeperCreateRequest &>(*request_read);
        EXPECT_LE(create_read.acls.capacity(), static_cast<size_t>(Coordination::MAX_ARRAY_PREALLOCATION));
    }
}

TEST(CoordinationSerialization, StringReadDoesNotPreallocateDeclaredSize)
{
    /// Invariant: memory must track bytes actually read, not the declared string length.
    const size_t chunk = Coordination::MAX_STRING_PREALLOCATION;

    auto expect_marshalling_error = [](DB::ReadBuffer & rbuf, std::string & s)
    {
        try
        {
            Coordination::read(s, rbuf);
            FAIL() << "Expected ZMARSHALLINGERROR";
        }
        catch (const Coordination::Exception & e)
        {
            EXPECT_EQ(e.code, Coordination::Error::ZMARSHALLINGERROR);
        }
    };

    {
        /// The largest allowed length is declared, but no payload bytes follow.
        DB::WriteBufferFromNuraftBuffer wbuf;
        Coordination::write(Coordination::MAX_STRING_OR_ARRAY_SIZE, wbuf);

        DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
        std::string s;
        expect_marshalling_error(rbuf, s);
        EXPECT_LE(s.capacity(), 2 * chunk);
    }

    {
        /// The input ends after one complete chunk.
        DB::WriteBufferFromNuraftBuffer wbuf;
        Coordination::write(Coordination::MAX_STRING_OR_ARRAY_SIZE, wbuf);
        const std::string first_chunk(chunk, 'x');
        wbuf.write(first_chunk.data(), first_chunk.size());

        DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
        std::string s;
        expect_marshalling_error(rbuf, s);
        EXPECT_LE(s.capacity(), 4 * chunk);
    }

    {
        /// A string that needs more than one chunk is read completely, and the next field is aligned.
        std::string expected(chunk + 1, '\0');
        for (size_t i = 0; i < expected.size(); ++i)
            expected[i] = static_cast<char>(i % 251);

        DB::WriteBufferFromNuraftBuffer wbuf;
        Coordination::write(expected, wbuf);
        Coordination::write(static_cast<int32_t>(42), wbuf);

        DB::ReadBufferFromNuraftBuffer rbuf(wbuf.getBuffer());
        std::string s;
        int32_t next = 0;
        Coordination::read(s, rbuf);
        Coordination::read(next, rbuf);
        EXPECT_EQ(s, expected);
        EXPECT_EQ(next, 42);
        EXPECT_TRUE(rbuf.eof());
    }
}

template <typename StateMachine>
struct SimpliestRaftServer
{
    SimpliestRaftServer(
        int server_id_, const std::string & hostname_, int port_, DB::KeeperContextPtr keeper_context)
        : server_id(server_id_)
        , hostname(hostname_)
        , port(port_)
        , endpoint(hostname + ":" + std::to_string(port))
        , state_machine(nuraft::cs_new<StateMachine>())
        , state_manager(nuraft::cs_new<DB::KeeperStateManager>(server_id, hostname, port, keeper_context))
    {
        state_manager->loadLogStore(1, 0);
        nuraft::raft_params params;
        params.heart_beat_interval_ = 100;
        params.election_timeout_lower_bound_ = 200;
        params.election_timeout_upper_bound_ = 400;
        params.reserved_log_items_ = 5;
        params.snapshot_distance_ = 1; /// forcefully send snapshots
        params.client_req_timeout_ = 3000;
        params.return_method_ = nuraft::raft_params::blocking;
        params.parallel_log_appending_ = true;

        nuraft::raft_server::init_options opts;
        opts.start_server_in_constructor_ = false;
        raft_instance = launcher.init(
            state_machine,
            state_manager,
            nuraft::cs_new<DB::LoggerWrapper>("ToyRaftLogger", DB::LogsLevel::trace),
            port,
            nuraft::asio_service::options{},
            params,
            opts);

        if (!raft_instance)
        {
            std::cerr << "Failed to initialize launcher" << std::endl;
            _exit(1);
        }

        state_manager->getLogStore()->setRaftServer(raft_instance);

        raft_instance->start_server(false);

        std::cout << "init Raft instance " << server_id;
        for (size_t ii = 0; ii < 20; ++ii)
        {
            if (raft_instance->is_initialized())
            {
                std::cout << " done" << std::endl;
                break;
            }
            std::cout << "." << std::flush;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }

    ~SimpliestRaftServer()
    {
        state_manager->flushAndShutDownLogStore();
    }

    // Server ID.
    int server_id;

    // Server address.
    std::string hostname;

    // Server port.
    int port;

    std::string endpoint;

    // State machine.
    nuraft::ptr<StateMachine> state_machine;

    // State manager.
    nuraft::ptr<DB::KeeperStateManager> state_manager;

    // Raft launcher.
    nuraft::raft_launcher launcher;

    // Raft server instance.
    nuraft::ptr<nuraft::raft_server> raft_instance;
};

using SummingRaftServer = SimpliestRaftServer<DB::SummingStateMachine>;

static nuraft::ptr<nuraft::buffer> getBuffer(int64_t number)
{
    nuraft::ptr<nuraft::buffer> ret = nuraft::buffer::alloc(sizeof(number));
    nuraft::buffer_serializer bs(ret);
    bs.put_raw(&number, sizeof(number));
    return ret;
}

TEST_P(CoordinationTest, TestSummingRaft1)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    this->setStateFileDirectory(".");

    SummingRaftServer s1(1, "localhost", 0, this->keeper_context);
    SCOPE_EXIT(if (std::filesystem::exists("./state")) std::filesystem::remove("./state"););

    /// Single node is leader
    EXPECT_EQ(s1.raft_instance->get_leader(), 1);

    auto entry1 = getBuffer(143);
    auto ret = s1.raft_instance->append_entries({entry1});
    EXPECT_TRUE(ret->get_accepted()) << "failed to replicate: entry 1" << ret->get_result_code();
    EXPECT_EQ(ret->get_result_code(), nuraft::cmd_result_code::OK) << "failed to replicate: entry 1" << ret->get_result_code();

    while (s1.state_machine->getValue() != 143)
    {
        LOG_INFO(this->log, "Waiting s1 to apply entry");
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    EXPECT_EQ(s1.state_machine->getValue(), 143);

    s1.launcher.shutdown(5);
}

TEST_P(CoordinationTest, TestFlushAndShutDownLogStoreWithRunningLeader)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    this->setStateFileDirectory(".");

    SummingRaftServer s1(1, "localhost", 0, this->keeper_context);
    SCOPE_EXIT(if (std::filesystem::exists("./state")) std::filesystem::remove("./state"););
    ASSERT_EQ(s1.raft_instance->get_leader(), 1);

    auto ret = s1.raft_instance->append_entries({getBuffer(143)});
    ASSERT_TRUE(ret->get_accepted());
    ASSERT_EQ(ret->get_result_code(), nuraft::cmd_result_code::OK);
    for (size_t i = 0; i < 100 && s1.state_machine->getValue() != 143; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ASSERT_EQ(s1.state_machine->getValue(), 143);

    /// The leader is still running, so NuRaft handles the completion of the final flush on the append completion thread
    /// and reads the log store there.
    std::promise<void> shut_down;
    std::thread shutdown_thread([&] { s1.state_manager->flushAndShutDownLogStore(); shut_down.set_value(); });
    ASSERT_EQ(shut_down.get_future().wait_for(std::chrono::seconds(60)), std::future_status::ready)
        << "flushAndShutDownLogStore deadlocked with the append completion thread";
    shutdown_thread.join();

    s1.launcher.shutdown(5);
}

static void testLogAndStateMachine(
    DB::CoordinationSettingsPtr settings,
    uint64_t total_logs,
    const StorageTypeAndCompression & param)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto get_keeper_context = [&]
    {
        auto local_keeper_context = makeKeeperContext(param.use_lsmt_storage, settings);
        local_keeper_context->setSnapshotDisk(std::make_shared<DiskLocal>("SnapshotDisk", "./snapshots"));
        local_keeper_context->setLogDisk(std::make_shared<DiskLocal>("LogDisk", "./logs"));
        return local_keeper_context;
    };

    SnapshotsQueue snapshots_queue{1};

    auto keeper_context = get_keeper_context();
    auto state_machine = std::make_shared<KeeperStateMachine>(nullptr, snapshots_queue, keeper_context, nullptr);

    state_machine->init();
    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = true, .compress_logs = param.enable_compression, .rotate_interval = (*settings)[DB::CoordinationSetting::rotate_log_storage_interval]},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        keeper_context);
    changelog.init(state_machine->last_commit_index(), (*settings)[DB::CoordinationSetting::reserved_log_items]);

    for (size_t i = 1; i < total_logs + 1; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);

        waitDurableLogs(changelog);

        state_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        state_machine->commit(i, changelog.entry_at(i)->get_buf());
        bool snapshot_created = false;
        if (i % (*settings)[DB::CoordinationSetting::snapshot_distance] == 0)
        {
            nuraft::snapshot s(i, 0, std::make_shared<nuraft::cluster_config>());
            nuraft::async_result<bool>::handler_type when_done
                = [&snapshot_created](bool & ret, nuraft::ptr<std::exception> & /*exception*/)
            {
                snapshot_created = ret;
                LOG_INFO(getLogger("CoordinationTest"), "Snapshot finished");
            };

            state_machine->create_snapshot(s, when_done);
            CreateSnapshotTask snapshot_task;
            bool pop_result = snapshots_queue.pop(snapshot_task);
            EXPECT_TRUE(pop_result);

            snapshot_task.create_snapshot(std::move(snapshot_task.snapshot), /*execute_only_cleanup=*/false);
        }

        if (snapshot_created && changelog.size() > (*settings)[DB::CoordinationSetting::reserved_log_items])
            changelog.compact(i - (*settings)[DB::CoordinationSetting::reserved_log_items]);
    }

    SnapshotsQueue snapshots_queue1{1};
    keeper_context = get_keeper_context();
    auto restore_machine = std::make_shared<KeeperStateMachine>(nullptr, snapshots_queue1, keeper_context, nullptr);
    restore_machine->init();
    EXPECT_EQ(restore_machine->last_commit_index(), total_logs - total_logs % (*settings)[DB::CoordinationSetting::snapshot_distance]);

    DB::KeeperLogStore restore_changelog(
        DB::LogFileSettings{
            .force_sync = true, .compress_logs = param.enable_compression, .rotate_interval = (*settings)[DB::CoordinationSetting::rotate_log_storage_interval]},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        keeper_context);
    restore_changelog.init(restore_machine->last_commit_index(), (*settings)[DB::CoordinationSetting::reserved_log_items]);

    EXPECT_EQ(restore_changelog.size(), std::min((*settings)[DB::CoordinationSetting::reserved_log_items] + total_logs % (*settings)[DB::CoordinationSetting::snapshot_distance], total_logs));
    EXPECT_EQ(restore_changelog.next_slot(), total_logs + 1);
    if (total_logs > (*settings)[DB::CoordinationSetting::reserved_log_items] + 1)
        EXPECT_EQ(
            restore_changelog.start_index(), total_logs - total_logs % (*settings)[DB::CoordinationSetting::snapshot_distance] - (*settings)[DB::CoordinationSetting::reserved_log_items] + 1);
    else
        EXPECT_EQ(restore_changelog.start_index(), 1);

    for (size_t i = restore_machine->last_commit_index() + 1; i < restore_changelog.next_slot(); ++i)
    {
        restore_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        restore_machine->commit(i, changelog.entry_at(i)->get_buf());
    }

    auto & source_storage = state_machine->getStorageUnsafe();
    auto & restored_storage = restore_machine->getStorageUnsafe();

    EXPECT_EQ(source_storage.getStorageStats().nodes_count, restored_storage.getStorageStats().nodes_count);
    for (size_t i = 1; i < total_logs + 1; ++i)
    {
        auto path = "/hello_" + std::to_string(i);
        EXPECT_EQ(committedNodeData(source_storage, path), committedNodeData(restored_storage, path));
    }
}

TEST_P(CoordinationTestWithCompression, TestStateMachineAndLogStore)
{
    using namespace Coordination;
    using namespace DB;

    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 10;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 10;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 10;

        testLogAndStateMachine(settings, 37, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 10;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 10;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 10;
        testLogAndStateMachine(settings, 11, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 10;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 10;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 10;
        testLogAndStateMachine(settings, 40, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 10;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 20;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 30;
        testLogAndStateMachine(settings, 40, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 10;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 0;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 10;
        testLogAndStateMachine(settings, 40, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 1;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 1;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 32;
        testLogAndStateMachine(settings, 32, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 10;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 7;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 1;
        testLogAndStateMachine(settings, 33, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 37;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 1000;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 5000;
        testLogAndStateMachine(settings, 33, GetParam());
    }
    {
        CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_distance] = 37;
        (*settings)[DB::CoordinationSetting::reserved_log_items] = 1000;
        (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 5000;
        testLogAndStateMachine(settings, 45, GetParam());
    }
}

TEST_P(CoordinationTestWithCompression, TestPhaseProfileEvents)
{
    using namespace DB;

    const auto log_store_appends_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogStoreAppend];
    const auto snapshot_write_us_before = ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotWriteMicroseconds];
    const auto snapshot_creations_before = ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotCreations];

    CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::snapshot_distance] = 10;
    (*settings)[DB::CoordinationSetting::reserved_log_items] = 10;
    (*settings)[DB::CoordinationSetting::rotate_log_storage_interval] = 10;
    testLogAndStateMachine(settings, 15, GetParam());

    /// Only the count is checked for appends: the time is truncated to whole microseconds on each call, and an append can take less than that.
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::KeeperLogStoreAppend], log_store_appends_before);
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotWriteMicroseconds], snapshot_write_us_before);
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotCreations], snapshot_creations_before);
}

TEST_P(CoordinationTest, TestEphemeralNodeRemove)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    SnapshotsQueue snapshots_queue{1};

    auto state_machine = std::make_shared<KeeperStateMachine>(nullptr, snapshots_queue, this->keeper_context, nullptr);
    state_machine->init();

    std::shared_ptr<ZooKeeperCreateRequest> request_c = std::make_shared<ZooKeeperCreateRequest>();
    request_c->path = "/hello";
    request_c->is_ephemeral = true;
    auto entry_c = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), request_c);
    state_machine->pre_commit(1, entry_c->get_buf());
    state_machine->commit(1, entry_c->get_buf());
    const auto & storage = state_machine->getStorageUnsafe();

    EXPECT_EQ(storage.committed_ephemerals.size(), 1);
    std::shared_ptr<ZooKeeperRemoveRequest> request_d = std::make_shared<ZooKeeperRemoveRequest>();
    request_d->path = "/hello";
    /// Delete from other session
    auto entry_d = getLogEntryFromZKRequest(0, 2, state_machine->getNextZxid(), request_d);
    state_machine->pre_commit(2, entry_d->get_buf());
    state_machine->commit(2, entry_d->get_buf());

    EXPECT_EQ(storage.committed_ephemerals.size(), 0);
}

/// One Raft log entry carrying several requests (`write_log_entry_version = 1`), driven through
/// `KeeperStateMachine` the way `KeeperServer` does it. The leader parses the entry, assigns the
/// zxid range and digest and patches them into the buffer in place (the PreAppendLogLeader
/// callback), then goes through `pre_commit` and `commit`. A follower runs only `pre_commit` and
/// `commit` on the patched buffer and checks its digest against the leader's.
TEST_P(CoordinationTest, TestRequestBatchLogEntry)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    SnapshotsQueue snapshots_queue{1};

    std::vector<KeeperResponseForSession> responses;
    auto state_machine = std::make_shared<KeeperStateMachine>(
        [&](KeeperResponseForSession response) { responses.push_back(std::move(response)); },
        snapshots_queue,
        this->keeper_context,
        nullptr);
    state_machine->init();
    auto & storage = state_machine->getStorageUnsafe();
    ASSERT_TRUE(this->keeper_context->digestEnabled());

    /// Each request gets a distinct xid, like real client requests.
    int64_t next_xid = 1;
    const auto make_request = [&](int64_t session_id, ZooKeeperRequestPtr request)
    {
        request->xid = next_xid++;
        return KeeperRequestForSession{.session_id = session_id, .request = std::move(request)};
    };
    const auto make_create = [&](int64_t session_id, const std::string & path, const std::string & data)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = data;
        return make_request(session_id, request);
    };
    const auto make_set = [&](int64_t session_id, const std::string & path, const std::string & data)
    {
        auto request = std::make_shared<ZooKeeperSetRequest>();
        request->path = path;
        request->data = data;
        request->version = -1;
        return make_request(session_id, request);
    };
    const auto make_remove = [&](int64_t session_id, const std::string & path)
    {
        auto request = std::make_shared<ZooKeeperRemoveRequest>();
        request->path = path;
        request->version = -1;
        return make_request(session_id, request);
    };
    const auto make_get_with_watch = [&](int64_t session_id, const std::string & path)
    {
        auto request = std::make_shared<ZooKeeperGetRequest>();
        request->path = path;
        request->has_watch = true;
        return make_request(session_id, request);
    };
    const auto make_session_id = [&]
    {
        auto request = std::make_shared<ZooKeeperSessionIDRequest>();
        request->session_timeout_ms = 1000;
        return make_request(-1, request);
    };

    /// The dispatcher side: serialize a batch as a single log entry in the batched format.
    const auto make_batch_entry = [](std::vector<KeeperRequestForSession> requests, int32_t dispatcher_server_id)
    {
        KeeperRequestBatch batch;
        batch.requests = std::move(requests);
        batch.dispatcher_server_id = dispatcher_server_id;
        auto buffers = KeeperStateMachine::serializeRequestBatch(batch, /*log_entry_version=*/1);
        EXPECT_EQ(buffers.size(), 1);
        return buffers.at(0);
    };

    /// The leader side, as in the PreAppendLogLeader branch of `KeeperServer::callbackFunc`: take
    /// the next zxid range, preprocess, and patch zxid, digest and committed log idx into the entry.
    const auto leader_pre_append = [](KeeperStateMachine & leader, nuraft::buffer & entry)
    {
        KeeperStateMachine::ZooKeeperLogSerializationVersion version{};
        size_t patched_fields_offset = 0;
        auto batch = leader.parseRequestBatch(entry, /*final=*/false, &version, &patched_fields_offset);
        EXPECT_EQ(version, KeeperStateMachine::ZooKeeperLogSerializationVersion::REQUEST_BATCH);
        EXPECT_EQ(patched_fields_offset, KeeperStateMachine::BATCH_ENTRY_PATCHABLE_FIELDS_OFFSET);
        EXPECT_EQ(batch->first_zxid, 0) << "the dispatcher must not assign zxids";
        EXPECT_EQ(batch->digest.version, KeeperDigestVersion::NO_DIGEST);

        batch->first_zxid = leader.getNextZxid();
        auto digest = leader.preprocessBatch(*batch, /*lock_mutex=*/true);
        EXPECT_TRUE(digest.has_value());
        batch->digest = *digest;
        batch->committed_log_idx = static_cast<int64_t>(leader.last_commit_index());
        KeeperStateMachine::patchSerializedRequestBatch(entry, version, patched_fields_offset, *batch);
        return batch;
    };

    /// Shared by steps 1 and 2: the requests and the leader's patched entry of the first batch.
    std::vector<KeeperRequestForSession> requests_1;
    nuraft::ptr<nuraft::buffer> entry_1;
    KeeperRequestBatchPtr batch_1;
    int64_t batch_1_size = 0;

    /// `entry_3` and `entry_5`: set in steps 3 and 5, replayed by the follower check.
    nuraft::ptr<nuraft::buffer> entry_3;
    nuraft::ptr<nuraft::buffer> entry_5;
    /// Set in step 4, used in step 5.
    int64_t next_zxid_before_4 = 0;
    /// Used in steps 3 and 6.
    const int32_t other_server_id = 5;

    /// The follower of steps 2 and 5.
    auto follower_context = this->makeKeeperContext();
    follower_context->setSnapshotDisk(std::make_shared<DiskLocal>("SnapshotDisk", "./snapshots"));
    SnapshotsQueue follower_snapshots_queue{1};
    std::vector<KeeperResponseForSession> follower_responses;
    auto follower = std::make_shared<KeeperStateMachine>(
        [&](KeeperResponseForSession response) { follower_responses.push_back(std::move(response)); },
        follower_snapshots_queue,
        follower_context,
        nullptr);
    follower->init();
    auto & follower_storage = follower->getStorageUnsafe();

    /// 1. A batch of several requests from two sessions: requests that depend on earlier requests
    ///    of the same batch, a request that fails, and a `SessionID` request in the middle.
    ///    `dispatcher_server_id` is -1 (owner unknown), so responses are produced.
    {
        SCOPED_TRACE("1. Batch with dependent requests");

        std::vector<Error> expected_errors_1;
        requests_1.push_back(make_create(1, "/a", "a"));
        expected_errors_1.push_back(Error::ZOK);
        requests_1.push_back(make_create(2, "/b", "b"));
        expected_errors_1.push_back(Error::ZOK);
        requests_1.push_back(make_set(1, "/a", "a2"));
        expected_errors_1.push_back(Error::ZOK);
        requests_1.push_back(make_session_id());
        expected_errors_1.push_back(Error::ZOK);
        /// /a was created earlier in this batch.
        requests_1.push_back(make_create(2, "/a", "duplicate"));
        expected_errors_1.push_back(Error::ZNODEEXISTS);
        /// Needs /a from this batch.
        requests_1.push_back(make_create(1, "/a/child", ""));
        expected_errors_1.push_back(Error::ZOK);
        /// Removes a node created in this batch.
        requests_1.push_back(make_remove(2, "/b"));
        expected_errors_1.push_back(Error::ZOK);
        /// Sees the data set in this batch. The watch is triggered in step 3.
        requests_1.push_back(make_get_with_watch(2, "/a"));
        expected_errors_1.push_back(Error::ZOK);
        batch_1_size = static_cast<int64_t>(requests_1.size());

        entry_1 = make_batch_entry(requests_1, /*dispatcher_server_id=*/-1);
        ASSERT_EQ(state_machine->getNextZxid(), 1);
        batch_1 = leader_pre_append(*state_machine, *entry_1);
        ASSERT_EQ(std::ssize(batch_1->requests), batch_1_size);
        ASSERT_EQ(batch_1->first_zxid, 1);
        ASSERT_EQ(batch_1->getLastZxid(), batch_1_size);
        ASSERT_NE(batch_1->digest.version, KeeperDigestVersion::NO_DIGEST);
        EXPECT_EQ(batch_1->committed_log_idx, 0);
        /// The whole zxid range is reserved before anything is committed.
        EXPECT_EQ(state_machine->getNextZxid(), batch_1_size + 1);
        EXPECT_EQ(storage.getZXID(), 0);
        EXPECT_EQ(uncommittedNodeData(storage, "/a"), "a2");
        EXPECT_FALSE(committedNodeExists(storage, "/a"));

        /// `pre_commit` on the leader finds the batch already preprocessed and only stamps the log idx.
        state_machine->pre_commit(1, *entry_1);
        EXPECT_EQ(state_machine->getNextZxid(), batch_1_size + 1);
        EXPECT_EQ(storage.getLastUncommittedLogIdx(), 1);
        EXPECT_EQ(storage.getZXID(), 0);

        state_machine->commit(1, *entry_1);
        EXPECT_EQ(state_machine->last_commit_index(), 1);
        EXPECT_EQ(storage.getZXID(), batch_1_size);
        EXPECT_EQ(state_machine->getNextZxid(), batch_1_size + 1);
        EXPECT_EQ(storage.getLastUncommittedLogIdx(), 0);
        EXPECT_EQ(committedNodeData(storage, "/a"), "a2");
        EXPECT_TRUE(committedNodeExists(storage, "/a/child"));
        EXPECT_FALSE(committedNodeExists(storage, "/b"));
        EXPECT_EQ(storage.watches.size(), 1);

        /// One response per request, in request order, each with its own zxid.
        ASSERT_EQ(std::ssize(responses), batch_1_size);
        for (size_t i = 0; i < requests_1.size(); ++i)
        {
            SCOPED_TRACE(fmt::format("request #{}", i));
            const auto & request = requests_1[i];
            const auto & response = responses[i];
            EXPECT_EQ(response.session_id, request.session_id);
            EXPECT_EQ(response.response->error, expected_errors_1[i]);
            if (request.request->getOpNum() == OpNum::SessionID)
            {
                const auto * session_id_response = dynamic_cast<const ZooKeeperSessionIDResponse *>(response.response.get());
                ASSERT_NE(session_id_response, nullptr);
                EXPECT_GT(session_id_response->session_id, 0);
                continue;
            }
            EXPECT_EQ(response.response->xid, request.request->xid);
            EXPECT_EQ(response.response->zxid, batch_1->getZxid(i));
        }
        EXPECT_EQ(dynamic_cast<const ZooKeeperGetResponse &>(*responses.back().response).data, "a2");
    }

    /// 2. A follower gets the patched entry: it takes the zxids and the digest from the entry,
    ///    preprocesses in `pre_commit` (comparing its digest to the leader's) and commits.
    {
        SCOPED_TRACE("2. Follower applies the patched entry");
        {
            /// What the patched entry contains, parsed by a state machine that hasn't seen it before.
            auto parsed = follower->parseRequestBatch(*entry_1, /*final=*/false);
            ASSERT_EQ(std::ssize(parsed->requests), batch_1_size);
            EXPECT_EQ(parsed->first_zxid, 1);
            EXPECT_EQ(parsed->digest.version, batch_1->digest.version);
            EXPECT_EQ(parsed->digest.value, batch_1->digest.value);
            EXPECT_EQ(parsed->committed_log_idx, 0);
            EXPECT_EQ(parsed->dispatcher_server_id, -1);
            for (size_t i = 0; i < requests_1.size(); ++i)
            {
                SCOPED_TRACE(fmt::format("request #{}", i));
                EXPECT_EQ(parsed->requests[i].session_id, requests_1[i].session_id);
                EXPECT_EQ(parsed->requests[i].request->xid, requests_1[i].request->xid);
                EXPECT_EQ(parsed->requests[i].request->getOpNum(), requests_1[i].request->getOpNum());
            }
        }

        follower->pre_commit(1, *entry_1);
        EXPECT_EQ(follower->getNextZxid(), batch_1_size + 1);
        EXPECT_EQ(follower_storage.getZXID(), 0);
        follower->commit(1, *entry_1);
        EXPECT_EQ(follower_storage.getZXID(), batch_1_size);
        EXPECT_EQ(committedNodeData(follower_storage, "/a"), "a2");
        EXPECT_TRUE(committedNodeExists(follower_storage, "/a/child"));
        EXPECT_FALSE(committedNodeExists(follower_storage, "/b"));
        EXPECT_EQ(follower->getNodesDigest().value, state_machine->getNodesDigest().value);
        /// The owner is unknown, so the follower produces responses too (its response thread would
        /// discard them).
        EXPECT_EQ(std::ssize(follower_responses), batch_1_size);
    }

    /// 3. A batch owned by another server's dispatcher: the state is applied but no responses are
    ///    produced for its requests. Watch notifications are still delivered, because the watching
    ///    session may be local.
    {
        SCOPED_TRACE("3. Batch owned by another server's dispatcher");
        const size_t big_data_size = 100 * 1024;
        std::vector<KeeperRequestForSession> requests_3;
        requests_3.push_back(make_create(1, "/c", std::string(big_data_size, 'c')));
        /// Triggers session 2's watch from batch 1.
        requests_3.push_back(make_set(1, "/a", "a3"));
        requests_3.push_back(make_remove(2, "/a/child"));
        const int64_t batch_3_size = static_cast<int64_t>(requests_3.size());

        ASSERT_NE(this->keeper_context->getServerID(), other_server_id);
        entry_3 = make_batch_entry(requests_3, other_server_id);
        const size_t responses_before_3 = responses.size();
        auto batch_3 = leader_pre_append(*state_machine, *entry_3);
        EXPECT_EQ(batch_3->first_zxid, batch_1_size + 1);
        EXPECT_EQ(batch_3->committed_log_idx, 1);
        state_machine->pre_commit(2, *entry_3);
        state_machine->commit(2, *entry_3);
        EXPECT_EQ(state_machine->last_commit_index(), 2);
        EXPECT_EQ(storage.getZXID(), batch_1_size + batch_3_size);
        EXPECT_EQ(committedNodeData(storage, "/a"), "a3");
        EXPECT_EQ(committedNodeData(storage, "/c").size(), big_data_size);
        EXPECT_FALSE(committedNodeExists(storage, "/a/child"));
        EXPECT_EQ(storage.watches.size(), 0);
        ASSERT_EQ(responses.size(), responses_before_3 + 1) << "only the watch notification is expected";
        {
            const auto & watch = responses.back();
            EXPECT_EQ(watch.session_id, 2);
            EXPECT_EQ(watch.response->xid, WATCH_XID);
            const auto * watch_response = dynamic_cast<const ZooKeeperWatchResponse *>(watch.response.get());
            ASSERT_NE(watch_response, nullptr);
            EXPECT_EQ(watch_response->path, "/a");
            EXPECT_EQ(watch_response->type, Event::CHANGED);
        }
    }

    /// 4. Rollback of a preprocessed multi-request batch (a log entry overwritten by a new leader)
    ///    undoes all its requests and frees its zxid range.
    {
        SCOPED_TRACE("4. Rollback of a preprocessed batch");
        std::vector<KeeperRequestForSession> requests_4;
        requests_4.push_back(make_create(1, "/d", "d"));
        requests_4.push_back(make_set(2, "/a", "rolled back"));
        requests_4.push_back(make_create(1, "/d/e", "e"));
        const int64_t batch_4_size = static_cast<int64_t>(requests_4.size());

        auto entry_4 = make_batch_entry(requests_4, /*dispatcher_server_id=*/-1);
        next_zxid_before_4 = state_machine->getNextZxid();
        auto batch_4 = leader_pre_append(*state_machine, *entry_4);
        EXPECT_EQ(batch_4->first_zxid, next_zxid_before_4);
        state_machine->pre_commit(3, *entry_4);
        EXPECT_EQ(state_machine->getNextZxid(), next_zxid_before_4 + batch_4_size);
        EXPECT_EQ(storage.getLastUncommittedLogIdx(), 3);
        EXPECT_EQ(uncommittedNodeData(storage, "/d/e"), "e");
        EXPECT_EQ(uncommittedNodeData(storage, "/a"), "rolled back");

        state_machine->rollback(3, *entry_4);
        EXPECT_EQ(state_machine->getNextZxid(), next_zxid_before_4);
        EXPECT_EQ(storage.getLastUncommittedLogIdx(), 0);
        EXPECT_EQ(uncommittedNodeData(storage, "/d"), "<NO NODE>");
        EXPECT_EQ(uncommittedNodeData(storage, "/d/e"), "<NO NODE>");
        EXPECT_EQ(uncommittedNodeData(storage, "/a"), "a3");
    }

    /// 5. The replacement entry takes the same log idx and the freed zxids.
    {
        SCOPED_TRACE("5. Replacement entry after the rollback");
        std::vector<KeeperRequestForSession> requests_5;
        requests_5.push_back(make_create(1, "/d", "after rollback"));
        requests_5.push_back(make_create(2, "/f", "f"));
        const int64_t batch_5_size = static_cast<int64_t>(requests_5.size());

        entry_5 = make_batch_entry(requests_5, /*dispatcher_server_id=*/-1);
        auto batch_5 = leader_pre_append(*state_machine, *entry_5);
        EXPECT_EQ(batch_5->first_zxid, next_zxid_before_4);
        state_machine->pre_commit(3, *entry_5);
        state_machine->commit(3, *entry_5);
        EXPECT_EQ(state_machine->last_commit_index(), 3);
        EXPECT_EQ(storage.getZXID(), next_zxid_before_4 + batch_5_size - 1);
        EXPECT_EQ(committedNodeData(storage, "/d"), "after rollback");
        EXPECT_TRUE(committedNodeExists(storage, "/f"));
        EXPECT_EQ(committedNodeData(storage, "/a"), "a3");
    }

    /// The follower never saw the rolled back entry; after the two committed entries it must match
    /// the leader.
    {
        SCOPED_TRACE("Follower matches the leader");
        follower->pre_commit(2, *entry_3);
        follower->commit(2, *entry_3);
        follower->pre_commit(3, *entry_5);
        follower->commit(3, *entry_5);
        EXPECT_EQ(follower_storage.getZXID(), storage.getZXID());
        EXPECT_EQ(follower->last_commit_index(), 3);
        EXPECT_EQ(committedNodeData(follower_storage, "/d"), "after rollback");
        EXPECT_EQ(follower->getNodesDigest().value, state_machine->getNodesDigest().value);
    }

    /// 6. A `Close` request in a batch owned by another server's dispatcher, as `sessionCleanerTask`
    ///    on the leader sends it for a session whose connection is on a follower. The `Close`
    ///    response must be produced anyway, otherwise the follower's connection never exits.
    {
        SCOPED_TRACE("6. Close from another server's dispatcher");
        auto close_request = std::make_shared<ZooKeeperCloseRequest>();
        close_request->xid = CLOSE_XID;
        std::vector<KeeperRequestForSession> requests_6;
        requests_6.push_back(KeeperRequestForSession{.session_id = 2, .request = close_request});
        auto entry_6 = make_batch_entry(requests_6, other_server_id);
        const size_t responses_before_6 = responses.size();
        leader_pre_append(*state_machine, *entry_6);
        state_machine->pre_commit(4, *entry_6);
        state_machine->commit(4, *entry_6);
        EXPECT_EQ(state_machine->last_commit_index(), 4);
        ASSERT_EQ(responses.size(), responses_before_6 + 1);
        {
            const auto & close = responses.back();
            EXPECT_EQ(close.session_id, 2);
            EXPECT_EQ(close.response->xid, CLOSE_XID);
            EXPECT_NE(dynamic_cast<const ZooKeeperCloseResponse *>(close.response.get()), nullptr);
        }
    }
}

/// Two log entries whose first requests have the same session id and xid (a client may reuse an
/// xid) are each preprocessed and committed from their own bytes, on the leader and on a follower.
TEST_P(CoordinationTest, TestParsedBatchCacheIsPerLogEntry)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");

    for (const uint64_t log_entry_version : {0, 1})
    {
        SCOPED_TRACE(fmt::format("write_log_entry_version {}", log_entry_version));

        const auto make_state_machine = [&](std::vector<KeeperResponseForSession> & responses_out, SnapshotsQueue & queue)
        {
            auto context = this->makeKeeperContext();
            EXPECT_TRUE(context->digestEnabled());
            context->setSnapshotDisk(std::make_shared<DiskLocal>("SnapshotDisk", "./snapshots"));
            auto state_machine = std::make_shared<KeeperStateMachine>(
                [&responses_out](KeeperResponseForSession response) { responses_out.push_back(std::move(response)); },
                queue,
                context,
                nullptr);
            state_machine->init();
            return state_machine;
        };

        SnapshotsQueue snapshots_queue{1};
        std::vector<KeeperResponseForSession> responses;
        auto leader = make_state_machine(responses, snapshots_queue);
        auto & storage = leader->getStorageUnsafe();

        SnapshotsQueue follower_snapshots_queue{1};
        std::vector<KeeperResponseForSession> follower_responses;
        auto follower = make_state_machine(follower_responses, follower_snapshots_queue);
        auto & follower_storage = follower->getStorageUnsafe();

        const size_t big = 100 * 1024;

        const auto make_create_entry = [&](const std::string & path, const std::string & data, int64_t xid)
        {
            auto request = std::make_shared<ZooKeeperCreateRequest>();
            request->path = path;
            request->data = data;
            request->xid = xid;
            KeeperRequestBatch batch;
            batch.requests.push_back(KeeperRequestForSession{.session_id = 1, .request = request});
            auto buffers = KeeperStateMachine::serializeRequestBatch(batch, log_entry_version);
            EXPECT_EQ(buffers.size(), 1);
            return nuraft::cs_new<nuraft::log_entry>(1, buffers.at(0));
        };

        /// As the PreAppendLogLeader branch of `KeeperServer::callbackFunc`.
        const auto leader_pre_append = [&](const LogEntryPtr & entry)
        {
            KeeperStateMachine::ZooKeeperLogSerializationVersion version{};
            size_t patched_fields_offset = 0;
            auto batch = leader->parseRequestBatch(entry->get_buf(), /*final=*/false, &version, &patched_fields_offset);
            batch->first_zxid = leader->getNextZxid();
            auto digest = leader->preprocessBatch(*batch, /*lock_mutex=*/true);
            ASSERT_TRUE(digest.has_value());
            batch->digest = *digest;
            batch->committed_log_idx = static_cast<int64_t>(leader->last_commit_index());
            KeeperStateMachine::patchSerializedRequestBatch(entry->get_buf(), version, patched_fields_offset, *batch);
        };

        /// As NuRaft calls the state machine.
        const auto pre_commit = [](KeeperStateMachine & state_machine, uint64_t log_idx, const LogEntryPtr & entry)
        {
            auto data = entry->get_buf_ptr();
            data->pos(0);
            state_machine.pre_commit_ext(nuraft::state_machine::ext_op_params(log_idx, data, entry));
        };
        const auto commit = [](KeeperStateMachine & state_machine, uint64_t log_idx, const LogEntryPtr & entry)
        {
            auto data = entry->get_buf_ptr();
            data->pos(0);
            state_machine.commit_ext(nuraft::state_machine::ext_op_params(log_idx, data, entry));
        };
        const auto rollback = [](KeeperStateMachine & state_machine, uint64_t log_idx, const LogEntryPtr & entry)
        {
            auto data = entry->get_buf_ptr();
            data->pos(0);
            state_machine.rollback_ext(nuraft::state_machine::ext_op_params(log_idx, data, entry));
        };

        const std::string data_a(big, 'a');
        const std::string data_b(big, 'b');
        auto entry_1 = make_create_entry("/a", data_a, 7);
        auto entry_2 = make_create_entry("/b", data_b, 7);

        {
            SCOPED_TRACE("Leader: both entries in flight");
            leader_pre_append(entry_1);
            pre_commit(*leader, 1, entry_1);
            EXPECT_NE(entry_1->user_data, nullptr);

            leader_pre_append(entry_2);
            pre_commit(*leader, 2, entry_2);
            EXPECT_NE(entry_2->user_data, nullptr);
            EXPECT_NE(entry_2->user_data, entry_1->user_data);

            commit(*leader, 1, entry_1);
            EXPECT_EQ(entry_1->user_data, nullptr);
            commit(*leader, 2, entry_2);
            EXPECT_EQ(entry_2->user_data, nullptr);

            EXPECT_EQ(committedNodeData(storage, "/a"), data_a);
            EXPECT_EQ(committedNodeData(storage, "/b"), data_b);
            ASSERT_EQ(responses.size(), 2);
            EXPECT_EQ(responses[0].response->error, Error::ZOK);
            EXPECT_EQ(responses[1].response->error, Error::ZOK);
        }

        {
            SCOPED_TRACE("Follower: the first entry is committed before the second is pre-committed");
            auto follower_entry_1 = nuraft::cs_new<nuraft::log_entry>(1, nuraft::buffer::clone(entry_1->get_buf()));
            auto follower_entry_2 = nuraft::cs_new<nuraft::log_entry>(1, nuraft::buffer::clone(entry_2->get_buf()));
            pre_commit(*follower, 1, follower_entry_1);
            commit(*follower, 1, follower_entry_1);
            pre_commit(*follower, 2, follower_entry_2);
            commit(*follower, 2, follower_entry_2);
            EXPECT_EQ(committedNodeData(follower_storage, "/b"), data_b);
            EXPECT_EQ(follower->getNodesDigest().value, leader->getNodesDigest().value);
        }

        {
            SCOPED_TRACE("A small entry keeps its parsed batch too");
            auto small_entry = make_create_entry("/small", "small", 8);
            leader_pre_append(small_entry);
            pre_commit(*leader, 3, small_entry);
            EXPECT_NE(small_entry->user_data, nullptr);
            commit(*leader, 3, small_entry);
            EXPECT_EQ(small_entry->user_data, nullptr);
            EXPECT_EQ(committedNodeData(storage, "/small"), "small");
        }

        {
            SCOPED_TRACE("Rollback drops the parsed batch");
            const int64_t next_zxid = leader->getNextZxid();
            auto entry_3 = make_create_entry("/c", std::string(big, 'c'), 7);
            leader_pre_append(entry_3);
            pre_commit(*leader, 4, entry_3);
            EXPECT_NE(entry_3->user_data, nullptr);
            rollback(*leader, 4, entry_3);
            EXPECT_EQ(entry_3->user_data, nullptr);
            EXPECT_EQ(uncommittedNodeData(storage, "/c"), "<NO NODE>");
            EXPECT_EQ(leader->getNextZxid(), next_zxid);
        }
    }
}


/// A batch entry with an unknown version is rejected.
TEST_P(CoordinationTest, TestRequestBatchLogEntryVersion)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<KeeperStateMachine>(
        [](KeeperResponseForSession) {}, snapshots_queue, this->keeper_context, nullptr);
    state_machine->init();

    auto create = std::make_shared<ZooKeeperCreateRequest>();
    create->path = "/a";
    create->xid = 1;
    KeeperRequestBatch batch;
    batch.requests.push_back(KeeperRequestForSession{.session_id = 1, .request = create});

    /// Version 0 is the legacy format: one entry per request. Version 1 is one batch entry.
    auto legacy_buffers = KeeperStateMachine::serializeRequestBatch(batch, /*log_entry_version=*/0);
    ASSERT_EQ(legacy_buffers.size(), 1);
    EXPECT_EQ(state_machine->parseRequestBatch(*legacy_buffers[0], /*final=*/true)->requests.size(), 1);

    auto buffers = KeeperStateMachine::serializeRequestBatch(batch, /*log_entry_version=*/1);
    ASSERT_EQ(buffers.size(), 1);
    EXPECT_EQ(state_machine->parseRequestBatch(*buffers[0], /*final=*/true)->requests.size(), 1);

    for (int64_t version : {int64_t{0}, int64_t{2}, KeeperStateMachine::BATCH_ENTRY_VERSION_RANGE - 1})
    {
        SCOPED_TRACE(version);
        auto copy = nuraft::buffer::copy(*buffers[0]);
        const int64_t marker = KeeperStateMachine::BATCH_ENTRY_MARKER_BASE + version;
        memcpy(copy->data_begin(), &marker, sizeof(marker));
        try
        {
            state_machine->parseRequestBatch(*copy, /*final=*/true);
            FAIL() << "Expected an exception";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::UNKNOWN_FORMAT_VERSION);
        }
    }

    /// A hot reload with an unsupported write version is rejected.
    auto bad_settings = std::make_shared<CoordinationSettings>();
    (*bad_settings)[CoordinationSetting::write_log_entry_version] = MAX_SUPPORTED_LOG_ENTRY_VERSION + 1;
    EXPECT_THROW(this->keeper_context->updateSettings(bad_settings), DB::Exception);
}

TEST_P(CoordinationTest, TestCreateNodeWithAuthSchemeForAclWhenAuthIsPrecommitted)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    SnapshotsQueue snapshots_queue{1};

    auto state_machine = std::make_shared<KeeperStateMachine>(nullptr, snapshots_queue, this->keeper_context, nullptr);
    state_machine->init();

    String user_auth_data = "test_user:test_password";
    String digest = KeeperStorage::generateDigest(user_auth_data);

    std::shared_ptr<ZooKeeperAuthRequest> auth_req = std::make_shared<ZooKeeperAuthRequest>();
    auth_req->scheme = "digest";
    auth_req->data = user_auth_data;

    // Add auth data to the session
    auto auth_entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), auth_req);
    state_machine->pre_commit(1, auth_entry->get_buf());

    // Create a node with 'auth' scheme for ACL
    String node_path = "/hello";
    std::shared_ptr<ZooKeeperCreateRequest> create_req = std::make_shared<ZooKeeperCreateRequest>();
    create_req->path = node_path;
    // When 'auth' scheme is used the creator must have been authenticated by the server (for example, using 'digest' scheme) before it can
    // create nodes with this ACL.
    create_req->acls = {{.permissions = 31, .scheme = "auth", .id = ""}};
    auto create_entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), create_req);
    state_machine->pre_commit(2, create_entry->get_buf());

    auto & storage = state_machine->getStorageUnsafe();
    ASSERT_TRUE(storage.nodes_storage->getUncommittedNodeSimple(node_path, /*out_stats=*/nullptr, /*out_data=*/nullptr));

    // commit log entries
    state_machine->commit(1, auth_entry->get_buf());
    state_machine->commit(2, create_entry->get_buf());

    ASSERT_TRUE(storage.nodes_storage->getUncommittedNodeSimple(node_path, /*out_stats=*/nullptr, /*out_data=*/nullptr));
    auto acls = getUncommittedACLs(storage, node_path);
    ASSERT_EQ(acls.size(), 1);
    EXPECT_EQ(acls[0].scheme, "digest");
    EXPECT_EQ(acls[0].id, digest);
    EXPECT_EQ(acls[0].permissions, 31);
}

TEST_P(CoordinationTest, TestPreprocessWhenCloseSessionIsPrecommitted)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    SnapshotsQueue snapshots_queue{1};
    int64_t session_without_auth = 1;
    int64_t session_with_auth = 2;
    size_t term = 0;

    auto state_machine = std::make_shared<KeeperStateMachine>(nullptr, snapshots_queue, this->keeper_context, nullptr);
    state_machine->init();

    auto & storage = state_machine->getStorageUnsafe();

    auto auth_req = std::make_shared<ZooKeeperAuthRequest>();
    auth_req->scheme = "digest";
    auth_req->data = "test_user:test_password";

    // Add auth data to the session
    auto auth_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), auth_req);
    state_machine->pre_commit(1, auth_entry->get_buf());
    state_machine->commit(1, auth_entry->get_buf());

    std::string node_without_acl = "/node_without_acl";
    {
        auto create_req = std::make_shared<ZooKeeperCreateRequest>();
        create_req->path = node_without_acl;
        create_req->data = "notmodified";
        auto create_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), create_req);
        state_machine->pre_commit(2, create_entry->get_buf());
        state_machine->commit(2, create_entry->get_buf());
        ASSERT_TRUE(committedNodeExists(storage, node_without_acl));
    }

    std::string node_with_acl = "/node_with_acl";
    {
        auto create_req = std::make_shared<ZooKeeperCreateRequest>();
        create_req->path = node_with_acl;
        create_req->data = "notmodified";
        create_req->acls = {{.permissions = ACL::All, .scheme = "auth", .id = ""}};
        auto create_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), create_req);
        state_machine->pre_commit(3, create_entry->get_buf());
        state_machine->commit(3, create_entry->get_buf());
        ASSERT_TRUE(committedNodeExists(storage, node_with_acl));
    }

    auto set_req_with_acl = std::make_shared<ZooKeeperSetRequest>();
    set_req_with_acl->path = node_with_acl;
    set_req_with_acl->data = "modified";

    auto set_req_without_acl = std::make_shared<ZooKeeperSetRequest>();
    set_req_without_acl->path = node_without_acl;
    set_req_without_acl->data = "modified";

    const auto reset_node_value = [&](std::string_view path)
    { storage.nodes_storage->updateCommittedNode(path, /*new_stats=*/std::nullopt, /*new_data=*/"notmodified", /*out_digest=*/nullptr); };

    auto close_req = std::make_shared<ZooKeeperCloseRequest>();

    {
        SCOPED_TRACE("Session with Auth");

        // test we can modify both nodes
        auto set_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), set_req_with_acl);
        state_machine->pre_commit(5, set_entry->get_buf());
        state_machine->commit(5, set_entry->get_buf());
        ASSERT_EQ(committedNodeData(storage, node_with_acl), "modified");
        reset_node_value(node_with_acl);

        set_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), set_req_without_acl);
        state_machine->pre_commit(6, set_entry->get_buf());
        state_machine->commit(6, set_entry->get_buf());
        ASSERT_EQ(committedNodeData(storage, node_without_acl), "modified");
        reset_node_value(node_without_acl);

        auto close_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), close_req);

        // Pre-commit close session
        state_machine->pre_commit(7, close_entry->get_buf());

        /// will be rejected because we don't have required auth
        auto set_entry_with_acl = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), set_req_with_acl);
        state_machine->pre_commit(8, set_entry_with_acl->get_buf());

        /// will be accepted because no ACL
        auto set_entry_without_acl = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), set_req_without_acl);
        state_machine->pre_commit(9, set_entry_without_acl->get_buf());

        ASSERT_EQ(uncommittedNodeData(storage, node_with_acl), "notmodified");
        ASSERT_EQ(uncommittedNodeData(storage, node_without_acl), "modified");

        state_machine->rollback(9, set_entry_without_acl->get_buf());
        state_machine->rollback(8, set_entry_with_acl->get_buf());

        // let's commit close and verify we get same outcome
        state_machine->commit(7, close_entry->get_buf());

        /// will be rejected because we don't have required auth
        set_entry_with_acl = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), set_req_with_acl);
        state_machine->pre_commit(8, set_entry_with_acl->get_buf());

        /// will be accepted because no ACL
        set_entry_without_acl = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), set_req_without_acl);
        state_machine->pre_commit(9, set_entry_without_acl->get_buf());

        ASSERT_EQ(uncommittedNodeData(storage, node_with_acl), "notmodified");
        ASSERT_EQ(uncommittedNodeData(storage, node_without_acl), "modified");

        state_machine->commit(8, set_entry_with_acl->get_buf());
        state_machine->commit(9, set_entry_without_acl->get_buf());

        ASSERT_EQ(committedNodeData(storage, node_with_acl), "notmodified");
        ASSERT_EQ(committedNodeData(storage, node_without_acl), "modified");

        reset_node_value(node_without_acl);
    }

    {
        SCOPED_TRACE("Session without Auth");

        // test we can modify only node without acl
        auto set_entry = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), set_req_with_acl);
        state_machine->pre_commit(10, set_entry->get_buf());
        state_machine->commit(10, set_entry->get_buf());
        ASSERT_EQ(committedNodeData(storage, node_with_acl), "notmodified");

        set_entry = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), set_req_without_acl);
        state_machine->pre_commit(11, set_entry->get_buf());
        state_machine->commit(11, set_entry->get_buf());
        ASSERT_EQ(committedNodeData(storage, node_without_acl), "modified");
        reset_node_value(node_without_acl);

        auto close_entry = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), close_req);

        // Pre-commit close session
        state_machine->pre_commit(12, close_entry->get_buf());

        /// will be rejected because we don't have required auth
        auto set_entry_with_acl = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), set_req_with_acl);
        state_machine->pre_commit(13, set_entry_with_acl->get_buf());

        /// will be accepted because no ACL
        auto set_entry_without_acl = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), set_req_without_acl);
        state_machine->pre_commit(14, set_entry_without_acl->get_buf());

        ASSERT_EQ(uncommittedNodeData(storage, node_with_acl), "notmodified");
        ASSERT_EQ(uncommittedNodeData(storage, node_without_acl), "modified");

        state_machine->rollback(14, set_entry_without_acl->get_buf());
        state_machine->rollback(13, set_entry_with_acl->get_buf());

        // let's commit close and verify we get same outcome
        state_machine->commit(12, close_entry->get_buf());

        /// will be rejected because we don't have required auth
        set_entry_with_acl = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), set_req_with_acl);
        state_machine->pre_commit(13, set_entry_with_acl->get_buf());

        /// will be accepted because no ACL
        set_entry_without_acl = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), set_req_without_acl);
        state_machine->pre_commit(14, set_entry_without_acl->get_buf());

        ASSERT_EQ(uncommittedNodeData(storage, node_with_acl), "notmodified");
        ASSERT_EQ(uncommittedNodeData(storage, node_without_acl), "modified");

        state_machine->commit(13, set_entry_with_acl->get_buf());
        state_machine->commit(14, set_entry_without_acl->get_buf());

        ASSERT_EQ(committedNodeData(storage, node_with_acl), "notmodified");
        ASSERT_EQ(committedNodeData(storage, node_without_acl), "modified");

        reset_node_value(node_without_acl);
    }
}

TEST_P(CoordinationTest, TestMultiRequestWithNoAuth)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    SnapshotsQueue snapshots_queue{1};
    int64_t session_without_auth = 1;
    int64_t session_with_auth = 2;
    size_t term = 0;

    auto state_machine = std::make_shared<KeeperStateMachine>(nullptr, snapshots_queue, this->keeper_context, nullptr);
    state_machine->init();

    auto & storage = state_machine->getStorageUnsafe();

    auto auth_req = std::make_shared<ZooKeeperAuthRequest>();
    auth_req->scheme = "digest";
    auth_req->data = "test_user:test_password";

    // Add auth data to the session
    auto auth_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), auth_req);
    state_machine->pre_commit(1, auth_entry->get_buf());
    state_machine->commit(1, auth_entry->get_buf());

    std::string node_with_acl = "/node_with_acl";
    {
        auto create_req = std::make_shared<ZooKeeperCreateRequest>();
        create_req->path = node_with_acl;
        create_req->data = "notmodified";
        create_req->acls = {{.permissions = ACL::Read, .scheme = "auth", .id = ""}};
        auto create_entry = getLogEntryFromZKRequest(term, session_with_auth, state_machine->getNextZxid(), create_req);
        state_machine->pre_commit(3, create_entry->get_buf());
        state_machine->commit(3, create_entry->get_buf());
        ASSERT_TRUE(committedNodeExists(storage, node_with_acl));
    }
    Requests ops;
    ops.push_back(zkutil::makeSetRequest(node_with_acl, "modified", -1));
    ops.push_back(zkutil::makeCheckRequest("/nonexistentnode", -1));
    auto multi_req = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
    auto multi_entry = getLogEntryFromZKRequest(term, session_without_auth, state_machine->getNextZxid(), multi_req);
    state_machine->pre_commit(4, multi_entry->get_buf());
    state_machine->commit(4, multi_entry->get_buf());

    ASSERT_TRUE(committedNodeExists(storage, node_with_acl));
    ASSERT_EQ(committedNodeData(storage, node_with_acl), "notmodified");
}

TEST_P(CoordinationTest, TestSetACLWithAuthSchemeForAclWhenAuthIsPrecommitted)
{
    using namespace Coordination;
    using namespace DB;

    ChangelogDirTest snapshots("./snapshots");
    this->setSnapshotDirectory("./snapshots");


    SnapshotsQueue snapshots_queue{1};

    auto state_machine = std::make_shared<KeeperStateMachine>(nullptr, snapshots_queue, this->keeper_context, nullptr);
    state_machine->init();

    String user_auth_data = "test_user:test_password";
    String digest = KeeperStorage::generateDigest(user_auth_data);

    std::shared_ptr<ZooKeeperAuthRequest> auth_req = std::make_shared<ZooKeeperAuthRequest>();
    auth_req->scheme = "digest";
    auth_req->data = user_auth_data;

    // Add auth data to the session
    auto auth_entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), auth_req);
    state_machine->pre_commit(1, auth_entry->get_buf());

    // Create a node
    String node_path = "/hello";
    std::shared_ptr<ZooKeeperCreateRequest> create_req = std::make_shared<ZooKeeperCreateRequest>();
    create_req->path = node_path;
    auto create_entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), create_req);
    state_machine->pre_commit(2, create_entry->get_buf());

    // Set ACL with 'auth' scheme for ACL
    std::shared_ptr<ZooKeeperSetACLRequest> set_acl_req = std::make_shared<ZooKeeperSetACLRequest>();
    set_acl_req->path = node_path;
    // When 'auth' scheme is used the creator must have been authenticated by the server (for example, using 'digest' scheme) before it can
    // set this ACL.
    set_acl_req->acls = {{.permissions = 31, .scheme = "auth", .id = ""}};
    auto set_acl_entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), set_acl_req);
    state_machine->pre_commit(3, set_acl_entry->get_buf());

    // commit all entries
    state_machine->commit(1, auth_entry->get_buf());
    state_machine->commit(2, create_entry->get_buf());
    state_machine->commit(3, set_acl_entry->get_buf());

    auto & storage = state_machine->getStorageUnsafe();
    ASSERT_TRUE(storage.nodes_storage->getUncommittedNodeSimple(node_path, /*out_stats=*/nullptr, /*out_data=*/nullptr));

    auto acls = getUncommittedACLs(storage, node_path);
    ASSERT_EQ(acls.size(), 1);
    EXPECT_EQ(acls[0].scheme, "digest");
    EXPECT_EQ(acls[0].id, digest);
    EXPECT_EQ(acls[0].permissions, 31);
}

TEST_P(CoordinationTest, TestSessionExpiryQueue)
{
    using namespace Coordination;
    SessionExpiryQueue queue(500);

    queue.addNewSessionOrUpdate(1, 1000);

    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_EQ(queue.getExpiredSessions(), std::vector<int64_t>({}));
        std::this_thread::sleep_for(std::chrono::milliseconds(400));
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(700));
    EXPECT_EQ(queue.getExpiredSessions(), std::vector<int64_t>({1}));
}

TEST_P(CoordinationTest, TestDurableState)
{
    ChangelogDirTest logs("./logs");
    this->setLogDirectory("./logs");
    this->setStateFileDirectory(".");

    auto state = nuraft::cs_new<nuraft::srv_state>();
    std::optional<DB::KeeperStateManager> state_manager;

    const auto reload_state_manager = [&]
    {
        state_manager.emplace(1, "localhost", 9181, this->keeper_context);
        state_manager->loadLogStore(1, 0);
    };

    reload_state_manager();
    ASSERT_EQ(state_manager->read_state(), nullptr);

    state->set_term(1);
    state->set_voted_for(2);
    state->allow_election_timer(true);
    state_manager->save_state(*state);

    const auto assert_read_state = [&]
    {
        auto read_state = state_manager->read_state();
        ASSERT_NE(read_state, nullptr);
        ASSERT_EQ(read_state->get_term(), state->get_term());
        ASSERT_EQ(read_state->get_voted_for(), state->get_voted_for());
        ASSERT_EQ(read_state->is_election_timer_allowed(), state->is_election_timer_allowed());
    };

    assert_read_state();

    reload_state_manager();
    assert_read_state();

    {
        SCOPED_TRACE("Read from corrupted file");
        state_manager.reset();
        DB::WriteBufferFromFile write_buf("./state", DB::DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY);
        write_buf.seek(20, SEEK_SET);
        DB::writeIntBinary(31, write_buf);
        write_buf.sync();
        write_buf.close();
        reload_state_manager();
#    ifdef NDEBUG
        ASSERT_EQ(state_manager->read_state(), nullptr);
#    else
        ASSERT_THROW(state_manager->read_state(), DB::Exception);
#    endif
    }

    {
        SCOPED_TRACE("Read from file with invalid size");
        state_manager.reset();

        DB::WriteBufferFromFile write_buf("./state", DB::DBMS_DEFAULT_BUFFER_SIZE, O_TRUNC | O_CREAT | O_WRONLY);
        DB::writeIntBinary(20, write_buf);
        write_buf.sync();
        write_buf.close();
        reload_state_manager();
        ASSERT_EQ(state_manager->read_state(), nullptr);
    }

    {
        SCOPED_TRACE("State file is missing");
        state_manager.reset();
        std::filesystem::remove("./state");
        reload_state_manager();
        ASSERT_EQ(state_manager->read_state(), nullptr);
    }
}

namespace
{

/// Test disk: throws when the given file is (re)opened for writing, and rejects moveFile
/// (as plain/s3_plain metadata does).
class ThrowingStateDisk : public DB::DiskLocal
{
public:
    ThrowingStateDisk(const std::string & disk_name, const std::string & disk_path, std::string fail_path_)
        : DB::DiskLocal(disk_name, disk_path), fail_path(std::move(fail_path_))
    {
    }

    void arm() { armed = true; }
    void disarm() { armed = false; }

    std::unique_ptr<DB::WriteBufferFromFileBase>
    writeFile(const String & path, size_t buf_size, DB::WriteMode mode, const DB::WriteSettings & settings) override
    {
        auto inner = DB::DiskLocal::writeFile(path, buf_size, mode, settings);
        if (armed && path == fail_path)
            throw std::runtime_error("Injected state write failure");
        return inner;
    }

    void moveFile(const String &, const String &) override
    {
        /// Matches plain (s3_plain) metadata, which throws NOT_IMPLEMENTED for moveFile.
        throw std::runtime_error("moveFile is not implemented for this disk");
    }

private:
    std::string fail_path;
    bool armed = false;
};

}

/// Regression test for https://github.com/ClickHouse/ClickHouse/issues/111454.
TEST_P(CoordinationTest, TestDurableStateCrashDuringSave)
{
    ChangelogDirTest logs("./logs");
    this->setLogDirectory("./logs");

    auto disk = std::make_shared<ThrowingStateDisk>("StateFile", ".", "state");
    this->keeper_context->setStateFileDisk(disk);

    std::optional<DB::KeeperStateManager> state_manager;
    const auto reload_state_manager = [&]
    {
        state_manager.emplace(1, "localhost", 9181, this->keeper_context);
        state_manager->loadLogStore(1, 0);
    };

    reload_state_manager();
    ASSERT_EQ(state_manager->read_state(), nullptr);

    /// Persist an initial state (term 1) successfully.
    auto state = nuraft::cs_new<nuraft::srv_state>();
    state->set_term(1);
    state->set_voted_for(2);
    state->allow_election_timer(true);
    state_manager->save_state(*state);

    {
        auto read_state = state_manager->read_state();
        ASSERT_NE(read_state, nullptr);
        ASSERT_EQ(read_state->get_term(), 1);
        ASSERT_EQ(read_state->get_voted_for(), 2);
    }

    /// Now attempt to persist term 2 but crash (throw) while the live "state" file is being
    /// rewritten. The live file is left truncated/torn, exactly the vulnerable window.
    auto new_state = nuraft::cs_new<nuraft::srv_state>();
    new_state->set_term(2);
    new_state->set_voted_for(3);
    new_state->allow_election_timer(true);

    disk->arm();
    ASSERT_THROW(state_manager->save_state(*new_state), std::exception);
    disk->disarm();

    /// After the "crash" the previously committed state must still be recoverable: read_state
    /// must not return nullptr (which would reset the node to term 0 and lose the vote).
    reload_state_manager();
    auto recovered = state_manager->read_state();
    ASSERT_NE(recovered, nullptr);
    /// The recovered state is the last durably persisted one (term 1); the interrupted term-2
    /// write never became durable. The invariant that matters is that state is not lost.
    ASSERT_EQ(recovered->get_term(), 1);
    ASSERT_EQ(recovered->get_voted_for(), 2);

    /// A subsequent successful save must work normally after recovery.
    state_manager->save_state(*new_state);
    reload_state_manager();
    auto final_state = state_manager->read_state();
    ASSERT_NE(final_state, nullptr);
    ASSERT_EQ(final_state->get_term(), 2);
    ASSERT_EQ(final_state->get_voted_for(), 3);

    if (std::filesystem::exists("./state"))
        std::filesystem::remove("./state");
    if (std::filesystem::exists("./state-OLD"))
        std::filesystem::remove("./state-OLD");
}

TEST_P(CoordinationTest, TestFeatureFlags)
{
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    auto request = std::make_shared<ZooKeeperGetRequest>();
    request->path = DB::keeper_api_feature_flags_path;
    KeeperRequestsForSessions requests {KeeperRequestForSession {.session_id = 0, .request = request}};
    auto responses = storage.processLocalRequests(requests, true);
    const auto & get_response = getSingleResponse<ZooKeeperGetResponse>(responses);
    DB::KeeperFeatureFlags feature_flags;
    feature_flags.setFeatureFlags(get_response.data);
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::FILTERED_LIST));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::MULTI_READ));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::CHECK_NOT_EXISTS));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::REMOVE_RECURSIVE));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::MULTI_WATCHES));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::CHECK_STAT));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::TRY_REMOVE));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::LIST_WITH_STAT_AND_DATA));
    ASSERT_TRUE(feature_flags.isEnabled(KeeperFeatureFlag::LIST_WITH_OPTIONS));
}

TEST(CoordinationFeatureFlags, ShortFeatureStringsDoNotReadPastTheEnd)
{
    DB::KeeperFeatureFlags empty_flags("");
    EXPECT_FALSE(empty_flags.isEnabled(DB::KeeperFeatureFlag::FILTERED_LIST));

    DB::KeeperFeatureFlags one_byte_flags(std::string(1, 0));
    EXPECT_FALSE(one_byte_flags.isEnabled(DB::KeeperFeatureFlag::CREATE_WITH_STATS));

    DB::KeeperFeatureFlags two_byte_flags(std::string(2, 0));
    EXPECT_FALSE(two_byte_flags.isEnabled(DB::KeeperFeatureFlag::LIST_WITH_OPTIONS));
}

TEST(CoordinationRequestSize, WriteRejectsRequestOverInt32)
{
    // The guard fires on the computed size before serialization, so a fake sizeImpl needs no real data.
    struct HugeRequest final : Coordination::ZooKeeperRequest
    {
        [[nodiscard]] String getPath() const override { return {}; }
        [[nodiscard]] Coordination::OpNum getOpNum() const override { return Coordination::OpNum::Create; }
        void writeImpl(DB::WriteBuffer &) const override {}
        [[nodiscard]] size_t sizeImpl() const override { return std::numeric_limits<int32_t>::max(); }
        void readImpl(DB::ReadBuffer &) override {}
        [[nodiscard]] Coordination::ZooKeeperResponsePtr makeResponse() const override { return nullptr; }
        [[nodiscard]] bool isReadRequest() const override { return false; }
    };

    HugeRequest request;
    DB::WriteBufferFromNuraftBuffer wbuf;
    EXPECT_THROW(request.write(wbuf, false, false), Coordination::Exception);
}

/// checkIfRequestIncreaseMem is the memory-soft-limit admission classifier. It is a pure function of
/// the request, so it is tested here rather than through the integration test: reproducing sustained
/// memory pressure is RSS-driven and decays as soon as the load stops, which makes any assertion that
/// depends on Keeper still refusing inherently racy.
namespace
{

Coordination::ZooKeeperRequestPtr makeSetRequest(const std::string & path, const std::string & data)
{
    auto request = std::make_shared<Coordination::ZooKeeperSetRequest>();
    request->path = path;
    request->data = data;
    request->version = -1;
    return request;
}

Coordination::ZooKeeperRequestPtr makeCreateRequest(const std::string & path, const std::string & data)
{
    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = path;
    request->data = data;
    return request;
}

Coordination::ZooKeeperRequestPtr makeRemoveRequest(const std::string & path)
{
    auto request = std::make_shared<Coordination::ZooKeeperRemoveRequest>();
    request->path = path;
    request->version = -1;
    return request;
}

Coordination::ZooKeeperRequestPtr makeMultiRequest(const Coordination::Requests & subrequests)
{
    return std::make_shared<Coordination::ZooKeeperMultiRequest>(subrequests, Coordination::ACLs{});
}

}

TEST(KeeperMemorySoftLimitAdmission, EmptySetIsNotMemoryIncreasing)
{
    /// The session-registration write from ZooKeeper::initSession. Refusing it is what locked tables
    /// into readonly for the duration of a Keeper memory event: a Set cannot allocate a znode, and with
    /// empty data the amount of stored data can only shrink.
    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(makeSetRequest("/clickhouse/sessions/zookeeper/uuid", "")));

    /// A Set that actually carries data can grow the store, so it must still be refused - note this is
    /// true even though the path is long, i.e. the decision is on the data and not on the request size.
    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(makeSetRequest("/clickhouse/sessions/zookeeper/uuid", "x")));
}

TEST(KeeperMemorySoftLimitAdmission, CreateIsAlwaysMemoryIncreasing)
{
    /// Unchanged behaviour, asserted so that narrowing the Set branch cannot silently widen this one.
    /// An empty Create still allocates a znode, so unlike Set it is classified increasing.
    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(makeCreateRequest("/a", "")));
    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(makeCreateRequest("/a", "data")));
}

TEST(KeeperMemorySoftLimitAdmission, MultiClassifiedBySumOfDataSizes)
{
    /// A Multi of only empty Sets has a zero delta and must be admitted. Before the fix this returned
    /// true, because the branch summed bytesSize() - which includes the path, the version and the xid -
    /// so an empty Set contributed growth proportional to its path length. `Set(<table>/replicas, "")`
    /// in SharedMergeTree's activateReplica is exactly this shape.
    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(makeMultiRequest({
        makeSetRequest("/some/quite/long/path/that/would/have/dominated/bytesSize", ""),
        makeSetRequest("/another/long/path/replicas", ""),
    })));

    /// Data in any subrequest still makes the Multi increasing.
    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(makeMultiRequest({
        makeSetRequest("/a", ""),
        makeSetRequest("/b", "data"),
    })));

    /// So does a Create, which is the gate-2 shape from activateReplica: an ephemeral is_active node
    /// plus Sets. This one genuinely allocates and is expected to stay refused.
    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(makeMultiRequest({
        makeCreateRequest("/table/replicas/r1/is_active", ""),
        makeSetRequest("/table/replicas/r1/host", "hostname"),
        makeSetRequest("/table/replicas", ""),
    })));
}

TEST(KeeperMemorySoftLimitAdmission, MultiWithRemoveFirst)
{
    /// The running delta goes below zero after a leading Remove; it must stay a signed value
    /// rather than wrap around as an unsigned one.
    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(makeMultiRequest({
        makeRemoveRequest("/a"),
    })));

    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(makeMultiRequest({
        makeRemoveRequest("/some/long/path/to/remove"),
        makeSetRequest("/b", "x"),
    })));

    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(makeMultiRequest({
        makeRemoveRequest("/a"),
        makeCreateRequest("/b", "data that is larger than the remove request"),
        makeSetRequest("/c", "more data"),
    })));
}

TEST(KeeperOverDispatcherMulti, CallbackPromotesFailedMultiAggregateError)
{
    using namespace Coordination;

    auto error_response = [](Error error)
    {
        auto response = std::make_shared<ZooKeeperErrorResponse>();
        response->error = error;
        return response;
    };

    /// Drive the exact callback KeeperOverDispatcher::multi installs, with the response
    /// shape KeeperStorage builds for a failed multi, and check what the user callback
    /// receives as the aggregate error. Fails if multi() stops promoting the failing
    /// subresponse error.
    auto aggregate_seen_by_callback = [&](std::vector<Error> sub_errors, Error aggregate)
    {
        auto response = std::make_shared<ZooKeeperMultiWriteResponse>();
        response->error = aggregate;
        for (auto error : sub_errors)
            response->responses.push_back(error_response(error));

        Error seen = Error::ZOK;
        auto callback = KeeperOverDispatcher::promotingMultiCallback([&](const MultiResponse & r) { seen = r.error; });
        callback(response);
        return seen;
    };

    /// Failed multi: aggregate ZOK, the failing op carries the real error, the op after
    /// it carries ZRUNTIMEINCONSISTENCY. The callback must promote the real error.
    EXPECT_EQ(
        aggregate_seen_by_callback({Error::ZOK, Error::ZBADVERSION, Error::ZRUNTIMEINCONSISTENCY}, Error::ZOK),
        Error::ZBADVERSION);
    /// A fully successful multi stays ZOK.
    EXPECT_EQ(aggregate_seen_by_callback({Error::ZOK, Error::ZOK}, Error::ZOK), Error::ZOK);
    /// ZRUNTIMEINCONSISTENCY is never promoted on its own.
    EXPECT_EQ(aggregate_seen_by_callback({Error::ZRUNTIMEINCONSISTENCY}, Error::ZOK), Error::ZOK);
    /// An already-set aggregate error is authoritative and left untouched.
    EXPECT_EQ(aggregate_seen_by_callback({Error::ZBADVERSION}, Error::ZNONODE), Error::ZNONODE);
}

namespace
{

size_t countWatches(Coordination::KeeperOverDispatcher::CallbackState & state)
{
    std::lock_guard lock(state.callbacks_mutex);
    size_t count = 0;
    for (const auto * container : {&state.watches, &state.list_watches})
        for (const auto & [_, path_watches] : *container)
            count += path_watches.size();

    return count;
}

/// Runs the callback a watched read installs, with the response Keeper sends for `error`.
void completeWatchedRead(
    const std::shared_ptr<Coordination::KeeperOverDispatcher::CallbackState> & state,
    const String & path,
    Coordination::Error error,
    bool is_list,
    bool watch_missing_node,
    const Coordination::EventPtr & event)
{
    auto response = std::make_shared<Coordination::ZooKeeperGetResponse>();
    response->error = error;
    bool forwarded = false;
    Coordination::KeeperOverDispatcher::watchingCallback(state, path, event, is_list, watch_missing_node,
        [&](const Coordination::ZooKeeperResponsePtr &) { forwarded = true; })(response);
    EXPECT_TRUE(forwarded);
}

}

TEST(KeeperOverDispatcherWatches, OnlyWatchesInstalledByKeeperAreRetained)
{
    using namespace Coordination;

    auto state = std::make_shared<KeeperOverDispatcher::CallbackState>();
    auto event = std::make_shared<Poco::Event>();

    /// A `get` or `list` of a missing node installs no watch in Keeper, so nothing is retained locally.
    completeWatchedRead(state, "/node1", Error::ZNONODE, /*is_list=*/false, /*watch_missing_node=*/false, event);
    completeWatchedRead(state, "/node1", Error::ZNONODE, /*is_list=*/true, /*watch_missing_node=*/false, event);
    EXPECT_EQ(countWatches(*state), 0);

    /// `exists` of a missing node does install a watch.
    completeWatchedRead(state, "/node2", Error::ZNONODE, /*is_list=*/false, /*watch_missing_node=*/true, event);
    EXPECT_EQ(countWatches(*state), 1);
}

TEST(KeeperOverDispatcherWatches, DuplicateWatchIsRegisteredOnceAndRetiredByOneEvent)
{
    using namespace Coordination;

    auto state = std::make_shared<KeeperOverDispatcher::CallbackState>();
    auto event = std::make_shared<Poco::Event>();
    completeWatchedRead(state, "/node1", Error::ZOK, /*is_list=*/false, /*watch_missing_node=*/false, event);
    completeWatchedRead(state, "/node1", Error::ZOK, /*is_list=*/false, /*watch_missing_node=*/false, event);
    EXPECT_EQ(countWatches(*state), 1);

    WatchResponse changed;
    changed.type = CHANGED;
    changed.path = "/node1";
    state->triggerWatches(changed);
    EXPECT_TRUE(event->tryWait(0));
    EXPECT_EQ(countWatches(*state), 0);
}

TEST(KeeperOverDispatcherWatches, ExpireFiresAndClearsRemainingWatches)
{
    using namespace Coordination;

    auto state = std::make_shared<KeeperOverDispatcher::CallbackState>();
    auto data_event = std::make_shared<Poco::Event>();
    auto child_event = std::make_shared<Poco::Event>();
    completeWatchedRead(state, "/node1", Error::ZOK, /*is_list=*/false, /*watch_missing_node=*/false, data_event);
    completeWatchedRead(state, "/node2", Error::ZOK, /*is_list=*/true, /*watch_missing_node=*/false, child_event);
    ASSERT_EQ(countWatches(*state), 2);

    EXPECT_TRUE(state->expire());

    EXPECT_TRUE(data_event->tryWait(0));
    EXPECT_TRUE(child_event->tryWait(0));
    EXPECT_EQ(countWatches(*state), 0);

    EXPECT_FALSE(state->expire());
    EXPECT_FALSE(data_event->tryWait(0));
    EXPECT_FALSE(child_event->tryWait(0));
}

TEST(KeeperOverDispatcherWatches, WatchedReadCompletingAfterExpiryFiresExpiredAndStoresNothing)
{
    using namespace Coordination;

    auto state = std::make_shared<KeeperOverDispatcher::CallbackState>();
    int fired = 0;
    auto callback = KeeperOverDispatcher::watchingCallback(state, "/node1", std::make_shared<WatchCallback>(
        [&](const WatchResponse & response)
        {
            EXPECT_EQ(response.type, SESSION);
            EXPECT_EQ(response.state, EXPIRED_SESSION);
            ++fired;
        }),
        /*is_list=*/false, /*watch_missing_node=*/false, [](const ZooKeeperResponsePtr &) {});

    /// The session expires while the watched read is in flight, then its response arrives.
    state->expire();
    auto response = std::make_shared<ZooKeeperGetResponse>();
    response->error = Error::ZOK;
    callback(response);

    EXPECT_EQ(fired, 1);
    EXPECT_EQ(countWatches(*state), 0);
}

TEST(KeeperOverDispatcherWatches, ThrowingWatchOnExpiredSessionDoesNotSkipReadCallback)
{
    using namespace Coordination;

    auto state = std::make_shared<KeeperOverDispatcher::CallbackState>();
    state->expire();

    bool forwarded = false;
    auto callback = KeeperOverDispatcher::watchingCallback(state, "/node1", std::make_shared<WatchCallback>(
        [](const WatchResponse &) { throw DB::Exception(DB::ErrorCodes::TIMEOUT_EXCEEDED, "watch failed"); }),
        /*is_list=*/false, /*watch_missing_node=*/false, [&](const ZooKeeperResponsePtr &) { forwarded = true; });
    auto response = std::make_shared<ZooKeeperGetResponse>();
    response->error = Error::ZOK;

    EXPECT_NO_THROW(callback(response));
    EXPECT_TRUE(forwarded);
}

TEST(KeeperOverDispatcherResponses, CloseResponseExpiresPendingRequestsAndWatches)
{
    using namespace Coordination;

    KeeperOverDispatcher::CallbackState state;
    std::vector<Error> answers;
    auto get = std::make_shared<ZooKeeperGetRequest>();
    get->xid = 1;
    KeeperOverDispatcher::submitRequest(state, get, [&](const ZooKeeperResponsePtr & r) { answers.push_back(r->error); }, [] { return true; });
    auto event = std::make_shared<Poco::Event>();
    state.addWatch("/node1", event, /*is_list=*/false);

    state.onResponse(std::make_shared<ZooKeeperCloseResponse>());

    EXPECT_EQ(answers, std::vector<Error>{Error::ZSESSIONEXPIRED});
    EXPECT_TRUE(event->tryWait(0));
    EXPECT_TRUE(state.expired);
}

TEST(KeeperOverDispatcherResponses, WatchEventFiresWatchAndLeavesPendingRequests)
{
    using namespace Coordination;

    KeeperOverDispatcher::CallbackState state;
    size_t answers = 0;
    auto get = std::make_shared<ZooKeeperGetRequest>();
    get->xid = 1;
    KeeperOverDispatcher::submitRequest(state, get, [&](const ZooKeeperResponsePtr &) { ++answers; }, [] { return true; });
    auto event = std::make_shared<Poco::Event>();
    state.addWatch("/node1", event, /*is_list=*/false);

    auto changed = std::make_shared<ZooKeeperWatchResponse>();
    changed->xid = WATCH_XID;
    changed->type = CHANGED;
    changed->path = "/node1";
    state.onResponse(changed);

    EXPECT_TRUE(event->tryWait(0));
    EXPECT_EQ(answers, 0u);
    EXPECT_FALSE(state.expired);
    EXPECT_EQ(state.pending.size(), 1u);
}

TEST(KeeperOverDispatcherResponses, WatchEventCountsAsSessionProgress)
{
    using namespace Coordination;

    KeeperOverDispatcher::CallbackState state;
    auto changed = std::make_shared<ZooKeeperWatchResponse>();
    changed->xid = WATCH_XID;
    changed->type = CHANGED;
    changed->path = "/node1";

    state.onResponse(changed);

    EXPECT_GT(state.last_received_timestamp_us.load(), 0);
}

TEST(KeeperOverDispatcherResponses, NormalResponseInvokesCallbackOnceAndRetiresRequest)
{
    using namespace Coordination;

    KeeperOverDispatcher::CallbackState state;
    size_t answers = 0;
    auto get = std::make_shared<ZooKeeperGetRequest>();
    get->xid = 7;
    KeeperOverDispatcher::submitRequest(state, get, [&](const ZooKeeperResponsePtr &) { ++answers; }, [] { return true; });

    auto response = std::make_shared<ZooKeeperGetResponse>();
    response->xid = 7;
    state.onResponse(response);
    state.onResponse(response);

    EXPECT_EQ(answers, 1u);
    EXPECT_TRUE(state.pending.empty());
}

TEST(KeeperOverDispatcherSubmit, RejectedSubmissionLeavesNoPendingRequest)
{
    using namespace Coordination;

    KeeperOverDispatcher::CallbackState state;
    auto pending_count = [&]
    {
        std::lock_guard lock(state.callbacks_mutex);
        return state.pending.size();
    };
    auto noop = [](const ZooKeeperResponsePtr &) {};
    auto request = [](XID xid)
    {
        auto get = std::make_shared<ZooKeeperGetRequest>();
        get->xid = xid;
        return get;
    };

    /// The dispatcher's queue stays full: `putRequest` throws.
    EXPECT_THROW(
        KeeperOverDispatcher::submitRequest(state, request(1), noop, []() -> bool { throw DB::Exception(DB::ErrorCodes::TIMEOUT_EXCEEDED, "queue full"); }),
        DB::Exception);
    EXPECT_EQ(pending_count(), 0);

    /// The session is gone: `putRequest` returns false.
    EXPECT_THROW(KeeperOverDispatcher::submitRequest(state, request(2), noop, [] { return false; }), DB::Exception);
    EXPECT_EQ(pending_count(), 0);

    /// A queued request stays pending until the response arrives.
    KeeperOverDispatcher::submitRequest(state, request(3), noop, [] { return true; });
    EXPECT_EQ(pending_count(), 1);
}

TEST(KeeperOverDispatcherSubmit, SessionExpiringDuringSubmissionAnswersOnceWithoutThrowing)
{
    using namespace Coordination;

    auto run = [](const std::function<bool(KeeperOverDispatcher::CallbackState &)> & submit)
    {
        KeeperOverDispatcher::CallbackState state;
        std::vector<Error> answers;
        auto get = std::make_shared<ZooKeeperGetRequest>();
        get->xid = 1;

        EXPECT_NO_THROW(KeeperOverDispatcher::submitRequest(
            state, get, [&](const ZooKeeperResponsePtr & response) { answers.push_back(response->error); },
            [&] { return submit(state); }));

        EXPECT_EQ(answers, std::vector<Error>{Error::ZSESSIONEXPIRED});
        EXPECT_TRUE(state.pending.empty());
    };

    /// `expire` answers the request while `putRequest` is blocked, which then fails.
    run([](KeeperOverDispatcher::CallbackState & state)
    {
        state.expire();
        return false;
    });
    run([](KeeperOverDispatcher::CallbackState & state) -> bool
    {
        state.expire();
        throw DB::Exception(DB::ErrorCodes::TIMEOUT_EXCEEDED, "queue full");
    });
}

TEST(KeeperOverDispatcherSubmit, ExpiredSessionAnswersPendingAndLaterRequests)
{
    using namespace Coordination;

    KeeperOverDispatcher::CallbackState state;
    std::vector<Error> answers;
    auto record = [&](const ZooKeeperResponsePtr & response)
    {
        /// Typed as the request's own response, as the read callbacks expect.
        EXPECT_NE(dynamic_cast<const GetResponse *>(response.get()), nullptr);
        answers.push_back(response->error);
    };
    auto get_request = [](XID xid)
    {
        auto get = std::make_shared<ZooKeeperGetRequest>();
        get->xid = xid;
        return get;
    };

    /// Queued before the session closes: the dispatcher will drop it, so the close answers it.
    KeeperOverDispatcher::submitRequest(state, get_request(1), record, [] { return true; });
    EXPECT_TRUE(answers.empty());
    state.expire();
    ASSERT_EQ(answers.size(), 1u);
    EXPECT_EQ(answers[0], Error::ZSESSIONEXPIRED);

    /// Submitted after the close: answered at once, and never handed to the dispatcher.
    bool submitted = false;
    KeeperOverDispatcher::submitRequest(state, get_request(2), record, [&] { submitted = true; return true; });
    EXPECT_FALSE(submitted);
    ASSERT_EQ(answers.size(), 2u);
    EXPECT_EQ(answers[1], Error::ZSESSIONEXPIRED);

    std::lock_guard lock(state.callbacks_mutex);
    EXPECT_TRUE(state.pending.empty());
}

TEST(KeeperOverDispatcherWatches, ThrowingWatchDoesNotSkipOtherWatchesOfTheEvent)
{
    using namespace Coordination;

    auto state = std::make_shared<KeeperOverDispatcher::CallbackState>();
    auto thrower = std::make_shared<WatchCallback>(
        [](const WatchResponse &) { throw DB::Exception(DB::ErrorCodes::TIMEOUT_EXCEEDED, "watch failed"); });
    auto event = std::make_shared<Poco::Event>();
    state->addWatch("/node1", thrower, /*is_list=*/false);
    state->addWatch("/node1", event, /*is_list=*/false);

    WatchResponse changed;
    changed.type = CHANGED;
    changed.path = "/node1";

    EXPECT_NO_THROW(state->triggerWatches(changed));
    EXPECT_TRUE(event->tryWait(0));
}

TEST(KeeperOverDispatcherWatches, EventTypeSelectsWatchKind)
{
    using namespace Coordination;

    /// Which of a data watch and a child watch on the same path an event of `type` fires.
    auto fired_by = [](int32_t type)
    {
        auto state = std::make_shared<KeeperOverDispatcher::CallbackState>();
        auto data_event = std::make_shared<Poco::Event>();
        auto child_event = std::make_shared<Poco::Event>();
        state->addWatch("/node", data_event, /*is_list=*/false);
        state->addWatch("/node", child_event, /*is_list=*/true);

        WatchResponse event;
        event.type = type;
        event.path = "/node";
        state->triggerWatches(event);

        return std::make_pair(data_event->tryWait(0), child_event->tryWait(0));
    };

    EXPECT_EQ(fired_by(CREATED), std::make_pair(true, false));
    EXPECT_EQ(fired_by(CHANGED), std::make_pair(true, false));
    EXPECT_EQ(fired_by(DELETED), std::make_pair(true, true));
    EXPECT_EQ(fired_by(CHILD), std::make_pair(false, true));
}

TEST(KeeperOverDispatcherMulti, PendingMultiFailsWithSessionExpired)
{
    using namespace Coordination;

    KeeperOverDispatcher::CallbackState state;
    auto request = std::make_shared<ZooKeeperMultiRequest>(
        Requests{makeCreateRequest("/a", ""), makeRemoveRequest("/b")}, ACLs{});
    request->xid = 1;

    std::optional<Error> seen;
    KeeperOverDispatcher::submitRequest(
        state, request, KeeperOverDispatcher::promotingMultiCallback([&](const MultiResponse & response) { seen = response.error; }),
        [] { return true; });
    state.expire();

    ASSERT_TRUE(seen.has_value());
    EXPECT_EQ(*seen, Error::ZSESSIONEXPIRED);
}

TEST(KeeperMemorySoftLimitAdmission, ReadsAndRemovesAreNotMemoryIncreasing)
{
    /// Reads fall through to the final `return false`, which is why a saturated Keeper still serves
    /// them - the property the end-to-end test relies on.
    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(std::make_shared<Coordination::ZooKeeperGetRequest>()));
    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(std::make_shared<Coordination::ZooKeeperListRequest>()));

    /// A standalone Remove is not classified increasing. Deliberately unchanged by this fix.
    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(makeRemoveRequest("/a")));
}

namespace DB
{

/// The in-flight batch queue and the SessionID error path are private, so the tests below reach them
/// through these friend accessors.
class KeeperRequestDispatcherTestAccessor
{
public:
    /// Puts requests in a fresh in-flight batch, the way `dispatchThread` would, and returns its index.
    static size_t seedInFlightBatch(KeeperRequestDispatcher & dispatcher, KeeperRequestsForSessions requests)
    {
        size_t batch_idx = dispatcher.tail_idx.load();
        auto & batch = dispatcher.in_flight_batches[batch_idx % dispatcher.in_flight_batches.size()];
        batch.requests = std::move(requests);
        batch.activate({});
        dispatcher.tail_idx.store(batch_idx + 1);
        return batch_idx;
    }

    static size_t seedInFlightBatch(KeeperRequestDispatcher & dispatcher, const KeeperRequestForSession & request)
    {
        return seedInFlightBatch(dispatcher, KeeperRequestsForSessions{request});
    }

    static size_t committedRequests(KeeperRequestDispatcher & dispatcher, size_t batch_idx)
    {
        return dispatcher.in_flight_batches[batch_idx % dispatcher.in_flight_batches.size()].committed_requests;
    }

    static size_t headIdx(const KeeperRequestDispatcher & dispatcher) { return dispatcher.head_idx.load(); }

    static void dropInFlightRequests(KeeperRequestDispatcher & dispatcher) { dispatcher.dropInFlightRequests(); }

    /// Seeds a batch with reads parked at `boundary` in `intermediate_reads`, the way
    /// `dispatchThread` does through `flush_to_intermediate_reads`: initialize at the fill site,
    /// then move the reads into the batch, then `activate`.
    /// `InFlightBatch` documents 0 < next_request_idx < requests.size(); requests.size() is
    /// reserved for `late_reads`.
    static size_t seedIntermediateReads(
        KeeperRequestDispatcher & dispatcher,
        KeeperRequestsForSessions requests,
        size_t boundary,
        KeeperRequestsForSessions reads)
    {
        chassert(boundary > 0 && boundary < requests.size());
        size_t batch_idx = dispatcher.tail_idx.load();
        auto & batch = dispatcher.in_flight_batches[batch_idx % dispatcher.in_flight_batches.size()];
        batch.requests = std::move(requests);
        for (const auto & read : reads)
            KeeperRequestDispatcher::initializeWaitForWriteSpan(read);
        batch.intermediate_reads.push_back({boundary, std::move(reads)});
        batch.activate({});
        dispatcher.tail_idx.store(batch_idx + 1);
        return batch_idx;
    }

    static size_t seedIntermediateReads(
        KeeperRequestDispatcher & dispatcher,
        const KeeperRequestForSession & request1,
        const KeeperRequestForSession & request2,
        KeeperRequestsForSessions reads)
    {
        return seedIntermediateReads(
            dispatcher, KeeperRequestsForSessions{request1, request2}, /*boundary=*/ 1, std::move(reads));
    }

    static size_t intermediateReadsIdx(KeeperRequestDispatcher & dispatcher, size_t batch_idx)
    {
        return dispatcher.in_flight_batches[batch_idx % dispatcher.in_flight_batches.size()].intermediate_reads_idx;
    }

    static size_t intermediateReadsSize(KeeperRequestDispatcher & dispatcher, size_t batch_idx)
    {
        return dispatcher.in_flight_batches[batch_idx % dispatcher.in_flight_batches.size()].intermediate_reads.size();
    }

    /// Parks a read behind an in-flight batch through the production entry point, which is also
    /// where the read's wait_for_write span is initialized. False means the batch already finished.
    static bool addLateRead(KeeperRequestDispatcher & dispatcher, size_t batch_idx, KeeperRequestForSession & read)
    {
        return dispatcher.in_flight_batches[batch_idx % dispatcher.in_flight_batches.size()].late_reads.add(read);
    }

    static size_t responsesQueueSize(const KeeperRequestDispatcher & dispatcher) { return dispatcher.responses_queue.size(); }

    static bool tryPopRequest(KeeperRequestDispatcher & dispatcher, KeeperRequestForSession & request)
    {
        return dispatcher.tryPopRequest(request);
    }

    /// Calls the callback registered for the session the way `responseThread` does. The response
    /// never went through `responses_queue`, so no byte accounting is involved.
    static bool deliverResponse(KeeperRequestDispatcher & dispatcher, int64_t session_id, const Coordination::ZooKeeperResponsePtr & response)
    {
        ZooKeeperResponseCallback callback;
        {
            std::shared_lock lock(dispatcher.sessions_mutex);
            auto it = dispatcher.sessions.find(session_id);
            if (it == dispatcher.sessions.end())
                return false;

            callback = it->second.response_callback;
        }

        callback(response, nullptr);
        return true;
    }

    /// Drops the session without invoking its callback, as a dispatcher shutdown does.
    static void forgetSession(KeeperRequestDispatcher & dispatcher, int64_t session_id)
    {
        std::lock_guard lock(dispatcher.sessions_mutex);
        if (dispatcher.sessions.erase(session_id) > 0)
            CurrentMetrics::sub(CurrentMetrics::KeeperAliveConnections);
    }
};

class KeeperRequestDispatcherOldTestAccessor
{
public:
    static void addErrorResponses(
        KeeperRequestDispatcherOld & dispatcher,
        const KeeperRequestsForSessions & requests_for_sessions,
        Coordination::Error error,
        bool may_have_dependent_reads)
    {
        dispatcher.addErrorResponses(requests_for_sessions, error, may_have_dependent_reads);
    }
};

class KeeperDispatcherTestAccessor
{
public:
    static void setKeeperContext(KeeperDispatcher & dispatcher, KeeperContextPtr keeper_context)
    {
        dispatcher.keeper_context = std::move(keeper_context);
    }

    static void setServer(KeeperDispatcher & dispatcher, std::unique_ptr<KeeperServer> server)
    {
        dispatcher.server = std::move(server);
    }

    static void setDispatcher(KeeperDispatcher & keeper_dispatcher, std::unique_ptr<KeeperRequestDispatcher> request_dispatcher)
    {
        keeper_dispatcher.dispatcher = std::move(request_dispatcher);
    }

    static KeeperServer * server(KeeperDispatcher & dispatcher) { return dispatcher.server.get(); }

    static KeeperRequestDispatcher * requestDispatcher(KeeperDispatcher & dispatcher) { return dispatcher.dispatcher.get(); }

    static KeeperSpecialResponseRouter router(KeeperDispatcher & dispatcher)
    {
        return [&dispatcher](const KeeperResponseForSession & response)
        { return dispatcher.tryRouteSpecialResponse(response); };
    }

    /// Registers a waiter the way getSessionID does, and returns the future a client blocks on.
    /// Empty if the internal id was already registered.
    static std::optional<std::future<int64_t>> registerSessionIDWaiter(KeeperDispatcher & dispatcher, int64_t internal_id)
    {
        std::lock_guard lock(dispatcher.new_session_id_mutex);
        auto [it, inserted] = dispatcher.new_session_id_requests.try_emplace(internal_id);
        if (!inserted)
            return {};
        return it->second.get_future();
    }

    static size_t sessionIDWaiterCount(KeeperDispatcher & dispatcher, int64_t internal_id)
    {
        std::lock_guard lock(dispatcher.new_session_id_mutex);
        return dispatcher.new_session_id_requests.count(internal_id);
    }

    /// The internal id that getSessionID gives to its next request.
    static int64_t nextInternalSessionID(KeeperDispatcher & dispatcher) { return dispatcher.internal_session_id_counter.load(); }

    static void interruptibleSleep(KeeperDispatcher & dispatcher, std::chrono::milliseconds period)
    {
        dispatcher.interruptibleSleep(period);
    }

    static void waitForFourLetterCommands(KeeperDispatcher & dispatcher)
    {
        dispatcher.waitForFourLetterCommands();
    }
};

}

namespace
{

/// A server without a started Raft instance. Enough for `onCommit` and the error paths, which only
/// touch in_flight_batches and the response routing.
struct DispatcherFixture
{
    ChangelogDirTest dir{"./session_id_routing_logs"};
    DB::KeeperContextPtr keeper_context;
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config;
    DB::SnapshotsQueue snapshots_queue{1};
    DB::KeeperSnapshotManagerS3 snapshot_s3;
    std::unique_ptr<DB::KeeperServer> server;
    std::unique_ptr<DB::KeeperRequestDispatcher> dispatcher;

    /// Responses the router took, i.e. that did not go to the per-session response queue.
    std::vector<DB::KeeperResponseForSession> routed;

    /// Called synchronously from `KeeperStateMachine::processReadRequests`, so a test can observe the
    /// window in which `onCommit` is executing a batch's reads. Must not throw.
    std::function<void(DB::KeeperResponseForSession)> on_response;

    DB::KeeperSpecialResponseRouter router()
    {
        return [this](const DB::KeeperResponseForSession & response)
        {
            if (response.response->getOpNum() != Coordination::OpNum::SessionID)
                return false;
            routed.push_back(response);
            return true;
        };
    }

    explicit DispatcherFixture(std::shared_ptr<DB::CoordinationSettings> settings = nullptr)
    {
        std::string xml = R"(<clickhouse><keeper_server>
            <server_id>1</server_id>
            <tcp_port>0</tcp_port>
            <raft_configuration><server>
                <id>1</id><hostname>localhost</hostname><port>44444</port>
            </server></raft_configuration>
        </keeper_server></clickhouse>)";
        config = DB::ConfigHelper::createFromXMLString(xml);

        keeper_context = ::makeKeeperContext(false, std::move(settings));
        keeper_context->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", dir.path));
        keeper_context->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", dir.path));
        keeper_context->setStateFileDisk(std::make_shared<DB::DiskLocal>("StateFile", dir.path));
        keeper_context->setLocalLogsPreprocessed();

        server = std::make_unique<DB::KeeperServer>(
            DB::KeeperConfiguration::loadFromConfig(*config, true),
            *config,
            [this](DB::KeeperResponseForSession response)
            {
                if (on_response)
                    on_response(std::move(response));
            },
            snapshots_queue,
            keeper_context,
            snapshot_s3,
            [](uint64_t, const DB::KeeperRequestForSession &, int32_t) {});

        dispatcher = std::make_unique<DB::KeeperRequestDispatcher>(server.get(), router());
    }

    /// Executing reads goes through `KeeperStateMachine::processReadRequests`, which needs the
    /// storage the constructor does not create. Raft still is not started.
    void initStateMachine() const { server->getKeeperStateMachine()->init(); }
};

DB::KeeperRequestForSession makeSessionIDRequest(int32_t server_id, int64_t internal_id)
{
    auto request = std::make_shared<Coordination::ZooKeeperSessionIDRequest>();
    request->server_id = server_id;
    request->internal_id = internal_id;
    request->session_timeout_ms = 10000;
    /// KeeperDispatcher::getSessionID leaves xid at its default and uses session id -1, so every
    /// SessionID request in the cluster carries the same (session_id, xid).
    DB::KeeperRequestForSession request_for_session;
    request_for_session.request = request;
    request_for_session.session_id = DB::keeper_internal_get_session_id;
    return request_for_session;
}

DB::KeeperRequestForSession makeWriteRequest(int64_t session_id, int32_t xid, const std::string & path)
{
    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = path;
    request->xid = xid;
    DB::KeeperRequestForSession request_for_session;
    request_for_session.request = request;
    request_for_session.session_id = session_id;
    return request_for_session;
}

DB::KeeperRequestForSession makeReadRequest(int64_t session_id, int32_t xid, const std::string & path)
{
    auto request = std::make_shared<Coordination::ZooKeeperGetRequest>();
    request->path = path;
    request->xid = xid;
    DB::KeeperRequestForSession request_for_session;
    request_for_session.request = request;
    request_for_session.session_id = session_id;
    return request_for_session;
}

/// The true observation count of a histogram metric. `Metric::observe` increments exactly one
/// bucket counter (they are per-bucket, not cumulative), so any single index is the wrong oracle.
HistogramMetrics::Metric::Counter waitForWriteObservations()
{
    const auto & metric = HistogramMetrics::KeeperReadWaitForWriteTime;
    HistogramMetrics::Metric::Counter total = 0;
    /// buckets.size() + 1 counters; this metric has 4 buckets.
    for (size_t i = 0; i <= 4; ++i)
        total += metric.getCounter(i);
    return total;
}

using RequestDispatcherAccessor = DB::KeeperRequestDispatcherTestAccessor;
using RequestDispatcherOldAccessor = DB::KeeperRequestDispatcherOldTestAccessor;
using DispatcherAccessor = DB::KeeperDispatcherTestAccessor;

}

/// A SessionID commit from another server must not retire our in-flight SessionID request, and our
/// own must still retire it.
TEST(KeeperDispatcher, SessionIDCommitCorrelation)
{
    DispatcherFixture fixture;
    auto & dispatcher = *fixture.dispatcher;

    size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(
        dispatcher, makeSessionIDRequest(/*server_id=*/ 1, /*internal_id=*/ 7));

    ASSERT_EQ(RequestDispatcherAccessor::committedRequests(dispatcher, batch_idx), 0u);

    /// Same degenerate (session_id, xid), different origin.
    dispatcher.onCommit(makeSessionIDRequest(/*server_id=*/ 2, /*internal_id=*/ 7));
    EXPECT_EQ(RequestDispatcherAccessor::committedRequests(dispatcher, batch_idx), 0u)
        << "a foreign server's SessionID commit retired our request";

    /// Same server, different client.
    dispatcher.onCommit(makeSessionIDRequest(/*server_id=*/ 1, /*internal_id=*/ 8));
    EXPECT_EQ(RequestDispatcherAccessor::committedRequests(dispatcher, batch_idx), 0u)
        << "another client's SessionID commit retired our request";

    /// Ours: correlation must still work, otherwise every session request would stall.
    dispatcher.onCommit(makeSessionIDRequest(/*server_id=*/ 1, /*internal_id=*/ 7));
    EXPECT_EQ(RequestDispatcherAccessor::committedRequests(dispatcher, batch_idx), 1u)
        << "our own SessionID commit did not retire our request";
    EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1) << "the fully committed batch was not popped";
}

/// A commit from another server's batch must not retire our in-flight request, even with the same
/// (session_id, xid). Our own batch and a batch of unknown owner (legacy log entry) still retire it.
TEST(KeeperDispatcher, CommitOfOtherServerBatchIsNotMatched)
{
    DispatcherFixture fixture;
    auto & dispatcher = *fixture.dispatcher;

    auto first = makeWriteRequest(/*session_id=*/ 1, /*xid=*/ 1, "/first");
    auto second = makeWriteRequest(/*session_id=*/ 1, /*xid=*/ 2, "/second");
    size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(dispatcher, DB::KeeperRequestsForSessions{first, second});

    /// The fixture's server has id 1.
    dispatcher.onCommit(first, /*dispatcher_server_id=*/ 2);
    EXPECT_EQ(RequestDispatcherAccessor::committedRequests(dispatcher, batch_idx), 0u)
        << "a commit from another server's batch retired our request";

    dispatcher.onCommit(first, /*dispatcher_server_id=*/ 1);
    EXPECT_EQ(RequestDispatcherAccessor::committedRequests(dispatcher, batch_idx), 1u)
        << "a commit from our own batch did not retire our request";

    dispatcher.onCommit(second, /*dispatcher_server_id=*/ -1);
    EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1)
        << "a commit of unknown owner did not retire our request";
}

/// `keeper_read_wait_for_write_time_milliseconds` must be observed for both carriers of parked reads.
/// The metric is process-global, so every arm asserts a delta, never an absolute value.
/// Reads that never waited, and reads dropped without their write completing, must not be counted.
TEST(KeeperDispatcher, ReadWaitForWriteIsObserved)
{
    DispatcherFixture fixture;
    fixture.initStateMachine();
    auto & dispatcher = *fixture.dispatcher;

    /// `intermediate_reads`: parked between two writes of the batch, drained by `onCommit` after the
    /// first one commits, while the batch is still in flight.
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedIntermediateReads(
            dispatcher,
            makeWriteRequest(/*session_id=*/ 1, /*xid=*/ 1, "/intermediate1"),
            makeWriteRequest(/*session_id=*/ 1, /*xid=*/ 2, "/intermediate2"),
            {makeReadRequest(/*session_id=*/ 1, /*xid=*/ 3, "/"), makeReadRequest(/*session_id=*/ 1, /*xid=*/ 4, "/")});

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 1, /*xid=*/ 1, "/intermediate1"));

        EXPECT_EQ(waitForWriteObservations() - before, 2u) << "intermediate_reads were not observed";
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx) << "the batch was popped mid-flight";
        EXPECT_EQ(
            RequestDispatcherAccessor::intermediateReadsIdx(dispatcher, batch_idx),
            RequestDispatcherAccessor::intermediateReadsSize(dispatcher, batch_idx));

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 1, /*xid=*/ 2, "/intermediate2"));

        EXPECT_EQ(waitForWriteObservations() - before, 2u) << "retiring the batch observed extra reads";
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);
    }

    /// `late_reads`: parked after the last request of the batch, drained by `onCommit`.
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(
            dispatcher, makeWriteRequest(/*session_id=*/ 2, /*xid=*/ 1, "/late"));

        auto late_read = makeReadRequest(/*session_id=*/ 2, /*xid=*/ 2, "/");
        ASSERT_TRUE(RequestDispatcherAccessor::addLateRead(dispatcher, batch_idx, late_read));
        EXPECT_EQ(waitForWriteObservations() - before, 0u) << "the read was observed before it stopped waiting";

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 2, /*xid=*/ 1, "/late"));

        EXPECT_EQ(waitForWriteObservations() - before, 1u) << "late_reads were not observed";
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);
    }

    /// A read added to a batch that already finished never waited: add returns false and the read
    /// is executed in the dispatch thread instead (early_reads).
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(
            dispatcher, makeWriteRequest(/*session_id=*/ 3, /*xid=*/ 1, "/early"));
        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 3, /*xid=*/ 1, "/early"));
        ASSERT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);

        auto read = makeReadRequest(/*session_id=*/ 3, /*xid=*/ 2, "/");
        EXPECT_FALSE(RequestDispatcherAccessor::addLateRead(dispatcher, batch_idx, read));
        EXPECT_EQ(waitForWriteObservations() - before, 0u) << "a read that never waited was observed";
    }

    /// Dropped reads never saw their write complete, so their wait is not an instance of what this
    /// metric documents and must not be recorded.
    {
        auto before = waitForWriteObservations();
        RequestDispatcherAccessor::seedIntermediateReads(
            dispatcher,
            makeWriteRequest(/*session_id=*/ 4, /*xid=*/ 1, "/dropped1"),
            makeWriteRequest(/*session_id=*/ 4, /*xid=*/ 2, "/dropped2"),
            {makeReadRequest(/*session_id=*/ 4, /*xid=*/ 3, "/")});

        auto late_read = makeReadRequest(/*session_id=*/ 4, /*xid=*/ 4, "/");
        ASSERT_TRUE(RequestDispatcherAccessor::addLateRead(
            dispatcher, RequestDispatcherAccessor::headIdx(dispatcher), late_read));

        RequestDispatcherAccessor::dropInFlightRequests(dispatcher);

        EXPECT_EQ(waitForWriteObservations() - before, 0u) << "dropped reads were observed as completed waits";
    }

    /// A read that arrives while `onCommit` is already executing this batch's reads.
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(
            dispatcher, makeWriteRequest(/*session_id=*/ 5, /*xid=*/ 1, "/mid_drain"));

        auto first_read = makeReadRequest(/*session_id=*/ 5, /*xid=*/ 2, "/");
        ASSERT_TRUE(RequestDispatcherAccessor::addLateRead(dispatcher, batch_idx, first_read));

        /// `processReadRequests` calls this back synchronously, inside the drain loop, which is
        /// exactly the window `dispatchThread` would add into.
        auto mid_drain_read = makeReadRequest(/*session_id=*/ 5, /*xid=*/ 3, "/");
        bool added_mid_drain = false;
        fixture.on_response = [&](DB::KeeperResponseForSession)
        {
            if (added_mid_drain)
                return;
            added_mid_drain = true;
            EXPECT_TRUE(RequestDispatcherAccessor::addLateRead(dispatcher, batch_idx, mid_drain_read));
        };

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 5, /*xid=*/ 1, "/mid_drain"));
        fixture.on_response = nullptr;

        ASSERT_TRUE(added_mid_drain) << "the mid-drain read was never added, so this arm proves nothing";
        EXPECT_EQ(waitForWriteObservations() - before, 2u) << "a read added mid-drain was not counted as waiting for the write";
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);
    }

    /// A batch of reads only, which quorum_reads makes possible.
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(
            dispatcher, makeReadRequest(/*session_id=*/ 6, /*xid=*/ 1, "/"));

        auto read = makeReadRequest(/*session_id=*/ 6, /*xid=*/ 2, "/");
        ASSERT_TRUE(RequestDispatcherAccessor::addLateRead(dispatcher, batch_idx, read));

        dispatcher.onCommit(makeReadRequest(/*session_id=*/ 6, /*xid=*/ 1, "/"));

        EXPECT_EQ(waitForWriteObservations() - before, 1u) << "a read waiting for a quorum read was not counted";
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);
    }

    /// Intermediate reads wait for their own prefix, not for a write the batch holds after them.
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedIntermediateReads(
            dispatcher,
            makeReadRequest(/*session_id=*/ 7, /*xid=*/ 1, "/"),
            makeWriteRequest(/*session_id=*/ 7, /*xid=*/ 3, "/prefix"),
            {makeReadRequest(/*session_id=*/ 7, /*xid=*/ 2, "/")});

        dispatcher.onCommit(makeReadRequest(/*session_id=*/ 7, /*xid=*/ 1, "/"));

        EXPECT_EQ(waitForWriteObservations() - before, 1u);

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 7, /*xid=*/ 3, "/prefix"));

        EXPECT_EQ(waitForWriteObservations() - before, 1u);
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);
    }

    /// A prefix write need not lead the batch: under `quorum_reads` the first request can be a
    /// read, and a write appended after it still precedes the next boundary.
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedIntermediateReads(
            dispatcher,
            {makeReadRequest(/*session_id=*/ 10, /*xid=*/ 1, "/"),
             makeWriteRequest(/*session_id=*/ 10, /*xid=*/ 2, "/nonleading"),
             makeWriteRequest(/*session_id=*/ 10, /*xid=*/ 4, "/after")},
            /*boundary=*/ 2,
            {makeReadRequest(/*session_id=*/ 10, /*xid=*/ 3, "/")});

        dispatcher.onCommit(makeReadRequest(/*session_id=*/ 10, /*xid=*/ 1, "/"));
        EXPECT_EQ(waitForWriteObservations() - before, 0u)
            << "the read was observed before the write it waits for committed";

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 10, /*xid=*/ 2, "/nonleading"));

        EXPECT_EQ(waitForWriteObservations() - before, 1u)
            << "a read waiting for a write at a non-leading prefix index was not observed";

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 10, /*xid=*/ 4, "/after"));
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);
    }

    /// `late_reads` drain only once every request of the batch has committed, so a write anywhere
    /// in the batch precedes them even when it belongs to another session. That wait is real.
    {
        auto before = waitForWriteObservations();
        size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(
            dispatcher,
            {makeReadRequest(/*session_id=*/ 8, /*xid=*/ 1, "/"),
             makeWriteRequest(/*session_id=*/ 9, /*xid=*/ 1, "/cross_session")});

        auto late_read = makeReadRequest(/*session_id=*/ 8, /*xid=*/ 2, "/");
        ASSERT_TRUE(RequestDispatcherAccessor::addLateRead(dispatcher, batch_idx, late_read));

        dispatcher.onCommit(makeReadRequest(/*session_id=*/ 8, /*xid=*/ 1, "/"));
        EXPECT_EQ(waitForWriteObservations() - before, 0u)
            << "the late read was observed before the batch's write committed";

        dispatcher.onCommit(makeWriteRequest(/*session_id=*/ 9, /*xid=*/ 1, "/cross_session"));

        EXPECT_EQ(waitForWriteObservations() - before, 1u)
            << "a late read that waited for another session's write was not observed";
        EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1);
    }
}

/// A dropped SessionID request must reach its waiter instead of the per-session response queue,
/// where session id -1 has no callback and the response is discarded.
TEST(KeeperDispatcher, SessionIDErrorReachesWaiter)
{
    DispatcherFixture fixture;
    auto & dispatcher = *fixture.dispatcher;

    size_t batch_idx = RequestDispatcherAccessor::seedInFlightBatch(
        dispatcher, makeSessionIDRequest(/*server_id=*/ 1, /*internal_id=*/ 11));

    RequestDispatcherAccessor::dropInFlightRequests(dispatcher);

    ASSERT_EQ(fixture.routed.size(), 1u) << "the dropped SessionID error did not reach its waiter";
    const auto & response = fixture.routed.front();
    EXPECT_EQ(response.response->error, Coordination::Error::ZCONNECTIONLOSS);

    /// The identifiers the waiter is keyed by must survive makeResponse().
    const auto & session_id_response = dynamic_cast<const Coordination::ZooKeeperSessionIDResponse &>(*response.response);
    EXPECT_EQ(session_id_response.server_id, 1);
    EXPECT_EQ(session_id_response.internal_id, 11);

    EXPECT_EQ(RequestDispatcherAccessor::headIdx(dispatcher), batch_idx + 1) << "the dropped batch was not popped";
}

/// use_new_dispatcher is a setting, so the old dispatcher is a live carrier of the same defect. It
/// has no in-flight batch tracking, so it synthesizes the error straight from addErrorResponses.
TEST(KeeperDispatcherOld, SessionIDErrorReachesWaiter)
{
    DispatcherFixture fixture;
    DB::KeeperRequestDispatcherOld dispatcher_old(fixture.server.get(), fixture.router());
    /// Its threads loop until the context says shutdown, the way KeeperDispatcher::shutdown does it.
    SCOPE_EXIT({
        fixture.keeper_context->setShutdownCalled();
        dispatcher_old.shutdown();
    });

    RequestDispatcherOldAccessor::addErrorResponses(
        dispatcher_old,
        {makeSessionIDRequest(/*server_id=*/ 1, /*internal_id=*/ 13)},
        Coordination::Error::ZCONNECTIONLOSS,
        /*may_have_dependent_reads=*/ false);

    ASSERT_EQ(fixture.routed.size(), 1u) << "the dropped SessionID error did not reach its waiter";
    const auto & response = fixture.routed.front();
    EXPECT_EQ(response.response->error, Coordination::Error::ZCONNECTIONLOSS);
    const auto & session_id_response = dynamic_cast<const Coordination::ZooKeeperSessionIDResponse &>(*response.response);
    EXPECT_EQ(session_id_response.server_id, 1);
    EXPECT_EQ(session_id_response.internal_id, 13);
}

/// Unlike the arms above, which stop at the router seam, this one drives the production router and
/// asserts on the getSessionID waiter a client actually blocks on.
TEST(KeeperDispatcher, SessionIDErrorReachesRealWaiter)
{
    DispatcherFixture fixture;

    /// onSessionIDResponse reads only server->getServerID(), set by the KeeperServer constructor, so
    /// an un-started server suffices here.
    DB::KeeperDispatcher keeper_dispatcher;
    /// Holds a raw pointer to the server keeper_dispatcher takes over, and would outlive it.
    fixture.dispatcher.reset();
    DispatcherAccessor::setServer(keeper_dispatcher, std::move(fixture.server));

    DB::KeeperRequestDispatcher dispatcher(
        DispatcherAccessor::server(keeper_dispatcher), DispatcherAccessor::router(keeper_dispatcher));

    constexpr int64_t internal_id = 17;
    auto waiter = DispatcherAccessor::registerSessionIDWaiter(keeper_dispatcher, internal_id);
    ASSERT_TRUE(waiter.has_value());
    auto & future = *waiter;

    /// A response for a different client must not wake our waiter.
    RequestDispatcherAccessor::seedInFlightBatch(dispatcher, makeSessionIDRequest(/*server_id=*/ 1, /*internal_id=*/ 18));
    RequestDispatcherAccessor::dropInFlightRequests(dispatcher);
    ASSERT_EQ(future.wait_for(std::chrono::seconds(0)), std::future_status::timeout)
        << "another client's SessionID error woke our waiter";
    EXPECT_EQ(DispatcherAccessor::sessionIDWaiterCount(keeper_dispatcher, internal_id), 1u);

    RequestDispatcherAccessor::seedInFlightBatch(dispatcher, makeSessionIDRequest(/*server_id=*/ 1, internal_id));
    RequestDispatcherAccessor::dropInFlightRequests(dispatcher);

    /// Ready without waiting: the client does not sit out the session timeout.
    ASSERT_EQ(future.wait_for(std::chrono::seconds(0)), std::future_status::ready)
        << "the dropped SessionID error did not reach the getSessionID waiter";

    try
    {
        FAIL() << "getSessionID returned session id " << future.get() << " instead of the error";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZCONNECTIONLOSS);
    }

    EXPECT_EQ(DispatcherAccessor::sessionIDWaiterCount(keeper_dispatcher, internal_id), 0u) << "the waiter entry leaked";
}

/// After an unclean restart a server commits again the SessionID entries that its previous process
/// wrote, while it already serves clients. Such an entry must not answer a request of the new process.
TEST(KeeperDispatcher, SessionIDFromBeforeRestartDoesNotAnswerNewRequest)
{
    DispatcherFixture fixture;

    DB::KeeperDispatcher before_restart;
    DB::KeeperDispatcher after_restart;
    fixture.dispatcher.reset();
    DispatcherAccessor::setServer(after_restart, std::move(fixture.server));

    const int64_t old_internal_id = DispatcherAccessor::nextInternalSessionID(before_restart);
    const int64_t new_internal_id = DispatcherAccessor::nextInternalSessionID(after_restart);

    auto waiter = DispatcherAccessor::registerSessionIDWaiter(after_restart, new_internal_id);
    ASSERT_TRUE(waiter.has_value());
    auto & future = *waiter;

    auto router = DispatcherAccessor::router(after_restart);
    /// Built the way KeeperStateMachine::commit builds the response of a committed SessionID entry.
    auto commit_session_id = [&](int64_t internal_id, int64_t session_id)
    {
        auto request = makeSessionIDRequest(/*server_id=*/ 1, internal_id);
        auto response = std::dynamic_pointer_cast<Coordination::ZooKeeperSessionIDResponse>(request.request->makeResponse());
        response->session_id = session_id;
        DB::KeeperResponseForSession response_for_session;
        response_for_session.session_id = DB::keeper_internal_get_session_id;
        response_for_session.response = response;
        response_for_session.request = request.request;
        ASSERT_TRUE(router(response_for_session));
    };

    commit_session_id(old_internal_id, /*session_id=*/ 8);
    ASSERT_EQ(future.wait_for(std::chrono::seconds(0)), std::future_status::timeout)
        << "a SessionID entry written before the restart answered a request made after it";

    commit_session_id(new_internal_id, /*session_id=*/ 21);
    ASSERT_EQ(future.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    EXPECT_EQ(future.get(), 21);
}

/// A request accepted before the shutdown flag was set is discarded without a response: the drains
/// do not synthesize one, and the old dispatcher's requestThread abandons what it already popped.
/// Routing cannot cover that, so the waiter is completed once no dispatcher can produce a response.
TEST(KeeperDispatcher, PendingSessionIDRequestsFailOnShutdown)
{
    DispatcherFixture fixture;
    fixture.dispatcher.reset();

    /// Drives the real KeeperDispatcher::shutdown, so removing its call reddens this arm. Neither
    /// dispatcher is constructed and `server` is left null: shutdown skips both, and the waiter
    /// must still be completed.
    DB::KeeperDispatcher keeper_dispatcher;
    DispatcherAccessor::setKeeperContext(keeper_dispatcher, fixture.keeper_context);

    constexpr int64_t internal_id = 31;
    auto waiter = DispatcherAccessor::registerSessionIDWaiter(keeper_dispatcher, internal_id);
    ASSERT_TRUE(waiter.has_value());
    auto & future = *waiter;

    ASSERT_EQ(future.wait_for(std::chrono::seconds(0)), std::future_status::timeout)
        << "the waiter completed before shutdown";

    keeper_dispatcher.shutdown(/*closed_all_connections=*/ true);

    ASSERT_EQ(future.wait_for(std::chrono::seconds(0)), std::future_status::ready)
        << "the waiter was left to time out across shutdown";
    try
    {
        FAIL() << "getSessionID returned session id " << future.get() << " instead of the error";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZSESSIONEXPIRED);
    }

    EXPECT_EQ(DispatcherAccessor::sessionIDWaiterCount(keeper_dispatcher, internal_id), 0u) << "the waiter entry leaked";
}

/// setShutdownCalled is one-shot, so a shutdown step that throws before the normal cleanup point
/// is the waiters' only chance to be completed.
TEST(KeeperDispatcher, PendingSessionIDRequestsFailOnThrowingShutdown)
{
    DispatcherFixture fixture;
    fixture.dispatcher.reset();

    DB::KeeperDispatcher keeper_dispatcher;
    DispatcherAccessor::setKeeperContext(keeper_dispatcher, fixture.keeper_context);

    constexpr int64_t internal_id = 37;
    auto waiter = DispatcherAccessor::registerSessionIDWaiter(keeper_dispatcher, internal_id);
    ASSERT_TRUE(waiter.has_value());
    auto & future = *waiter;

    DB::FailPointInjection::enableFailPoint("keeper_shutdown_throw_after_flag");
    SCOPE_EXIT({ DB::FailPointInjection::disableFailPoint("keeper_shutdown_throw_after_flag"); });

    keeper_dispatcher.shutdown(/*closed_all_connections=*/ true);

    ASSERT_EQ(future.wait_for(std::chrono::seconds(0)), std::future_status::ready)
        << "a shutdown that threw left the waiter to time out";
    try
    {
        FAIL() << "getSessionID returned session id " << future.get() << " instead of the error";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZSESSIONEXPIRED);
    }

    EXPECT_EQ(DispatcherAccessor::sessionIDWaiterCount(keeper_dispatcher, internal_id), 0u) << "the waiter entry leaked";
}

namespace
{

/// Millisecond counts a coordination wait must survive. The first is representable as nanoseconds
/// but leaves less than a millisecond below Int64::max, so `steady_clock::now() + duration` wraps;
/// the rest overflow the milliseconds to nanoseconds product itself.
const std::vector<Int64> huge_timeouts_ms = {
    9'223'372'036'854LL,
    9'223'372'036'855LL,
    9'223'372'036'854'775LL,
    std::numeric_limits<Int64>::max(),
};

/// The predicate becomes true after this long, so a wait that kept its duration returns because the
/// predicate fired, while a wait whose duration was lost returns immediately instead.
constexpr Int64 notify_after_ms = 300;

}

/// A very long timeout must remain a very long timeout: with the raw conversion the deadline wraps
/// into the past, so the wait gives up at once and reports that the log was not committed.
TEST(KeeperContext, WaitCommittedUptoKeepsHugeTimeout)
{
    /// The parameter is unsigned, so a negative count arrives here as a huge positive one.
    std::vector<UInt64> timeouts;
    for (Int64 ms : huge_timeouts_ms)
        timeouts.push_back(static_cast<UInt64>(ms));
    timeouts.push_back(std::numeric_limits<UInt64>::max());

    for (UInt64 timeout_ms : timeouts)
    {
        SCOPED_TRACE(timeout_ms);

        auto keeper_context = std::make_shared<DB::KeeperContext>(true, std::make_shared<DB::CoordinationSettings>());
        keeper_context->setLastCommitIndex(1);

        std::thread committer(
            [&]
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(notify_after_ms));
                keeper_context->setLastCommitIndex(10);
            });

        Stopwatch watch;
        const bool committed = keeper_context->waitCommittedUpto(10, timeout_ms);
        const auto elapsed_ms = watch.elapsedMilliseconds();
        committer.join();

        EXPECT_TRUE(committed);
        EXPECT_GE(elapsed_ms, static_cast<UInt64>(notify_after_ms) / 2);
    }
}

/// All three callers of interruptibleSleep build the period from a coordination setting, so this
/// covers each of them. The period arrives typed as std::chrono::milliseconds, whose representation
/// is signed, so the reachable extremes are the signed ones.
TEST(KeeperDispatcher, InterruptibleSleepKeepsHugePeriod)
{
    for (Int64 period_ms : huge_timeouts_ms)
    {
        SCOPED_TRACE(period_ms);

        DB::KeeperDispatcher dispatcher;

        std::thread shutdown_signaller(
            [&]
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(notify_after_ms));
                dispatcher.signalShutdown();
            });

        Stopwatch watch;
        DispatcherAccessor::interruptibleSleep(dispatcher, std::chrono::milliseconds(period_ms));
        const auto elapsed_ms = watch.elapsedMilliseconds();
        /// Sampled before the join: the signaller sets the flag unconditionally, so a reading taken
        /// afterwards would be true whatever ended the wait and would assert nothing.
        const bool signalled_when_the_wait_returned = dispatcher.isShuttingDown();
        shutdown_signaller.join();

        EXPECT_GE(elapsed_ms, static_cast<UInt64>(notify_after_ms) / 2);
        /// The elapsed bound alone would also accept a period silently shortened to anything above
        /// 150 ms, which times out rather than keeping the requested period. This pins why the wait
        /// ended: the predicate became true.
        EXPECT_TRUE(signalled_when_the_wait_returned);
    }
}

/// The opposite direction: a non-positive period must still return immediately, otherwise a
/// shutdown path passing a wrapped negative count would hang instead of expiring at once.
TEST(KeeperDispatcher, InterruptibleSleepReturnsAtOnceForNonPositivePeriod)
{
    /// Below the shortest spurious wait worth catching, so the ordering oracle can observe one.
    constexpr Int64 signal_after_ms = 100;

    for (Int64 period_ms : {Int64{0}, Int64{-1}, Int64{-9'223'372'036'854'775}})
    {
        SCOPED_TRACE(period_ms);

        /// A fresh dispatcher per period: the flag latches once signalled, so a shared one would
        /// already be shutting down after the first iteration and the oracle would read true
        /// without any wait having happened.
        DB::KeeperDispatcher dispatcher;

        std::thread shutdown_signaller(
            [&]
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(signal_after_ms));
                dispatcher.signalShutdown();
            });

        Stopwatch watch;
        DispatcherAccessor::interruptibleSleep(dispatcher, std::chrono::milliseconds(period_ms));
        const auto elapsed_ms = watch.elapsedMilliseconds();
        const bool signalled_when_the_wait_returned = dispatcher.isShuttingDown();
        shutdown_signaller.join();

        /// An elapsed bound accepts any wait shorter than the signal delay, so it cannot say the
        /// wait did not happen. This pins the ordering: the call returned while the predicate was
        /// still false.
        EXPECT_FALSE(signalled_when_the_wait_returned);
        EXPECT_LT(elapsed_ms, static_cast<UInt64>(notify_after_ms));
    }
}

TEST(KeeperDispatcher, FourLetterCommandsDrainBeforeShutdown)
{
    DB::KeeperDispatcher dispatcher;

    ASSERT_TRUE(dispatcher.tryBeginFourLetterCommand());
    dispatcher.signalShutdown();
    EXPECT_FALSE(dispatcher.tryBeginFourLetterCommand())
        << "shutdown admitted a four-letter command";

    auto commands_drained = std::async(
        std::launch::async,
        [&]
        {
            DispatcherAccessor::waitForFourLetterCommands(dispatcher);
        });

    EXPECT_EQ(commands_drained.wait_for(std::chrono::seconds(0)), std::future_status::timeout)
        << "shutdown did not wait for a running four-letter command";

    dispatcher.finishFourLetterCommand();

    ASSERT_EQ(commands_drained.wait_for(std::chrono::seconds(1)), std::future_status::ready)
        << "finishing a four-letter command did not unblock shutdown";
    commands_drained.get();
}

/// shutdownRequests has stopped the response thread, so a response that does not fit into the
/// response queue must not wait operation_timeout_ms for space that nothing frees.
TEST(KeeperDispatcher, FullResponseQueueAfterShutdownDoesNotWait)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    /// One queued response uses up the byte budget, so the next one does not fit.
    (*settings)[DB::CoordinationSetting::max_response_queue_bytes_size] = 0;
    DispatcherFixture fixture(settings);
    auto & dispatcher = *fixture.dispatcher;
    const UInt64 operation_timeout_ms = (*settings)[DB::CoordinationSetting::operation_timeout_ms].totalMilliseconds();

    auto make_response = [](int32_t xid)
    {
        auto response = std::make_shared<Coordination::ZooKeeperGetResponse>();
        response->xid = xid;
        return DB::KeeperResponseForSession{/*session_id=*/ 1, response};
    };

    dispatcher.shutdownRequests();

    dispatcher.onResponse(make_response(1));
    ASSERT_EQ(RequestDispatcherAccessor::responsesQueueSize(dispatcher), 1u);

    Stopwatch watch;
    dispatcher.onResponse(make_response(2));
    const auto elapsed_ms = watch.elapsedMilliseconds();

    EXPECT_EQ(RequestDispatcherAccessor::responsesQueueSize(dispatcher), 1u) << "the second response fit into the queue";
    EXPECT_LT(elapsed_ms, operation_timeout_ms / 2) << "onResponse waited for queue space after shutdown started";

    dispatcher.drainAndCheckQueues(/*closed_all_connections=*/ true);
}

/// A caller already waiting for request queue space must give up once shutdown is called, because
/// shutdownRequests joins the only thread that pops the queue.
TEST(KeeperDispatcher, FullRequestQueueWaiterGivesUpOnShutdown)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    /// One queued request uses up the byte budget, so the next one has to wait.
    (*settings)[DB::CoordinationSetting::max_request_queue_bytes_size] = 0;
    DispatcherFixture fixture(settings);
    auto & dispatcher = *fixture.dispatcher;
    const UInt64 operation_timeout_ms = (*settings)[DB::CoordinationSetting::operation_timeout_ms].totalMilliseconds();

    ASSERT_TRUE(dispatcher.putRequest(makeWriteRequest(1, 1, "/a").request, /*session_id=*/ 1, /*use_xid_64=*/ false));

    std::thread shutdown_caller(
        [&]
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(notify_after_ms));
            fixture.keeper_context->setShutdownCalled();
        });

    Stopwatch watch;
    bool accepted = true;
    try
    {
        accepted = dispatcher.putRequest(makeWriteRequest(1, 2, "/b").request, /*session_id=*/ 1, /*use_xid_64=*/ false);
    }
    catch (const DB::Exception & e)
    {
        ADD_FAILURE() << "putRequest kept waiting for queue space after shutdown was called: " << e.message();
    }
    const auto elapsed_ms = watch.elapsedMilliseconds();
    shutdown_caller.join();

    EXPECT_FALSE(accepted);
    /// The entry check cannot answer: the flag is set notify_after_ms after the call started waiting.
    EXPECT_GE(elapsed_ms, static_cast<UInt64>(notify_after_ms) / 2);
    EXPECT_LT(elapsed_ms, operation_timeout_ms / 2);

    dispatcher.drainAndCheckQueues(/*closed_all_connections=*/ true);
}

namespace
{

/// A `KeeperDispatcher` whose request queue is observable: nothing consumes it, so what a
/// `KeeperOverDispatcher` submits stays queued until `waitForRequest` pops it.
struct KeeperOverDispatcherHarness
{
    static constexpr int64_t session_id = 4242;

    DispatcherFixture fixture;
    std::shared_ptr<DB::KeeperDispatcher> keeper_dispatcher = std::make_shared<DB::KeeperDispatcher>();
    DB::KeeperRequestDispatcher * request_dispatcher = nullptr;

    KeeperOverDispatcherHarness()
    {
        DispatcherAccessor::setKeeperContext(*keeper_dispatcher, fixture.keeper_context);
        fixture.dispatcher.reset();
        DispatcherAccessor::setServer(*keeper_dispatcher, std::move(fixture.server));

        DispatcherAccessor::setDispatcher(
            *keeper_dispatcher,
            std::make_unique<DB::KeeperRequestDispatcher>(
                DispatcherAccessor::server(*keeper_dispatcher), DispatcherAccessor::router(*keeper_dispatcher)));
        request_dispatcher = DispatcherAccessor::requestDispatcher(*keeper_dispatcher);
    }

    /// Without a context, the destructor of `KeeperDispatcher` skips the raft shutdown that this
    /// harness never started.
    ~KeeperOverDispatcherHarness()
    {
        request_dispatcher->drainAndCheckQueues(/*closed_all_connections=*/ true);
        DispatcherAccessor::setKeeperContext(*keeper_dispatcher, nullptr);
    }

    std::optional<DB::KeeperRequestForSession> waitForRequest(std::chrono::milliseconds timeout) const
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        DB::KeeperRequestForSession request;
        while (!RequestDispatcherAccessor::tryPopRequest(*request_dispatcher, request))
        {
            if (std::chrono::steady_clock::now() >= deadline)
                return std::nullopt;

            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        return request;
    }

    /// Answers the `SessionID` request of the client under construction on a helper thread.
    std::unique_ptr<Coordination::KeeperOverDispatcher> makeClient(Poco::Timespan session_timeout, bool keep_alive) const
    {
        std::atomic<bool> answered{false};
        std::thread responder(
            [&]
            {
                auto request = waitForRequest(std::chrono::seconds(10));
                if (!request)
                    return;

                auto response = std::dynamic_pointer_cast<Coordination::ZooKeeperSessionIDResponse>(request->request->makeResponse());
                if (!response)
                    return;

                response->session_id = session_id;
                DB::KeeperResponseForSession response_for_session;
                response_for_session.session_id = DB::keeper_internal_get_session_id;
                response_for_session.response = response;
                response_for_session.request = request->request;
                answered = DispatcherAccessor::router(*keeper_dispatcher)(response_for_session);
            });

        std::unique_ptr<Coordination::KeeperOverDispatcher> client;
        try
        {
            client = std::make_unique<Coordination::KeeperOverDispatcher>(keeper_dispatcher, session_timeout, keep_alive);
        }
        catch (...)
        {
            responder.join();
            throw;
        }

        responder.join();
        EXPECT_TRUE(answered.load());

        return client;
    }

    void deliverReply(const DB::KeeperRequestForSession & request, Coordination::Error error) const
    {
        auto response = request.request->makeResponse();
        response->xid = request.request->xid;
        response->error = error;
        EXPECT_TRUE(RequestDispatcherAccessor::deliverResponse(*request_dispatcher, session_id, response));
    }

    void deliverWatchEvent(const String & path, int32_t type) const
    {
        auto event = std::make_shared<Coordination::ZooKeeperWatchResponse>();
        event->xid = Coordination::WATCH_XID;
        event->type = type;
        event->path = path;
        EXPECT_TRUE(RequestDispatcherAccessor::deliverResponse(*request_dispatcher, session_id, event));
    }
};

}

TEST(KeeperOverDispatcherKeepAlive, IdleSessionSendsHeartbeats)
{
    constexpr int64_t session_timeout_ms = 1500;
    KeeperOverDispatcherHarness harness;
    Stopwatch watch;
    auto client = harness.makeClient(Poco::Timespan(session_timeout_ms * Poco::Timespan::MILLISECONDS), /*keep_alive=*/true);
    ASSERT_EQ(client->getSessionID(), KeeperOverDispatcherHarness::session_id);

    for (size_t i = 0; i < 4; ++i)
    {
        auto request = harness.waitForRequest(std::chrono::seconds(10));
        ASSERT_TRUE(request.has_value()) << "no heartbeat " << i;
        EXPECT_EQ(request->request->getOpNum(), Coordination::OpNum::Heartbeat);
        EXPECT_EQ(request->session_id, KeeperOverDispatcherHarness::session_id);
    }

    /// Four heartbeats take four intervals, 4/3 of the session timeout; with the interval equal to the
    /// timeout they would take at least four timeouts.
    EXPECT_LT(watch.elapsedMilliseconds(), static_cast<UInt64>(4 * session_timeout_ms));

    client->stopHeartbeats();
}

TEST(KeeperOverDispatcherKeepAlive, DestructionInterruptsHeartbeatWait)
{
    KeeperOverDispatcherHarness harness;
    auto client = harness.makeClient(Poco::Timespan(90 * Poco::Timespan::SECONDS), /*keep_alive=*/true);

    /// Gives the heartbeat thread time to block in its 30 s wait. If it has not yet, the thread sees the
    /// stop flag at once and the test passes without testing the interruption; it cannot fail spuriously.
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    Stopwatch watch;
    client.reset();

    EXPECT_LT(watch.elapsedMilliseconds(), 10'000u);
}

TEST(KeeperOverDispatcherClient, WatchedReadRequestsAndRegistersItsWatch)
{
    using namespace Coordination;

    struct Row
    {
        const char * name;
        std::function<void(KeeperOverDispatcher &, const EventPtr &)> read;
        Error error;
        int32_t event_type;
        bool fires;
    };

    const std::vector<Row> rows = {
        {"exists of a missing node, then CREATED",
         [](KeeperOverDispatcher & client, const EventPtr & event) { client.exists("/node", [](const ExistsResponse &) {}, event); },
         Error::ZNONODE, CREATED, true},
        {"get, then CHANGED",
         [](KeeperOverDispatcher & client, const EventPtr & event) { client.get("/node", [](const GetResponse &) {}, event); },
         Error::ZOK, CHANGED, true},
        {"get of a missing node installs no watch",
         [](KeeperOverDispatcher & client, const EventPtr & event) { client.get("/node", [](const GetResponse &) {}, event); },
         Error::ZNONODE, CREATED, false},
        {"list, then CHILD",
         [](KeeperOverDispatcher & client, const EventPtr & event)
         { client.list("/node", ListRequestType::ALL, [](const ListResponse &) {}, event, /*with_stat=*/false, /*with_data=*/false); },
         Error::ZOK, CHILD, true},
        {"listWithOptions, then CHILD",
         [](KeeperOverDispatcher & client, const EventPtr & event)
         { client.listWithOptions("/node", ListOptions{}, [](const ListWithOptionsResponse &) {}, event); },
         Error::ZOK, CHILD, true},
    };

    for (const auto & row : rows)
    {
        SCOPED_TRACE(row.name);

        /// A harness per row: the previous client's `Close` would otherwise be popped as the next
        /// client's `SessionID` request.
        KeeperOverDispatcherHarness harness;
        auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);
        auto event = std::make_shared<Poco::Event>();
        row.read(*client, event);

        auto request = harness.waitForRequest(std::chrono::seconds(10));
        ASSERT_TRUE(request.has_value());
        EXPECT_TRUE(request->request->has_watch);

        harness.deliverReply(*request, row.error);
        harness.deliverWatchEvent("/node", row.event_type);

        EXPECT_EQ(event->tryWait(0), row.fires);
        EXPECT_FALSE(harness.waitForRequest(std::chrono::milliseconds(0)).has_value());
    }
}

TEST(KeeperOverDispatcherClient, ListRecursiveAnswersCallbackOnce)
{
    using namespace Coordination;

    KeeperOverDispatcherHarness harness;
    auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);
    size_t calls = 0;
    client->listRecursive("/node", 100, [&](const ListRecursiveResponse &) { ++calls; });

    auto request = harness.waitForRequest(std::chrono::seconds(10));
    ASSERT_TRUE(request.has_value());
    harness.deliverReply(*request, Error::ZOK);
    client->finalize("");

    EXPECT_EQ(calls, 1u);
}

TEST(KeeperOverDispatcherClient, UnsupportedWatchesAreRejectedWithoutSubmitting)
{
    using namespace Coordination;

    KeeperOverDispatcherHarness harness;
    auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);
    auto event = std::make_shared<Poco::Event>();

    auto watched_get = std::make_shared<ZooKeeperGetRequest>();
    watched_get->path = "/node";
    watched_get->has_watch = true;
    watched_get->watch_callback = event;
    try
    {
        client->multi(Requests{watched_get}, [](const MultiResponse &) {});
        ADD_FAILURE() << "a watch in a multi request was accepted";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::NOT_IMPLEMENTED);
    }

    ListOptions recursive;
    recursive.recursive = true;
    try
    {
        client->listWithOptions("/node", recursive, [](const ListWithOptionsResponse &) {}, event);
        ADD_FAILURE() << "a recursive watch was accepted";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Error::ZBADARGUMENTS);
    }

    EXPECT_FALSE(harness.waitForRequest(std::chrono::milliseconds(0)).has_value());
}

TEST(KeeperOverDispatcherClient, FinalizeAnswersPendingRequestWithSessionExpired)
{
    using namespace Coordination;

    KeeperOverDispatcherHarness harness;
    std::vector<Error> answers;
    auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);
    client->get("/node", [&](const GetResponse & response) { answers.push_back(response.error); }, {});

    client->finalize("");

    EXPECT_EQ(answers, std::vector<Error>{Error::ZSESSIONEXPIRED});
    EXPECT_TRUE(client->isExpired());
}

TEST(KeeperOverDispatcherClient, DestructionAnswersPendingRequestWhenDispatcherDroppedSession)
{
    using namespace Coordination;

    KeeperOverDispatcherHarness harness;
    std::vector<Error> answers;
    auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);
    client->get("/node", [&](const GetResponse & response) { answers.push_back(response.error); }, {});

    RequestDispatcherAccessor::forgetSession(*harness.request_dispatcher, KeeperOverDispatcherHarness::session_id);
    EXPECT_TRUE(answers.empty());
    client.reset();

    EXPECT_EQ(answers, std::vector<Error>{Error::ZSESSIONEXPIRED});
}

TEST(KeeperOverDispatcherClient, DestructionAsksKeeperToCloseTheSession)
{
    using namespace Coordination;

    KeeperOverDispatcherHarness harness;
    auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);
    EXPECT_FALSE(harness.waitForRequest(std::chrono::milliseconds(0)).has_value());

    client.reset();

    auto close = harness.waitForRequest(std::chrono::seconds(10));
    ASSERT_TRUE(close.has_value());
    EXPECT_EQ(close->request->getOpNum(), OpNum::Close);
    EXPECT_EQ(close->request->xid, CLOSE_XID);
    EXPECT_EQ(close->session_id, KeeperOverDispatcherHarness::session_id);
    EXPECT_FALSE(harness.waitForRequest(std::chrono::milliseconds(0)).has_value());
}

TEST(KeeperOverDispatcherClient, FinalizeAsksKeeperToCloseTheSessionOnce)
{
    using namespace Coordination;

    KeeperOverDispatcherHarness harness;
    auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);

    client->finalize("");
    client->finalize("");
    client.reset();

    auto close = harness.waitForRequest(std::chrono::seconds(10));
    ASSERT_TRUE(close.has_value());
    EXPECT_EQ(close->request->getOpNum(), OpNum::Close);
    EXPECT_FALSE(harness.waitForRequest(std::chrono::milliseconds(0)).has_value());
}

TEST(KeeperOverDispatcherClient, DestructionDoesNotCloseASessionKeeperAlreadyClosed)
{
    KeeperOverDispatcherHarness harness;
    auto client = harness.makeClient(Poco::Timespan(10 * Poco::Timespan::SECONDS), /*keep_alive=*/false);

    harness.request_dispatcher->finishSession(KeeperOverDispatcherHarness::session_id);
    ASSERT_TRUE(client->isExpired());
    client.reset();

    EXPECT_FALSE(harness.waitForRequest(std::chrono::milliseconds(0)).has_value());
}

#endif

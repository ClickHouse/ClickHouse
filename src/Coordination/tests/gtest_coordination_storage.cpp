#include <Common/ZooKeeper/IKeeper.h>
#include "config.h"

#if USE_NURAFT
#include <Coordination/tests/gtest_coordination_common.h>

#include <Coordination/KeeperStorage.h>

#include <Common/ZooKeeper/KeeperSpans.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/Stopwatch.h>
#include <IO/WriteBufferFromString.h>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <map>
#include <optional>
#include <tuple>
#include <unordered_set>

namespace HistogramMetrics
{
    extern MetricFamily & KeeperReadProcessTimeMetricFamily;
}

namespace DB::CoordinationSetting
{
    extern const CoordinationSettingsUInt64 parallel_read_threads;
    extern const CoordinationSettingsUInt64 parallel_read_min_batch;
    extern const CoordinationSettingsUInt64 parallel_read_chunk_size;
    extern const CoordinationSettingsUInt64 read_prefetch_batch_size;
}

TEST_P(CoordinationTest, TestSystemNodeModify)
{
    using namespace Coordination;
    /// Zxid 0 is reserved for "not assigned yet" (see KeeperRequestBatch::first_zxid); real zxids start at 1.
    int64_t zxid{1};

    // On INIT we abort when a system path is modified
    this->keeper_context->setServerState(KeeperContext::Phase::RUNNING);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    const auto assert_create = [&](const std::string_view path, const auto expected_code)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        storage.preprocessRequest(request, 0, 0, zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 0, zxid);
        ASSERT_FALSE(responses.empty());

        const auto & response = responses[0];
        ASSERT_EQ(response.response->error, expected_code) << "Unexpected error for path " << path;

        ++zxid;
    };

    assert_create("/keeper", Error::ZBADARGUMENTS);
    assert_create("/keeper/with_child", Error::ZBADARGUMENTS);
    assert_create(DB::keeper_api_version_path, Error::ZBADARGUMENTS);

    assert_create("/keeper_map", Error::ZOK);
    assert_create("/keeper1", Error::ZOK);
    assert_create("/keepe", Error::ZOK);
    assert_create("/keeper1/test", Error::ZOK);
}

/// Zxid bookkeeping for SessionID requests, see KeeperRequestBatch::ownsZxids.
///
/// A batch of exactly one SessionID request is stamped with a zxid by the leader but must not
/// reserve it: old leaders wrote such entries followed by another entry with the same zxid, so
/// replaying an old log requires accepting the reuse. Any other batch (several SessionID requests,
/// or SessionID mixed with regular requests) owns its zxid range and must advance the committed
/// zxid on commit. Otherwise the leader hands the same zxids out again and followers, which still
/// have the batch in uncommitted_batches at that point, fail with "Got new ZXID smaller or equal
/// to current ZXID" or trip the leader-dedupe chassert in preprocessBatch.
TEST_P(CoordinationTest, TestSessionIDBatchZxid)
{
    using namespace Coordination;

    this->keeper_context->setServerState(KeeperContext::Phase::RUNNING);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    const auto make_session_id_request = []
    {
        auto request = std::make_shared<ZooKeeperSessionIDRequest>();
        request->session_timeout_ms = 1000;
        return DB::KeeperRequestForSession{.session_id = -1, .request = request};
    };
    const auto make_create_request = [](const std::string & path)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        return DB::KeeperRequestForSession{.session_id = 1, .request = request};
    };

    /// Same sequence as KeeperStateMachine: preprocess the batch, then commit each request
    /// (getSessionID for SessionID, processOneRequest for the rest) and finish the batch with
    /// endProcessBatch. `first_zxid` is what the leader would stamp, i.e. the next unreserved zxid.
    const auto commit_batch = [&](std::vector<DB::KeeperRequestForSession> requests)
    {
        DB::KeeperRequestBatch batch;
        batch.requests = std::move(requests);
        batch.first_zxid = storage.getNextZXID();
        storage.preprocessBatch(batch, /*check_acl=*/false);
        for (size_t i = 0; i < batch.requests.size(); ++i)
        {
            const auto & request_for_session = batch.requests[i];
            if (request_for_session.request->getOpNum() == OpNum::SessionID)
            {
                storage.getSessionID(1000);
            }
            else
            {
                auto responses = storage.processOneRequest(
                    request_for_session.request, request_for_session.session_id, batch.getZxid(i), /*produce_response=*/true);
                ASSERT_EQ(responses.size(), 1);
                ASSERT_EQ(responses[0].response->error, Error::ZOK);
            }
        }
        storage.endProcessBatch(batch);
    };

    /// 1. A lone SessionID request: stamped with zxid 1, but the zxid is not reserved.
    ASSERT_EQ(storage.getNextZXID(), 1);
    ASSERT_NO_FATAL_FAILURE(commit_batch({make_session_id_request()}));
    ASSERT_EQ(storage.getZXID(), 0) << "a lone SessionID request must not advance the committed zxid";
    ASSERT_EQ(storage.getNextZXID(), 1) << "a lone SessionID request must not reserve its zxid";

    /// The old-log shape: the next entry reuses zxid 1 and must be accepted.
    ASSERT_NO_FATAL_FAILURE(commit_batch({make_create_request("/after_lone_session_id")}));
    ASSERT_EQ(storage.getZXID(), 1);

    /// 2. Several SessionID requests in one batch own zxids 2..3 and advance the committed zxid.
    ASSERT_NO_FATAL_FAILURE(commit_batch({make_session_id_request(), make_session_id_request()}));
    ASSERT_EQ(storage.getZXID(), 3) << "committing a multi-request SessionID batch did not advance the committed zxid";
    ASSERT_EQ(storage.getNextZXID(), 4) << "the zxid range of the committed SessionID batch is handed out again";

    /// A second such batch with the same request count is exactly the shape that collided with
    /// the first one (same zxid range, same nodes digest) when the zxids were reused.
    ASSERT_NO_FATAL_FAILURE(commit_batch({make_session_id_request(), make_session_id_request()}));
    ASSERT_EQ(storage.getZXID(), 5);

    /// 3. SessionID mixed with regular requests, in both positions: zxids 6..7 and 8..9.
    ASSERT_NO_FATAL_FAILURE(commit_batch({make_session_id_request(), make_create_request("/after_session_id_in_batch")}));
    ASSERT_EQ(storage.getZXID(), 7);
    ASSERT_NO_FATAL_FAILURE(commit_batch({make_create_request("/before_session_id_in_batch"), make_session_id_request()}));
    ASSERT_EQ(storage.getZXID(), 9);
    ASSERT_EQ(storage.getNextZXID(), 10);

    /// 4. And a plain request after all that gets the next zxid.
    ASSERT_NO_FATAL_FAILURE(commit_batch({make_create_request("/plain")}));
    ASSERT_EQ(storage.getZXID(), 10);
}

/// Requests for a session that is unknown to the storage (not yet committed on a lagging follower,
/// or already closed) must not add it to the active sessions with zero timeout.
TEST_P(CoordinationTest, TestRequestsForUnknownSessionDoNotAddIt)
{
    using namespace Coordination;

    this->keeper_context->setServerState(KeeperContext::Phase::RUNNING);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    const auto local_read = [&](int64_t session_id)
    {
        auto request = std::make_shared<ZooKeeperExistsRequest>();
        request->path = "/";
        DB::KeeperRequestsForSessions requests{DB::KeeperRequestForSession{.session_id = session_id, .request = request}};
        auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
        ASSERT_EQ(responses.size(), 1);
    };

    int64_t zxid = 1;
    const auto write = [&](const ZooKeeperRequestPtr & request, int64_t session_id)
    {
        storage.preprocessRequest(request, session_id, 0, zxid, /*check_acl=*/true, /*log_idx=*/0);
        storage.processRequest(request, session_id, zxid);
        ++zxid;
    };

    /// A local read on a follower that has not yet committed the session.
    ASSERT_NO_FATAL_FAILURE(local_read(1));
    EXPECT_TRUE(storage.getActiveSessions().empty());

    /// The session is committed later and must get its real timeout.
    const int64_t session_id = storage.getSessionID(120000);
    ASSERT_EQ(session_id, 1);
    EXPECT_EQ(storage.getActiveSessions(), (DB::SessionAndTimeout{{session_id, 120000}}));

    auto close_request = std::make_shared<ZooKeeperCloseRequest>();
    close_request->xid = CLOSE_XID;
    write(close_request, session_id);
    EXPECT_TRUE(storage.getActiveSessions().empty());

    /// Late requests for the closed session must not resurrect it.
    ASSERT_NO_FATAL_FAILURE(local_read(session_id));
    write(std::make_shared<ZooKeeperHeartbeatRequest>(), session_id);
    EXPECT_TRUE(storage.getActiveSessions().empty());
    EXPECT_TRUE(storage.getDeadSessions().empty());
}

/// `keeper_read_process_time_milliseconds` gets one sample per client request, also for a `MultiRead`
/// with many subrequests (processed on the read thread pool) and for a `MultiRead` without subrequests.
TEST_P(CoordinationTest, TestReadProcessTimeSamplePerClientRequest)
{
    using namespace DB;
    using namespace Coordination;

    constexpr size_t num_nodes = 200;

    /// The parallel path of `KeeperReadThreadPool::execute` runs when there are threads and the batch has
    /// at least `parallel_read_min_batch` tasks. The fixture uses the default settings (8 and 128).
    const auto & settings = this->keeper_context->getCoordinationSettings();
    ASSERT_GT(settings[CoordinationSetting::parallel_read_threads], 0);
    ASSERT_LE(settings[CoordinationSetting::parallel_read_min_batch], num_nodes);

    const auto storage_ptr = KeeperStorage::create(500, "", this->keeper_context);
    KeeperStorage & storage = *storage_ptr;

    int64_t zxid = 0;
    const auto create = [&](const String & path, const String & data)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = data;
        ++zxid;
        storage.preprocessRequest(request, 1, 0, zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    };

    ASSERT_NO_FATAL_FAILURE(create("/test_read_hist", ""));
    for (size_t i = 0; i < num_nodes; ++i)
        ASSERT_NO_FATAL_FAILURE(create(fmt::format("/test_read_hist/{}", i), fmt::format("data_{}", i)));

    const auto make_get = [](size_t i)
    {
        auto request = std::make_shared<ZooKeeperGetRequest>();
        request->path = fmt::format("/test_read_hist/{}", i);
        return request;
    };

    auto big_multi = std::make_shared<ZooKeeperMultiRequest>();
    big_multi->operation_type = ZooKeeperMultiRequest::OperationType::Read;
    for (size_t i = 0; i < num_nodes; ++i)
        big_multi->requests.push_back(make_get(i));
    big_multi->xid = 1;
    ASSERT_EQ(big_multi->getOpNum(), OpNum::MultiRead);

    auto get = make_get(7);
    get->xid = 2;

    auto empty_multi = std::make_shared<ZooKeeperMultiRequest>();
    empty_multi->operation_type = ZooKeeperMultiRequest::OperationType::Read;
    empty_multi->xid = 3;
    ASSERT_EQ(empty_multi->getOpNum(), OpNum::MultiRead);

    /// `Metric::observe` increments exactly one (non-cumulative) bucket counter, so sum all of them,
    /// including the last one for values above the highest bucket bound.
    const auto count_observations = []
    {
        const auto & metric = HistogramMetrics::KeeperReadProcessTime;
        const size_t num_buckets = HistogramMetrics::KeeperReadProcessTimeMetricFamily.getBuckets().size();
        HistogramMetrics::Metric::Counter total = 0;
        for (size_t i = 0; i <= num_buckets; ++i)
            total += metric.getCounter(i);
        return total;
    };

    KeeperRequestsForSessions requests{
        KeeperRequestForSession{.session_id = 1, .request = big_multi},
        KeeperRequestForSession{.session_id = 1, .request = get},
        KeeperRequestForSession{.session_id = 1, .request = empty_multi},
    };

    const auto observations_before = count_observations();
    const auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
    const auto observations_after = count_observations();

    EXPECT_EQ(observations_after - observations_before, requests.size());

    ASSERT_EQ(responses.size(), 3);
    for (const auto & response : responses)
        EXPECT_EQ(response.response->error, Error::ZOK);

    const auto & big_multi_response = dynamic_cast<const ZooKeeperMultiReadResponse &>(*responses[0].response);
    ASSERT_EQ(big_multi_response.responses.size(), num_nodes);
    for (const size_t i : {size_t{0}, size_t{7}, size_t{127}, size_t{128}, num_nodes - 1})
    {
        const auto & get_response = dynamic_cast<const GetResponse &>(*big_multi_response.responses[i]);
        EXPECT_EQ(get_response.error, Error::ZOK) << "index " << i;
        EXPECT_EQ(get_response.data, fmt::format("data_{}", i)) << "index " << i;
    }

    EXPECT_EQ(dynamic_cast<const ZooKeeperGetResponse &>(*responses[1].response).data, "data_7");

    const auto & empty_multi_response = dynamic_cast<const ZooKeeperMultiReadResponse &>(*responses[2].response);
    EXPECT_TRUE(empty_multi_response.responses.empty());
}

TEST_P(CoordinationTest, TestCheckNotExistsRequest)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;

    const auto create_path = [&](const auto & path)
    {
        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        int new_zxid = ++zxid;
        create_request->path = path;
        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);

        EXPECT_GE(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK) << "Failed to create " << path;
    };

    const auto check_request = std::make_shared<ZooKeeperCheckRequest>();
    check_request->path = "/test_node";
    check_request->not_exists = true;

    {
        SCOPED_TRACE("CheckNotExists returns ZOK");
        int new_zxid = ++zxid;
        storage.preprocessRequest(check_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(check_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        auto error = responses[0].response->error;
        EXPECT_EQ(error, Coordination::Error::ZOK) << "CheckNotExists returned invalid result: " << errorMessage(error);
    }

    create_path("/test_node");
    DB::KeeperNodeStats stats;
    ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/test_node", &stats, /*out_data=*/nullptr));
    auto node_version = stats.version;

    {
        SCOPED_TRACE("CheckNotExists returns ZNODEEXISTS");
        int new_zxid = ++zxid;
        storage.preprocessRequest(check_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(check_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        auto error = responses[0].response->error;
        EXPECT_EQ(error, Coordination::Error::ZNODEEXISTS) << "CheckNotExists returned invalid result: " << errorMessage(error);
    }

    {
        SCOPED_TRACE("CheckNotExists returns ZNODEEXISTS for same version");
        int new_zxid = ++zxid;
        check_request->version = node_version;
        storage.preprocessRequest(check_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(check_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        auto error = responses[0].response->error;
        EXPECT_EQ(error, Coordination::Error::ZNODEEXISTS) << "CheckNotExists returned invalid result: " << errorMessage(error);
    }

    {
        SCOPED_TRACE("CheckNotExists returns ZOK for different version");
        int new_zxid = ++zxid;
        check_request->version = node_version + 1;
        storage.preprocessRequest(check_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(check_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        auto error = responses[0].response->error;
        EXPECT_EQ(error, Coordination::Error::ZOK) << "CheckNotExists returned invalid result: " << errorMessage(error);
    }
}

TEST_P(CoordinationTest, TestDeterministicPreprocess)
{
    using namespace DB;
    using namespace Coordination;

    static constexpr int64_t initial_zxid = 100;

    const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/test/data";
    create_request->is_sequential = true;

    const auto process_create = [](DB::KeeperStorage & storage, const auto & request, int64_t zxid)
    {
        storage.preprocessRequest(request, 1, 0, zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, zxid);
        EXPECT_GE(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Error::ZOK);
    };

    const auto commit_initial_data = [&](auto & storage)
    {
        int64_t zxid = 1;

        const auto root_create = std::make_shared<ZooKeeperCreateRequest>();
        root_create->path = "/test";
        process_create(storage, root_create, zxid);
        ++zxid;

        for (; zxid <= initial_zxid; ++zxid)
            process_create(storage, create_request, zxid);
    };

    const auto storage1_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage1 = *storage1_ptr;
    commit_initial_data(storage1);

    for (int64_t zxid = initial_zxid + 1; zxid < initial_zxid + 50; ++zxid)
        storage1.preprocessRequest(create_request, 1, 0, zxid, /*check_acl=*/true, /*log_idx=*/zxid);

    /// create identical new storage
    const auto storage2_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage2 = *storage2_ptr;
    commit_initial_data(storage2);

    /// preprocess the same requests, expect same results
    /// (previously this test was testing something completely different here,
    /// but that code path was removed, and now this test is not very interesting)
    for (int64_t zxid = initial_zxid + 1; zxid < initial_zxid + 50; ++zxid)
        storage2.preprocessRequest(create_request, 1, 0, zxid, /*check_acl=*/true, /*log_idx=*/zxid);

    const auto commit_unprocessed = [&](DB::KeeperStorage & storage)
    {
        for (int64_t zxid = initial_zxid + 1; zxid < initial_zxid + 50; ++zxid)
        {
            auto responses = storage.processRequest(create_request, 1, zxid);
            EXPECT_GE(responses.size(), 1);
            EXPECT_EQ(responses[0].response->error, Error::ZOK);
        }
    };

    commit_unprocessed(storage1);
    commit_unprocessed(storage2);

    const auto get_children = [&](DB::KeeperStorage & storage)
    {
        const auto list_request = std::make_shared<ZooKeeperListRequest>();
        list_request->path = "/test";
        KeeperRequestsForSessions requests {KeeperRequestForSession {.session_id = 1, .request = list_request}};
        auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
        EXPECT_EQ(responses.size(), 1);
        const auto * list_response = dynamic_cast<const ListResponse *>(responses[0].response.get());
        EXPECT_TRUE(list_response);
        return list_response->names;
    };

    auto children1 = get_children(storage1);
    std::unordered_set<std::string> children1_set(children1.begin(), children1.end());

    auto children2 = get_children(storage2);
    std::unordered_set<std::string> children2_set(children2.begin(), children2.end());

    ASSERT_TRUE(children1_set == children2_set);
}

TEST_P(CoordinationTest, TestRemoveRecursiveRequest)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;

    const auto create = [&](const String & path, int create_mode)
    {
        int new_zxid = ++zxid;

        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = path;
        create_request->is_ephemeral = create_mode == zkutil::CreateMode::Ephemeral || create_mode == zkutil::CreateMode::EphemeralSequential;
        create_request->is_sequential = create_mode == zkutil::CreateMode::PersistentSequential || create_mode == zkutil::CreateMode::EphemeralSequential;

        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK) << "Failed to create " << path;
    };

    const auto remove = [&](const String & path, int32_t version = -1)
    {
        int new_zxid = ++zxid;

        auto remove_request = std::make_shared<ZooKeeperRemoveRequest>();
        remove_request->path = path;
        remove_request->version = version;

        storage.preprocessRequest(remove_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        return storage.processRequest(remove_request, 1, new_zxid);
    };

    const auto remove_recursive = [&](const String & path, uint32_t remove_nodes_limit = 1)
    {
        int new_zxid = ++zxid;

        auto remove_request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
        remove_request->path = path;
        remove_request->remove_nodes_limit = remove_nodes_limit;

        storage.preprocessRequest(remove_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        return storage.processRequest(remove_request, 1, new_zxid);
    };

    const auto exists = [&](const String & path)
    {
        int new_zxid = ++zxid;

        const auto exists_request = std::make_shared<ZooKeeperExistsRequest>();
        exists_request->path = path;

        storage.preprocessRequest(exists_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(exists_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error == Coordination::Error::ZOK;
    };

    {
        SCOPED_TRACE("Single Remove Single Node");
        create("/T1", zkutil::CreateMode::Persistent);

        auto responses = remove("/T1");
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
        ASSERT_FALSE(exists("/T1"));
    }

    {
        SCOPED_TRACE("Single Remove Tree");
        create("/T2", zkutil::CreateMode::Persistent);
        create("/T2/A", zkutil::CreateMode::Persistent);

        auto responses = remove("/T2");
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZNOTEMPTY);
        ASSERT_TRUE(exists("/T2"));
    }

    {
        SCOPED_TRACE("Recursive Remove Single Node");
        create("/T3", zkutil::CreateMode::Persistent);

        auto responses = remove_recursive("/T3", 100);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
        ASSERT_FALSE(exists("/T3"));
    }

    {
        SCOPED_TRACE("Recursive Remove Tree Small Limit");
        create("/T5", zkutil::CreateMode::Persistent);
        create("/T5/A", zkutil::CreateMode::Persistent);
        create("/T5/B", zkutil::CreateMode::Persistent);
        create("/T5/A/C", zkutil::CreateMode::Persistent);

        auto responses = remove_recursive("/T5", 2);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZNOTEMPTY);
        ASSERT_TRUE(exists("/T5"));
        ASSERT_TRUE(exists("/T5/A"));
        ASSERT_TRUE(exists("/T5/B"));
        ASSERT_TRUE(exists("/T5/A/C"));
    }

    {
        SCOPED_TRACE("Recursive Remove Tree Big Limit");
        create("/T6", zkutil::CreateMode::Persistent);
        create("/T6/A", zkutil::CreateMode::Persistent);
        create("/T6/B", zkutil::CreateMode::Persistent);
        create("/T6/A/C", zkutil::CreateMode::Persistent);

        auto responses = remove_recursive("/T6", 4);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
        ASSERT_FALSE(exists("/T6"));
        ASSERT_FALSE(exists("/T6/A"));
        ASSERT_FALSE(exists("/T6/B"));
        ASSERT_FALSE(exists("/T6/A/C"));
    }

    {
        SCOPED_TRACE("Recursive Remove Ephemeral");
        create("/T7", zkutil::CreateMode::Ephemeral);
        ASSERT_EQ(storage.committed_ephemerals.size(), 1);

        auto responses = remove_recursive("/T7", 100);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
        ASSERT_EQ(storage.committed_ephemerals.size(), 0);
        ASSERT_FALSE(exists("/T7"));
    }

    {
        SCOPED_TRACE("Recursive Remove Tree With Ephemeral");
        create("/T8", zkutil::CreateMode::Persistent);
        create("/T8/A", zkutil::CreateMode::Persistent);
        create("/T8/B", zkutil::CreateMode::Ephemeral);
        create("/T8/A/C", zkutil::CreateMode::Ephemeral);
        ASSERT_EQ(storage.committed_ephemerals.size(), 1);

        auto responses = remove_recursive("/T8", 4);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
        ASSERT_EQ(storage.committed_ephemerals.size(), 0);
        ASSERT_FALSE(exists("/T8"));
        ASSERT_FALSE(exists("/T8/A"));
        ASSERT_FALSE(exists("/T8/B"));
        ASSERT_FALSE(exists("/T8/A/C"));
    }

    {
        SCOPED_TRACE("Recursive Remove Nonexistent Node Doesn't Update Parent");
        create("/T9", zkutil::CreateMode::Persistent);
        create("/T9/A", zkutil::CreateMode::Persistent);

        DB::KeeperNodeStats stats;
        ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/T9", &stats, /*out_data=*/nullptr));
        ASSERT_EQ(stats.getNumChildren(), 1);

        auto responses = remove_recursive("/T9/nonexistent", 100);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);

        /// The nonexistent node had no effect: its parent's num_children stays unchanged.
        ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/T9", &stats, /*out_data=*/nullptr));
        ASSERT_EQ(stats.getNumChildren(), 1);
        ASSERT_TRUE(exists("/T9"));
        ASSERT_TRUE(exists("/T9/A"));
    }

    {
        SCOPED_TRACE("Recursive Remove Root Is Rejected");
        auto responses = remove_recursive("/", 100);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZBADARGUMENTS);
    }

    {
        SCOPED_TRACE("Recursive Remove Single Node Zero Limit");
        create("/T10", zkutil::CreateMode::Persistent);

        /// The node itself counts toward the limit, so a zero limit removes nothing.
        auto responses = remove_recursive("/T10", 0);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZNOTEMPTY);
        ASSERT_TRUE(exists("/T10"));

        responses = remove_recursive("/T10", 1);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
        ASSERT_FALSE(exists("/T10"));
    }

    {
        SCOPED_TRACE("Recursive Remove Nonexistent Node Zero Limit");
        auto responses = remove_recursive("/T11", 0);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    }
}

namespace
{
Coordination::RequestPtr makeRemoveRecursiveRequest(const std::string & path, uint32_t remove_nodes_limit)
{
    auto request = std::make_shared<Coordination::ZooKeeperRemoveRecursiveRequest>();
    request->path = path;
    request->remove_nodes_limit = remove_nodes_limit;
    return request;
}
}

TEST_P(CoordinationTest, TestRemoveRecursiveInMultiRequest)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int zxid = 0;

    auto prepare_create_tree = []()
    {
        return Coordination::Requests{
            zkutil::makeCreateRequest("/A", "A", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/A/B", "B", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/A/C", "C", zkutil::CreateMode::Ephemeral),
            zkutil::makeCreateRequest("/A/B/D", "D", zkutil::CreateMode::Ephemeral),
        };
    };

    const auto exists = [&](const String & path)
    {
        int new_zxid = ++zxid;

        const auto exists_request = std::make_shared<ZooKeeperExistsRequest>();
        exists_request->path = path;

        storage.preprocessRequest(exists_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(exists_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error == Coordination::Error::ZOK;
    };

    const auto is_multi_ok = [&](Coordination::ZooKeeperResponsePtr response)
    {
        const auto & multi_response = dynamic_cast<Coordination::ZooKeeperMultiResponse &>(*response);

        for (const auto & op_response : multi_response.responses)
            if (op_response->error != Coordination::Error::ZOK)
                return false;

        return true;
    };

    {
        SCOPED_TRACE("Remove In Multi Tx");
        int new_zxid = ++zxid;
        auto ops = prepare_create_tree();

        ops.push_back(zkutil::makeRemoveRequest("/A", -1));
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, new_zxid);
        ops.pop_back();

        ASSERT_EQ(responses.size(), 1);
        ASSERT_FALSE(is_multi_ok(responses[0].response));
    }

    {
        SCOPED_TRACE("Recursive Remove In Multi Tx");
        int new_zxid = ++zxid;
        auto ops = prepare_create_tree();

        ops.push_back(makeRemoveRecursiveRequest("/A", 4));
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, new_zxid);
        ops.pop_back();

        ASSERT_EQ(responses.size(), 1);
        ASSERT_TRUE(is_multi_ok(responses[0].response));
        ASSERT_FALSE(exists("/A"));
        ASSERT_FALSE(exists("/A/C"));
        ASSERT_FALSE(exists("/A/B"));
        ASSERT_FALSE(exists("/A/B/D"));
    }

    {
        SCOPED_TRACE("Recursive Remove With Regular In Multi Tx");
        int new_zxid = ++zxid;
        auto ops = prepare_create_tree();

        ops.push_back(zkutil::makeRemoveRequest("/A/C", -1));
        ops.push_back(makeRemoveRecursiveRequest("/A", 3));
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, new_zxid);
        ops.pop_back();
        ops.pop_back();

        ASSERT_EQ(responses.size(), 1);
        ASSERT_TRUE(is_multi_ok(responses[0].response));
        ASSERT_FALSE(exists("/A"));
        ASSERT_FALSE(exists("/A/C"));
        ASSERT_FALSE(exists("/A/B"));
        ASSERT_FALSE(exists("/A/B/D"));
    }

    {
        SCOPED_TRACE("Recursive Remove From Committed and Uncommitted states");
        int create_zxid = ++zxid;
        auto ops = prepare_create_tree();

        /// First create nodes
        const auto create_request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
        storage.preprocessRequest(create_request, 1, 0, create_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto create_responses = storage.processRequest(create_request, 1, create_zxid);
        ASSERT_EQ(create_responses.size(), 1);
        ASSERT_TRUE(is_multi_ok(create_responses[0].response));
        ASSERT_TRUE(exists("/A"));
        ASSERT_TRUE(exists("/A/C"));
        ASSERT_TRUE(exists("/A/B"));
        ASSERT_TRUE(exists("/A/B/D"));

        /// Remove node A/C as a single remove request.
        /// Remove all other as remove recursive request.
        /// In this case we should list storage to understand the tree topology
        /// but ignore already deleted nodes in uncommitted state.

        int remove_zxid = ++zxid;
        ops = {
            zkutil::makeRemoveRequest("/A/C", -1),
            makeRemoveRecursiveRequest("/A", 3),
        };
        const auto remove_request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        storage.preprocessRequest(remove_request, 1, 0, remove_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto remove_responses = storage.processRequest(remove_request, 1, remove_zxid);

        ASSERT_EQ(remove_responses.size(), 1);
        ASSERT_TRUE(is_multi_ok(remove_responses[0].response));
        ASSERT_FALSE(exists("/A"));
        ASSERT_FALSE(exists("/A/C"));
        ASSERT_FALSE(exists("/A/B"));
        ASSERT_FALSE(exists("/A/B/D"));
    }

    {
        SCOPED_TRACE("Recursive Remove For Subtree With Updated Node");
        int create_zxid = ++zxid;
        auto ops = prepare_create_tree();

        /// First create nodes
        const auto create_request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
        storage.preprocessRequest(create_request, 1, 0, create_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto create_responses = storage.processRequest(create_request, 1, create_zxid);
        ASSERT_EQ(create_responses.size(), 1);
        ASSERT_TRUE(is_multi_ok(create_responses[0].response));

        /// Small limit
        int remove_zxid = ++zxid;
        ops = {
            zkutil::makeSetRequest("/A/B", "", -1),
            makeRemoveRecursiveRequest("/A", 3),
        };
        auto remove_request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
        storage.preprocessRequest(remove_request, 1, 0, remove_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto remove_responses = storage.processRequest(remove_request, 1, remove_zxid);

        ASSERT_EQ(remove_responses.size(), 1);
        ASSERT_FALSE(is_multi_ok(remove_responses[0].response));

        /// Big limit
        remove_zxid = ++zxid;
        ops[1] = makeRemoveRecursiveRequest("/A", 4);
        remove_request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
        storage.preprocessRequest(remove_request, 1, 0, remove_zxid, /*check_acl=*/true, /*log_idx=*/0);
        remove_responses = storage.processRequest(remove_request, 1, remove_zxid);

        ASSERT_EQ(remove_responses.size(), 1);
        ASSERT_TRUE(is_multi_ok(remove_responses[0].response));
        ASSERT_FALSE(exists("/A"));
        ASSERT_FALSE(exists("/A/C"));
        ASSERT_FALSE(exists("/A/B"));
        ASSERT_FALSE(exists("/A/B/D"));
    }

    {
        SCOPED_TRACE("[BUG] Recursive Remove Level Sorting");
        int new_zxid = ++zxid;

        Coordination::Requests ops = {
            zkutil::makeCreateRequest("/a", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/a/bbbbbb", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/A", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/A/B", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/A/CCCCCCCCCCCC", "", zkutil::CreateMode::Persistent),
            makeRemoveRecursiveRequest("/A", 3),
        };
        auto remove_request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
        storage.preprocessRequest(remove_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto remove_responses = storage.processRequest(remove_request, 1, new_zxid);

        ASSERT_EQ(remove_responses.size(), 1);
        ASSERT_TRUE(is_multi_ok(remove_responses[0].response));
        ASSERT_TRUE(exists("/a"));
        ASSERT_TRUE(exists("/a/bbbbbb"));
        ASSERT_FALSE(exists("/A"));
        ASSERT_FALSE(exists("/A/B"));
        ASSERT_FALSE(exists("/A/CCCCCCCCCCCC"));
    }

}

/// Preprocessing a RemoveRecursive request must not slow down when many unrelated uncommitted
/// nodes are in flight. Without a per-parent index of uncommitted nodes the collector scans every
/// uncommitted node once per request, so a backlog of 100K uncommitted creates makes a batch of
/// small recursive removes take hundreds of milliseconds instead of well under one.
TEST_P(CoordinationTest, TestRemoveRecursivePreprocessWithUncommittedBacklog)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;

    const auto preprocess = [&](const ZooKeeperRequestPtr & request)
    {
        int64_t new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        return new_zxid;
    };

    const auto create_committed = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        auto new_zxid = preprocess(request);
        auto responses = storage.processRequest(request, 1, new_zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK) << "Failed to create " << path;
    };

    const auto exists = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperExistsRequest>();
        request->path = path;
        auto new_zxid = preprocess(request);
        auto responses = storage.processRequest(request, 1, new_zxid);
        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error == Error::ZOK;
    };

    const auto is_multi_ok = [&](const ZooKeeperResponsePtr & response)
    {
        const auto & multi_response = dynamic_cast<const ZooKeeperMultiResponse &>(*response);
        for (const auto & op_response : multi_response.responses)
            if (op_response->error != Error::ZOK)
                return false;
        return true;
    };

    /// Two identical sets of small subtrees to remove: one is measured without a backlog, the other with.
    constexpr size_t subtrees = 50;
    for (const auto * root : {"/set_a", "/set_b"})
    {
        create_committed(root);
        for (size_t i = 0; i < subtrees; ++i)
        {
            const auto node = fmt::format("{}/{}", root, i);
            create_committed(node);
            create_committed(node + "/lease");
        }
    }
    create_committed("/backlog");

    const auto make_remove_batch = [&](const String & root)
    {
        Requests ops;
        for (size_t i = 0; i < subtrees; ++i)
            ops.push_back(makeRemoveRecursiveRequest(fmt::format("{}/{}", root, i), 100));
        return std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
    };

    /// Baseline: no uncommitted backlog.
    const auto batch_a = make_remove_batch("/set_a");
    Stopwatch watch_a;
    const auto zxid_a = preprocess(batch_a);
    const UInt64 base_us = watch_a.elapsedMicroseconds();
    auto responses = storage.processRequest(batch_a, 1, zxid_a);
    ASSERT_EQ(responses.size(), 1);
    ASSERT_TRUE(is_multi_ok(responses[0].response));

    /// Backlog: many unrelated creates preprocessed but not yet committed.
    constexpr size_t backlog = 100000;
    std::vector<std::pair<ZooKeeperRequestPtr, int64_t>> pending;
    pending.reserve(backlog);
    for (size_t i = 0; i < backlog; ++i)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = fmt::format("/backlog/{}", i);
        auto new_zxid = preprocess(request);
        pending.emplace_back(std::move(request), new_zxid);
    }

    const auto batch_b = make_remove_batch("/set_b");
    Stopwatch watch_b;
    const auto zxid_b = preprocess(batch_b);
    const UInt64 backlog_us = watch_b.elapsedMicroseconds();

    std::cerr << fmt::format(
        "RemoveRecursive batch of {} preprocessed in {} us without backlog and in {} us with {} uncommitted nodes\n",
        subtrees, base_us, backlog_us, backlog);

    /// Commit everything in order and check the outcome.
    for (const auto & [request, request_zxid] : pending)
    {
        auto create_responses = storage.processRequest(request, 1, request_zxid);
        ASSERT_EQ(create_responses.size(), 1);
        ASSERT_EQ(create_responses[0].response->error, Error::ZOK);
    }
    responses = storage.processRequest(batch_b, 1, zxid_b);
    ASSERT_EQ(responses.size(), 1);
    ASSERT_TRUE(is_multi_ok(responses[0].response));
    ASSERT_FALSE(exists("/set_b/0/lease"));
    ASSERT_FALSE(exists(fmt::format("/set_b/{}", subtrees - 1)));
    ASSERT_TRUE(exists("/set_b"));
    ASSERT_TRUE(exists(fmt::format("/backlog/{}", backlog - 1)));

    /// The cost of the batch must not scale with the number of unrelated uncommitted nodes.
    /// Allow generous noise: ten times the baseline or 20 ms, whichever is larger.
    /// Not checked under sanitizers: their runtime makes a timing this short unreliable.
#if !defined(ADDRESS_SANITIZER) && !defined(THREAD_SANITIZER) && !defined(MEMORY_SANITIZER)
    EXPECT_LE(backlog_us, std::max<UInt64>(base_us * 10, 20000))
        << "preprocessing slowed down from " << base_us << " us to " << backlog_us << " us with " << backlog << " uncommitted nodes";
#endif
}

/// Uncommitted children must be visible to RemoveRecursive, and must stop being visible once the
/// request that created them is rolled back.
TEST_P(CoordinationTest, TestRemoveRecursiveSeesUncommittedChildrenUntilRollback)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;

    const auto preprocess = [&](const ZooKeeperRequestPtr & request)
    {
        int64_t new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        return new_zxid;
    };

    const auto make_create = [](const String & path)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        return request;
    };

    const auto make_remove_recursive = [](const String & path, uint32_t limit)
    {
        auto request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
        request->path = path;
        request->remove_nodes_limit = limit;
        return request;
    };

    const auto exists = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperExistsRequest>();
        request->path = path;
        auto new_zxid = preprocess(request);
        auto responses = storage.processRequest(request, 1, new_zxid);
        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error == Error::ZOK;
    };

    for (const auto * path : {"/p", "/p/x"})
    {
        auto request = make_create(path);
        auto new_zxid = preprocess(request);
        auto responses = storage.processRequest(request, 1, new_zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    }

    {
        SCOPED_TRACE("An uncommitted child counts toward the remove limit");
        auto child = make_create("/p/x/c1");
        auto child_zxid = preprocess(child);
        auto remove = make_remove_recursive("/p/x", 1);
        auto remove_zxid = preprocess(remove);

        auto child_responses = storage.processRequest(child, 1, child_zxid);
        ASSERT_EQ(child_responses.size(), 1);
        ASSERT_EQ(child_responses[0].response->error, Error::ZOK);
        auto remove_responses = storage.processRequest(remove, 1, remove_zxid);
        ASSERT_EQ(remove_responses.size(), 1);
        ASSERT_EQ(remove_responses[0].response->error, Error::ZNOTEMPTY);
        ASSERT_TRUE(exists("/p/x/c1"));

        /// With a limit that fits the committed child the same remove succeeds.
        auto remove_fitting = make_remove_recursive("/p/x", 2);
        auto remove_fitting_zxid = preprocess(remove_fitting);
        remove_responses = storage.processRequest(remove_fitting, 1, remove_fitting_zxid);
        ASSERT_EQ(remove_responses.size(), 1);
        ASSERT_EQ(remove_responses[0].response->error, Error::ZOK);
        ASSERT_FALSE(exists("/p/x"));
    }

    {
        SCOPED_TRACE("A rolled back uncommitted child no longer counts");
        auto parent = make_create("/p/y");
        auto parent_zxid = preprocess(parent);
        auto parent_responses = storage.processRequest(parent, 1, parent_zxid);
        ASSERT_EQ(parent_responses[0].response->error, Error::ZOK);

        auto child = make_create("/p/y/c2");
        auto child_zxid = preprocess(child);
        KeeperRequestBatch batch;
        batch.requests.push_back(KeeperRequestForSession{.session_id = 1, .time = 0, .request = child});
        batch.first_zxid = child_zxid;
        storage.rollbackBatch(batch, /*allow_missing=*/false);
        --zxid;

        auto remove = make_remove_recursive("/p/y", 1);
        auto remove_zxid = preprocess(remove);
        auto remove_responses = storage.processRequest(remove, 1, remove_zxid);
        ASSERT_EQ(remove_responses.size(), 1);
        ASSERT_EQ(remove_responses[0].response->error, Error::ZOK);
        ASSERT_FALSE(exists("/p/y"));
        ASSERT_FALSE(exists("/p/y/c2"));
    }
}


TEST_P(CoordinationTest, TestRemoveRecursiveWatches)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int zxid = 0;

    const auto create = [&](const String & path, int create_mode)
    {
        int new_zxid = ++zxid;

        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = path;
        create_request->is_ephemeral = create_mode == zkutil::CreateMode::Ephemeral || create_mode == zkutil::CreateMode::EphemeralSequential;
        create_request->is_sequential = create_mode == zkutil::CreateMode::PersistentSequential || create_mode == zkutil::CreateMode::EphemeralSequential;

        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK) << "Failed to create " << path;
    };

    const auto add_watch = [&](const String & path)
    {
        int new_zxid = ++zxid;

        const auto exists_request = std::make_shared<ZooKeeperExistsRequest>();
        exists_request->path = path;
        exists_request->has_watch = true;

        storage.preprocessRequest(exists_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(exists_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    };

    const auto add_list_watch = [&](const String & path)
    {
        int new_zxid = ++zxid;

        const auto list_request = std::make_shared<ZooKeeperListRequest>();
        list_request->path = path;
        list_request->has_watch = true;

        storage.preprocessRequest(list_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(list_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    };

    create("/A", zkutil::CreateMode::Persistent);
    create("/A/B", zkutil::CreateMode::Persistent);
    create("/A/C", zkutil::CreateMode::Ephemeral);
    create("/A/B/D", zkutil::CreateMode::Ephemeral);

    add_watch("/A");
    add_watch("/A/B");
    add_watch("/A/C");
    add_watch("/A/B/D");
    add_list_watch("/A");
    add_list_watch("/A/B");
    ASSERT_EQ(storage.watches.size(), 4);
    ASSERT_EQ(storage.list_watches.size(), 2);

    int new_zxid = ++zxid;

    auto remove_request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
    remove_request->path = "/A";
    remove_request->remove_nodes_limit = 4;

    storage.preprocessRequest(remove_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto responses = storage.processRequest(remove_request, 1, new_zxid);

    ASSERT_EQ(responses.size(), 7);
    /// request response is last
    ASSERT_EQ(dynamic_cast<Coordination::ZooKeeperWatchResponse *>(responses.back().response.get()), nullptr);

    std::unordered_map<std::string, std::vector<Coordination::Event>> expected_watch_responses
    {
        {"/A/B/D", {Coordination::Event::DELETED}},
        {"/A/B", {Coordination::Event::CHILD, Coordination::Event::DELETED}},
        {"/A/C", {Coordination::Event::DELETED}},
        {"/A", {Coordination::Event::CHILD, Coordination::Event::DELETED}},
    };

    std::unordered_map<std::string, std::vector<Coordination::Event>> actual_watch_responses;
    for (size_t i = 0; i < 6; ++i)
    {
        ASSERT_EQ(responses[i].response->error, Coordination::Error::ZOK);

        const auto & watch_response = dynamic_cast<Coordination::ZooKeeperWatchResponse &>(*responses[i].response);
        actual_watch_responses[watch_response.path].push_back(static_cast<Coordination::Event>(watch_response.type));
    }
    ASSERT_EQ(expected_watch_responses, actual_watch_responses);

    ASSERT_EQ(storage.watches.size(), 0);
    ASSERT_EQ(storage.list_watches.size(), 0);
}

/// A session gets one watch event per change, however many of its watches match it (as in ZooKeeper).
TEST_P(CoordinationTest, TestOverlappingWatchesNotifySessionOnce)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;

    const int64_t watcher = 1;
    const int64_t other_watcher = 2;
    const int64_t writer = 3;

    using WatchEvents = std::map<int64_t, std::vector<std::pair<Event, String>>>;
    const auto run = [&](const ZooKeeperRequestPtr & request, int64_t session_id)
    {
        int64_t new_zxid = ++zxid;
        storage.preprocessRequest(request, session_id, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        WatchEvents events;
        for (const auto & response_for_session : storage.processRequest(request, session_id, new_zxid))
        {
            const auto & response = *response_for_session.response;
            if (const auto * watch_response = dynamic_cast<const ZooKeeperWatchResponse *>(&response))
                events[response_for_session.session_id].emplace_back(static_cast<Event>(watch_response->type), watch_response->path);
            else
                EXPECT_EQ(response.error, Error::ZOK) << request->toString();
        }
        for (auto & [_, session_events] : events)
            std::ranges::sort(session_events);
        return events;
    };

    const auto create = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        return run(request, writer);
    };

    const auto set = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperSetRequest>();
        request->path = path;
        return run(request, writer);
    };

    const auto remove = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperRemoveRequest>();
        request->path = path;
        return run(request, writer);
    };

    const auto add_watch = [&](const String & path, AddWatchRequest::AddWatchMode mode, int64_t session_id)
    {
        auto request = std::make_shared<ZooKeeperAddWatchRequest>();
        request->path = path;
        request->mode = mode;
        EXPECT_TRUE(run(request, session_id).empty());
    };

    const auto exists_with_watch = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperExistsRequest>();
        request->path = path;
        request->has_watch = true;
        EXPECT_TRUE(run(request, watcher).empty());
    };

    const auto list_with_watch = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperListRequest>();
        request->path = path;
        request->has_watch = true;
        EXPECT_TRUE(run(request, watcher).empty());
    };

    for (const auto * path : {"/r", "/r/a", "/p", "/p/n", "/d", "/o", "/o/n", "/e"})
        EXPECT_TRUE(create(path).empty());

    const auto persistent = AddWatchRequest::AddWatchMode::PERSISTENT;
    const auto recursive = AddWatchRequest::AddWatchMode::PERSISTENT_RECURSIVE;
    add_watch("/r", recursive, watcher);
    add_watch("/r/a", recursive, watcher);
    add_watch("/r", recursive, other_watcher);
    add_watch("/p", recursive, watcher);
    add_watch("/p/n", persistent, watcher);
    add_watch("/d", persistent, watcher);
    add_watch("/o", recursive, watcher);
    exists_with_watch("/e");
    list_with_watch("/e");

    EXPECT_EQ(create("/r/a/b"), (WatchEvents{{watcher, {{Event::CREATED, "/r/a/b"}}}, {other_watcher, {{Event::CREATED, "/r/a/b"}}}}));
    EXPECT_EQ(set("/r/a/b"), (WatchEvents{{watcher, {{Event::CHANGED, "/r/a/b"}}}, {other_watcher, {{Event::CHANGED, "/r/a/b"}}}}));
    {
        const Requests ops{
            zkutil::makeCreateRequest("/r/a/x", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/r/a/y", "", zkutil::CreateMode::Persistent)};
        const std::vector<std::pair<Event, String>> created{{Event::CREATED, "/r/a/x"}, {Event::CREATED, "/r/a/y"}};
        EXPECT_EQ(run(std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{}), writer), (WatchEvents{{watcher, created}, {other_watcher, created}}));
    }
    EXPECT_EQ(remove("/r/a/b"), (WatchEvents{{watcher, {{Event::DELETED, "/r/a/b"}}}, {other_watcher, {{Event::DELETED, "/r/a/b"}}}}));

    EXPECT_EQ(set("/p/n"), (WatchEvents{{watcher, {{Event::CHANGED, "/p/n"}}}}));
    EXPECT_EQ(create("/p/n/c"), (WatchEvents{{watcher, {{Event::CREATED, "/p/n/c"}, {Event::CHILD, "/p/n"}}}}));
    EXPECT_EQ(remove("/p/n/c"), (WatchEvents{{watcher, {{Event::DELETED, "/p/n/c"}, {Event::CHILD, "/p/n"}}}}));
    EXPECT_EQ(remove("/p/n"), (WatchEvents{{watcher, {{Event::DELETED, "/p/n"}}}}));

    EXPECT_EQ(remove("/d"), (WatchEvents{{watcher, {{Event::DELETED, "/d"}}}}));
    EXPECT_EQ(create("/d"), (WatchEvents{{watcher, {{Event::CREATED, "/d"}}}}));

    exists_with_watch("/o/n");
    EXPECT_EQ(set("/o/n"), (WatchEvents{{watcher, {{Event::CHANGED, "/o/n"}}}}));
    EXPECT_EQ(set("/o/n"), (WatchEvents{{watcher, {{Event::CHANGED, "/o/n"}}}}));
    list_with_watch("/o");
    add_watch("/o", persistent, watcher);
    EXPECT_EQ(create("/o/m"), (WatchEvents{{watcher, {{Event::CREATED, "/o/m"}, {Event::CHILD, "/o"}}}}));
    EXPECT_EQ(remove("/e"), (WatchEvents{{watcher, {{Event::DELETED, "/e"}}}}));

    EXPECT_FALSE(storage.watches.contains("/o/n"));
    EXPECT_FALSE(storage.list_watches.contains("/o"));
    EXPECT_FALSE(storage.watches.contains("/e"));
    EXPECT_FALSE(storage.list_watches.contains("/e"));
    EXPECT_EQ(storage.getTotalWatchesCount(), 11);
}

TEST_P(CoordinationTest, TestRemoveRecursiveAcls)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int zxid = 0;

    {
        int new_zxid = ++zxid;
        String user_auth_data = "test_user:test_password";

        const auto auth_request = std::make_shared<ZooKeeperAuthRequest>();
        auth_request->scheme = "digest";
        auth_request->data = user_auth_data;

        storage.preprocessRequest(auth_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(auth_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK) << "Failed to add auth to session";
    }

    const auto create = [&](const String & path, int32_t permissions = ACL::Create)
    {
        int new_zxid = ++zxid;

        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = path;
        create_request->acls = {{.permissions = permissions, .scheme = "auth", .id = ""}};

        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK) << "Failed to create " << path;
    };

    /// Add nodes with only Create ACL
    create("/A");
    create("/A/B");
    create("/A/C");
    create("/A/B/D");

    {
        int new_zxid = ++zxid;

        auto remove_request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
        remove_request->path = "/A";
        remove_request->remove_nodes_limit = 4;

        storage.preprocessRequest(remove_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(remove_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZNOAUTH);
    }

    const auto remove_recursive = [&](const String & path, uint32_t limit)
    {
        int new_zxid = ++zxid;

        auto remove_request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
        remove_request->path = path;
        remove_request->remove_nodes_limit = limit;

        storage.preprocessRequest(remove_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(remove_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error;
    };

    /// Exceeding `remove_nodes_limit` wins over a missing Delete permission,
    /// whatever node the walk reaches first.
    for (uint32_t limit = 1; limit <= 3; ++limit)
        EXPECT_EQ(remove_recursive("/A", limit), Coordination::Error::ZNOTEMPTY) << "/A limit " << limit;

    create("/E", ACL::All);
    create("/E/F", ACL::All & ~ACL::Delete);
    create("/E/F/G", ACL::All);
    create("/E/F/G/H", ACL::All);
    create("/E/F/G/I", ACL::All);
    for (uint32_t limit = 1; limit <= 4; ++limit)
        EXPECT_EQ(remove_recursive("/E", limit), Coordination::Error::ZNOTEMPTY) << "/E limit " << limit;
    EXPECT_EQ(remove_recursive("/E", 5), Coordination::Error::ZNOAUTH) << "/E limit 5";

    for (size_t i = 0; i < 16; ++i)
    {
        const String root = fmt::format("/S{}", i);
        create(root, ACL::All);
        create(root + "/a", ACL::All & ~ACL::Delete);
        create(root + "/b", ACL::All);
        create(root + "/b/x", ACL::All);
        create(root + "/b/y", ACL::All);
    }
    for (size_t i = 0; i < 16; ++i)
    {
        const String root = fmt::format("/S{}", i);
        for (uint32_t limit = 1; limit <= 4; ++limit)
            EXPECT_EQ(remove_recursive(root, limit), Coordination::Error::ZNOTEMPTY) << root << " limit " << limit;
        EXPECT_EQ(remove_recursive(root, 5), Coordination::Error::ZNOAUTH) << root << " limit 5";
    }
}

TEST_P(CoordinationTest, TestListRequestTypes)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;

    static constexpr std::string_view test_path = "/list_request_type/node";

    const auto create_path = [&](const auto & path, bool is_ephemeral, bool is_sequential = true)
    {
        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        int new_zxid = ++zxid;
        create_request->path = path;
        create_request->is_sequential = is_sequential;
        create_request->is_ephemeral = is_ephemeral;
        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);

        EXPECT_GE(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK) << "Failed to create " << path;
        const auto & create_response = dynamic_cast<ZooKeeperCreateResponse &>(*responses[0].response);
        return create_response.path_created;
    };

    create_path(std::string{parentNodePath(test_path)}, false, false);

    static constexpr size_t persistent_num = 5;
    std::unordered_set<std::string> expected_persistent_children;
    for (size_t i = 0; i < persistent_num; ++i)
    {
        auto created_path = create_path(test_path, false);
        expected_persistent_children.insert(std::string{getBaseNodeName(created_path)});
    }
    ASSERT_EQ(expected_persistent_children.size(), persistent_num);

    static constexpr size_t ephemeral_num = 5;
    std::unordered_set<std::string> expected_ephemeral_children;
    for (size_t i = 0; i < ephemeral_num; ++i)
    {
        auto created_path = create_path(test_path, true);
        expected_ephemeral_children.insert(std::string{getBaseNodeName(created_path)});
    }
    ASSERT_EQ(expected_ephemeral_children.size(), ephemeral_num);

    const auto get_children = [&](const auto list_request_type)
    {
        const auto list_request = std::make_shared<ZooKeeperListRequest>();
        int new_zxid = ++zxid;
        list_request->path = std::string{parentNodePath(test_path)};
        list_request->list_request_type = list_request_type;
        storage.preprocessRequest(list_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(list_request, 1, new_zxid);

        EXPECT_GE(responses.size(), 1);
        const auto & list_response = dynamic_cast<ZooKeeperListResponse &>(*responses[0].response);
        return list_response.names;
    };

    const auto persistent_children = get_children(ListRequestType::PERSISTENT_ONLY);
    EXPECT_EQ(persistent_children.size(), persistent_num);
    for (const auto & child : persistent_children)
    {
        EXPECT_TRUE(expected_persistent_children.contains(child)) << "Missing persistent child " << child;
    }

    const auto ephemeral_children = get_children(ListRequestType::EPHEMERAL_ONLY);
    EXPECT_EQ(ephemeral_children.size(), ephemeral_num);
    for (const auto & child : ephemeral_children)
    {
        EXPECT_TRUE(expected_ephemeral_children.contains(child)) << "Missing ephemeral child " << child;
    }

    const auto all_children = get_children(ListRequestType::ALL);
    EXPECT_EQ(all_children.size(), ephemeral_num + persistent_num);
    for (const auto & child : all_children)
    {
        EXPECT_TRUE(expected_ephemeral_children.contains(child) || expected_persistent_children.contains(child))
            << "Missing child " << child;
    }
}

TEST_P(CoordinationTest, TestListWithOptionsRequest)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = KeeperStorage::create(500, "", this->keeper_context);
    KeeperStorage & storage = *storage_ptr;
    int32_t zxid = 0;

    const auto create = [&](const String & path, const String & data = "", bool ephemeral = false)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = data;
        request->is_ephemeral = ephemeral;
        const int32_t new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, 1, new_zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    };
    const auto list = [&](const String & path, const ListOptions & options)
    {
        auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
        request->path = path;
        request->options = options;
        request->xid = ++zxid;
        storage.preprocessRequest(request, 1, 0, request->xid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, 1, request->xid);
        EXPECT_EQ(responses.size(), 1);
        return dynamic_cast<const ZooKeeperListWithOptionsResponse &>(*responses[0].response);
    };

    create("/list_with_options");
    create("/list_with_options/a", "data-a");
    create("/list_with_options/a/x", "data-x");
    create("/list_with_options/b", "data-b");
    create("/list_with_options/b/x", "data-bx");
    create("/list_with_options_shuffle");
    for (const auto * child_name : {"a", "b", "c", "d", "e", "f", "g", "h"})
        create("/list_with_options_shuffle/" + String(child_name));

    {
        SCOPED_TRACE("List direct children");
        const auto & response = list("/list_with_options", {});
        ASSERT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(std::unordered_set<String>(response.names.begin(), response.names.end()), (std::unordered_set<String>{"a", "b"}));
        EXPECT_TRUE(response.stats.empty());
        EXPECT_TRUE(response.data.empty());
        EXPECT_FALSE(response.truncated);
    }

    {
        SCOPED_TRACE("List recursive children with metadata");
        ListOptions options;
        options.recursive = true;
        options.with_stat = true;
        options.with_data = true;
        const auto & response = list("/list_with_options", options);
        ASSERT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(std::unordered_set<String>(response.names.begin(), response.names.end()), (std::unordered_set<String>{"a", "a/x", "b", "b/x"}));
        ASSERT_EQ(response.names.size(), response.stats.size());
        ASSERT_EQ(response.names.size(), response.data.size());
        EXPECT_TRUE(std::ranges::none_of(response.names, [](const String & name) { return name.starts_with('/'); }));
    }

    {
        SCOPED_TRACE("List persistent children with a result limit");
        ListOptions options;
        options.filter = ListRequestType::PERSISTENT_ONLY;
        options.max_results = 1;
        const auto & response = list("/list_with_options", options);
        ASSERT_EQ(response.error, Error::ZOK);
        ASSERT_EQ(response.names.size(), 1);
        EXPECT_TRUE(response.names[0] == "a" || response.names[0] == "b");
        EXPECT_TRUE(response.truncated);
    }

    {
        SCOPED_TRACE("Shuffle complete results and a result prefix");
        const std::unordered_set<String> expected_names{"a", "b", "c", "d", "e", "f", "g", "h"};

        ListOptions options;
        options.shuffle = true;
        const auto & shuffled_response = list("/list_with_options_shuffle", options);
        EXPECT_EQ(shuffled_response.error, Error::ZOK);
        EXPECT_EQ(std::unordered_set<String>(shuffled_response.names.begin(), shuffled_response.names.end()), expected_names);

        const auto first_names = shuffled_response.names;
        bool observed_different_order = false;
        for (size_t attempt = 0; attempt < 10; ++attempt)
        {
            const auto & retried_response = list("/list_with_options_shuffle", options);
            ASSERT_EQ(retried_response.error, Error::ZOK);
            if (retried_response.names != first_names)
            {
                observed_different_order = true;
                break;
            }
        }
        EXPECT_TRUE(observed_different_order);

        options.max_results = 3;
        const auto & partial_shuffled_response = list("/list_with_options_shuffle", options);
        EXPECT_EQ(partial_shuffled_response.error, Error::ZOK);
        EXPECT_EQ(partial_shuffled_response.names.size(), options.max_results);
        EXPECT_TRUE(partial_shuffled_response.truncated);
    }

    {
        SCOPED_TRACE("List recursive children relative to the root");
        ListOptions options;
        options.recursive = true;
        const auto & response = list("/", options);
        ASSERT_EQ(response.error, Error::ZOK);
        const auto names = std::unordered_set<String>(response.names.begin(), response.names.end());
        EXPECT_TRUE(names.contains("list_with_options"));
        EXPECT_TRUE(names.contains("list_with_options/a"));
        EXPECT_TRUE(names.contains("list_with_options/a/x"));
        EXPECT_TRUE(names.contains("list_with_options/b"));
        EXPECT_TRUE(names.contains("list_with_options/b/x"));
        EXPECT_TRUE(std::ranges::none_of(response.names, [](const String & name) { return name.starts_with('/'); }));
    }
}

TEST_P(CoordinationTest, TestListWithOptionsAcls)
{
    using namespace DB;
    using namespace Coordination;

    constexpr int64_t authorized_session_id = 1;
    constexpr int64_t unauthorized_session_id = 2;
    const auto storage_ptr = KeeperStorage::create(500, "", this->keeper_context);
    KeeperStorage & storage = *storage_ptr;
    int32_t zxid = 0;

    {
        const auto request = std::make_shared<ZooKeeperAuthRequest>();
        request->scheme = "digest";
        request->data = "test_user:test_password";
        storage.preprocessRequest(request, authorized_session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, authorized_session_id, zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    }

    const auto create = [&](const String & path, ACLs acls = {})
    {
        const auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->acls = std::move(acls);
        storage.preprocessRequest(request, authorized_session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, authorized_session_id, zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    };
    const auto list = [&](const String & path, const ListOptions & options, int64_t session_id)
    {
        const auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
        request->path = path;
        request->options = options;
        request->xid = ++zxid;
        KeeperRequestsForSessions requests {KeeperRequestForSession {.session_id = session_id, .request = request}};
        const auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
        EXPECT_EQ(responses.size(), 1);
        return dynamic_cast<const ZooKeeperListWithOptionsResponse &>(*responses[0].response);
    };

    const ACLs unreadable_acls {{.permissions = ACL::Create, .scheme = "auth", .id = ""}};
    create("/list_with_options_denied_root", unreadable_acls);
    create("/list_with_options_acl");
    create("/list_with_options_acl/visible");
    create("/list_with_options_acl/hidden", unreadable_acls);
    create("/list_with_options_acl/hidden/grandchild");

    {
        const auto & response = list("/list_with_options_denied_root", {}, unauthorized_session_id);
        EXPECT_EQ(response.error, Error::ZNOAUTH);
    }

    {
        ListOptions options;
        options.with_stat = true;
        const auto & response = list("/list_with_options_acl", options, unauthorized_session_id);
        EXPECT_EQ(response.error, Error::ZNOAUTH);
    }

    {
        ListOptions options;
        options.recursive = true;
        const auto & response = list("/list_with_options_acl", options, unauthorized_session_id);
        EXPECT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(response.names, std::vector<String>({"visible"}));
    }
}

TEST_P(CoordinationTest, TestListChildrenAcrossLookupBatches)
{
    using namespace DB;
    using namespace Coordination;

    /// The sizes of the lookup batches: 0 and 1 turn the batched lookups off, 1000 is cut to the maximum of 64.
    /// The test compares with expected values and not with byte order, so it is valid for any storage.
    const auto run = [&](UInt64 prefetch_batch_size)
    {
        auto settings = std::make_shared<CoordinationSettings>();
        (*settings)[CoordinationSetting::read_prefetch_batch_size] = prefetch_batch_size;
        this->keeper_context->updateSettings(settings);

        constexpr int64_t session_id = 1;
        constexpr int64_t other_session_id = 2;
        const auto storage_ptr = KeeperStorage::create(500, "", this->keeper_context);
        KeeperStorage & storage = *storage_ptr;
        int32_t zxid = 0;

        if (const auto * memory_storage = dynamic_cast<KeeperMemoryStorage *>(&storage))
        {
            ASSERT_EQ(
                memory_storage->nodes.getReadPrefetchBatchSize(),
                std::min<UInt64>(prefetch_batch_size, KeeperMemNodesStorage::max_read_prefetch_batch_size));
        }

        {
            const auto request = std::make_shared<ZooKeeperAuthRequest>();
            request->scheme = "digest";
            request->data = "test_user:test_password";
            storage.preprocessRequest(request, session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
            const auto responses = storage.processRequest(request, session_id, zxid);
            ASSERT_EQ(responses.size(), 1);
            ASSERT_EQ(responses[0].response->error, Error::ZOK);
        }

        const auto create = [&](const String & path, const String & data = "", bool ephemeral = false, ACLs acls = {})
        {
            const auto request = std::make_shared<ZooKeeperCreateRequest>();
            request->path = path;
            request->data = data;
            request->is_ephemeral = ephemeral;
            request->acls = std::move(acls);
            storage.preprocessRequest(request, session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
            const auto responses = storage.processRequest(request, session_id, zxid);
            ASSERT_EQ(responses.size(), 1);
            ASSERT_EQ(responses[0].response->error, Error::ZOK) << path;
        };
        const auto list = [&](const String & path, ListRequestType type, bool with_stat, bool with_data, int64_t list_session_id = session_id)
        {
            auto request = std::make_shared<ZooKeeperListRequest>();
            request->path = path;
            request->list_request_type = type;
            request->with_stat = with_stat;
            request->with_data = with_data;
            KeeperRequestsForSessions requests{KeeperRequestForSession{.session_id = list_session_id, .request = request}};
            const auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
            EXPECT_EQ(responses.size(), 1);
            return dynamic_cast<const ZooKeeperListResponse &>(*responses[0].response);
        };
        const auto list_with_options = [&](const String & path, const ListOptions & options, int64_t list_session_id = session_id)
        {
            auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
            request->path = path;
            request->options = options;
            request->xid = ++zxid;
            KeeperRequestsForSessions requests{KeeperRequestForSession{.session_id = list_session_id, .request = request}};
            const auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
            EXPECT_EQ(responses.size(), 1);
            return dynamic_cast<const ZooKeeperListWithOptionsResponse &>(*responses[0].response);
        };

        /// 100 children are more than one lookup batch for every batch size below 100, and not a multiple of any
        /// batch size of the sweep (7, 16, 64).
        /// Every third child is ephemeral, some have empty data, `c001` has 1 child (the single-element mode of
        /// `CompactChildrenSet`, where the iterator owns the view), and 39 other persistent ones have 2 children each.
        struct ExpectedNode
        {
            String data;
            bool ephemeral = false;
            int32_t num_children = 0;
        };
        std::map<String, ExpectedNode> children;
        std::map<String, ExpectedNode> subtree; /// Children and grandchildren, by the path relative to the parent.

        create("/p");
        for (size_t i = 0; i < 100; ++i)
        {
            const String name = fmt::format("c{:03}", i);
            ExpectedNode node;
            node.data = i % 7 == 0 ? "" : fmt::format("data-{}-{}", i, String(i % 5 * 9, 'x'));
            node.ephemeral = i % 3 == 0;
            node.num_children = i == 1 ? 1 : (!node.ephemeral && i < 60) ? 2 : 0;
            create("/p/" + name, node.data, node.ephemeral);
            for (int32_t j = 0; j < node.num_children; ++j)
            {
                const String grandchild_data = fmt::format("grandchild-{}-{}", i, j);
                create(fmt::format("/p/{}/g{}", name, j), grandchild_data);
                subtree.emplace(fmt::format("{}/g{}", name, j), ExpectedNode{grandchild_data, false, 0});
            }
            children.emplace(name, node);
            subtree.emplace(name, node);
        }

        const auto matches_filter = [](ListRequestType type, const ExpectedNode & node)
        {
            return type == ListRequestType::ALL || (type == ListRequestType::EPHEMERAL_ONLY) == node.ephemeral;
        };

        /// Checks that the response has exactly the entries of `expected` that pass the filter (or `expected_size` valid
        /// entries if the result is limited), each once, with the right stat and data. With `allow_extra_names` the response
        /// may also have other entries (for example the system nodes of the storage), which are not checked.
        const auto check_result = [&](const std::map<String, ExpectedNode> & expected,
                                      const auto & response,
                                      ListRequestType type,
                                      bool with_stat,
                                      bool with_data,
                                      std::optional<size_t> expected_size = {},
                                      bool allow_extra_names = false)
        {
            ASSERT_EQ(response.error, Error::ZOK);
            const size_t expected_count = expected_size.value_or(
                std::ranges::count_if(expected, [&](const auto & entry) { return matches_filter(type, entry.second); }));
            if (allow_extra_names)
                ASSERT_GE(response.names.size(), expected_count);
            else
                ASSERT_EQ(response.names.size(), expected_count);
            ASSERT_EQ(response.stats.size(), with_stat ? response.names.size() : 0);
            ASSERT_EQ(response.data.size(), with_data ? response.names.size() : 0);

            std::unordered_set<String> seen;
            size_t num_expected_names = 0;
            for (size_t i = 0; i < response.names.size(); ++i)
            {
                const String & name = response.names[i];
                ASSERT_TRUE(seen.insert(name).second) << "Duplicate " << name;
                const auto it = expected.find(name);
                if (allow_extra_names && it == expected.end())
                    continue;
                ASSERT_NE(it, expected.end()) << "Unexpected " << name;
                ++num_expected_names;
                const ExpectedNode & node = it->second;
                EXPECT_TRUE(matches_filter(type, node)) << name;
                if (with_stat)
                {
                    EXPECT_EQ(response.stats[i].numChildren, node.num_children) << name;
                    EXPECT_EQ(response.stats[i].ephemeralOwner, node.ephemeral ? session_id : 0) << name;
                    EXPECT_EQ(response.stats[i].dataLength, static_cast<int32_t>(node.data.size())) << name;
                }
                if (with_data)
                    EXPECT_EQ(response.data[i], node.data) << name;
            }
            if (allow_extra_names)
                EXPECT_EQ(num_expected_names, expected_count);
        };

        for (const auto type : {ListRequestType::ALL, ListRequestType::PERSISTENT_ONLY, ListRequestType::EPHEMERAL_ONLY})
        {
            for (const auto [with_stat, with_data] : {std::pair{true, false}, std::pair{false, true}, std::pair{true, true}})
            {
                SCOPED_TRACE(fmt::format("List type {} stat {} data {}", static_cast<int>(type), with_stat, with_data));
                check_result(children, list("/p", type, with_stat, with_data), type, with_stat, with_data);
            }
        }

        /// The names-only `List` is the code that the batched lookups replace, so they must keep its order. (The LSMT
        /// storage builds a new hash set for every listing, so its order can differ between two calls.)
        if (!this->use_lsmt_storage)
            EXPECT_EQ(list("/p", ListRequestType::ALL, true, true).names, list("/p", ListRequestType::ALL, false, false).names);

        for (const auto type : {ListRequestType::PERSISTENT_ONLY, ListRequestType::EPHEMERAL_ONLY})
        {
            SCOPED_TRACE(fmt::format("List type {} without stat and data", static_cast<int>(type)));
            check_result(children, list("/p", type, false, false), type, false, false);
        }

        {
            SCOPED_TRACE("ListWithOptions: filter with stat and data");
            ListOptions options;
            options.filter = ListRequestType::PERSISTENT_ONLY;
            options.with_stat = true;
            options.with_data = true;
            const auto response = list_with_options("/p", options);
            check_result(children, response, options.filter, true, true);
            EXPECT_FALSE(response.truncated);
        }

        {
            SCOPED_TRACE("ListWithOptions: result limit");
            ListOptions options;
            options.with_stat = true;
            options.with_data = true;
            options.max_results = 50;
            const auto response = list_with_options("/p", options);
            check_result(children, response, ListRequestType::ALL, true, true, 50);
            EXPECT_TRUE(response.truncated);
        }

        {
            SCOPED_TRACE("ListWithOptions: recursive with stat and data");
            ListOptions options;
            options.recursive = true;
            options.with_stat = true;
            options.with_data = true;
            const auto response = list_with_options("/p", options);
            check_result(subtree, response, ListRequestType::ALL, true, true);
            EXPECT_FALSE(response.truncated);

            options.filter = ListRequestType::EPHEMERAL_ONLY;
            const auto filtered_response = list_with_options("/p", options);
            check_result(subtree, filtered_response, options.filter, true, true);
            EXPECT_FALSE(filtered_response.truncated);
        }

        {
            SCOPED_TRACE("ListWithOptions: recursive result limit");
            ListOptions options;
            options.recursive = true;
            options.with_stat = true;
            options.max_results = 150;
            const auto response = list_with_options("/p", options);
            check_result(subtree, response, ListRequestType::ALL, true, false, 150);
            EXPECT_TRUE(response.truncated);
        }

        {
            SCOPED_TRACE("ListWithOptions: recursive shuffle");
            ListOptions options;
            options.recursive = true;
            options.shuffle = true;
            options.with_stat = true;
            options.with_data = true;
            const auto unlimited_response = list_with_options("/p", options);
            check_result(subtree, unlimited_response, ListRequestType::ALL, true, true);
            EXPECT_FALSE(unlimited_response.truncated);

            options.max_results = 70;
            const auto response = list_with_options("/p", options);
            check_result(subtree, response, ListRequestType::ALL, true, true, 70);
            EXPECT_TRUE(response.truncated);
        }

        {
            SCOPED_TRACE("ListWithOptions: shuffle");
            ListOptions options;
            options.shuffle = true;
            options.with_stat = true;
            options.with_data = true;
            const auto response = list_with_options("/p", options);
            check_result(children, response, ListRequestType::ALL, true, true);
            EXPECT_FALSE(response.truncated);
        }

        {
            /// Exactly 64 children: the limit is reached by the last child, which is not a truncation.
            SCOPED_TRACE("ListWithOptions: 64 children");
            std::map<String, ExpectedNode> q_children;
            create("/q");
            for (size_t i = 0; i < 64; ++i)
            {
                const String name = fmt::format("q{:02}", i);
                create("/q/" + name, fmt::format("q-data-{}", i));
                q_children.emplace(name, ExpectedNode{fmt::format("q-data-{}", i), false, 0});
            }

            ListOptions options;
            options.with_stat = true;
            options.max_results = 64;
            const auto exact = list_with_options("/q", options);
            check_result(q_children, exact, ListRequestType::ALL, true, false, 64);
            EXPECT_FALSE(exact.truncated);

            options.max_results = 48;
            const auto limited = list_with_options("/q", options);
            check_result(q_children, limited, ListRequestType::ALL, true, false, 48);
            EXPECT_TRUE(limited.truncated);
        }

        {
            /// The root also has the system node `/keeper` and the nodes created above.
            SCOPED_TRACE("Children of the root");
            std::map<String, ExpectedNode> root_children;
            for (size_t i = 0; i < 40; ++i)
            {
                const String name = fmt::format("r{:02}", i);
                ExpectedNode node{i % 4 == 0 ? "" : fmt::format("root-data-{}", i), i % 3 == 0, 0};
                create("/" + name, node.data, node.ephemeral);
                root_children.emplace(name, node);
            }

            const auto names_only = list("/", ListRequestType::ALL, false, false).names;
            const std::unordered_set<String> all_names(names_only.begin(), names_only.end());
            ASSERT_EQ(all_names.size(), names_only.size());
            ASSERT_GE(all_names.size(), 40);

            const auto response = list("/", ListRequestType::ALL, true, true);
            check_result(root_children, response, ListRequestType::ALL, true, true, {}, /*allow_extra_names=*/true);
            EXPECT_EQ(std::unordered_set<String>(response.names.begin(), response.names.end()), all_names);

            ListOptions options;
            options.with_stat = true;
            const auto options_response = list_with_options("/", options);
            check_result(root_children, options_response, ListRequestType::ALL, true, false, {}, /*allow_extra_names=*/true);
            EXPECT_FALSE(options_response.truncated);
            EXPECT_EQ(std::unordered_set<String>(options_response.names.begin(), options_response.names.end()), all_names);
        }

        {
            /// `/keeper` has children, but its `numChildren` is 0.
            SCOPED_TRACE("Children of a system node");
            const auto names_only = list("/keeper", ListRequestType::ALL, false, false).names;
            ASSERT_FALSE(names_only.empty());
            const std::unordered_set<String> expected_names(names_only.begin(), names_only.end());

            const auto response = list("/keeper", ListRequestType::ALL, true, true);
            ASSERT_EQ(response.error, Error::ZOK);
            EXPECT_EQ(std::unordered_set<String>(response.names.begin(), response.names.end()), expected_names);
            ASSERT_EQ(response.names.size(), response.stats.size());
            ASSERT_EQ(response.names.size(), response.data.size());
            for (size_t i = 0; i < response.names.size(); ++i)
                EXPECT_EQ(static_cast<size_t>(response.stats[i].dataLength), response.data[i].size()) << response.names[i];

            ListOptions options;
            options.with_stat = true;
            const auto options_response = list_with_options("/keeper", options);
            ASSERT_EQ(options_response.error, Error::ZOK);
            EXPECT_EQ(std::unordered_set<String>(options_response.names.begin(), options_response.names.end()), expected_names);
            EXPECT_EQ(options_response.names.size(), options_response.stats.size());
        }

        {
            SCOPED_TRACE("A child that the session cannot read");
            const ACLs unreadable_acls{{.permissions = ACL::All, .scheme = "auth", .id = ""}};
            create("/acl");
            for (size_t i = 0; i < 70; ++i)
                create(fmt::format("/acl/a{:02}", i), "", false, i == 50 ? unreadable_acls : ACLs{});

            for (const auto [with_stat, with_data] : {std::pair{true, false}, std::pair{false, true}})
            {
                const auto response = list("/acl", ListRequestType::ALL, with_stat, with_data, other_session_id);
                EXPECT_EQ(response.error, Error::ZNOAUTH);
                EXPECT_TRUE(response.names.empty());
                EXPECT_TRUE(response.stats.empty());
                EXPECT_TRUE(response.data.empty());
            }
            EXPECT_EQ(list("/acl", ListRequestType::EPHEMERAL_ONLY, false, false, other_session_id).error, Error::ZNOAUTH);
            EXPECT_EQ(list("/acl", ListRequestType::ALL, false, false, other_session_id).names.size(), 70);
            EXPECT_EQ(list("/acl", ListRequestType::ALL, true, true).names.size(), 70);

            ListOptions options;
            options.with_stat = true;
            const auto denied = list_with_options("/acl", options, other_session_id);
            EXPECT_EQ(denied.error, Error::ZNOAUTH);
            EXPECT_TRUE(denied.names.empty());

            options.recursive = true;
            const auto skipped = list_with_options("/acl", options, other_session_id);
            ASSERT_EQ(skipped.error, Error::ZOK);
            EXPECT_FALSE(skipped.truncated);
            EXPECT_EQ(skipped.names.size(), 69);
            EXPECT_EQ(skipped.stats.size(), 69);
            EXPECT_TRUE(std::ranges::find(skipped.names, "a50") == skipped.names.end());
        }
    };

    for (const UInt64 prefetch_batch_size : {0, 1, 7, 16, 64, 1000})
    {
        SCOPED_TRACE(fmt::format("read_prefetch_batch_size {}", prefetch_batch_size));
        run(prefetch_batch_size);
    }
}

TEST_P(CoordinationTest, TestExistsRequestAcl)
{
    using namespace DB;
    using namespace Coordination;

    constexpr int64_t authorized_session_id = 1;
    constexpr int64_t unauthorized_session_id = 2;
    const auto storage_ptr = KeeperStorage::create(500, "", this->keeper_context);
    KeeperStorage & storage = *storage_ptr;
    int32_t zxid = 0;

    {
        const auto request = std::make_shared<ZooKeeperAuthRequest>();
        request->scheme = "digest";
        request->data = "test_user:test_password";
        storage.preprocessRequest(request, authorized_session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, authorized_session_id, zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    }

    const auto create = [&](const String & path, const String & data, ACLs acls = {})
    {
        const auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = data;
        request->acls = std::move(acls);
        storage.preprocessRequest(request, authorized_session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, authorized_session_id, zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    };
    const auto process_local = [&](const ZooKeeperRequestPtr & request, int64_t session_id)
    {
        request->xid = ++zxid;
        KeeperRequestsForSessions requests {KeeperRequestForSession {.session_id = session_id, .request = request}};
        const auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
        EXPECT_EQ(responses.size(), 1);
        return responses[0].response;
    };
    const auto make_exists = [](const String & path, bool watch)
    {
        const auto request = std::make_shared<ZooKeeperExistsRequest>();
        request->path = path;
        request->has_watch = watch;
        return request;
    };
    const auto local_exists = [&](const String & path, int64_t session_id, bool watch)
    {
        return std::dynamic_pointer_cast<ZooKeeperExistsResponse>(process_local(make_exists(path, watch), session_id));
    };
    const auto local_get = [&](const String & path, int64_t session_id)
    {
        const auto request = std::make_shared<ZooKeeperGetRequest>();
        request->path = path;
        return process_local(request, session_id)->error;
    };
    const auto log_exists = [&](const String & path, int64_t session_id)
    {
        const auto request = make_exists(path, /*watch=*/true);
        storage.preprocessRequest(request, session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, session_id, zxid);
        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error;
    };
    const auto multi_read_exists = [&](const String & path, int64_t session_id)
    {
        const auto request = std::make_shared<ZooKeeperMultiRequest>();
        request->operation_type = ZooKeeperMultiRequest::OperationType::Read;
        request->requests.push_back(make_exists(path, /*watch=*/true));
        EXPECT_EQ(request->getOpNum(), OpNum::MultiRead);
        const auto response = std::dynamic_pointer_cast<ZooKeeperMultiReadResponse>(process_local(request, session_id));
        EXPECT_EQ(response->error, Error::ZOK);
        EXPECT_EQ(response->responses.size(), 1);
        return response->responses[0]->error;
    };
    const auto set = [&](const String & path, const String & data)
    {
        const auto request = std::make_shared<ZooKeeperSetRequest>();
        request->path = path;
        request->data = data;
        storage.preprocessRequest(request, authorized_session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        return storage.processRequest(request, authorized_session_id, zxid);
    };
    const auto has_watch = [&](const String & path, int64_t session_id)
    {
        const auto it = storage.watches.find(path);
        return it != storage.watches.end() && it->second.contains(session_id);
    };
    const auto changed_event_sessions = [](const KeeperResponsesForSessions & responses, const String & path)
    {
        std::unordered_set<int64_t> sessions;
        for (const auto & response_for_session : responses)
        {
            const auto * watch_response = dynamic_cast<const ZooKeeperWatchResponse *>(response_for_session.response.get());
            if (watch_response && watch_response->path == path
                && static_cast<Coordination::Event>(watch_response->type) == Coordination::Event::CHANGED)
                sessions.insert(response_for_session.session_id);
        }
        return sessions;
    };

    create("/exists_acl", "secret", {{.permissions = ACL::All, .scheme = "auth", .id = ""}});
    create("/exists_acl_open", "open");

    /// The ACL applies: get is denied to the unauthorized session only.
    EXPECT_EQ(local_get("/exists_acl", unauthorized_session_id), Error::ZNOAUTH);
    EXPECT_EQ(local_get("/exists_acl", authorized_session_id), Error::ZOK);

    {
        const auto response = local_exists("/exists_acl", unauthorized_session_id, /*watch=*/true);
        EXPECT_EQ(response->error, Error::ZNOAUTH);
        EXPECT_EQ(response->stat, Coordination::Stat{});
    }
    EXPECT_EQ(log_exists("/exists_acl", unauthorized_session_id), Error::ZNOAUTH);
    EXPECT_EQ(multi_read_exists("/exists_acl", unauthorized_session_id), Error::ZNOAUTH);
    EXPECT_FALSE(has_watch("/exists_acl", unauthorized_session_id));

    {
        const auto response = local_exists("/exists_acl", authorized_session_id, /*watch=*/true);
        EXPECT_EQ(response->error, Error::ZOK);
        EXPECT_EQ(response->stat.dataLength, 6);
    }
    EXPECT_EQ(local_exists("/exists_acl_open", unauthorized_session_id, /*watch=*/true)->error, Error::ZOK);
    EXPECT_TRUE(has_watch("/exists_acl", authorized_session_id));
    EXPECT_TRUE(has_watch("/exists_acl_open", unauthorized_session_id));

    EXPECT_EQ(local_exists("/exists_acl_missing", unauthorized_session_id, /*watch=*/false)->error, Error::ZNONODE);

    const auto denied_set_responses = set("/exists_acl", "changed");
    EXPECT_EQ(changed_event_sessions(denied_set_responses, "/exists_acl"), std::unordered_set<int64_t>{authorized_session_id});
    const auto open_set_responses = set("/exists_acl_open", "changed");
    EXPECT_EQ(changed_event_sessions(open_set_responses, "/exists_acl_open"), std::unordered_set<int64_t>{unauthorized_session_id});
}

TEST_P(CoordinationTest, TestGetChildrenWithStatsAndData)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;

    static constexpr std::string_view test_path = "/list_with_stats_and_data";

    const auto create_path = [&](const auto & path, const std::string & data = "")
    {
        int new_zxid = ++zxid;
        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = path;
        create_request->data = data;
        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    };

    const auto modify_path = [&](const auto & path, const auto & data)
    {
        int new_zxid = ++zxid;
        const auto set_request = std::make_shared<ZooKeeperSetRequest>();
        set_request->path = path;
        set_request->data = data;
        storage.preprocessRequest(set_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(set_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    };

    const auto get_children_with_options = [&](const auto & path, bool with_stat, bool with_data)
    {
        int new_zxid = ++zxid;
        const auto list_request = std::make_shared<ZooKeeperListRequest>();
        list_request->path = path;
        list_request->list_request_type = ListRequestType::ALL;
        list_request->with_stat = with_stat;
        list_request->with_data = with_data;
        storage.preprocessRequest(list_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(list_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        const auto & list_response = dynamic_cast<const ListResponse &>(*responses[0].response);
        return list_response;
    };

    create_path(std::string{test_path});

    {
        SCOPED_TRACE("Empty directory - no stats or data");
        const auto response = get_children_with_options(std::string{test_path}, false, false);
        EXPECT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(response.names.size(), 0);
        EXPECT_EQ(response.stats.size(), 0);
        EXPECT_EQ(response.data.size(), 0);
    }

    // Create children
    create_path(std::string{test_path} + "/child1", "data1");
    create_path(std::string{test_path} + "/child2", "data2");
    create_path(std::string{test_path} + "/child3", "data3");

    {
        SCOPED_TRACE("Directory with children - only names");
        const auto response = get_children_with_options(std::string{test_path}, false, false);
        EXPECT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(response.names.size(), 3);
        EXPECT_EQ(response.stats.size(), 0);
        EXPECT_EQ(response.data.size(), 0);

        std::unordered_set<std::string> children_set(response.names.begin(), response.names.end());
        EXPECT_TRUE(children_set.contains("child1"));
        EXPECT_TRUE(children_set.contains("child2"));
        EXPECT_TRUE(children_set.contains("child3"));
    }

    {
        SCOPED_TRACE("Directory with children - with stats only");
        const auto response = get_children_with_options(std::string{test_path}, true, false);
        EXPECT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(response.names.size(), 3);
        EXPECT_EQ(response.stats.size(), 3);
        EXPECT_EQ(response.data.size(), 0);

        std::unordered_map<std::string, Stat> children_map;
        for (size_t i = 0; i < response.names.size(); ++i)
        {
            children_map[response.names[i]] = response.stats[i];
            EXPECT_EQ(response.stats[i].version, 0);  // Initial version
            EXPECT_GT(response.stats[i].mzxid, 0);     // mzxid should be set
            EXPECT_EQ(response.stats[i].dataLength, 5); // "data1", "data2", "data3" are all 5 chars
        }

        EXPECT_TRUE(children_map.contains("child1"));
        EXPECT_TRUE(children_map.contains("child2"));
        EXPECT_TRUE(children_map.contains("child3"));
    }

    {
        SCOPED_TRACE("Directory with children - with data only");
        const auto response = get_children_with_options(std::string{test_path}, false, true);
        EXPECT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(response.names.size(), 3);
        EXPECT_EQ(response.stats.size(), 0);
        EXPECT_EQ(response.data.size(), 3);

        std::unordered_map<std::string, std::string> children_map;
        for (size_t i = 0; i < response.names.size(); ++i)
        {
            children_map[response.names[i]] = response.data[i];
        }

        EXPECT_EQ(children_map["child1"], "data1");
        EXPECT_EQ(children_map["child2"], "data2");
        EXPECT_EQ(children_map["child3"], "data3");
    }

    {
        SCOPED_TRACE("Directory with children - with both stats and data");
        const auto response = get_children_with_options(std::string{test_path}, true, true);
        EXPECT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(response.names.size(), 3);
        EXPECT_EQ(response.stats.size(), 3);
        EXPECT_EQ(response.data.size(), 3);

        for (size_t i = 0; i < response.names.size(); ++i)
        {
            EXPECT_EQ(response.stats[i].version, 0);
            EXPECT_GT(response.stats[i].mzxid, 0);
            // Data should correspond to the child name
            if (response.names[i] == "child1")
                EXPECT_EQ(response.data[i], "data1");
            else if (response.names[i] == "child2")
                EXPECT_EQ(response.data[i], "data2");
            else if (response.names[i] == "child3")
                EXPECT_EQ(response.data[i], "data3");
        }
    }

    // Modify child2 to change its version and mzxid
    const auto response_before = get_children_with_options(std::string{test_path}, true, true);
    std::unordered_map<std::string, Stat> stats_before;
    for (size_t i = 0; i < response_before.names.size(); ++i)
    {
        stats_before[response_before.names[i]] = response_before.stats[i];
    }

    modify_path(std::string{test_path} + "/child2", "modified_data");

    {
        SCOPED_TRACE("Check version and mzxid after modification");
        const auto response = get_children_with_options(std::string{test_path}, true, true);
        EXPECT_EQ(response.error, Error::ZOK);
        EXPECT_EQ(response.names.size(), 3);
        EXPECT_EQ(response.stats.size(), 3);
        EXPECT_EQ(response.data.size(), 3);

        for (size_t i = 0; i < response.names.size(); ++i)
        {
            if (response.names[i] == "child2")
            {
                // Modified child should have incremented version and mzxid
                EXPECT_EQ(response.stats[i].version, stats_before["child2"].version + 1);
                EXPECT_GT(response.stats[i].mzxid, stats_before["child2"].mzxid);
                EXPECT_EQ(response.data[i], "modified_data");
                EXPECT_EQ(response.stats[i].dataLength, 13); // "modified_data" length
            }
            else
            {
                // Other children should remain unchanged
                const auto & name = response.names[i];
                EXPECT_EQ(response.stats[i].version, stats_before[name].version);
                EXPECT_EQ(response.stats[i].mzxid, stats_before[name].mzxid);
            }
        }
    }

    {
        SCOPED_TRACE("Non-existent path");
        int new_zxid = ++zxid;
        const auto list_request = std::make_shared<ZooKeeperListRequest>();
        list_request->path = "/nonexistent";
        list_request->list_request_type = ListRequestType::ALL;
        list_request->with_stat = true;
        list_request->with_data = false;
        storage.preprocessRequest(list_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(list_request, 1, new_zxid);
        EXPECT_GE(responses.size(), 1);
        const auto & list_response = dynamic_cast<const ListResponse &>(*responses[0].response);
        EXPECT_EQ(list_response.error, Error::ZNONODE);
    }
}

/// A watch set by a list request that returns children stats or data also fires when the data or ACL of a direct child
/// changes. A plain list watch does not.
TEST_P(CoordinationTest, TestListWithStatOrDataWatches)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;

    const int64_t watcher = 1;
    const int64_t writer = 2;

    using Events = std::vector<std::tuple<int64_t, String, Event>>;

    /// Returns the watch notifications the request produced.
    const auto run = [&](const ZooKeeperRequestPtr & request, int64_t session_id)
    {
        storage.preprocessRequest(request, session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        Events events;
        for (const auto & response_for_session : storage.processRequest(request, session_id, zxid))
        {
            if (const auto * watch_response = dynamic_cast<const ZooKeeperWatchResponse *>(response_for_session.response.get()))
                events.emplace_back(response_for_session.session_id, watch_response->path, static_cast<Event>(watch_response->type));
            else
                EXPECT_EQ(response_for_session.response->error, Error::ZOK);
        }
        return events;
    };

    const auto create = [&](const String & path, bool is_ephemeral = false)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->is_ephemeral = is_ephemeral;
        return run(request, writer);
    };

    const auto remove = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperRemoveRequest>();
        request->path = path;
        return run(request, writer);
    };

    const auto set = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperSetRequest>();
        request->path = path;
        request->data = "new data";
        return run(request, writer);
    };

    const auto set_acl = [&](const String & path, int32_t permissions = ACL::All)
    {
        auto request = std::make_shared<ZooKeeperSetACLRequest>();
        request->path = path;
        request->acls = {ACL{.permissions = permissions, .scheme = "world", .id = "anyone"}};
        return run(request, writer);
    };

    /// `FilteredListWithStatsAndData` with a watch.
    const auto list_with = [&](const String & path, bool with_stat, bool with_data, ListRequestType filter = ListRequestType::ALL)
    {
        auto request = std::make_shared<ZooKeeperListRequest>();
        request->path = path;
        request->has_watch = true;
        request->list_request_type = filter;
        request->with_stat = with_stat;
        request->with_data = with_data;
        EXPECT_TRUE(run(request, watcher).empty());
    };

    /// `List` with a watch.
    const auto list = [&](const String & path)
    {
        auto request = std::make_shared<ZooKeeperListRequest>();
        request->path = path;
        request->has_watch = true;
        EXPECT_TRUE(run(request, watcher).empty());
    };

    /// `ListWithOptions` with a watch, through the local read path.
    const auto list_with_options = [&](const String & path, bool with_stat, bool with_data, ListRequestType filter = ListRequestType::ALL)
    {
        auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
        request->path = path;
        request->has_watch = true;
        request->options.filter = filter;
        request->options.with_stat = with_stat;
        request->options.with_data = with_data;
        KeeperRequestsForSessions requests{KeeperRequestForSession{.session_id = watcher, .request = request}};
        const auto responses = storage.processLocalRequests(requests, /*check_acl=*/true);
        ASSERT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Error::ZOK);
    };

    const Events children_changed{{watcher, "/dir", Event::CHILD}};

    create("/dir");
    create("/dir/child");
    create("/dir/child/grandchild");

    for (const auto [with_stat, with_data] : {std::pair{true, false}, std::pair{false, true}, std::pair{true, true}})
    {
        SCOPED_TRACE(std::string("with_stat = ") + (with_stat ? "true" : "false") + ", with_data = " + (with_data ? "true" : "false"));

        list_with("/dir", with_stat, with_data);
        EXPECT_EQ(set("/dir/child"), children_changed);
        /// Fires once.
        EXPECT_TRUE(set("/dir/child").empty());

        list_with("/dir", with_stat, with_data);
        EXPECT_EQ(set_acl("/dir/child"), children_changed);

        list_with_options("/dir", with_stat, with_data);
        EXPECT_EQ(set("/dir/child"), children_changed);
    }

    {
        SCOPED_TRACE("Plain list watches");
        list("/dir");
        list_with("/dir", /*with_stat=*/false, /*with_data=*/false);
        list_with_options("/dir", /*with_stat=*/false, /*with_data=*/false);
        EXPECT_TRUE(set("/dir/child").empty());
        EXPECT_TRUE(set_acl("/dir/child").empty());
        EXPECT_EQ(create("/dir/child2"), children_changed);
    }

    {
        SCOPED_TRACE("Children the filter leaves out");
        create("/dir/ephemeral", /*is_ephemeral=*/true);

        list_with("/dir", /*with_stat=*/true, /*with_data=*/true, ListRequestType::PERSISTENT_ONLY);
        EXPECT_TRUE(set("/dir/ephemeral").empty());
        EXPECT_EQ(set("/dir/child"), children_changed);

        list_with_options("/dir", /*with_stat=*/false, /*with_data=*/true, ListRequestType::EPHEMERAL_ONLY);
        EXPECT_TRUE(set("/dir/child").empty());
        EXPECT_EQ(set("/dir/ephemeral"), children_changed);

        /// A filter value the server does not know leaves out no child.
        const auto unknown_filter = static_cast<ListRequestType>(3); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true, unknown_filter);
        EXPECT_EQ(set("/dir/ephemeral"), children_changed);

        /// Both requests check the ACL of a child they leave out, so they fail once it cannot be read.
        list_with("/dir", /*with_stat=*/false, /*with_data=*/true, ListRequestType::PERSISTENT_ONLY);
        EXPECT_EQ(set_acl("/dir/ephemeral", ACL::All & ~ACL::Read), children_changed);
        auto unwatched_list = std::make_shared<ZooKeeperListRequest>();
        unwatched_list->path = "/dir";
        unwatched_list->list_request_type = ListRequestType::PERSISTENT_ONLY;
        unwatched_list->with_stat = false;
        unwatched_list->with_data = true;
        KeeperRequestsForSessions requests{KeeperRequestForSession{.session_id = watcher, .request = unwatched_list}};
        EXPECT_EQ(storage.processLocalRequests(requests, /*check_acl=*/true).at(0).response->error, Error::ZNOAUTH);
        EXPECT_TRUE(set_acl("/dir/ephemeral").empty());
        list_with_options("/dir", /*with_stat=*/false, /*with_data=*/true, ListRequestType::PERSISTENT_ONLY);
        EXPECT_EQ(set_acl("/dir/ephemeral", ACL::All & ~ACL::Read), children_changed);
        EXPECT_TRUE(set_acl("/dir/ephemeral").empty());

        /// The watch covers the children any of the session's requests returned.
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true, ListRequestType::EPHEMERAL_ONLY);
        list_with_options("/dir", /*with_stat=*/false, /*with_data=*/true, ListRequestType::PERSISTENT_ONLY);
        EXPECT_EQ(storage.getTotalWatchesCount(), 1);
        EXPECT_EQ(set("/dir/ephemeral"), children_changed);
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true, ListRequestType::EPHEMERAL_ONLY);
        list_with_options("/dir", /*with_stat=*/false, /*with_data=*/true, ListRequestType::PERSISTENT_ONLY);
        EXPECT_EQ(set("/dir/child"), children_changed);

        /// Creating or removing a child fires it whatever the filter, as it does every list watch.
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true, ListRequestType::PERSISTENT_ONLY);
        EXPECT_EQ(remove("/dir/ephemeral"), children_changed);
    }

    {
        SCOPED_TRACE("A list watch and a list watch with data of one session on one path are one watch");
        list("/dir");
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true);
        EXPECT_EQ(storage.getTotalWatchesCount(), 1);
        EXPECT_EQ(set("/dir/child"), children_changed);
        EXPECT_EQ(storage.getTotalWatchesCount(), 0);
        EXPECT_TRUE(create("/dir/child3").empty());

        list_with("/dir", /*with_stat=*/true, /*with_data=*/true);
        list("/dir");
        EXPECT_EQ(storage.getTotalWatchesCount(), 1);
        EXPECT_EQ(create("/dir/child4"), children_changed);
        EXPECT_EQ(storage.getTotalWatchesCount(), 0);
    }

    {
        SCOPED_TRACE("SetWatches does not add a list watch next to a list watch with data");
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true);
        auto set_watches = std::make_shared<ZooKeeperSetWatchesRequest>();
        set_watches->zxid = zxid;
        set_watches->child_watches = {"/dir"};
        EXPECT_TRUE(run(set_watches, watcher).empty());
        EXPECT_EQ(storage.getTotalWatchesCount(), 1);
        EXPECT_EQ(set("/dir/child"), children_changed);
        EXPECT_TRUE(create("/dir/child5").empty());
    }

    {
        SCOPED_TRACE("SetWatches fires a children event for a list watch whose children changed");
        auto set_watches = std::make_shared<ZooKeeperSetWatchesRequest>();
        set_watches->zxid = 0;
        set_watches->child_watches = {"/dir"};
        EXPECT_EQ(run(set_watches, watcher), children_changed);

        auto set_watches2 = std::make_shared<ZooKeeperSetWatches2Request>();
        set_watches2->zxid = 0;
        set_watches2->child_watches = {"/dir"};
        EXPECT_EQ(run(set_watches2, watcher), children_changed);
        EXPECT_EQ(storage.getTotalWatchesCount(), 0);
    }

    {
        SCOPED_TRACE("Changes of the children set, below the children and of the listed node");
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true);
        EXPECT_TRUE(create("/dir/child/grandchild2").empty());
        EXPECT_TRUE(set("/dir/child/grandchild").empty());
        EXPECT_TRUE(remove("/dir/child/grandchild2").empty());
        EXPECT_TRUE(set("/dir").empty());
        EXPECT_EQ(remove("/dir/child2"), children_changed);

        create("/empty");
        list_with("/empty", /*with_stat=*/true, /*with_data=*/true);
        EXPECT_EQ(remove("/empty"), (Events{{watcher, "/empty", Event::DELETED}}));
    }

    {
        SCOPED_TRACE("Children of the root");
        list_with("/", /*with_stat=*/true, /*with_data=*/true);
        EXPECT_TRUE(set("/").empty());
        EXPECT_TRUE(set_acl("/").empty());
        EXPECT_EQ(set("/dir"), (Events{{watcher, "/", Event::CHILD}}));
    }

    {
        SCOPED_TRACE("Multi requests");
        const auto subscription = std::make_shared<WatchCallback>([](const WatchResponse &) {});
        const auto multi_read = std::make_shared<ZooKeeperMultiRequest>(
            Requests{zkutil::makeListRequest("/dir", ListRequestType::ALL, /*with_stat=*/true, /*with_data=*/true, subscription)}, ACLs{});
        EXPECT_TRUE(run(multi_read, watcher).empty());
        const auto multi_write = std::make_shared<ZooKeeperMultiRequest>(Requests{zkutil::makeSetRequest("/dir/child", "data", -1)}, ACLs{});
        EXPECT_EQ(run(multi_write, writer), children_changed);
    }

    {
        SCOPED_TRACE("CheckWatch and RemoveWatch treat it as a children watch");
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true);

        auto check_watch = std::make_shared<ZooKeeperCheckWatchRequest>();
        check_watch->path = "/dir";
        check_watch->type = CheckWatchRequest::CheckWatchType::CHILDREN;
        EXPECT_TRUE(run(check_watch, watcher).empty());

        auto remove_watch = std::make_shared<ZooKeeperRemoveWatchRequest>();
        remove_watch->path = "/dir";
        remove_watch->type = RemoveWatchRequest::WatchType::CHILDREN;
        EXPECT_TRUE(run(remove_watch, watcher).empty());

        EXPECT_TRUE(set("/dir/child").empty());
    }

    {
        SCOPED_TRACE("A session gets each event once, however many of its watches match it");
        create("/node");
        auto exists = std::make_shared<ZooKeeperExistsRequest>();
        exists->path = "/node";
        exists->has_watch = true;
        EXPECT_TRUE(run(exists, watcher).empty());
        list_with("/node", /*with_stat=*/true, /*with_data=*/true);
        EXPECT_EQ(remove("/node"), (Events{{watcher, "/node", Event::DELETED}}));

        auto add_watch = std::make_shared<ZooKeeperAddWatchRequest>();
        add_watch->path = "/dir";
        add_watch->mode = AddWatchRequest::AddWatchMode::PERSISTENT;
        EXPECT_TRUE(run(add_watch, watcher).empty());
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true);
        EXPECT_EQ(create("/dir/child6"), children_changed);

        auto remove_watch = std::make_shared<ZooKeeperRemoveWatchRequest>();
        remove_watch->path = "/dir";
        remove_watch->type = RemoveWatchRequest::WatchType::PERSISTENT;
        EXPECT_TRUE(run(remove_watch, watcher).empty());
    }

    {
        SCOPED_TRACE("Closing the session drops it");
        list_with("/dir", /*with_stat=*/true, /*with_data=*/true);
        EXPECT_EQ(storage.getTotalWatchesCount(), 1);
        EXPECT_EQ(storage.getStorageStats().watched_paths_count, 1);
        EXPECT_TRUE(run(std::make_shared<ZooKeeperCloseRequest>(), watcher).empty());
        EXPECT_EQ(storage.getTotalWatchesCount(), 0);
        EXPECT_TRUE(set("/dir/child").empty());
    }
}

TEST_P(CoordinationTest, TestUncommittedStateBasicCrud)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    constexpr std::string_view path = "/test";

    const auto get_committed_data = [&]() -> std::optional<String>
    {
        auto request = std::make_shared<ZooKeeperGetRequest>();
        request->path = path;
        KeeperRequestsForSessions requests {KeeperRequestForSession {.session_id = 0, .request = request}};
        auto responses = storage.processLocalRequests(requests, true);
        const auto & get_response = getSingleResponse<ZooKeeperGetResponse>(responses);

        if (get_response.error != Error::ZOK)
            return std::nullopt;

        return get_response.data;
    };

    const auto preprocess_get = [&](int64_t zxid)
    {
        auto get_request = std::make_shared<ZooKeeperGetRequest>();
        get_request->path = path;
        storage.preprocessRequest(get_request, 0, 0, zxid, /*check_acl=*/true, /*log_idx=*/0);
        return get_request;
    };

    const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = path;
    create_request->data = "initial_data";
    storage.preprocessRequest(create_request, 0, 0, 1, /*check_acl=*/true, /*log_idx=*/0);
    storage.preprocessRequest(create_request, 0, 0, 2, /*check_acl=*/true, /*log_idx=*/0);

    ASSERT_EQ(get_committed_data(), std::nullopt);

    const auto after_create_get = preprocess_get(3);

    ASSERT_EQ(get_committed_data(), std::nullopt);

    const auto set_request = std::make_shared<ZooKeeperSetRequest>();
    set_request->path = path;
    set_request->data = "new_data";
    storage.preprocessRequest(set_request, 0, 0, 4, /*check_acl=*/true, /*log_idx=*/0);

    const auto after_set_get = preprocess_get(5);

    ASSERT_EQ(get_committed_data(), std::nullopt);

    const auto remove_request = std::make_shared<ZooKeeperRemoveRequest>();
    remove_request->path = path;
    storage.preprocessRequest(remove_request, 0, 0, 6, /*check_acl=*/true, /*log_idx=*/0);
    storage.preprocessRequest(remove_request, 0, 0, 7, /*check_acl=*/true, /*log_idx=*/0);

    const auto after_remove_get = preprocess_get(8);

    ASSERT_EQ(get_committed_data(), std::nullopt);

    {
        const auto responses = storage.processRequest(create_request, 0, 1);
        const auto & create_response = getSingleResponse<ZooKeeperCreateResponse>(responses);
        ASSERT_EQ(create_response.error, Error::ZOK);
    }

    {
        const auto responses = storage.processRequest(create_request, 0, 2);
        const auto & create_response = getSingleResponse<ZooKeeperCreateResponse>(responses);
        ASSERT_EQ(create_response.error, Error::ZNODEEXISTS);
    }

    {
        const auto responses = storage.processRequest(after_create_get, 0, 3);
        const auto & get_response = getSingleResponse<ZooKeeperGetResponse>(responses);
        ASSERT_EQ(get_response.error, Error::ZOK);
        ASSERT_EQ(get_response.data, "initial_data");
    }

    ASSERT_EQ(get_committed_data(), "initial_data");

    {
        const auto responses = storage.processRequest(set_request, 0, 4);
        const auto & create_response = getSingleResponse<ZooKeeperSetResponse>(responses);
        ASSERT_EQ(create_response.error, Error::ZOK);
    }

    {
        const auto responses = storage.processRequest(after_set_get, 0, 5);
        const auto & get_response = getSingleResponse<ZooKeeperGetResponse>(responses);
        ASSERT_EQ(get_response.error, Error::ZOK);
        ASSERT_EQ(get_response.data, "new_data");
    }

    ASSERT_EQ(get_committed_data(), "new_data");

    {
        const auto responses = storage.processRequest(remove_request, 0, 6);
        const auto & create_response = getSingleResponse<ZooKeeperRemoveResponse>(responses);
        ASSERT_EQ(create_response.error, Error::ZOK);
    }

    {
        const auto responses = storage.processRequest(remove_request, 0, 7);
        const auto & create_response = getSingleResponse<ZooKeeperRemoveResponse>(responses);
        ASSERT_EQ(create_response.error, Error::ZNONODE);
    }

    {
        const auto responses = storage.processRequest(after_remove_get, 0, 8);
        const auto & get_response = getSingleResponse<ZooKeeperGetResponse>(responses);
        ASSERT_EQ(get_response.error, Error::ZNONODE);
    }

    ASSERT_EQ(get_committed_data(), std::nullopt);
}

TEST_P(CoordinationTest, TestBlockACL)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int64_t zxid = 1;

    static constexpr std::string_view digest = "clickhouse:test";
    static constexpr std::string_view new_digest = "antonio:test";

    static constexpr int64_t session_id = 42;
    storage.committed_session_and_auth[session_id].push_back(KeeperStorage::AuthID{.scheme = "digest", .id = std::string{digest}});

    const auto committed_acl_id = [&](std::string_view node_path)
    {
        DB::KeeperNodeStats stats;
        EXPECT_TRUE(storage.nodes_storage->getCommittedNodeSimple(node_path, &stats, /*out_data=*/nullptr));
        return stats.acl_id;
    };
    {
        static constexpr std::string_view path = "/test";

        auto req_zxid = zxid++;
        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = path;
        create_request->acls = {Coordination::ACL{.permissions = Coordination::ACL::All, .scheme = "digest", .id = std::string{digest}}};
        storage.preprocessRequest(create_request, session_id, 0, req_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto acls = getUncommittedACLs(storage, path);
        ASSERT_EQ(acls.size(), 1);
        ASSERT_EQ(acls[0].id, digest);
        storage.processRequest(create_request, session_id, req_zxid);
        ASSERT_NE(committed_acl_id(path), 0);

        req_zxid = zxid++;
        const auto set_acl_request = std::make_shared<ZooKeeperSetACLRequest>();
        set_acl_request->path = path;
        set_acl_request->acls = {Coordination::ACL{.permissions = Coordination::ACL::All, .scheme = "digest", .id = std::string{new_digest}}};
        storage.preprocessRequest(set_acl_request, session_id, 0, req_zxid, /*check_acl=*/true, /*log_idx=*/0);
        acls = getUncommittedACLs(storage, path);
        ASSERT_EQ(acls.size(), 1);
        ASSERT_EQ(acls[0].id, new_digest);
        storage.processRequest(set_acl_request, session_id, req_zxid);
        ASSERT_NE(committed_acl_id(path), 0);
    }

    {
        static constexpr std::string_view path = "/test_blocked_acl";
        this->keeper_context->setBlockACL(true);

        auto req_zxid = zxid++;
        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = path;
        create_request->acls = {Coordination::ACL{.permissions = Coordination::ACL::All, .scheme = "digest", .id = std::string{digest}}};
        storage.preprocessRequest(create_request, session_id, 0, req_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto acls = getUncommittedACLs(storage, path);
        ASSERT_EQ(acls.size(), 0);
        storage.processRequest(create_request, session_id, req_zxid);
        ASSERT_EQ(committed_acl_id(path), 0);

        req_zxid = zxid++;
        const auto set_acl_request = std::make_shared<ZooKeeperSetACLRequest>();
        set_acl_request->path = path;
        set_acl_request->acls = {Coordination::ACL{.permissions = Coordination::ACL::All, .scheme = "digest", .id = std::string{new_digest}}};
        storage.preprocessRequest(set_acl_request, session_id, 0, req_zxid, /*check_acl=*/true, /*log_idx=*/0);
        acls = getUncommittedACLs(storage, path);
        ASSERT_EQ(acls.size(), 0);
        storage.processRequest(set_acl_request, session_id, req_zxid);
        ASSERT_EQ(committed_acl_id(path), 0);
    }
}

/// A Keeper snapshot converted from ZooKeeper can carry an ACL map entry whose id is nonzero but whose
/// ACL list is empty. An empty ACL list means unrestricted, whichever id carries it.
TEST_P(CoordinationTest, TestEmptyACLListWithNonzeroId)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;

    /// Mimic snapshot deserialization: addMapping starts the usage counter at 0, and every node
    /// referencing the id adds one use.
    storage.acl_map.addMapping(2, {});
    addNode(storage, "/legacy_empty_acl", "data", /*ephemeral_owner=*/0, /*acl_id=*/2);
    storage.acl_map.addUsage(2);

    storage.acl_map.addMapping(3, {{.permissions = ACL::All, .scheme = "digest", .id = "user:password"}});
    addNode(storage, "/restricted", "data", /*ephemeral_owner=*/0, /*acl_id=*/3);
    storage.acl_map.addUsage(3);

    const auto assert_get = [&](const std::string & path, Error expected)
    {
        int64_t new_zxid = ++zxid;
        auto request = std::make_shared<ZooKeeperGetRequest>();
        request->path = path;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, new_zxid);
        ASSERT_EQ(responses.size(), 1u);
        ASSERT_EQ(responses[0].response->error, expected) << "path " << path;
    };

    /// The session adds no auth, so only the node's own ACL list decides.
    assert_get("/legacy_empty_acl", Error::ZOK);
    /// A nonzero id whose non-empty ACL list the session cannot satisfy is still refused.
    assert_get("/restricted", Error::ZNOAUTH);
}

TEST_P(CoordinationTest, TestMultiWatches)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;
    auto wait_event = std::make_shared<Poco::Event>();
    auto subscription = std::make_shared<Coordination::WatchCallback>([wait_event](const Coordination::WatchResponse &) { wait_event->set(); });

    /// Create nodes before tests
    {
        const Coordination::Requests ops{
            zkutil::makeCreateRequest("/A1", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/B1", "", zkutil::CreateMode::Persistent),
        };
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        int new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        storage.processRequest(request, 1, new_zxid);
    }

    {
        SCOPED_TRACE("Multi With Single Regular Watch");

        const Coordination::Requests ops{
            zkutil::makeGetRequest("/A1", subscription),
            zkutil::makeListRequest("/B1"),
        };
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        int new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        storage.processRequest(request, 1, new_zxid);

        ASSERT_EQ(storage.watches.size(), 1);
        ASSERT_EQ(storage.list_watches.size(), 0);
    }

    {
        SCOPED_TRACE("Multi With Single List Watch");

        const Coordination::Requests ops{
            zkutil::makeGetRequest("/A1"),
            zkutil::makeListRequest("/B1", Coordination::ListRequestType::ALL, subscription),
        };
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        int new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto remove_responses = storage.processRequest(request, 1, new_zxid);

        ASSERT_EQ(storage.watches.size(), 1);
        ASSERT_EQ(storage.list_watches.size(), 1);
    }

    {
        SCOPED_TRACE("Multi Watches Deduplication");

        const Coordination::Requests ops{
            zkutil::makeGetRequest("/A1", subscription),
            zkutil::makeListRequest("/B1", Coordination::ListRequestType::ALL, subscription),
        };
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        int new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto remove_responses = storage.processRequest(request, 1, new_zxid);

        ASSERT_EQ(storage.watches.size(), 1);
        ASSERT_EQ(storage.list_watches.size(), 1);
    }

    {
        SCOPED_TRACE("Multi Watches Partial Deduplication");

        const Coordination::Requests ops{
            zkutil::makeGetRequest("/A1", subscription),
            zkutil::makeListRequest("/B1", Coordination::ListRequestType::ALL, subscription),
            zkutil::makeSimpleListRequest("/A1", subscription),
            zkutil::makeExistsRequest("/C1", subscription),
        };
        const auto request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

        int new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto remove_responses = storage.processRequest(request, 1, new_zxid);

        ASSERT_EQ(storage.watches.size(), 2);
        ASSERT_EQ(storage.list_watches.size(), 2);
    }
}

TEST_P(CoordinationTest, TestCheckStat)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;
    auto wait_event = std::make_shared<Poco::Event>();
    auto subscription = std::make_shared<Coordination::WatchCallback>([wait_event](const Coordination::WatchResponse &) { wait_event->set(); });

    Coordination::Stat node_stat;

    /// Create nodes before tests
    {
        const Coordination::Requests create_ops{
            zkutil::makeCreateRequest("/A1", "", zkutil::CreateMode::Persistent),
            zkutil::makeSetRequest("/A1", "new-data!", /*version=*/0),
        };
        const auto create_request = std::make_shared<ZooKeeperMultiRequest>(create_ops, ACLs{});

        int create_zxid = ++zxid;
        storage.preprocessRequest(create_request, 1, 0, create_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto create_responses = storage.processRequest(create_request, 1, create_zxid);
        ASSERT_EQ(create_responses.size(), 1);
        ASSERT_EQ(create_responses[0].response->error, Error::ZOK);

        const auto get_request = std::dynamic_pointer_cast<ZooKeeperRequest>(zkutil::makeGetRequest("/A1"));

        int get_zxid = ++zxid;
        storage.preprocessRequest(get_request, 1, 0, get_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto get_responses = storage.processRequest(get_request, 1, get_zxid);
        ASSERT_EQ(get_responses.size(), 1);
        ASSERT_EQ(get_responses[0].response->error, Error::ZOK);
        node_stat = dynamic_cast<const GetResponse *>(get_responses[0].response.get())->stat;
    }

    [[maybe_unused]] const auto run_check_request = [&](OpNum op, const std::string & path, int version, bool not_exists, std::optional<Coordination::Stat> stat_to_check)
    {
        const auto request = std::dynamic_pointer_cast<ZooKeeperRequest>(zkutil::makeCheckRequest(path, version, not_exists, stat_to_check));
        EXPECT_EQ(request->getOpNum(), op);

        int new_zxid = ++zxid;
        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        return std::dynamic_pointer_cast<ZooKeeperCheckResponse>(responses[0].response);
    };

    {
        SCOPED_TRACE("Check without extensions");
        auto response = run_check_request(OpNum::Check, "/A1", /*version=*/1, /*not_exists=*/false, /*stat_to_check=*/std::nullopt);
        ASSERT_EQ(response->error, Error::ZOK);
    }

    {
        SCOPED_TRACE("Check with only not_exists");
        auto response = run_check_request(OpNum::CheckNotExists, "/A1", /*version=*/1, /*not_exists=*/true, /*stat_to_check=*/std::nullopt);
        ASSERT_EQ(response->error, Error::ZNODEEXISTS);
    }

    {
        SCOPED_TRACE("Check with only stat");
        Stat stat = {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
        ASSERT_EQ(run_check_request(OpNum::CheckStat, "/A1", /*version=*/1, /*not_exists=*/false, /*stat_to_check=*/stat)->error, Error::ZOK);

        stat.version = 1;
        ASSERT_EQ(run_check_request(OpNum::CheckStat, "/A1", /*version=*/1, /*not_exists=*/false, /*stat_to_check=*/stat)->error, Error::ZOK);

        stat.mzxid = node_stat.mzxid;
        ASSERT_EQ(run_check_request(OpNum::CheckStat, "/A1", /*version=*/1, /*not_exists=*/false, /*stat_to_check=*/stat)->error, Error::ZOK);

        stat.mzxid = node_stat.mzxid + 1;
        ASSERT_EQ(run_check_request(OpNum::CheckStat, "/A1", /*version=*/1, /*not_exists=*/false, /*stat_to_check=*/stat)->error, Error::ZBADVERSION);

        stat.mzxid = node_stat.mzxid;
        stat.version = 2;
        ASSERT_EQ(run_check_request(OpNum::CheckStat, "/A1", /*version=*/1, /*not_exists=*/false, /*stat_to_check=*/stat)->error, Error::ZBADVERSION);
    }
}

TEST_P(CoordinationTest, TestTryRemove)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;

    const auto exists = [&](const String & path)
    {
        int new_zxid = ++zxid;

        const auto exists_request = std::make_shared<ZooKeeperExistsRequest>();
        exists_request->path = path;

        storage.preprocessRequest(exists_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(exists_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error == Coordination::Error::ZOK;
    };

    {
        SCOPED_TRACE("Remove without extension");

        const Coordination::Requests create_ops{
            zkutil::makeCreateRequest("/s1", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/s1/A", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/s1/A/B", "", zkutil::CreateMode::Persistent),
        };
        const auto create_request = std::make_shared<ZooKeeperMultiRequest>(create_ops, ACLs{});
        int create_zxid = ++zxid;
        storage.preprocessRequest(create_request, 1, 0, create_zxid, /*check_acl=*/true, /*log_idx=*/0);
        storage.processRequest(create_request, 1, create_zxid);

        ASSERT_TRUE(exists("/s1/A"));
        ASSERT_TRUE(exists("/s1/A/B"));

        const Coordination::Requests remove_ops{
            zkutil::makeRemoveRequest("/s1/A", -1),
            zkutil::makeRemoveRequest("/s1/A/B", -1),
            zkutil::makeRemoveRequest("/s1/A", -1),
        };
        const auto remove_request = std::make_shared<ZooKeeperMultiRequest>(remove_ops, ACLs{});
        int remove_zxid = ++zxid;
        storage.preprocessRequest(remove_request, 1, 0, remove_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(remove_request, 1, remove_zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);

        auto multi_response = std::dynamic_pointer_cast<ZooKeeperMultiResponse>(responses[0].response);
        ASSERT_EQ(multi_response->responses.size(), 3);
        ASSERT_EQ(multi_response->responses[0]->error, Error::ZNOTEMPTY);
        ASSERT_EQ(multi_response->responses[1]->error, Error::ZRUNTIMEINCONSISTENCY);
        ASSERT_EQ(multi_response->responses[2]->error, Error::ZRUNTIMEINCONSISTENCY);

        ASSERT_TRUE(exists("/s1/A"));
        ASSERT_TRUE(exists("/s1/A/B"));
    }

    {
        SCOPED_TRACE("Remove with extension");

        const Coordination::Requests create_ops{
            zkutil::makeCreateRequest("/s2", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/s2/A", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/s2/A/B", "", zkutil::CreateMode::Persistent),
        };
        const auto create_request = std::make_shared<ZooKeeperMultiRequest>(create_ops, ACLs{});
        int create_zxid = ++zxid;
        storage.preprocessRequest(create_request, 1, 0, create_zxid, /*check_acl=*/true, /*log_idx=*/0);
        storage.processRequest(create_request, 1, create_zxid);

        ASSERT_TRUE(exists("/s2/A"));
        ASSERT_TRUE(exists("/s2/A/B"));

        const Coordination::Requests remove_ops{
            zkutil::makeRemoveRequest("/s2/A", -1, /*try_remove=*/true),
            zkutil::makeRemoveRequest("/s2/A/B", -1),
            zkutil::makeRemoveRequest("/s2/A", -1),
        };
        const auto remove_request = std::make_shared<ZooKeeperMultiRequest>(remove_ops, ACLs{});
        int remove_zxid = ++zxid;
        storage.preprocessRequest(remove_request, 1, 0, remove_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(remove_request, 1, remove_zxid);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);

        auto multi_response = std::dynamic_pointer_cast<ZooKeeperMultiResponse>(responses[0].response);
        ASSERT_EQ(multi_response->responses.size(), 3);
        ASSERT_EQ(multi_response->responses[0]->error, Error::ZOK);
        ASSERT_EQ(multi_response->responses[1]->error, Error::ZOK);
        ASSERT_EQ(multi_response->responses[2]->error, Error::ZOK);

        ASSERT_FALSE(exists("/s2/A"));
        ASSERT_FALSE(exists("/s2/A/B"));
    }
}

TEST_P(CoordinationTest, TestListRecursiveRequest)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    int32_t zxid = 0;

    const auto create = [&](const String & path, int create_mode = zkutil::CreateMode::Persistent, std::optional<int> acl_mode = std::nullopt)
    {
        int new_zxid = ++zxid;

        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = path;
        create_request->is_ephemeral = create_mode == zkutil::CreateMode::Ephemeral || create_mode == zkutil::CreateMode::EphemeralSequential;
        create_request->is_sequential = create_mode == zkutil::CreateMode::PersistentSequential || create_mode == zkutil::CreateMode::EphemeralSequential;
        if (acl_mode)
        {
            static constexpr std::string_view digest = "clickhouse:test";
            create_request->acls = {{.permissions = *acl_mode, .scheme = "digest", .id = std::string{digest}}};
        }

        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK) << "Failed to create " << path;
    };

    const auto get_children_recursive = [&](const String & path, uint32_t limit) -> std::pair<Error, std::vector<String>>
    {
        int new_zxid = ++zxid;

        auto request = std::make_shared<ZooKeeperListRecursiveRequest>();
        request->path = path;
        request->children_nodes_limit = limit;

        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        const auto & response = dynamic_cast<ZooKeeperListRecursiveResponse &>(*responses[0].response);
        return {response.error, response.children};
    };

    const auto get_children_recursive_error = [&](const String & path, uint32_t limit) -> Error
    {
        int new_zxid = ++zxid;

        auto request = std::make_shared<ZooKeeperListRecursiveRequest>();
        request->path = path;
        request->children_nodes_limit = limit;

        storage.preprocessRequest(request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error;
    };

    {
        SCOPED_TRACE("Leaf node returns empty list");
        create("/leaf");

        auto [error, children] = get_children_recursive("/leaf", 100);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 0);
    }

    {
        SCOPED_TRACE("Non-existent node returns ZNONODE");
        auto error = get_children_recursive_error("/no_such_node", 100);
        ASSERT_EQ(error, Error::ZNONODE);
    }

    {
        SCOPED_TRACE("Single level of children");
        create("/parent");
        create("/parent/A");
        create("/parent/B");
        create("/parent/C");

        auto [error, children] = get_children_recursive("/parent", 100);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 3);

        std::unordered_set<String> child_set(children.begin(), children.end());
        ASSERT_TRUE(child_set.contains("/parent/A"));
        ASSERT_TRUE(child_set.contains("/parent/B"));
        ASSERT_TRUE(child_set.contains("/parent/C"));
    }

    {
        SCOPED_TRACE("Multi-level tree");
        create("/tree");
        create("/tree/A");
        create("/tree/B");
        create("/tree/A/C");
        create("/tree/A/D");
        create("/tree/A/C/E");

        auto [error, children] = get_children_recursive("/tree", 100);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 5);

        std::unordered_set<String> child_set(children.begin(), children.end());
        ASSERT_TRUE(child_set.contains("/tree/A"));
        ASSERT_TRUE(child_set.contains("/tree/B"));
        ASSERT_TRUE(child_set.contains("/tree/A/C"));
        ASSERT_TRUE(child_set.contains("/tree/A/D"));
        ASSERT_TRUE(child_set.contains("/tree/A/C/E"));
    }

    {
        SCOPED_TRACE("Limit exceeded returns truncated list");
        create("/big");
        create("/big/A");
        create("/big/B");
        create("/big/C");
        create("/big/D");

        auto [error, children] = get_children_recursive("/big", 3);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 3);
    }

    {
        SCOPED_TRACE("Exact limit does not fail");
        create("/exact");
        create("/exact/A");
        create("/exact/B");

        auto [error, children] = get_children_recursive("/exact", 2);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 2);
    }

    {
        SCOPED_TRACE("Does not match sibling paths with shared prefix");
        create("/foo");
        create("/foo/bar");
        create("/foobar");

        auto [error, children] = get_children_recursive("/foo", 100);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 1);

        ASSERT_EQ(children[0], "/foo/bar");
    }

    {
        SCOPED_TRACE("Root contains both persistent and ephemeral children");
        create("/mixed");
        create("/mixed/P", zkutil::CreateMode::Persistent);
        create("/mixed/E", zkutil::CreateMode::Ephemeral);

        auto [error, children] = get_children_recursive("/mixed", 100);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 2);

        std::unordered_set<String> child_set(children.begin(), children.end());
        ASSERT_TRUE(child_set.contains("/mixed/P"));
        ASSERT_TRUE(child_set.contains("/mixed/E"));
    }

    {
        SCOPED_TRACE("ACL check");
        create("/mixed_acl");
        create("/mixed_acl/P", zkutil::CreateMode::Persistent);
        create("/mixed_acl/E", zkutil::CreateMode::Ephemeral, ACL::Admin);

        auto [error, children] = get_children_recursive("/mixed_acl", 100);
        ASSERT_EQ(error, Error::ZOK);
        ASSERT_EQ(children.size(), 1);

        std::unordered_set<String> child_set(children.begin(), children.end());
        ASSERT_TRUE(child_set.contains("/mixed_acl/P"));
        ASSERT_FALSE(child_set.contains("/mixed_acl/E"));
    }

}

TEST_P(CoordinationTest, TestListRecursiveInMultiRequest)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int zxid = 0;

    const auto exists = [&](const String & path)
    {
        int new_zxid = ++zxid;

        const auto exists_request = std::make_shared<ZooKeeperExistsRequest>();
        exists_request->path = path;

        storage.preprocessRequest(exists_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(exists_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        return responses[0].response->error == Coordination::Error::ZOK;
    };

    {
        const Coordination::Requests create_ops{
            zkutil::makeCreateRequest("/M", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/M/A", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/M/A/B", "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/M/C", "", zkutil::CreateMode::Persistent),
        };
        const auto create_request = std::make_shared<ZooKeeperMultiRequest>(create_ops, ACLs{});
        int create_zxid = ++zxid;
        storage.preprocessRequest(create_request, 1, 0, create_zxid, /*check_acl=*/true, /*log_idx=*/0);
        storage.processRequest(create_request, 1, create_zxid);
    }

    ASSERT_TRUE(exists("/M/A/B"));
    ASSERT_TRUE(exists("/M/C"));

    {
        SCOPED_TRACE("ListRecursive in multi-read returns correct results");

        auto get_req = std::make_shared<ZooKeeperListRecursiveRequest>();
        get_req->path = "/M";
        get_req->children_nodes_limit = 100;

        const Coordination::Requests ops{get_req};
        const auto multi_request = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});
        int new_zxid = ++zxid;
        storage.preprocessRequest(multi_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(multi_request, 1, new_zxid);

        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);

        auto multi_response = std::dynamic_pointer_cast<ZooKeeperMultiResponse>(responses[0].response);
        ASSERT_EQ(multi_response->responses.size(), 1);
        ASSERT_EQ(multi_response->responses[0]->error, Error::ZOK);

        const auto & get_response = dynamic_cast<ZooKeeperListRecursiveResponse &>(*multi_response->responses[0]);
        std::unordered_set<String> child_set(get_response.children.begin(), get_response.children.end());
        ASSERT_EQ(child_set.size(), 3);
        ASSERT_TRUE(child_set.contains("/M/A"));
        ASSERT_TRUE(child_set.contains("/M/A/B"));
        ASSERT_TRUE(child_set.contains("/M/C"));
    }
}

TEST_P(CoordinationTest, TestListRecursiveAcls)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int zxid = 0;

    {
        int new_zxid = ++zxid;
        const auto auth_request = std::make_shared<ZooKeeperAuthRequest>();
        auth_request->scheme = "digest";
        auth_request->data = "test_user:test_password";

        storage.preprocessRequest(auth_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(auth_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    }

    {
        int new_zxid = ++zxid;
        const auto create_request = std::make_shared<ZooKeeperCreateRequest>();
        create_request->path = "/acl_node";
        create_request->acls = {{.permissions = ACL::Create, .scheme = "auth", .id = ""}};

        storage.preprocessRequest(create_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(create_request, 1, new_zxid);

        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZOK);
    }

    {
        int new_zxid = ++zxid;

        auto get_request = std::make_shared<ZooKeeperListRecursiveRequest>();
        get_request->path = "/acl_node";
        get_request->children_nodes_limit = 100;

        storage.preprocessRequest(get_request, 1, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(get_request, 1, new_zxid);

        EXPECT_EQ(responses.size(), 1);
        EXPECT_EQ(responses[0].response->error, Coordination::Error::ZNOAUTH);
    }
}


TEST_P(CoordinationTest, TestTTLNodeExpiry)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;
    const int64_t ttl_ms = 5000;

    auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/ttl_node";
    create_request->include_ttl = true;
    create_request->ttl = ttl_ms;

    storage.preprocessRequest(create_request, session_id, /*time=*/0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto responses = storage.processRequest(create_request, session_id, zxid);
    ASSERT_EQ(responses[0].response->error, Error::ZOK);

    ASSERT_TRUE(storage.containsTTLPath("/ttl_node"));
    {
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", &stats, /*out_data=*/nullptr));
        ASSERT_TRUE(stats.isTTL());
        EXPECT_EQ(stats.destroyTime(), ttl_ms);
    }

    EXPECT_TRUE(storage.collectExpiredTTLPaths(/*now_ms=*/0, 1000000).empty());

    auto expired = storage.collectExpiredTTLPaths(/*now_ms=*/ttl_ms + 1, 1000000);
    ASSERT_EQ(expired.size(), 1u);
    EXPECT_EQ(expired[0].first, "/ttl_node");

    auto remove_request = std::make_shared<ZooKeeperRemoveRequest>();
    remove_request->path = "/ttl_node";
    remove_request->version = -1;
    remove_request->try_remove = true;
    storage.preprocessRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, /*time=*/ttl_ms + 1, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto remove_responses = storage.processRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, zxid);
    ASSERT_EQ(remove_responses[0].response->error, Error::ZOK);

    EXPECT_FALSE(storage.containsTTLPath("/ttl_node"));
    EXPECT_FALSE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    EXPECT_TRUE(storage.collectExpiredTTLPaths(ttl_ms + 1, 1000000).empty());
}

/// Eligibility is asserted at exact instants because `collectExpiredTTLPaths` takes the clock as
/// an argument, while the garbage collector reads it in the caller. An integration test cannot
/// assert the same ordering without observing a transient window and racing the real collector.
TEST_P(CoordinationTest, TestTTLSiblingExpiryOrdering)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;
    const int64_t create_time = 1000;
    const int64_t short_ttl_ms = 1000;
    const int64_t long_ttl_ms = 3000;

    auto create = [&](const std::string & path, bool with_ttl, int64_t ttl_ms)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->include_ttl = with_ttl;
        request->ttl = ttl_ms;
        storage.preprocessRequest(request, session_id, create_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(request, session_id, zxid);
        ASSERT_FALSE(responses.empty());
        ASSERT_EQ(responses[0].response->error, Error::ZOK) << "Unexpected error creating " << path;
    };

    create("/root", /*with_ttl=*/false, 0);
    create("/a", /*with_ttl=*/true, short_ttl_ms);
    create("/b", /*with_ttl=*/true, long_ttl_ms);

    const auto collected_paths = [&](int64_t now_ms)
    {
        std::vector<std::string> paths;
        for (const auto & [path, _] : storage.collectExpiredTTLPaths(now_ms, 1000000))
            paths.push_back(path);
        std::sort(paths.begin(), paths.end());
        return paths;
    };

    EXPECT_EQ(collected_paths(create_time + short_ttl_ms - 1), std::vector<std::string>{});
    EXPECT_EQ(collected_paths(create_time + short_ttl_ms), std::vector<std::string>{"/a"});
    EXPECT_EQ(collected_paths(create_time + long_ttl_ms - 1), std::vector<std::string>{"/a"});
    EXPECT_EQ(collected_paths(create_time + long_ttl_ms), (std::vector<std::string>{"/a", "/b"}));

    auto gc_remove = [&](const std::string & path, int64_t at_ms)
    {
        auto request = std::make_shared<ZooKeeperRemoveRequest>();
        request->path = path;
        request->version = -1;
        request->try_remove = true;
        storage.preprocessRequest(
            request, keeper_internal_ttl_garbage_collector_session_id, at_ms, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        return storage.processRequest(request, keeper_internal_ttl_garbage_collector_session_id, zxid);
    };

    auto remove_a_responses = gc_remove("/a", create_time + short_ttl_ms);
    ASSERT_FALSE(remove_a_responses.empty());
    ASSERT_EQ(remove_a_responses[0].response->error, Error::ZOK);

    EXPECT_FALSE(storage.containsTTLPath("/a"));
    EXPECT_TRUE(storage.containsTTLPath("/b"));
    EXPECT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/b", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    EXPECT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/root", /*out_stats=*/nullptr, /*out_data=*/nullptr));

    /// A collection request for /b issued before its destroy_time is refused at commit time.
    gc_remove("/b", create_time + short_ttl_ms);
    EXPECT_TRUE(storage.containsTTLPath("/b"));
    EXPECT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/b", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

TEST_P(CoordinationTest, TestTTLNodeSetRefreshesUncommittedDestroyTime)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;
    const int64_t ttl_ms = 5000;
    const int64_t create_time = 0;
    const int64_t set_time = 100;

    auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/ttl_node";
    create_request->include_ttl = true;
    create_request->ttl = ttl_ms;
    storage.preprocessRequest(create_request, session_id, create_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    storage.processRequest(create_request, session_id, zxid);

    const int64_t original_destroy_time = create_time + ttl_ms;
    const int64_t expected_new_destroy_time = set_time + ttl_ms;
    {
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", &stats, /*out_data=*/nullptr));
        ASSERT_TRUE(stats.isTTL());
        EXPECT_EQ(stats.destroyTime(), original_destroy_time);
    }

    auto set_request = std::make_shared<ZooKeeperSetRequest>();
    set_request->path = "/ttl_node";
    set_request->data = "new_data";
    storage.preprocessRequest(set_request, session_id, set_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);

    {
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(storage.nodes_storage->getUncommittedNodeSimple("/ttl_node", &stats, /*out_data=*/nullptr));
        ASSERT_TRUE(stats.isTTL());
        EXPECT_EQ(stats.destroyTime(), expected_new_destroy_time);
    }

    auto set_responses = storage.processRequest(set_request, session_id, zxid);
    ASSERT_EQ(set_responses[0].response->error, Error::ZOK);

    {
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", &stats, /*out_data=*/nullptr));
        ASSERT_TRUE(stats.isTTL());
        EXPECT_EQ(stats.destroyTime(), expected_new_destroy_time);
    }
}

TEST_P(CoordinationTest, TestTTLGCVersionCheckPreventsStaleRemoval)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;
    const int64_t ttl_ms = 5000;
    const int64_t create_time = 0;

    auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/ttl_node";
    create_request->include_ttl = true;
    create_request->ttl = ttl_ms;
    storage.preprocessRequest(create_request, session_id, create_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    storage.processRequest(create_request, session_id, zxid);

    auto expired = storage.collectExpiredTTLPaths(create_time + ttl_ms + 1, 1000000);
    ASSERT_EQ(expired.size(), 1u);
    EXPECT_EQ(expired[0].first, "/ttl_node");
    const int32_t collected_version = expired[0].second;

    const int64_t set_time = create_time + ttl_ms - 1;
    auto set_request = std::make_shared<ZooKeeperSetRequest>();
    set_request->path = "/ttl_node";
    set_request->data = "refreshed";
    storage.preprocessRequest(set_request, session_id, set_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto set_responses = storage.processRequest(set_request, session_id, zxid);
    ASSERT_EQ(set_responses[0].response->error, Error::ZOK);

    {
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", &stats, /*out_data=*/nullptr));
        EXPECT_GT(stats.version, collected_version);
    }

    auto remove_request = std::make_shared<ZooKeeperRemoveRequest>();
    remove_request->path = "/ttl_node";
    remove_request->version = collected_version;
    remove_request->try_remove = true;
    storage.preprocessRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, set_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto remove_responses = storage.processRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, zxid);
    EXPECT_TRUE(remove_responses.empty() || remove_responses[0].response->error == Error::ZOK);

    EXPECT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    EXPECT_TRUE(storage.containsTTLPath("/ttl_node"));
}

TEST_P(CoordinationTest, TestTTLGCDoesNotRemoveRecreatedNode)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;
    const int64_t ttl_ms = 5000;
    const int64_t create_time = 0;

    /// Create a TTL node.
    auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/ttl_node";
    create_request->include_ttl = true;
    create_request->ttl = ttl_ms;
    storage.preprocessRequest(create_request, session_id, create_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto create_responses = storage.processRequest(create_request, session_id, zxid);
    ASSERT_EQ(create_responses[0].response->error, Error::ZOK);

    /// TTL GC collects the expired node.
    auto expired = storage.collectExpiredTTLPaths(create_time + ttl_ms + 1, 1000000);
    ASSERT_EQ(expired.size(), 1u);
    EXPECT_EQ(expired[0].first, "/ttl_node");
    const int32_t collected_version = expired[0].second;

    /// Before the GC's TryRemove commits, the client deletes and recreates
    /// the node as a regular (non-TTL) node. The fresh node has version=0,
    /// same as the value the GC collected for the previous incarnation.
    auto delete_request = std::make_shared<ZooKeeperRemoveRequest>();
    delete_request->path = "/ttl_node";
    delete_request->version = -1;
    storage.preprocessRequest(delete_request, session_id, create_time + ttl_ms + 2, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto delete_responses = storage.processRequest(delete_request, session_id, zxid);
    ASSERT_EQ(delete_responses[0].response->error, Error::ZOK);

    auto recreate_request = std::make_shared<ZooKeeperCreateRequest>();
    recreate_request->path = "/ttl_node";
    recreate_request->data = "fresh";
    storage.preprocessRequest(recreate_request, session_id, create_time + ttl_ms + 3, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto recreate_responses = storage.processRequest(recreate_request, session_id, zxid);
    ASSERT_EQ(recreate_responses[0].response->error, Error::ZOK);

    {
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", &stats, /*out_data=*/nullptr));
        EXPECT_EQ(stats.version, collected_version);
        EXPECT_FALSE(stats.isTTL());
    }

    /// The stale TryRemove commits and must be a no-op — matching real ZK,
    /// which rejects deleteContainer when the current node is not TTL-eligible.
    auto remove_request = std::make_shared<ZooKeeperRemoveRequest>();
    remove_request->path = "/ttl_node";
    remove_request->version = collected_version;
    remove_request->try_remove = true;
    storage.preprocessRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, create_time + ttl_ms + 4, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto remove_responses = storage.processRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, zxid);
    ASSERT_EQ(remove_responses.size(), 1u);
    ASSERT_EQ(remove_responses[0].response->error, Error::ZOK);

    DB::KeeperNodeStats stats;
    std::string data;
    ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", &stats, &data));
    EXPECT_FALSE(stats.isTTL());
    EXPECT_EQ(data, "fresh");
    EXPECT_FALSE(storage.containsTTLPath("/ttl_node"));
}

/// A no-op TryRemove from the TTL GC (the node was recreated and is no longer TTL-eligible)
/// must not fire a spurious DELETED watch: the node still exists, so watchers must not be told
/// it was deleted.
TEST_P(CoordinationTest, TestTTLGCNoOpDoesNotFireDeleteWatch)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;
    const int64_t ttl_ms = 5000;
    const int64_t create_time = 0;

    /// Create a TTL node.
    auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/ttl_node";
    create_request->include_ttl = true;
    create_request->ttl = ttl_ms;
    storage.preprocessRequest(create_request, session_id, create_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    ASSERT_EQ(storage.processRequest(create_request, session_id, zxid)[0].response->error, Error::ZOK);

    /// TTL GC collects the expired node.
    auto expired = storage.collectExpiredTTLPaths(create_time + ttl_ms + 1, 1000000);
    ASSERT_EQ(expired.size(), 1u);
    const int32_t collected_version = expired[0].second;

    /// Client deletes and recreates it as a regular (non-TTL) node before the GC's TryRemove commits.
    auto delete_request = std::make_shared<ZooKeeperRemoveRequest>();
    delete_request->path = "/ttl_node";
    delete_request->version = -1;
    storage.preprocessRequest(delete_request, session_id, create_time + ttl_ms + 2, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    ASSERT_EQ(storage.processRequest(delete_request, session_id, zxid)[0].response->error, Error::ZOK);

    auto recreate_request = std::make_shared<ZooKeeperCreateRequest>();
    recreate_request->path = "/ttl_node";
    recreate_request->data = "fresh";
    storage.preprocessRequest(recreate_request, session_id, create_time + ttl_ms + 3, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    ASSERT_EQ(storage.processRequest(recreate_request, session_id, zxid)[0].response->error, Error::ZOK);

    /// Register a watch on the fresh node.
    auto exists_request = std::make_shared<ZooKeeperExistsRequest>();
    exists_request->path = "/ttl_node";
    exists_request->has_watch = true;
    storage.preprocessRequest(exists_request, session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    ASSERT_EQ(storage.processRequest(exists_request, session_id, zxid)[0].response->error, Error::ZOK);
    ASSERT_EQ(storage.watches.size(), 1u);

    /// The stale TryRemove commits and must be a no-op. It returns ZOK, but since nothing was
    /// removed it must not produce a DELETED watch response, and the watch must stay registered.
    auto remove_request = std::make_shared<ZooKeeperRemoveRequest>();
    remove_request->path = "/ttl_node";
    remove_request->version = collected_version;
    remove_request->try_remove = true;
    storage.preprocessRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, create_time + ttl_ms + 4, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto remove_responses = storage.processRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, zxid);

    ASSERT_EQ(remove_responses.size(), 1u);
    ASSERT_EQ(remove_responses[0].response->error, Error::ZOK);
    EXPECT_EQ(dynamic_cast<Coordination::ZooKeeperWatchResponse *>(remove_responses[0].response.get()), nullptr);
    EXPECT_EQ(storage.watches.size(), 1u);
    EXPECT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

/// A genuine TTL GC removal must still fire the DELETED watch — the no-op suppression above must
/// not over-suppress watches on real removals.
TEST_P(CoordinationTest, TestTTLGCRemovalFiresDeleteWatch)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;
    const int64_t ttl_ms = 5000;
    const int64_t create_time = 0;

    auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/ttl_node";
    create_request->include_ttl = true;
    create_request->ttl = ttl_ms;
    storage.preprocessRequest(create_request, session_id, create_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    ASSERT_EQ(storage.processRequest(create_request, session_id, zxid)[0].response->error, Error::ZOK);

    auto exists_request = std::make_shared<ZooKeeperExistsRequest>();
    exists_request->path = "/ttl_node";
    exists_request->has_watch = true;
    storage.preprocessRequest(exists_request, session_id, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    ASSERT_EQ(storage.processRequest(exists_request, session_id, zxid)[0].response->error, Error::ZOK);
    ASSERT_EQ(storage.watches.size(), 1u);

    auto expired = storage.collectExpiredTTLPaths(create_time + ttl_ms + 1, 1000000);
    ASSERT_EQ(expired.size(), 1u);
    const int32_t collected_version = expired[0].second;

    auto remove_request = std::make_shared<ZooKeeperRemoveRequest>();
    remove_request->path = "/ttl_node";
    remove_request->version = collected_version;
    remove_request->try_remove = true;
    storage.preprocessRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, create_time + ttl_ms + 2, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto remove_responses = storage.processRequest(remove_request, keeper_internal_ttl_garbage_collector_session_id, zxid);

    bool fired_delete_watch = false;
    bool got_ok_remove = false;
    for (const auto & response_for_session : remove_responses)
    {
        if (auto * watch_response = dynamic_cast<Coordination::ZooKeeperWatchResponse *>(response_for_session.response.get()))
        {
            if (watch_response->path == "/ttl_node"
                && static_cast<Coordination::Event>(watch_response->type) == Coordination::Event::DELETED)
                fired_delete_watch = true;
        }
        else if (response_for_session.response->error == Error::ZOK)
        {
            got_ok_remove = true;
        }
    }

    EXPECT_TRUE(got_ok_remove);
    EXPECT_TRUE(fired_delete_watch);
    EXPECT_EQ(storage.watches.size(), 0u);
    EXPECT_FALSE(storage.nodes_storage->getCommittedNodeSimple("/ttl_node", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

/// B4: invalid TTL values must be rejected with ZBADARGUMENTS.
TEST_P(CoordinationTest, TestCreateTTLRejectsInvalidValues)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 1;

    const auto try_create = [&](int64_t ttl) -> Error
    {
        auto req = std::make_shared<ZooKeeperCreateRequest>();
        req->path = "/n" + std::to_string(ttl);
        req->include_ttl = true;
        req->ttl = ttl;
        storage.preprocessRequest(req, session_id, /*time=*/0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
        auto responses = storage.processRequest(req, session_id, zxid);
        return responses[0].response->error;
    };

    EXPECT_EQ(try_create(0), Error::ZBADARGUMENTS);
    EXPECT_EQ(try_create(-1), Error::ZBADARGUMENTS);
    EXPECT_EQ(try_create(MAX_KEEPER_TTL_MS + 1), Error::ZBADARGUMENTS);
    EXPECT_EQ(try_create(std::numeric_limits<int64_t>::max()), Error::ZBADARGUMENTS);
    EXPECT_EQ(try_create(1), Error::ZOK);
    EXPECT_EQ(try_create(MAX_KEEPER_TTL_MS), Error::ZOK);
}

/// B7: a failed `Create` with include_ttl && is_ephemeral inside a Multi
/// must not leave an entry in uncommitted_state.ephemerals.
TEST_P(CoordinationTest, TestCreateTTLAndEphemeralDoesNotLeakEphemeral)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 7;

    auto bad_create = std::make_shared<ZooKeeperCreateRequest>();
    bad_create->path = "/bad";
    bad_create->is_ephemeral = true;
    bad_create->include_ttl = true;
    bad_create->ttl = 1000;
    storage.preprocessRequest(bad_create, session_id, /*time=*/0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto responses = storage.processRequest(bad_create, session_id, zxid);
    ASSERT_EQ(responses[0].response->error, Error::ZBADARGUMENTS);

    auto session_it = storage.uncommitted_state.ephemerals.find(session_id);
    if (session_it != storage.uncommitted_state.ephemerals.end())
        EXPECT_TRUE(session_it->second.empty());
}

/// B8: a failed Multi with Set on a TTL node must not leak the refreshed
/// destroy_time into uncommitted state.
TEST_P(CoordinationTest, TestFailedMultiRollsBackTTLDestroyTime)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;
    const int64_t session_id = 8;
    const int64_t ttl_ms = 5000;
    const int64_t create_time = 1000;

    auto create_req = std::make_shared<ZooKeeperCreateRequest>();
    create_req->path = "/n";
    create_req->include_ttl = true;
    create_req->ttl = ttl_ms;
    storage.preprocessRequest(create_req, session_id, create_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    storage.processRequest(create_req, session_id, zxid);

    const int64_t original_destroy_time = create_time + ttl_ms;

    /// Multi: Set/n (refreshes destroy_time) + Create/n (fails — already exists).
    Coordination::Requests ops{
        zkutil::makeSetRequest("/n", "refreshed", -1),
        zkutil::makeCreateRequest("/n", "dup", zkutil::CreateMode::Persistent),
    };
    auto multi_req = std::make_shared<ZooKeeperMultiRequest>(ops, ACLs{});

    const int64_t set_time = create_time + 100;
    storage.preprocessRequest(multi_req, session_id, set_time, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto multi_responses = storage.processRequest(multi_req, session_id, zxid);
    ASSERT_EQ(multi_responses.size(), 1u);
    auto & multi_response = dynamic_cast<ZooKeeperMultiResponse &>(*multi_responses[0].response);

    /// The duplicate Create sub-op must have failed, taking the whole Multi with it.
    ASSERT_EQ(multi_response.responses.size(), 2u);
    EXPECT_NE(multi_response.responses[1]->error, Error::ZOK);

    DB::KeeperNodeStats stats;
    ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/n", &stats, /*out_data=*/nullptr));
    ASSERT_TRUE(stats.isTTL());
    EXPECT_EQ(stats.destroyTime(), original_destroy_time);

    ASSERT_TRUE(storage.nodes_storage->getUncommittedNodeSimple("/n", &stats, /*out_data=*/nullptr));
    ASSERT_TRUE(stats.isTTL());
    EXPECT_EQ(stats.destroyTime(), original_destroy_time);
}

TEST_P(CoordinationTest, TestCreate2ResponseDataLength)
{
    using namespace DB;
    using namespace Coordination;

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    int64_t zxid = 0;

    const std::string data = "hello-create2";

    auto request = std::make_shared<ZooKeeperCreateRequest>();
    request->path = "/node";
    request->data = data;
    request->include_stats = true;

    storage.preprocessRequest(request, 1, 0, ++zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto responses = storage.processRequest(request, 1, zxid);

    ASSERT_EQ(responses.size(), 1u);
    ASSERT_EQ(responses[0].response->error, Error::ZOK);
    ASSERT_EQ(responses[0].response->getOpNum(), OpNum::Create2);

    const auto & create2_response = dynamic_cast<const ZooKeeperCreate2Response &>(*responses[0].response);
    EXPECT_EQ(create2_response.zstat.dataLength, static_cast<int32_t>(data.size()));
}

TEST_P(CoordinationTest, ReadViewStableCountAndRepeatedNext)
{
    /// The KeeperNodesReadView contract: getNodeCount must return the same value before and
    /// after the iteration, and next must keep returning false after the view is exhausted
    /// (`system.keeper_storage` calls next once per block, retrying after the last one).
    this->keeper_context->setServerState(DB::KeeperContext::Phase::RUNNING);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    addNode(storage, "/a", "data_a");
    addNode(storage, "/b", "data_b");

    auto view = storage.issueReadView();
    const size_t count_before = view->getNodeCount();
    EXPECT_GT(count_before, 0u);

    size_t nodes_seen = 0;
    std::string_view path;
    std::string_view node_data;
    DB::KeeperNodeStats stats;
    while (view->next(path, node_data, stats))
        ++nodes_seen;

    EXPECT_EQ(nodes_seen, count_before);
    EXPECT_EQ(view->getNodeCount(), count_before);
    EXPECT_FALSE(view->next(path, node_data, stats));
    EXPECT_FALSE(view->next(path, node_data, stats));
}

/// The prefetch stages of `processLocalRequests` only issue hints: they cannot change a response. So this test
/// looks only for faults of the new code: a crash or a bad read (a wrong cast in `readRequestPath`, group bounds),
/// a task that is run twice or skipped (the responses differ from the ones without prefetching), and the elements
/// that are copies because of a read view. It runs the same batches with different `read_prefetch_batch_size`,
/// on the serial path and on the read pool, and compares the serialized responses with the ones for the size 1.
TEST_P(CoordinationTest, TestReadBatchPrefetchGroups)
{
    using namespace DB;
    using namespace Coordination;

    /// Only the in-memory storage prefetches. Also, the LSMT storage collects the children of a node into a new hash set
    /// for every listing, so their order can change between two runs, and its responses cannot be compared byte by byte.
    if (this->use_lsmt_storage)
        GTEST_SKIP() << "Read prefetching is implemented only for the in-memory storage";

    constexpr size_t num_children = 300;
    constexpr size_t num_new_nodes = 30;
    constexpr size_t num_kinds = 11;

    this->keeper_context->setServerState(KeeperContext::Phase::RUNNING);
    const auto storage_ptr = KeeperStorage::create(500, "", this->keeper_context);
    KeeperStorage & storage = *storage_ptr;

    int64_t zxid = 0;
    const auto write_ok = [&](const ZooKeeperRequestPtr & request)
    {
        ++zxid;
        storage.preprocessRequest(request, 1, 0, zxid, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = storage.processRequest(request, 1, zxid);
        ASSERT_EQ(responses.size(), 1u);
        EXPECT_EQ(responses[0].response->error, Error::ZOK) << request->toString(/*short_format=*/true);
    };
    /// Empty, 10 bytes or 5000 bytes, by `i % 3`.
    const auto node_data = [](size_t i) -> String
    {
        return i % 3 == 0 ? String{} : String(i % 3 == 1 ? 10 : 5000, static_cast<char>('a' + i % 26));
    };
    const auto create = [&](const String & path, const String & data, bool ephemeral)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = data;
        request->is_ephemeral = ephemeral;
        write_ok(request);
    };

    /// Every node with `i % 3 == 1` is ephemeral; the persistent nodes among `/t/n0` .. `/t/n9` have 3 children.
    create("/t", "", false);
    for (size_t i = 0; i < num_children; ++i)
    {
        create(fmt::format("/t/n{}", i), node_data(i), i % 3 == 1);
        for (size_t j = 0; j < 3 && i < 10 && i % 3 != 1; ++j)
            create(fmt::format("/t/n{}/c{}", i, j), "child", false);
    }

    /// One request for each op that the prefetching covers.
    constexpr OpNum expected_ops[num_kinds]{
        OpNum::Get, OpNum::Exists, OpNum::List, OpNum::FilteredList, OpNum::FilteredListWithStatsAndData, OpNum::SimpleList,
        OpNum::ListWithOptions, OpNum::Check, OpNum::CheckNotExists, OpNum::CheckStat, OpNum::GetACL};
    const auto make_request = [](size_t kind, const String & path) -> ZooKeeperRequestPtr
    {
        const auto with_path = [&](auto request) -> ZooKeeperRequestPtr
        {
            request->path = path;
            return request;
        };
        auto list = std::make_shared<ZooKeeperListRequest>();
        auto list_with_options = std::make_shared<ZooKeeperListWithOptionsRequest>();
        auto check = std::make_shared<ZooKeeperCheckRequest>();
        switch (kind)
        {
            case 0:
                return with_path(std::make_shared<ZooKeeperGetRequest>());
            case 1:
                return with_path(std::make_shared<ZooKeeperExistsRequest>());
            case 2:
                return with_path(list);
            case 3:
                list->list_request_type = ListRequestType::EPHEMERAL_ONLY;
                return with_path(list);
            case 4:
                list->list_request_type = ListRequestType::PERSISTENT_ONLY;
                list->with_stat = true;
                list->with_data = true;
                return with_path(list);
            case 5:
                return with_path(std::make_shared<ZooKeeperSimpleListRequest>());
            case 6:
                list_with_options->options.with_stat = true;
                list_with_options->options.with_data = true;
                return with_path(list_with_options);
            case 7:
                return with_path(check);
            case 8:
                check->not_exists = true;
                return with_path(check);
            case 9:
                check->stat_to_check = Coordination::Stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}; /// -1 means "any".
                return with_path(check);
            default:
                return with_path(std::make_shared<ZooKeeperGetACLRequest>());
        }
    };
    for (size_t kind = 0; kind < num_kinds; ++kind)
        ASSERT_EQ(make_request(kind, "/t/n0")->getOpNum(), expected_ops[kind]);

    /// A read request that is not thread-safe: the groups skip it, phase 2 of `processLocalRequests` runs it.
    const auto make_list_recursive = [](const String & path) -> ZooKeeperRequestPtr
    {
        auto request = std::make_shared<ZooKeeperListRecursiveRequest>();
        request->path = path;
        return request;
    };
    ASSERT_EQ(make_list_recursive("/t")->getOpNum(), OpNum::ListRecursive);

    /// The path of request `k`: mostly an existing node, sometimes a missing one, a node with children, a node that is
    /// created later (missing now), or the path of the previous request.
    const auto make_path = [&](size_t k)
    {
        const auto new_path = [&](size_t i)
        {
            if (i % 5 == 4)
                return fmt::format("/t/missing{}", i);
            if (i % 9 == 8)
                return fmt::format("/t/n{}", i / 9 % 4 * 3); /// `/t/n0`, `/t/n3`, `/t/n6`, `/t/n9`
            if (i % 7 == 6)
                return fmt::format("/t/new{}", i % num_new_nodes);
            return fmt::format("/t/n{}", i * 7 % num_children);
        };
        return new_path(k % 4 == 3 ? k - 1 : k);
    };

    /// A batch is built again for every run: a request keeps the state of its processing.
    ///   0: a `MultiRead` of 200 subrequests;
    ///   1: 300 top-level requests from sessions 1-4 in turn, every 13th is a `ListRecursive` (the read pool);
    ///   2: 20 top-level requests, one `ListRecursive` (the serial path: fewer than `parallel_read_min_batch`).
    constexpr size_t num_batches = 3;
    const auto make_batch = [&](size_t batch)
    {
        Coordination::XID xid = 0;
        KeeperRequestsForSessions requests;
        if (batch == 0)
        {
            auto multi = std::make_shared<ZooKeeperMultiRequest>();
            multi->operation_type = ZooKeeperMultiRequest::OperationType::Read;
            for (size_t k = 0; k < 200; ++k)
            {
                multi->requests.push_back(make_request(k % num_kinds, make_path(k)));
                multi->requests.back()->xid = ++xid;
            }
            multi->xid = ++xid;
            requests.push_back(KeeperRequestForSession{.session_id = 1, .request = multi});
            return requests;
        }
        for (size_t k = 0; k < (batch == 1 ? 300 : 20); ++k)
        {
            const bool recursive = batch == 1 ? k % 13 == 6 : k == 6;
            auto request = recursive ? make_list_recursive(k / 13 % 2 == 0 ? "/t" : "/t/n3") : make_request(k % num_kinds, make_path(k));
            request->xid = ++xid;
            requests.push_back(KeeperRequestForSession{.session_id = static_cast<int64_t>(1 + k % 4), .request = request});
        }
        return requests;
    };

    /// The parameters of the read pool are set each time: `updateSettings` takes all the hot-reloadable values of the new object.
    const auto set_settings = [&](UInt64 prefetch_batch_size, UInt64 parallel_read_threads = 4)
    {
        auto settings = std::make_shared<CoordinationSettings>();
        (*settings)[CoordinationSetting::read_prefetch_batch_size] = prefetch_batch_size;
        (*settings)[CoordinationSetting::parallel_read_threads] = parallel_read_threads;
        (*settings)[CoordinationSetting::parallel_read_chunk_size] = 16;
        (*settings)[CoordinationSetting::parallel_read_min_batch] = 128;
        this->keeper_context->updateSettings(settings);

        auto * memory_storage = dynamic_cast<KeeperMemoryStorage *>(&storage);
        ASSERT_NE(memory_storage, nullptr);
        EXPECT_EQ(
            memory_storage->nodes.getReadPrefetchBatchSize(),
            std::min<UInt64>(prefetch_batch_size, KeeperMemNodesStorage::max_read_prefetch_batch_size));
    };

    /// The responses of a batch as the server would send them. Counts their errors in `errors`, if it is given.
    const auto run_batch = [&](size_t batch, std::map<Error, size_t> * errors = nullptr)
    {
        std::vector<String> bytes;
        for (const auto & response : storage.processLocalRequests(make_batch(batch), /*check_acl=*/true))
        {
            if (errors)
                ++(*errors)[response.response->error];
            WriteBufferFromOwnString out;
            response.response->write(out, /*use_xid_64=*/false);
            bytes.push_back(out.str());
        }
        return bytes;
    };

    /// Runs `batch` with each of `prefetch_batch_sizes` and compares the responses with `reference`.
    const auto compare_with_reference = [&](
        size_t batch, const std::vector<String> & reference, const std::vector<UInt64> & prefetch_batch_sizes, UInt64 parallel_read_threads = 4)
    {
        for (const UInt64 prefetch_batch_size : prefetch_batch_sizes)
        {
            SCOPED_TRACE(fmt::format("batch {}, prefetch {}, threads {}", batch, prefetch_batch_size, parallel_read_threads));
            set_settings(prefetch_batch_size, parallel_read_threads);
            const auto result = run_batch(batch);
            ASSERT_EQ(result.size(), reference.size());
            for (size_t i = 0; i < result.size(); ++i)
                EXPECT_TRUE(result[i] == reference[i]) << "response " << i << " differs";
        }
    };

    std::array<std::vector<String>, num_batches> references;
    std::map<Error, size_t> errors;
    for (size_t batch = 0; batch < num_batches; ++batch)
    {
        set_settings(1);
        references[batch] = run_batch(batch, batch == 1 ? &errors : nullptr);
    }
    /// The comparison must not be between runs of only errors: the responses of batch 1 have both.
    EXPECT_GT(errors[Error::ZOK], 0u);
    EXPECT_GT(errors[Error::ZNONODE], 0u);
    for (size_t batch = 0; batch < num_batches; ++batch)
        ASSERT_NO_FATAL_FAILURE(compare_with_reference(batch, references[batch], {0, 3, 16, 64, 1000}));
    /// Without the read pool, `KeeperReadThreadPool::execute` runs all the tasks as one range, so the groups are not
    /// cut at chunk boundaries.
    for (size_t batch = 0; batch < 2; ++batch)
        ASSERT_NO_FATAL_FAILURE(compare_with_reference(batch, references[batch], {3, 16, 64, 1000}, /*parallel_read_threads=*/0));

    /// Change the tree while a read view is outstanding, so that the elements of the changed nodes are copies.
    auto read_view = storage.issueReadView();
    for (size_t j = 0; j < 50; ++j)
    {
        auto set = std::make_shared<ZooKeeperSetRequest>();
        set->path = fmt::format("/t/n{}", 6 * j);
        set->data = node_data(j);
        write_ok(set);
        if (j < num_new_nodes)
        {
            auto remove = std::make_shared<ZooKeeperRemoveRequest>(); /// A persistent node without children.
            remove->path = fmt::format("/t/n{}", 11 + 3 * j);
            write_ok(remove);
            create(fmt::format("/t/new{}", j), node_data(j + 1), false);
        }
    }

    for (size_t batch = 0; batch < num_batches; ++batch)
    {
        set_settings(1);
        ASSERT_NO_FATAL_FAILURE(compare_with_reference(batch, run_batch(batch), {16, 64}));
    }
    read_view.reset();
}

/// `removeCommittedNode` without an outstanding read view, which frees the key of the erased node. The set of children
/// of the parent holds a view of that key, so the name must be removed from the set before the node is erased (with
/// the other order, `removeChild` reads freed memory). Covers a set of several children and a single child.
TEST_P(CoordinationTest, TestRemoveCommittedNodeWithoutReadView)
{
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    addNode(storage, "/parent", "");
    for (size_t i = 0; i < 3; ++i)
        addNode(storage, fmt::format("/parent/child_{}", i), "data");
    addNode(storage, "/single", "");
    addNode(storage, "/single/child", "data");

    storage.nodes_storage->removeCommittedNode("/parent/child_1");
    storage.nodes_storage->removeCommittedNode("/single/child");

    auto names = storage.nodes_storage->listCommittedChildrenNames("/parent");
    std::ranges::sort(names);
    EXPECT_EQ(names, (std::vector<std::string>{"child_0", "child_2"}));
    EXPECT_TRUE(storage.nodes_storage->listCommittedChildrenNames("/single").empty());
    EXPECT_FALSE(committedNodeExists(storage, "/parent/child_1"));
    EXPECT_FALSE(committedNodeExists(storage, "/single/child"));
}

#endif

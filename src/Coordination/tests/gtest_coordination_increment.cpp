#include "config.h"

#if USE_NURAFT
#include <Coordination/tests/gtest_coordination_common.h>

#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperStorage.h>

#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <limits>
#include <optional>
#include <utility>
#include <vector>

namespace
{

using namespace Coordination;

/// The placeholders of the `Increment` requests: at least `IncrementRequest::MIN_PLACEHOLDER_SIZE` bytes long.
String getPlaceholder() { return "{the_incremented_value}"; }
String getOtherPlaceholder() { return "{other_incremented_value}"; }

using WatchEvents = std::vector<std::pair<String, Event>>;

class IncrementTestStorage
{
public:
    explicit IncrementTestStorage(const DB::KeeperContextPtr & keeper_context)
        : storage_ptr(DB::KeeperStorage::create(500, "", keeper_context))
    {
    }

    /// Preprocesses the request. It is processed by `process` with the returned zxid.
    int64_t preprocess(const ZooKeeperRequestPtr & request)
    {
        ++zxid;
        const int64_t new_zxid = zxid;
        storage_ptr->preprocessRequest(request, SESSION_ID, 0, new_zxid, /*check_acl=*/true, /*log_idx=*/0);
        return new_zxid;
    }

    /// Returns the response to the request. The watch events that the request has caused are added to `watch_events`.
    ZooKeeperResponsePtr process(const ZooKeeperRequestPtr & request, int64_t request_zxid, WatchEvents * watch_events = nullptr)
    {
        ZooKeeperResponsePtr result;
        for (const auto & response_for_session : storage_ptr->processRequest(request, SESSION_ID, request_zxid))
        {
            if (const auto * watch_response = dynamic_cast<const ZooKeeperWatchResponse *>(response_for_session.response.get()))
            {
                if (watch_events)
                    watch_events->emplace_back(watch_response->path, static_cast<Event>(watch_response->type));
            }
            else
            {
                EXPECT_EQ(result, nullptr) << "More than one response to a request";
                result = response_for_session.response;
            }
        }

        EXPECT_NE(result, nullptr) << "No response to a request";
        return result;
    }

    ZooKeeperResponsePtr execute(const ZooKeeperRequestPtr & request, WatchEvents * watch_events = nullptr)
    {
        const auto request_zxid = preprocess(request);
        return process(request, request_zxid, watch_events);
    }

    void create(const String & path, const String & data = "", const ACLs & acls = {})
    {
        const auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = data;
        request->acls = acls;
        EXPECT_EQ(execute(request)->error, Error::ZOK) << "Failed to create " << path;
    }

    /// The value of the node, or `nullopt` if the node does not exist.
    std::optional<String> get(const String & path)
    {
        const auto request = std::make_shared<ZooKeeperGetRequest>();
        request->path = path;
        const auto response = execute(request);
        if (response->error == Error::ZNONODE)
            return std::nullopt;
        EXPECT_EQ(response->error, Error::ZOK) << "Failed to get " << path;
        return dynamic_cast<const ZooKeeperGetResponse &>(*response).data;
    }

    int32_t getVersion(const String & path)
    {
        const auto request = std::make_shared<ZooKeeperGetRequest>();
        request->path = path;
        const auto response = execute(request);
        EXPECT_EQ(response->error, Error::ZOK) << "Failed to get " << path;
        return dynamic_cast<const ZooKeeperGetResponse &>(*response).stat.version;
    }

    static std::shared_ptr<ZooKeeperIncrementRequest> makeIncrement(const String & path, const String & placeholder = {}, int64_t delta = 1)
    {
        auto request = std::make_shared<ZooKeeperIncrementRequest>();
        request->path = path;
        request->placeholder = placeholder;
        request->delta = delta;
        return request;
    }

    /// The error of the request and the new value.
    std::pair<Error, int64_t> incrementBy(const String & path, int64_t delta)
    {
        const auto response = execute(makeIncrement(path, {}, delta));
        if (response->error != Error::ZOK)
            return {response->error, 0};
        return {Error::ZOK, dynamic_cast<const ZooKeeperIncrementResponse &>(*response).value};
    }

    /// The error of the request and the new value.
    std::pair<Error, int64_t> increment(const String & path, const String & placeholder = {}, WatchEvents * watch_events = nullptr)
    {
        const auto response = execute(makeIncrement(path, placeholder), watch_events);
        if (response->error != Error::ZOK)
            return {response->error, 0};
        return {Error::ZOK, dynamic_cast<const ZooKeeperIncrementResponse &>(*response).value};
    }

    /// The errors of the requests of a multi request.
    std::vector<Error> multi(const Requests & requests, std::vector<ResponsePtr> * responses = nullptr, WatchEvents * watch_events = nullptr)
    {
        const auto request = std::make_shared<ZooKeeperMultiRequest>(requests, ACLs{});
        const auto response = execute(request, watch_events);
        const auto & multi_response = dynamic_cast<const ZooKeeperMultiResponse &>(*response);

        std::vector<Error> errors;
        for (const auto & subresponse : multi_response.responses)
            errors.push_back(subresponse->error);
        if (responses)
            *responses = multi_response.responses;
        return errors;
    }

    /// Sets a watch on the node: on its data if the node exists, and on its creation if it does not.
    void watch(const String & path)
    {
        const auto request = std::make_shared<ZooKeeperExistsRequest>();
        request->path = path;
        request->has_watch = true;
        const auto error = execute(request)->error;
        EXPECT_TRUE(error == Error::ZOK || error == Error::ZNONODE) << "Failed to set a watch on " << path;
    }

    void addAuth(const String & user_and_password)
    {
        const auto request = std::make_shared<ZooKeeperAuthRequest>();
        request->scheme = "digest";
        request->data = user_and_password;
        EXPECT_EQ(execute(request)->error, Error::ZOK) << "Failed to add auth to the session";
    }

private:
    static constexpr int64_t SESSION_ID = 1;

    std::shared_ptr<DB::KeeperStorage> storage_ptr;
    int64_t zxid = 0;
};

int64_t getIncrementedValue(const ResponsePtr & response)
{
    return dynamic_cast<const IncrementResponse &>(*response).value;
}

}

TEST_P(CoordinationTest, TestIncrementRequest)
{
    IncrementTestStorage storage(this->keeper_context);
    const String placeholder = getPlaceholder();

    /// A node that does not exist is created as if its value was 0, so the first value is 1.
    ASSERT_EQ(storage.get("/counter"), std::nullopt);
    ASSERT_EQ(storage.increment("/counter"), std::pair(Error::ZOK, int64_t{1}));
    ASSERT_EQ(storage.get("/counter"), "1");
    ASSERT_EQ(storage.getVersion("/counter"), 0);

    /// Then it is incremented, as by a `Set` request.
    ASSERT_EQ(storage.increment("/counter"), std::pair(Error::ZOK, int64_t{2}));
    ASSERT_EQ(storage.increment("/counter"), std::pair(Error::ZOK, int64_t{3}));
    ASSERT_EQ(storage.get("/counter"), "3");
    ASSERT_EQ(storage.getVersion("/counter"), 2);

    /// A placeholder outside of a multi request changes nothing.
    ASSERT_EQ(storage.increment("/counter", placeholder), std::pair(Error::ZOK, int64_t{4}));
    ASSERT_EQ(storage.get("/counter"), "4");

    /// The node can be created by something else.
    storage.create("/parent");
    storage.create("/parent/existing", "41");
    ASSERT_EQ(storage.increment("/parent/existing"), std::pair(Error::ZOK, int64_t{42}));
    ASSERT_EQ(storage.get("/parent/existing"), "42");
    ASSERT_EQ(storage.increment("/parent/new"), std::pair(Error::ZOK, int64_t{1}));
    ASSERT_EQ(storage.get("/parent/new"), "1");

    storage.create("/negative", "-2");
    ASSERT_EQ(storage.increment("/negative"), std::pair(Error::ZOK, int64_t{-1}));
    ASSERT_EQ(storage.increment("/negative"), std::pair(Error::ZOK, int64_t{0}));
    ASSERT_EQ(storage.increment("/negative"), std::pair(Error::ZOK, int64_t{1}));
    ASSERT_EQ(storage.get("/negative"), "1");

    /// The new value is written without the leading zeros.
    storage.create("/leading_zeros", "0099");
    ASSERT_EQ(storage.increment("/leading_zeros"), std::pair(Error::ZOK, int64_t{100}));
    ASSERT_EQ(storage.get("/leading_zeros"), "100");

    storage.create("/big", "9223372036854775805");
    ASSERT_EQ(storage.increment("/big"), std::pair(Error::ZOK, int64_t{9223372036854775806}));
    ASSERT_EQ(storage.increment("/big"), std::pair(Error::ZOK, std::numeric_limits<int64_t>::max()));
    ASSERT_EQ(storage.get("/big"), "9223372036854775807");
}

/// The request allocates `delta` consecutive numbers: the new value is the last of them, and the first number of a new node is 1.
TEST_P(CoordinationTest, TestIncrementRequestDelta)
{
    IncrementTestStorage storage(this->keeper_context);
    const String placeholder = getPlaceholder();
    storage.create("/nodes");

    ASSERT_EQ(storage.incrementBy("/counter", 5), std::pair(Error::ZOK, int64_t{5}));
    ASSERT_EQ(storage.get("/counter"), "5");
    ASSERT_EQ(storage.incrementBy("/counter", 10), std::pair(Error::ZOK, int64_t{15}));
    ASSERT_EQ(storage.increment("/counter"), std::pair(Error::ZOK, int64_t{16}));
    ASSERT_EQ(storage.get("/counter"), "16");
    ASSERT_EQ(storage.getVersion("/counter"), 2);

    storage.create("/negative", "-10");
    ASSERT_EQ(storage.incrementBy("/negative", 4), std::pair(Error::ZOK, int64_t{-6}));

    /// The delta is at least 1.
    for (const int64_t bad_delta : {int64_t{0}, int64_t{-1}, std::numeric_limits<int64_t>::min()})
    {
        ASSERT_EQ(storage.incrementBy("/counter", bad_delta).first, Error::ZBADARGUMENTS) << "Delta " << bad_delta;
        ASSERT_EQ(storage.incrementBy("/new_counter", bad_delta).first, Error::ZBADARGUMENTS) << "Delta " << bad_delta;
        ASSERT_THROW(zkutil::makeIncrementRequest("/counter", {}, bad_delta), Coordination::Exception);
    }
    ASSERT_EQ(storage.get("/counter"), "16");
    ASSERT_EQ(storage.get("/new_counter"), std::nullopt);

    /// The new value does not exceed the maximum, and the node is not changed if it would.
    storage.create("/big", "9223372036854775800");
    ASSERT_EQ(storage.incrementBy("/big", 8).first, Error::ZBADARGUMENTS);
    ASSERT_EQ(storage.incrementBy("/big", std::numeric_limits<int64_t>::max()).first, Error::ZBADARGUMENTS);
    ASSERT_EQ(storage.get("/big"), "9223372036854775800");
    ASSERT_EQ(storage.incrementBy("/big", 7), std::pair(Error::ZOK, std::numeric_limits<int64_t>::max()));
    ASSERT_EQ(storage.incrementBy("/big", 1).first, Error::ZBADARGUMENTS);
    ASSERT_EQ(storage.get("/big"), "9223372036854775807");

    /// A new node can take the whole range at once.
    ASSERT_EQ(
        storage.incrementBy("/whole_range", std::numeric_limits<int64_t>::max()),
        std::pair(Error::ZOK, std::numeric_limits<int64_t>::max()));
    ASSERT_EQ(storage.incrementBy("/whole_range", 1).first, Error::ZBADARGUMENTS);
    ASSERT_EQ(storage.get("/whole_range"), "9223372036854775807");

    /// The requests that follow in a multi request get the new value.
    {
        std::vector<ResponsePtr> responses;
        const auto errors = storage.multi(
            {
                zkutil::makeIncrementRequest("/counter", placeholder, 100),
                zkutil::makeCreateRequest("/nodes/last-" + placeholder, placeholder, zkutil::CreateMode::Persistent),
            },
            &responses);

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK}));
        ASSERT_EQ(getIncrementedValue(responses[0]), 116);
        ASSERT_EQ(storage.get("/nodes/last-116"), "116");
    }
}

TEST_P(CoordinationTest, TestIncrementRequestErrors)
{
    IncrementTestStorage storage(this->keeper_context);

    /// The parent of the node must exist.
    ASSERT_EQ(storage.increment("/no_parent/counter").first, Error::ZNONODE);
    ASSERT_EQ(storage.get("/no_parent"), std::nullopt);

    /// The value must be a number that can be incremented, and nothing else. The node is not changed otherwise.
    const std::vector<String> bad_values{
        "", "abc", "1.5", "+1", " 1", "1 ", "1\n", "0x10", "--1", "-", "1e3", "9223372036854775807", "9223372036854775808", "99999999999999999999"};
    for (size_t i = 0; i < bad_values.size(); ++i)
    {
        const String path = "/bad_" + std::to_string(i);
        storage.create(path, bad_values[i]);
        ASSERT_EQ(storage.increment(path).first, Error::ZBADARGUMENTS) << "Value '" << bad_values[i] << "'";
        ASSERT_EQ(storage.get(path), bad_values[i]);
        ASSERT_EQ(storage.getVersion(path), 0);
    }

    /// A placeholder that is shorter than the longest value could make a request longer, and a placeholder is a short string.
    ASSERT_EQ(String(IncrementRequest::MIN_PLACEHOLDER_SIZE, 'x').size(), std::to_string(std::numeric_limits<int64_t>::min()).size());
    ASSERT_EQ(storage.increment("/counter", String(IncrementRequest::MIN_PLACEHOLDER_SIZE - 1, 'x')).first, Error::ZBADARGUMENTS);
    ASSERT_EQ(storage.increment("/counter", String(IncrementRequest::MAX_PLACEHOLDER_SIZE + 1, 'x')).first, Error::ZBADARGUMENTS);
    ASSERT_EQ(storage.get("/counter"), std::nullopt);
    ASSERT_EQ(storage.increment("/counter", String(IncrementRequest::MIN_PLACEHOLDER_SIZE, 'x')), std::pair(Error::ZOK, int64_t{1}));
    ASSERT_EQ(storage.increment("/counter", String(IncrementRequest::MAX_PLACEHOLDER_SIZE, 'x')), std::pair(Error::ZOK, int64_t{2}));
    ASSERT_THROW(zkutil::makeIncrementRequest("/counter", "{short}"), Coordination::Exception);
    ASSERT_THROW(zkutil::makeIncrementRequest("/counter", String(IncrementRequest::MAX_PLACEHOLDER_SIZE + 1, 'x')), Coordination::Exception);

    /// The nodes of Keeper itself cannot be changed.
    ASSERT_EQ(storage.increment("/keeper/counter").first, Error::ZBADARGUMENTS);
    ASSERT_EQ(storage.increment("/keeper/api_version").first, Error::ZBADARGUMENTS);

    /// A child of an ephemeral node cannot be created.
    {
        const auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/ephemeral";
        request->is_ephemeral = true;
        ASSERT_EQ(storage.execute(request)->error, Error::ZOK);
    }
    ASSERT_EQ(storage.increment("/ephemeral/counter").first, Error::ZNOCHILDRENFOREPHEMERALS);

    /// But the value of an ephemeral node can be incremented.
    {
        const auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/ephemeral_counter";
        request->data = "7";
        request->is_ephemeral = true;
        ASSERT_EQ(storage.execute(request)->error, Error::ZOK);
    }
    ASSERT_EQ(storage.increment("/ephemeral_counter"), std::pair(Error::ZOK, int64_t{8}));
}

TEST_P(CoordinationTest, TestIncrementRequestAcls)
{
    IncrementTestStorage storage(this->keeper_context);
    storage.addAuth("test_user:test_password");

    const auto acls = [](int32_t permissions) { return ACLs{{.permissions = permissions, .scheme = "auth", .id = ""}}; };

    /// The value is changed with the permission to write, whatever the value is.
    storage.create("/readable", "5", acls(ACL::Read));
    ASSERT_EQ(storage.increment("/readable").first, Error::ZNOAUTH);
    storage.create("/readable_text", "abc", acls(ACL::Read));
    ASSERT_EQ(storage.increment("/readable_text").first, Error::ZNOAUTH);
    storage.create("/writable", "5", acls(ACL::Write));
    ASSERT_EQ(storage.increment("/writable"), std::pair(Error::ZOK, int64_t{6}));

    /// The node is created with the permission to create children of its parent.
    storage.create("/parent_without_create", "", acls(ACL::Read | ACL::Write));
    ASSERT_EQ(storage.increment("/parent_without_create/counter").first, Error::ZNOAUTH);
    storage.create("/parent_with_create", "", acls(ACL::Create | ACL::Read));
    ASSERT_EQ(storage.increment("/parent_with_create/counter"), std::pair(Error::ZOK, int64_t{1}));

    /// The node is created with the ACLs of the request.
    {
        const auto request = IncrementTestStorage::makeIncrement("/parent_with_create/read_only_counter");
        request->acls = acls(ACL::Read);
        ASSERT_EQ(storage.execute(request)->error, Error::ZOK);
    }
    ASSERT_EQ(storage.get("/parent_with_create/read_only_counter"), "1");
    ASSERT_EQ(storage.increment("/parent_with_create/read_only_counter").first, Error::ZNOAUTH);
}

TEST_P(CoordinationTest, TestIncrementInMultiRequest)
{
    IncrementTestStorage storage(this->keeper_context);
    const String placeholder = getPlaceholder();
    const String other_placeholder = getOtherPlaceholder();
    storage.create("/nodes");
    storage.create("/last", "nothing");

    /// The new value is in the path and in the value of a node that is created by the same multi request, and in the value that is set.
    {
        std::vector<ResponsePtr> responses;
        const auto errors = storage.multi(
            {
                zkutil::makeIncrementRequest("/counter", placeholder),
                zkutil::makeCreateRequest("/nodes/node-" + placeholder, "the value " + placeholder + " and again " + placeholder, zkutil::CreateMode::Persistent),
                zkutil::makeSetRequest("/last", placeholder, -1),
            },
            &responses);

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK, Error::ZOK}));
        ASSERT_EQ(getIncrementedValue(responses[0]), 1);
        ASSERT_EQ(dynamic_cast<const CreateResponse &>(*responses[1]).path_created, "/nodes/node-1");
        ASSERT_EQ(storage.get("/counter"), "1");
        ASSERT_EQ(storage.get("/nodes/node-1"), "the value 1 and again 1");
        ASSERT_EQ(storage.get("/nodes/node-" + placeholder), std::nullopt);
        ASSERT_EQ(storage.get("/last"), "1");
    }

    /// The requests before the `Increment` request are not changed.
    {
        const auto errors = storage.multi({
            zkutil::makeCreateRequest("/nodes/before-" + placeholder, placeholder, zkutil::CreateMode::Persistent),
            zkutil::makeIncrementRequest("/counter", placeholder),
            zkutil::makeCreateRequest("/nodes/after-" + placeholder, placeholder, zkutil::CreateMode::Persistent),
        });

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK, Error::ZOK}));
        ASSERT_EQ(storage.get("/nodes/before-" + placeholder), placeholder);
        ASSERT_EQ(storage.get("/nodes/after-2"), "2");
    }

    /// Every `Increment` request has its own value, and the requests after it use it.
    {
        std::vector<ResponsePtr> responses;
        const auto errors = storage.multi(
            {
                zkutil::makeIncrementRequest("/counter", placeholder),
                zkutil::makeCreateRequest("/nodes/first-" + placeholder, "", zkutil::CreateMode::Persistent),
                zkutil::makeIncrementRequest("/counter", placeholder),
                zkutil::makeCreateRequest("/nodes/second-" + placeholder, "", zkutil::CreateMode::Persistent),
            },
            &responses);

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK, Error::ZOK, Error::ZOK}));
        ASSERT_EQ(getIncrementedValue(responses[0]), 3);
        ASSERT_EQ(getIncrementedValue(responses[2]), 4);
        ASSERT_EQ(storage.get("/nodes/first-3"), "");
        ASSERT_EQ(storage.get("/nodes/second-4"), "");
        ASSERT_EQ(storage.get("/counter"), "4");
    }

    /// Only the placeholder of the last `Increment` request with a placeholder is replaced.
    {
        const auto errors = storage.multi({
            zkutil::makeIncrementRequest("/counter", placeholder),
            zkutil::makeIncrementRequest("/other_counter", other_placeholder),
            zkutil::makeCreateRequest("/nodes/two-" + placeholder + "-" + other_placeholder, "", zkutil::CreateMode::Persistent),
            /// An `Increment` request without a placeholder does not change what is replaced.
            zkutil::makeIncrementRequest("/counter"),
            zkutil::makeCreateRequest("/nodes/three-" + other_placeholder, "", zkutil::CreateMode::Persistent),
        });

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK, Error::ZOK, Error::ZOK, Error::ZOK}));
        ASSERT_EQ(storage.get("/nodes/two-" + placeholder + "-1"), "");
        ASSERT_EQ(storage.get("/nodes/three-1"), "");
        ASSERT_EQ(storage.get("/counter"), "6");
        ASSERT_EQ(storage.get("/other_counter"), "1");
    }

    /// The new value is in the paths of the other requests as well: a removal, a check, another `Increment`.
    {
        storage.create("/nodes/to_remove-7", "");
        storage.create("/nodes/to_check-7", "");

        const auto errors = storage.multi({
            zkutil::makeIncrementRequest("/counter", placeholder),
            zkutil::makeRemoveRequest("/nodes/to_remove-" + placeholder, -1),
            zkutil::makeCheckRequest("/nodes/to_check-" + placeholder, -1),
            zkutil::makeCheckRequest("/nodes/absent-" + placeholder, -1, /*not_exists=*/ true),
            zkutil::makeIncrementRequest("/nodes/counter-" + placeholder),
        });

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK, Error::ZOK, Error::ZOK, Error::ZOK}));
        ASSERT_EQ(storage.get("/counter"), "7");
        ASSERT_EQ(storage.get("/nodes/to_remove-7"), std::nullopt);
        ASSERT_EQ(storage.get("/nodes/counter-7"), "1");
    }

    /// The value is not looked at again: here the value and the text after the placeholder make the placeholder once more,
    /// and it stays as it is.
    {
        storage.create("/twelve", "11");
        const String tail(IncrementRequest::MIN_PLACEHOLDER_SIZE - 2, 'x');
        const String placeholder_with_value = "12" + tail;

        const auto errors = storage.multi({
            zkutil::makeIncrementRequest("/twelve", placeholder_with_value),
            zkutil::makeCreateRequest("/nodes/again-" + placeholder_with_value + tail, placeholder_with_value + tail, zkutil::CreateMode::Persistent),
        });

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK}));
        ASSERT_EQ(storage.get("/nodes/again-" + placeholder_with_value), placeholder_with_value);
    }
}

TEST_P(CoordinationTest, TestIncrementInFailedMultiRequest)
{
    IncrementTestStorage storage(this->keeper_context);
    const String placeholder = getPlaceholder();
    storage.create("/nodes");
    ASSERT_EQ(storage.increment("/counter"), std::pair(Error::ZOK, int64_t{1}));
    storage.create("/nodes/node-2", "");

    /// The value is not allocated if a request after the `Increment` request fails.
    {
        const auto errors = storage.multi({
            zkutil::makeIncrementRequest("/counter", placeholder),
            zkutil::makeCreateRequest("/nodes/node-" + placeholder, "", zkutil::CreateMode::Persistent),
        });

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZNODEEXISTS}));
        ASSERT_EQ(storage.get("/counter"), "1");
        ASSERT_EQ(storage.getVersion("/counter"), 0);
    }

    /// The node is not created either.
    {
        const auto errors = storage.multi({
            zkutil::makeIncrementRequest("/new_counter", placeholder),
            zkutil::makeCheckRequest("/nodes/absent-" + placeholder, -1),
        });

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZNONODE}));
        ASSERT_EQ(storage.get("/new_counter"), std::nullopt);
    }

    /// A failed `Increment` request fails the multi request.
    {
        storage.create("/text", "abc");
        const auto errors = storage.multi({
            zkutil::makeCreateRequest("/nodes/created_before", "", zkutil::CreateMode::Persistent),
            zkutil::makeIncrementRequest("/text", placeholder),
            zkutil::makeCreateRequest("/nodes/created_after-" + placeholder, "", zkutil::CreateMode::Persistent),
        });

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZBADARGUMENTS, Error::ZRUNTIMEINCONSISTENCY}));
        ASSERT_EQ(storage.get("/nodes/created_before"), std::nullopt);
        ASSERT_EQ(storage.get("/text"), "abc");
    }

    /// The next transaction gets the value that was not allocated.
    {
        std::vector<ResponsePtr> responses;
        const auto errors = storage.multi(
            {
                zkutil::makeIncrementRequest("/counter", placeholder),
                zkutil::makeCreateRequest("/nodes/again-" + placeholder, "", zkutil::CreateMode::Persistent),
            },
            &responses);

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK}));
        ASSERT_EQ(getIncrementedValue(responses[0]), 2);
        ASSERT_EQ(storage.get("/nodes/again-2"), "");
    }
}

/// The requests are preprocessed before the earlier ones are committed, as it happens in a batch.
TEST_P(CoordinationTest, TestIncrementUncommitted)
{
    IncrementTestStorage storage(this->keeper_context);
    const String placeholder = getPlaceholder();
    storage.create("/nodes");

    std::vector<ZooKeeperRequestPtr> requests;
    std::vector<int64_t> zxids;
    for (size_t i = 0; i < 5; ++i)
    {
        requests.push_back(std::make_shared<ZooKeeperMultiRequest>(
            Requests{
                zkutil::makeIncrementRequest("/counter", placeholder),
                zkutil::makeCreateRequest("/nodes/node-" + placeholder, placeholder, zkutil::CreateMode::Persistent),
            },
            ACLs{}));
        zxids.push_back(storage.preprocess(requests.back()));
    }

    /// A standalone request sees the values of the multi requests before it.
    requests.push_back(IncrementTestStorage::makeIncrement("/counter"));
    zxids.push_back(storage.preprocess(requests.back()));

    for (size_t i = 0; i < 5; ++i)
    {
        const auto response = storage.process(requests[i], zxids[i]);
        const auto & multi_response = dynamic_cast<const ZooKeeperMultiResponse &>(*response);
        ASSERT_EQ(multi_response.responses.size(), 2);
        ASSERT_EQ(multi_response.responses[0]->error, Error::ZOK);
        ASSERT_EQ(multi_response.responses[1]->error, Error::ZOK);
        ASSERT_EQ(getIncrementedValue(multi_response.responses[0]), static_cast<int64_t>(i + 1));
        ASSERT_EQ(dynamic_cast<const CreateResponse &>(*multi_response.responses[1]).path_created, "/nodes/node-" + std::to_string(i + 1));
    }

    const auto response = storage.process(requests[5], zxids[5]);
    ASSERT_EQ(response->error, Error::ZOK);
    ASSERT_EQ(dynamic_cast<const ZooKeeperIncrementResponse &>(*response).value, 6);

    for (size_t i = 1; i <= 5; ++i)
        ASSERT_EQ(storage.get("/nodes/node-" + std::to_string(i)), std::to_string(i));
    ASSERT_EQ(storage.get("/counter"), "6");
}

/// A value with many occurrences of the placeholder is replaced in one pass, in all the three walks of a multi request:
/// when it is preprocessed, when it is committed, and when its watches are processed.
TEST_P(CoordinationTest, TestIncrementManyPlaceholders)
{
    IncrementTestStorage storage(this->keeper_context);
    const String placeholder = getPlaceholder();
    storage.create("/nodes");
    storage.create("/nodes/to_set", "");
    storage.watch("/nodes/to_set");

    constexpr size_t occurrences = 200000;
    String data;
    data.reserve(occurrences * (placeholder.size() + 1));
    for (size_t i = 0; i < occurrences; ++i)
    {
        data += placeholder;
        data += ',';
    }

    WatchEvents events;
    const auto errors = storage.multi(
        {
            zkutil::makeIncrementRequest("/counter", placeholder, 12345),
            zkutil::makeCreateRequest("/nodes/created", data, zkutil::CreateMode::Persistent),
            zkutil::makeSetRequest("/nodes/to_set", data, -1),
        },
        nullptr,
        &events);
    ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK, Error::ZOK}));
    ASSERT_EQ(events, (WatchEvents{{"/nodes/to_set", Event::CHANGED}}));

    String expected;
    for (size_t i = 0; i < occurrences; ++i)
        expected += "12345,";
    ASSERT_EQ(storage.get("/nodes/created"), expected);
    ASSERT_EQ(storage.get("/nodes/to_set"), expected);

    /// The occurrences are taken from left to right and do not overlap, also for a placeholder that overlaps with itself.
    {
        const String repeated_placeholder(IncrementRequest::MIN_PLACEHOLDER_SIZE, 'a');
        const String text_of_placeholders(IncrementRequest::MIN_PLACEHOLDER_SIZE * 2 + 5, 'a');
        const auto errors_of_repeated = storage.multi({
            zkutil::makeIncrementRequest("/counter", repeated_placeholder),
            zkutil::makeCreateRequest("/nodes/repeated", "b" + text_of_placeholders + "b" + repeated_placeholder, zkutil::CreateMode::Persistent),
        });
        ASSERT_EQ(errors_of_repeated, (std::vector<Error>{Error::ZOK, Error::ZOK}));
        ASSERT_EQ(storage.get("/nodes/repeated"), "b1234612346aaaaab12346");
    }

    /// A placeholder that begins with its own end: the search continues from the right place after a mismatch.
    {
        const String periodic_placeholder = "abababababababababac";
        ASSERT_EQ(periodic_placeholder.size(), IncrementRequest::MIN_PLACEHOLDER_SIZE);
        const auto errors_of_periodic = storage.multi({
            zkutil::makeIncrementRequest("/counter", periodic_placeholder),
            zkutil::makeCreateRequest("/nodes/periodic", "abab" + periodic_placeholder + "ababababababababab" + periodic_placeholder, zkutil::CreateMode::Persistent),
        });
        ASSERT_EQ(errors_of_periodic, (std::vector<Error>{Error::ZOK, Error::ZOK}));
        ASSERT_EQ(storage.get("/nodes/periodic"), "abab12347ababababababababab12347");
    }
}

/// The request creates the node if the node does not exist, so it is refused as `Create` is when the memory soft limit is exceeded.
TEST(CoordinationIncrement, IsCountedAsMemoryIncrease)
{
    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(IncrementTestStorage::makeIncrement("/counter")));
    ASSERT_TRUE(DB::checkIfRequestIncreaseMem(
        std::make_shared<ZooKeeperMultiRequest>(Requests{zkutil::makeIncrementRequest("/counter")}, ACLs{})));
    ASSERT_FALSE(DB::checkIfRequestIncreaseMem(std::make_shared<ZooKeeperMultiRequest>(
        Requests{zkutil::makeRemoveRequest("/node", -1), zkutil::makeIncrementRequest("/c")}, ACLs{})));
}

TEST_P(CoordinationTest, TestIncrementWatches)
{
    IncrementTestStorage storage(this->keeper_context);
    const String placeholder = getPlaceholder();
    storage.create("/nodes");

    /// The creation of the node.
    {
        storage.watch("/counter");
        WatchEvents events;
        ASSERT_EQ(storage.increment("/counter", "", &events), std::pair(Error::ZOK, int64_t{1}));
        ASSERT_EQ(events, (WatchEvents{{"/counter", Event::CREATED}}));
    }

    /// The change of its value.
    {
        storage.watch("/counter");
        WatchEvents events;
        ASSERT_EQ(storage.increment("/counter", "", &events), std::pair(Error::ZOK, int64_t{2}));
        ASSERT_EQ(events, (WatchEvents{{"/counter", Event::CHANGED}}));
    }

    /// The nodes that the other requests of a multi request change, with the new value in their paths.
    {
        storage.create("/nodes/to_set-3", "");
        storage.create("/nodes/to_remove-3", "");
        storage.watch("/counter");
        storage.watch("/nodes/to_set-3");
        storage.watch("/nodes/to_remove-3");
        storage.watch("/nodes/to_create-3");

        WatchEvents events;
        const auto errors = storage.multi(
            {
                zkutil::makeIncrementRequest("/counter", placeholder),
                zkutil::makeSetRequest("/nodes/to_set-" + placeholder, "new value", -1),
                zkutil::makeRemoveRequest("/nodes/to_remove-" + placeholder, -1),
                zkutil::makeCreateRequest("/nodes/to_create-" + placeholder, "", zkutil::CreateMode::Persistent),
            },
            nullptr,
            &events);

        ASSERT_EQ(errors, (std::vector<Error>{Error::ZOK, Error::ZOK, Error::ZOK, Error::ZOK}));
        ASSERT_EQ(
            events,
            (WatchEvents{
                {"/counter", Event::CHANGED},
                {"/nodes/to_set-3", Event::CHANGED},
                {"/nodes/to_remove-3", Event::DELETED},
                {"/nodes/to_create-3", Event::CREATED},
            }));
        ASSERT_EQ(storage.get("/nodes/to_set-3"), "new value");
    }
}

#endif

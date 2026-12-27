#pragma once

#include <Common/ZooKeeper/IKeeper.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/OpenTelemetryTracingContext.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/ZooKeeper/KeeperSpans.h>
#include <Common/StaticString.h>
#include <Interpreters/ZooKeeperLog.h>

#include <vector>
#include <memory>
#include <cstdint>
#include <optional>
#include <functional>

#ifndef ZOOKEEPER_IMPL
#define ZOOKEEPER_IMPL
#endif

namespace DB
{
class ReadBuffer;
class WriteBuffer;
}

namespace Coordination
{

using LogElements = std::vector<ZooKeeperLogElement>;

struct ZooKeeperResponse : virtual Response
{
    XID xid = 0;

    ZooKeeperResponse() = default;
    ZooKeeperResponse(const ZooKeeperResponse &) = default;
    virtual void readImpl(ReadBuffer &) = 0;
    virtual void writeImpl(WriteBuffer &) const = 0;
    [[nodiscard]] virtual size_t sizeImpl() const = 0;
    virtual void write(WriteBuffer & out, bool use_xid_64) const;
    [[nodiscard]] virtual OpNum getOpNum() const = 0;
    virtual void fillLogElements(LogElements & elems, size_t idx) const;
    [[nodiscard]] virtual int32_t tryGetOpNum() const { return static_cast<int32_t>(getOpNum()); }

    /// Timestamp of when the response was enqueued for sending by the keeper server
    std::chrono::steady_clock::time_point enqueue_ts = {};
};

using ZooKeeperResponsePtr = std::shared_ptr<ZooKeeperResponse>;

/// Exposed in header file for some external code.
struct ZooKeeperRequest : virtual Request
{
    XID xid = 0;
    bool has_watch = false;
    Coordination::WatchCallbackPtrOrEventPtr watch_callback;
    /// If the request was not send and the error happens, we definitely sure, that it has not been processed by the server.
    /// If the request was sent and we didn't get the response and the error happens, then we cannot be sure was it processed or not.
    bool probably_sent = false;

    bool add_root_path = true;

    bool restored_from_zookeeper_log = false;

    UInt64 thread_id = 0;
    String query_id;

    std::chrono::steady_clock::time_point create_ts = {};

    std::shared_ptr<OpenTelemetry::TracingContext> tracing_context;
    DB::ZooKeeperOpentelemetrySpans spans;

    ZooKeeperRequest() = default;
    ZooKeeperRequest(const ZooKeeperRequest &) = default;
    ZooKeeperRequest(ZooKeeperRequest &&) = default;

    [[nodiscard]] virtual OpNum getOpNum() const = 0;
    [[nodiscard]] virtual int32_t tryGetOpNum() const { return static_cast<int32_t>(getOpNum()); }

    /// Writes length, xid, op_num, then the rest.
    void write(WriteBuffer & out, bool use_xid_64, bool supports_tracing = false) const;
    // Serialized size of the framed request (xid + op_num + body), matching `write`.
    [[nodiscard]] size_t requestSize(bool use_xid_64) const;
    [[nodiscard]] std::string toString(bool short_format = false) const;

    virtual void writeImpl(WriteBuffer &) const = 0;
    [[nodiscard]] virtual size_t sizeImpl() const = 0;
    virtual void readImpl(ReadBuffer &) = 0;

    [[nodiscard]] virtual std::string toStringImpl(bool /*short_format*/) const { return ""; }

    static std::shared_ptr<ZooKeeperRequest> read(ReadBuffer & in);

    [[nodiscard]] virtual ZooKeeperResponsePtr makeResponse() const = 0;
    [[nodiscard]] virtual bool isReadRequest() const = 0;
    [[nodiscard]] virtual std::shared_ptr<ZooKeeperRequest> cloneForMulti(const ACLs & default_acls) const;

    virtual void createLogElements(LogElements & elems) const;
};

using ZooKeeperRequestPtr = std::shared_ptr<ZooKeeperRequest>;

struct ZooKeeperHeartbeatRequest final : ZooKeeperRequest
{
    [[nodiscard]] String getPath() const override { return {}; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Heartbeat; }
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }
    void readImpl(ReadBuffer &) override {}
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
};

struct ZooKeeperSyncRequest final : ZooKeeperRequest
{
    String path;
    [[nodiscard]] String getPath() const override { return path; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Sync; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }

    [[nodiscard]] size_t bytesSize() const override { return ZooKeeperRequest::bytesSize() + path.size(); }
};

struct ZooKeeperSyncResponse final : SyncResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Sync; }
};

struct ZooKeeperReconfigRequest final : ZooKeeperRequest
{
    String joining;
    String leaving;
    String new_members;
    int64_t version{}; // kazoo sends a 64bit integer in this request

    [[nodiscard]] String getPath() const override { return String(keeper_config_path); }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Reconfig; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }

    [[nodiscard]] size_t bytesSize() const override
    {
        return ZooKeeperRequest::bytesSize() + joining.size() + leaving.size() + new_members.size()
            + sizeof(version);
    }
};

struct ZooKeeperReconfigResponse final : ReconfigResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Reconfig; }
};

struct ZooKeeperHeartbeatResponse final : ZooKeeperResponse
{
    void readImpl(ReadBuffer &) override {}
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Heartbeat; }
};

struct ZooKeeperWatchResponse final : WatchResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;

    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;

    void write(WriteBuffer & out, bool use_xid_64) const override;

    [[nodiscard]] OpNum getOpNum() const override;

    void fillLogElements(LogElements & elems, size_t idx) const override;
    [[nodiscard]] int32_t tryGetOpNum() const override { return 0; }
};

struct ZooKeeperAuthRequest final : ZooKeeperRequest
{
    int32_t type = 0;   /// ignored by the server
    String scheme;
    String data;

    [[nodiscard]] String getPath() const override { return {}; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Auth; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }

    [[nodiscard]] size_t bytesSize() const override { return ZooKeeperRequest::bytesSize() + sizeof(xid) +
            sizeof(type) + scheme.size() + data.size(); }
};

struct ZooKeeperAuthResponse final : ZooKeeperResponse
{
    void readImpl(ReadBuffer &) override {}
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Auth; }

    [[nodiscard]] size_t bytesSize() const override { return ZooKeeperResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperCloseRequest final : ZooKeeperRequest
{
    [[nodiscard]] String getPath() const override { return {}; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Close; }
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }
    void readImpl(ReadBuffer &) override {}

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
};

struct ZooKeeperCloseResponse final : ZooKeeperResponse
{
    void readImpl(ReadBuffer &) override;

    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Close; }
};

/// Asks Keeper to read every whole request that is already buffered on this connection in one wake-up of its handler,
/// so the client may write several queued requests with one socket write. The client sends it only when no other
/// request is in flight. It has no body. Keeper answers it itself, without the dispatcher and without Raft.
struct ZooKeeperEnablePipelinedRequestsRequest final : ZooKeeperRequest
{
    [[nodiscard]] String getPath() const override { return {}; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::EnablePipelinedRequests; }
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }
    void readImpl(ReadBuffer &) override {}

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
};

struct ZooKeeperEnablePipelinedRequestsResponse final : ZooKeeperResponse
{
    void readImpl(ReadBuffer &) override {}
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::EnablePipelinedRequests; }
};

struct ZooKeeperCreateRequest final : public CreateRequest, ZooKeeperRequest
{
    /// used only during restore from zookeeper log
    int32_t parent_cversion = -1;

    ZooKeeperCreateRequest() = default;
    explicit ZooKeeperCreateRequest(const CreateRequest & base) : CreateRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override
    {
        if (include_ttl)
            return OpNum::CreateTTL;
        if (include_stats)
            return OpNum::Create2;
        if (is_container)
            return OpNum::CreateContainer;
        return not_exists ? OpNum::CreateIfNotExists : OpNum::Create;
    }

    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs & default_acls) const override;

    [[nodiscard]] size_t bytesSize() const override { return CreateRequest::bytesSize() + sizeof(xid) + sizeof(has_watch); }

    void createLogElements(LogElements & elems) const override;
};

struct ZooKeeperCreateResponse : CreateResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;

    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Create; }

    [[nodiscard]] size_t bytesSize() const override { return CreateResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperCreate2Response : ZooKeeperCreateResponse
{
    using ZooKeeperCreateResponse::ZooKeeperCreateResponse;
    Stat zstat;

    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Create2; }

    [[nodiscard]] size_t bytesSize() const override { return ZooKeeperCreateResponse::bytesSize() + sizeof(zstat); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperCreateIfNotExistsResponse : ZooKeeperCreateResponse
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::CreateIfNotExists; }
    using ZooKeeperCreateResponse::ZooKeeperCreateResponse;
};

struct ZooKeeperCreateTTLResponse final : ZooKeeperCreate2Response
{
    using ZooKeeperCreate2Response::ZooKeeperCreate2Response;

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::CreateTTL; }
};

struct ZooKeeperCreateContainerResponse final : ZooKeeperCreate2Response
{
    using ZooKeeperCreate2Response::ZooKeeperCreate2Response;

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::CreateContainer; }
};

struct ZooKeeperRemoveRequest final : RemoveRequest, ZooKeeperRequest
{
    ZooKeeperRemoveRequest() = default;
    explicit ZooKeeperRemoveRequest(const RemoveRequest & base) : RemoveRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return try_remove ? OpNum::TryRemove : OpNum::Remove; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperRemoveRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return RemoveRequest::bytesSize() + sizeof(xid); }

    void createLogElements(LogElements & elems) const override;
};

struct ZooKeeperRemoveResponse : RemoveResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer &) override {}
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Remove; }

    [[nodiscard]] size_t bytesSize() const override { return RemoveResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperTryRemoveResponse final : ZooKeeperRemoveResponse
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::TryRemove; }
    using ZooKeeperRemoveResponse::ZooKeeperRemoveResponse;
};

struct ZooKeeperRemoveRecursiveRequest final : RemoveRecursiveRequest, ZooKeeperRequest
{
    ZooKeeperRemoveRecursiveRequest() = default;
    explicit ZooKeeperRemoveRecursiveRequest(const RemoveRecursiveRequest & base) : RemoveRecursiveRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::RemoveRecursive; }
    void writeImpl(WriteBuffer & out) const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperRemoveRecursiveRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return RemoveRecursiveRequest::bytesSize() + sizeof(xid); }
};

struct ZooKeeperRemoveRecursiveResponse : RemoveRecursiveResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer &) override {}
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::RemoveRecursive; }

    [[nodiscard]] size_t bytesSize() const override { return RemoveRecursiveResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperExistsRequest final : ExistsRequest, ZooKeeperRequest
{
    ZooKeeperExistsRequest() = default;
    explicit ZooKeeperExistsRequest(const ExistsRequest & base) : ExistsRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Exists; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperExistsRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return ExistsRequest::bytesSize() + sizeof(xid) + sizeof(has_watch); }
};

struct ZooKeeperExistsResponse final : ExistsResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Exists; }

    [[nodiscard]] size_t bytesSize() const override { return ExistsResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperGetRequest final : GetRequest, ZooKeeperRequest
{
    ZooKeeperGetRequest() = default;
    explicit ZooKeeperGetRequest(const GetRequest & base) : GetRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Get; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperGetRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return GetRequest::bytesSize() + sizeof(xid) + sizeof(has_watch); }
};

struct ZooKeeperGetResponse final : GetResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Get; }

    [[nodiscard]] size_t bytesSize() const override { return GetResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperSetRequest final : SetRequest, ZooKeeperRequest
{
    ZooKeeperSetRequest() = default;
    explicit ZooKeeperSetRequest(const SetRequest & base) : SetRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Set; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperSetRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return SetRequest::bytesSize() + sizeof(xid); }

    void createLogElements(LogElements & elems) const override;
};

struct ZooKeeperSetResponse final : SetResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Set; }

    [[nodiscard]] size_t bytesSize() const override { return SetResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperIncrementRequest final : IncrementRequest, ZooKeeperRequest
{
    ZooKeeperIncrementRequest() = default;
    explicit ZooKeeperIncrementRequest(const IncrementRequest & base) : IncrementRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Increment; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs & default_acls) const override;

    [[nodiscard]] size_t bytesSize() const override { return IncrementRequest::bytesSize() + sizeof(xid); }
};

struct ZooKeeperIncrementResponse final : IncrementResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Increment; }

    [[nodiscard]] size_t bytesSize() const override { return IncrementResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperListRequest : ListRequest, ZooKeeperRequest
{
    ZooKeeperListRequest() = default;
    explicit ZooKeeperListRequest(const ListRequest & base) : ListRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperListRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return ListRequest::bytesSize() + sizeof(xid) + sizeof(has_watch); }
};

/// TODO: move to ZooKeeperListRequest impl.
struct ZooKeeperSimpleListRequest final : ZooKeeperListRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SimpleList; }
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperSimpleListRequest>(*this);
    }
};

struct ZooKeeperListResponse : ListResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::List; }

    [[nodiscard]] size_t bytesSize() const override { return ListResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperFilteredListWithStatsAndDataResponse final : ZooKeeperListResponse
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::FilteredListWithStatsAndData; }
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
};

struct ZooKeeperSimpleListResponse final : ZooKeeperListResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SimpleList; }

    [[nodiscard]] size_t bytesSize() const override { return ZooKeeperListResponse::bytesSize() - sizeof(stat); }
};

struct ZooKeeperCheckRequest : CheckRequest, ZooKeeperRequest
{
    ZooKeeperCheckRequest() = default;
    explicit ZooKeeperCheckRequest(const CheckRequest & base) : CheckRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperCheckRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return CheckRequest::bytesSize() + sizeof(xid) + sizeof(has_watch); }

    void createLogElements(LogElements & elems) const override;
};

struct ZooKeeperCheckResponse : CheckResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer &) override {}
    void writeImpl(WriteBuffer &) const override {}
    [[nodiscard]] size_t sizeImpl() const override { return 0; }
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Check; }

    [[nodiscard]] size_t bytesSize() const override { return CheckResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperCheckNotExistsResponse : public ZooKeeperCheckResponse
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::CheckNotExists; }
    using ZooKeeperCheckResponse::ZooKeeperCheckResponse;
};

struct ZooKeeperCheckStatResponse : public ZooKeeperCheckResponse
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::CheckStat; }
    using ZooKeeperCheckResponse::ZooKeeperCheckResponse;
};

/// This response may be received only as an element of responses in MultiResponse.
struct ZooKeeperErrorResponse final : ErrorResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Error; }

    [[nodiscard]] size_t bytesSize() const override { return ErrorResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperSetACLRequest final : SetACLRequest, ZooKeeperRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SetACL; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }

    [[nodiscard]] size_t bytesSize() const override { return SetACLRequest::bytesSize() + sizeof(xid); }
};

struct ZooKeeperSetACLResponse final : SetACLResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SetACL; }

    [[nodiscard]] size_t bytesSize() const override { return SetACLResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperGetACLRequest final : GetACLRequest, ZooKeeperRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::GetACL; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }

    [[nodiscard]] size_t bytesSize() const override { return GetACLRequest::bytesSize() + sizeof(xid); }
};

struct ZooKeeperGetACLResponse final : GetACLResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::GetACL; }

    [[nodiscard]] size_t bytesSize() const override { return GetACLResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperCheckWatchRequest : CheckWatchRequest, ZooKeeperRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::CheckWatch; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }

    [[nodiscard]] size_t bytesSize() const override { return CheckWatchRequest::bytesSize(); }
};

struct ZooKeeperCheckWatchResponse : CheckWatchResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::CheckWatch; }

    [[nodiscard]] size_t bytesSize() const override { return CheckWatchResponse::bytesSize(); }
};

struct ZooKeeperRemoveWatchRequest : RemoveWatchRequest, ZooKeeperRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::RemoveWatch; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }

    [[nodiscard]] size_t bytesSize() const override { return RemoveWatchRequest::bytesSize(); }
};

struct ZooKeeperRemoveWatchResponse : RemoveWatchResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::RemoveWatch; }

    [[nodiscard]] size_t bytesSize() const override { return RemoveWatchResponse::bytesSize(); }
};

struct ZooKeeperAddWatchRequest : AddWatchRequest, ZooKeeperRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::AddWatch; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }

    [[nodiscard]] size_t bytesSize() const override { return AddWatchRequest::bytesSize(); }
};

struct ZooKeeperAddWatchResponse : AddWatchResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::AddWatch; }

    [[nodiscard]] size_t bytesSize() const override { return AddWatchResponse::bytesSize(); }
};

struct ZooKeeperSetWatchesRequest : SetWatchesRequest, ZooKeeperRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SetWatch; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }

    [[nodiscard]] size_t bytesSize() const override { return SetWatchesRequest::bytesSize(); }
};

struct ZooKeeperSetWatchResponse : SetWatchesResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SetWatch; }

    [[nodiscard]] size_t bytesSize() const override { return SetWatchesResponse::bytesSize(); }
};

struct ZooKeeperSetWatches2Request : SetWatches2Request, ZooKeeperRequest
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SetWatch2; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }

    [[nodiscard]] size_t bytesSize() const override { return SetWatches2Request::bytesSize(); }
};

struct ZooKeeperSetWatch2Response : SetWatches2Response, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::SetWatch2; }

    [[nodiscard]] size_t bytesSize() const override { return SetWatches2Response::bytesSize(); }
};

struct ZooKeeperMultiRequest final : MultiRequest<ZooKeeperRequestPtr>, ZooKeeperRequest
{
    OpNum getOpNum() const override;
    ZooKeeperMultiRequest() = default;

    ZooKeeperMultiRequest(const Requests & generic_requests, const ACLs & default_acls);
    ZooKeeperMultiRequest(std::span<const Coordination::RequestPtr> generic_requests, const ACLs & default_acls);

    void writeImpl(WriteBuffer & out) const override;
    size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;
    void addRootPath(const String & root_path) override;

    using RequestValidator = std::function<void(const ZooKeeperRequest &)>;
    void readImpl(ReadBuffer & in, RequestValidator request_validator);
    std::string toStringImpl(bool short_format) const override;

    ZooKeeperResponsePtr makeResponse() const override;
    bool isReadRequest() const override;

    size_t bytesSize() const override { return MultiRequest::bytesSize() + sizeof(xid) + sizeof(has_watch); }

    void createLogElements(LogElements & elems) const override;

    enum class OperationType : UInt8
    {
        Read,
        Write
    };

    std::optional<OperationType> operation_type;
private:
    static std::optional<OperationType> getOperationType(OpNum op_num);
    void checkOperationType(OperationType type);
    size_t computeSizeImpl() const;

    mutable std::optional<size_t> cached_size_impl;
};

struct ZooKeeperMultiResponse : MultiResponse, ZooKeeperResponse
{
    ZooKeeperMultiResponse() = default;

    explicit ZooKeeperMultiResponse(const std::vector<ZooKeeperRequestPtr> & requests)
    {
        responses.reserve(requests.size());

        for (const auto & request : requests)
            responses.emplace_back(request->makeResponse());
    }

    explicit ZooKeeperMultiResponse(const Responses & responses_)
    {
        responses = responses_;
    }

    void readImpl(ReadBuffer & in) override;

    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;

    [[nodiscard]] size_t bytesSize() const override { return MultiResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }

    void fillLogElements(LogElements & elems, size_t idx) const override;
};

struct ZooKeeperMultiWriteResponse final : public ZooKeeperMultiResponse
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::Multi; }
    using ZooKeeperMultiResponse::ZooKeeperMultiResponse;
};

struct ZooKeeperMultiReadResponse final : public ZooKeeperMultiResponse
{
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::MultiRead; }
    using ZooKeeperMultiResponse::ZooKeeperMultiResponse;
};

/// Derive a multi transaction's aggregate error from its subresponses: on a failed multi
/// the aggregate is left ZOK and the real error is carried only in the failing subresponse
/// (with ZRUNTIMEINCONSISTENCY on the operations after it), so promote the first non-ZOK,
/// non-ZRUNTIMEINCONSISTENCY subresponse error to the aggregate. Used both when
/// deserializing a response from the wire (ZooKeeperMultiResponse::readImpl) and for a
/// response obtained in-process through KeeperOverDispatcher, which skips readImpl.
void promoteMultiResponseError(MultiResponse & response);

/// Fake internal coordination (keeper) response. Never received from client
/// and never send to client.
struct ZooKeeperSessionIDRequest final : ZooKeeperRequest
{
    int64_t internal_id{};
    int64_t session_timeout_ms{};
    /// Who requested this session
    int32_t server_id{};

    [[nodiscard]] Coordination::OpNum getOpNum() const override { return OpNum::SessionID; }
    [[nodiscard]] String getPath() const override { return {}; }
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    void readImpl(ReadBuffer & in) override;

    [[nodiscard]] Coordination::ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return false; }
};

/// Fake internal coordination (keeper) response. Never received from client
/// and never send to client.
struct ZooKeeperSessionIDResponse final : ZooKeeperResponse
{
    int64_t internal_id{};
    int64_t session_id{};
    /// Who requested this session
    int32_t server_id{};

    void readImpl(ReadBuffer & in) override;

    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;

    [[nodiscard]] Coordination::OpNum getOpNum() const override { return OpNum::SessionID; }
};

struct ZooKeeperListRecursiveRequest final : ListRecursiveRequest, ZooKeeperRequest
{
    ZooKeeperListRecursiveRequest() = default;
    explicit ZooKeeperListRecursiveRequest(const ListRecursiveRequest & base) : ListRecursiveRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::ListRecursive; }
    void writeImpl(WriteBuffer & out) const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] size_t sizeImpl() const override;

    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperListRecursiveRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return ListRecursiveRequest::bytesSize() + sizeof(xid); }
};

struct ZooKeeperListRecursiveResponse : ListRecursiveResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::ListRecursive; }

    [[nodiscard]] size_t bytesSize() const override { return ListRecursiveResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};

struct ZooKeeperListWithOptionsRequest final : ListWithOptionsRequest, ZooKeeperRequest
{
    ZooKeeperListWithOptionsRequest() = default;
    explicit ZooKeeperListWithOptionsRequest(const ListWithOptionsRequest & base) : ListWithOptionsRequest(base) {}

    [[nodiscard]] OpNum getOpNum() const override { return OpNum::ListWithOptions; }
    void writeImpl(WriteBuffer & out) const override;
    void readImpl(ReadBuffer & in) override;
    [[nodiscard]] std::string toStringImpl(bool short_format) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] ZooKeeperResponsePtr makeResponse() const override;
    [[nodiscard]] bool isReadRequest() const override { return true; }
    [[nodiscard]] ZooKeeperRequestPtr cloneForMulti(const ACLs &) const override
    {
        return std::make_shared<ZooKeeperListWithOptionsRequest>(*this);
    }

    [[nodiscard]] size_t bytesSize() const override { return ListWithOptionsRequest::bytesSize() + sizeof(xid) + sizeof(has_watch); }
};

struct ZooKeeperListWithOptionsResponse : ListWithOptionsResponse, ZooKeeperResponse
{
    void readImpl(ReadBuffer & in) override;
    void writeImpl(WriteBuffer & out) const override;
    [[nodiscard]] size_t sizeImpl() const override;
    [[nodiscard]] OpNum getOpNum() const override { return OpNum::ListWithOptions; }

    [[nodiscard]] size_t bytesSize() const override { return ListWithOptionsResponse::bytesSize() + sizeof(xid) + sizeof(zxid); }
};
class ZooKeeperRequestFactory final : private boost::noncopyable
{

public:
    using Creator = std::function<ZooKeeperRequestPtr()>;
    using OpNumToRequest = std::unordered_map<OpNum, Creator>;

    static ZooKeeperRequestFactory & instance();

    [[nodiscard]] ZooKeeperRequestPtr get(OpNum op_num) const;

    void registerRequest(OpNum op_num, Creator creator);

private:
    OpNumToRequest op_num_to_request;

    ZooKeeperRequestFactory();
};

enum class PathMatchResult : uint8_t
{
    NOT_MATCH,
    EXACT,
    IS_CHILD // descendant, not necessarily direct child
};

PathMatchResult matchPath(std::string_view path, std::string_view match_to);

std::string_view parentNodePath(std::string_view path);

std::string_view getBaseNodeName(std::string_view path);

/// RAII guard for setting component name in thread-local storage
class ComponentGuard
{
public:
    explicit ComponentGuard(StaticString component);
    ~ComponentGuard();

    ComponentGuard(const ComponentGuard &) = delete;
    ComponentGuard & operator=(const ComponentGuard &) = delete;
    ComponentGuard(ComponentGuard &&) = delete;
    ComponentGuard & operator=(ComponentGuard &&) = delete;

private:
    StaticString previous_component;
};

/// Sets component name (must be a compile-time string literal) and returns RAII guard
[[nodiscard]] inline ComponentGuard setCurrentComponent(StaticString component)
{
    return ComponentGuard(component);
}

StaticString getCurrentComponent();

}

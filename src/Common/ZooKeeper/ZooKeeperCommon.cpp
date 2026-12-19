#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperIO.h>
#include <Common/Stopwatch.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <base/defines.h>
#include <fmt/format.h>
#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Common/Silk/FiberScheduler.h>
#include <Interpreters/Context_fwd.h>
#include <limits>

namespace Coordination
{

using namespace DB;

void ZooKeeperResponse::write(WriteBuffer & out, bool use_xid_64) const
{
    size_t response_size = 0;
    if (use_xid_64)
        response_size += sizeof(int64_t);
    else
        response_size += sizeof(int32_t);

    response_size += Coordination::size(zxid) + Coordination::size(error);
    if (error == Error::ZOK)
        response_size += sizeImpl();

    Coordination::write(static_cast<int32_t>(response_size), out);
    if (use_xid_64)
        Coordination::write(xid, out);
    else
        Coordination::write(static_cast<int32_t>(xid), out);
    Coordination::write(zxid, out);
    Coordination::write(error, out);
    if (error == Error::ZOK)
        writeImpl(out);
}

std::string ZooKeeperRequest::toString(bool short_format) const
{
    return fmt::format(
        "XID = {}\n"
        "OpNum = {}\n"
        "Additional info:\n{}",
        xid,
        getOpNum(),
        toStringImpl(short_format));
}

size_t ZooKeeperRequest::requestSize(bool use_xid_64) const
{
    return (use_xid_64 ? sizeof(int64_t) : sizeof(int32_t)) + Coordination::size(getOpNum()) + sizeImpl();
}

void ZooKeeperRequest::write(WriteBuffer & out, bool use_xid_64, bool supports_tracing) const
{
    size_t request_size = requestSize(use_xid_64);
    /// Last stand: the length prefix is serialized as int32, so the request must fit into it.
    if (request_size > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
        throw Exception(Error::ZBADARGUMENTS,
            "Request size {} does not fit into the int32 length prefix, request: {}",
            request_size, toString(true));
    Coordination::write(static_cast<int32_t>(request_size), out);
    if (use_xid_64)
        Coordination::write(static_cast<int64_t>(xid), out);
    else
        Coordination::write(static_cast<int32_t>(xid), out);
    Coordination::write(getOpNum(), out);
    writeImpl(out);

    if (supports_tracing)
    {
        const uint8_t has_tracing_context = tracing_context != nullptr;
        Coordination::write(has_tracing_context, out);
        if (has_tracing_context)
        {
            tracing_context->serialize(out);
        }
    }
}

void ZooKeeperSyncRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
}

size_t ZooKeeperSyncRequest::sizeImpl() const
{
    return Coordination::size(path);
}

void ZooKeeperSyncRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
}

std::string ZooKeeperSyncRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format("path = {}", path);
}

void ZooKeeperSyncResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
}

void ZooKeeperSyncResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
}

size_t ZooKeeperSyncResponse::sizeImpl() const
{
    return Coordination::size(path);
}

void ZooKeeperReconfigRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(joining, out);
    Coordination::write(leaving, out);
    Coordination::write(new_members, out);
    Coordination::write(version, out);
}

size_t ZooKeeperReconfigRequest::sizeImpl() const
{
    return Coordination::size(joining) + Coordination::size(leaving) + Coordination::size(new_members) + Coordination::size(version);
}

void ZooKeeperReconfigRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(joining, in);
    Coordination::read(leaving, in);
    Coordination::read(new_members, in);
    Coordination::read(version, in);
}

std::string ZooKeeperReconfigRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "joining = {}\nleaving = {}\nnew_members = {}\nversion = {}",
        joining, leaving, new_members, version);
}

void ZooKeeperReconfigResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(value, in);
    Coordination::read(stat, in);
}

void ZooKeeperReconfigResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(value, out);
    Coordination::write(stat, out);
}

size_t ZooKeeperReconfigResponse::sizeImpl() const
{
    return Coordination::size(value) + Coordination::size(stat);
}

void ZooKeeperWatchResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(type, in);
    Coordination::read(state, in);
    Coordination::read(path, in);
}

void ZooKeeperWatchResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(type, out);
    Coordination::write(state, out);
    Coordination::write(path, out);
}

size_t ZooKeeperWatchResponse::sizeImpl() const
{
    return Coordination::size(type) + Coordination::size(state) + Coordination::size(path);
}

void ZooKeeperWatchResponse::write(WriteBuffer & out, bool use_xid_64) const
{
    if (error == Error::ZOK)
        ZooKeeperResponse::write(out, use_xid_64);
    /// skip bad responses for watches
}

void ZooKeeperAuthRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(type, out);
    Coordination::write(scheme, out);
    Coordination::write(data, out);
}

size_t ZooKeeperAuthRequest::sizeImpl() const
{
    return Coordination::size(type) + Coordination::size(scheme) + Coordination::size(data);
}

void ZooKeeperAuthRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(type, in);
    Coordination::read(scheme, in);
    Coordination::read(data, in);
}

std::string ZooKeeperAuthRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "type = {}\n"
        "scheme = {}",
        type,
        scheme);
}

enum class CreateMode
{
    PERSISTENT = 0,
    EPHEMERAL = 1,
    PERSISTENT_SEQUENTIAL = 2,
    EPHEMERAL_SEQUENTIAL = 3,
    CONTAINER = 4,
    PERSISTENT_WITH_TTL = 5,
    PERSISTENT_SEQUENTIAL_WITH_TTL = 6
};

void ZooKeeperCreateRequest::writeImpl(WriteBuffer & out) const
{
    /// See https://github.com/ClickHouse/clickhouse-private/issues/3029
    if (path.starts_with("/clickhouse/tables/") && path.contains("/parts/"))
    {
        LOG_TRACE(getLogger(__PRETTY_FUNCTION__), "Creating part at path {}", path);
    }

    Coordination::write(path, out);
    Coordination::write(data, out);
    Coordination::write(acls, out);

    CreateMode flags = CreateMode::PERSISTENT;
    if (include_ttl)
    {
        chassert(!is_ephemeral);
        flags = is_sequential ? CreateMode::PERSISTENT_SEQUENTIAL_WITH_TTL : CreateMode::PERSISTENT_WITH_TTL;
    }
    else if (is_ephemeral && is_sequential)
        flags = CreateMode::EPHEMERAL_SEQUENTIAL;
    else if (is_ephemeral)
        flags = CreateMode::EPHEMERAL;
    else if (is_sequential)
        flags = CreateMode::PERSISTENT_SEQUENTIAL;
    else if (is_container)
        flags = CreateMode::CONTAINER;
    else
        flags = CreateMode::PERSISTENT;

    Coordination::write(static_cast<Int32>(flags), out);

    if (include_ttl)
        Coordination::write(ttl, out);
}

size_t ZooKeeperCreateRequest::sizeImpl() const
{
    int32_t flags = 0;
    auto size = Coordination::size(path) + Coordination::size(data) + Coordination::size(acls) + Coordination::size(flags);
    if (include_ttl)
        size += Coordination::size(ttl);
    return size;
}

void ZooKeeperCreateRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(data, in);
    Coordination::read(acls, in);

    int32_t flags_read = 0;
    Coordination::read(flags_read, in);

    /// include_stats / include_ttl may already be set from the opnum (Create2 / CreateTTL).
    /// We must not lose include_stats when reclassifying, and we must reject combinations
    /// that disagree with the wire create-mode (e.g. Create2 carrying a TTL flag would
    /// otherwise pass feature-gating as Create2 yet create a TTL node here).
    const bool from_create_ttl_opnum = include_ttl;
    const bool from_create_container_opnum = is_container;
    is_ephemeral = false;
    is_sequential = false;
    is_container = false;
    include_ttl = false;

    /// org.apache.zookeeper.CreateMode.fromFlag — reject unknown flags rather than
    /// silently treating them as PERSISTENT.
    if (flags_read < static_cast<int32_t>(CreateMode::PERSISTENT)
        || flags_read > static_cast<int32_t>(CreateMode::PERSISTENT_SEQUENTIAL_WITH_TTL))
        throw Coordination::Exception(Coordination::Error::ZBADARGUMENTS,
            "Unknown create mode flag {}", flags_read);

    auto flags = static_cast<CreateMode>(flags_read);
    switch (flags)
    {
        case CreateMode::PERSISTENT:
            break;
        case CreateMode::EPHEMERAL:
            is_ephemeral = true;
            break;
        case CreateMode::PERSISTENT_SEQUENTIAL:
            is_sequential = true;
            break;
        case CreateMode::EPHEMERAL_SEQUENTIAL:
            is_ephemeral = true;
            is_sequential = true;
            break;
        case CreateMode::CONTAINER:
            is_container = true;
            break;
        case CreateMode::PERSISTENT_WITH_TTL:
            include_ttl = true;
            break;
        case CreateMode::PERSISTENT_SEQUENTIAL_WITH_TTL:
            include_ttl = true;
            is_sequential = true;
            break;
    }

    /// Opnum says TTL but create-mode flag says otherwise, or vice versa. Refuse both.
    if (from_create_ttl_opnum != include_ttl)
        throw Coordination::Exception(Coordination::Error::ZBADARGUMENTS,
            "CreateTTL opnum and create-mode flag disagree on TTL");

    /// Similarly expect containerness to match between opnum and flags.
    /// (Vanilla zookeeper server also accepts requests with `opnum == Create && flags == CONTAINER`,
    ///  handles them incorrectly: it silently ignores the CONTAINER flag and creates a non-container
    ///  node: https://github.com/go-zookeeper/zk/issues/165 . So let's reject such requests.)
    if (from_create_container_opnum != is_container)
        throw Coordination::Exception(Coordination::Error::ZBADARGUMENTS,
            "CreateContainer opnum and create-mode flag disagree on CONTAINER-ness");

    /// Create2 sets include_stats; that must not coexist with a TTL or CONTAINER create mode.
    if (include_stats && (include_ttl || is_container))
        throw Coordination::Exception(Coordination::Error::ZBADARGUMENTS,
            "Create2 must not carry a TTL or CONTAINER create-mode flag");

    if (include_ttl)
        Coordination::read(ttl, in);
}

std::string ZooKeeperCreateRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "path = {}\n"
        "is_ephemeral = {}\n"
        "is_sequential = {}\n"
        "is_container = {}",
        path,
        is_ephemeral,
        is_sequential,
        is_container);
}

void ZooKeeperCreateResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(path_created, in);
}

void ZooKeeperCreateResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path_created, out);
}

size_t ZooKeeperCreateResponse::sizeImpl() const
{
    return Coordination::size(path_created);
}

void ZooKeeperCreate2Response::readImpl(ReadBuffer & in)
{
    Coordination::read(path_created, in);
    Coordination::read(zstat, in);
}

void ZooKeeperCreate2Response::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path_created, out);
    Coordination::write(zstat, out);
}

size_t ZooKeeperCreate2Response::sizeImpl() const
{
    return Coordination::size(path_created) + Coordination::size(zstat);
}

void ZooKeeperRemoveRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(version, out);
}

size_t ZooKeeperRemoveRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(version);
}

std::string ZooKeeperRemoveRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "path = {}\n"
        "version = {}",
        path,
        version);
}

void ZooKeeperRemoveRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(version, in);
}

void ZooKeeperRemoveRecursiveRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(remove_nodes_limit, out);
}

void ZooKeeperRemoveRecursiveRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(remove_nodes_limit, in);
}

size_t ZooKeeperRemoveRecursiveRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(remove_nodes_limit);
}

std::string ZooKeeperRemoveRecursiveRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "path = {}\n"
        "remove_nodes_limit = {}",
        path,
        remove_nodes_limit);
}

void ZooKeeperExistsRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(has_watch, out);
}

size_t ZooKeeperExistsRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(has_watch);
}

void ZooKeeperExistsRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(has_watch, in);
}

std::string ZooKeeperExistsRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format("path = {}", path);
}

void ZooKeeperExistsResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(stat, in);
}

void ZooKeeperExistsResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(stat, out);
}

size_t ZooKeeperExistsResponse::sizeImpl() const
{
    return Coordination::size(stat);
}

void ZooKeeperGetRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(has_watch, out);
}

size_t ZooKeeperGetRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(has_watch);
}

void ZooKeeperGetRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(has_watch, in);
}

std::string ZooKeeperGetRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format("path = {}", path);
}

void ZooKeeperGetResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(data, in);
    Coordination::read(stat, in);
}

void ZooKeeperGetResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(data, out);
    Coordination::write(stat, out);
}

size_t ZooKeeperGetResponse::sizeImpl() const
{
    return Coordination::size(data) + Coordination::size(stat);
}

void ZooKeeperSetRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(data, out);
    Coordination::write(version, out);
}

size_t ZooKeeperSetRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(data) + Coordination::size(version);
}

void ZooKeeperSetRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(data, in);
    Coordination::read(version, in);
}

std::string ZooKeeperSetRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "path = {}\n"
        "version = {}",
        path,
        version);
}

void ZooKeeperSetResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(stat, in);
}

void ZooKeeperSetResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(stat, out);
}

size_t ZooKeeperSetResponse::sizeImpl() const
{
    return Coordination::size(stat);
}

OpNum ZooKeeperListRequest::getOpNum() const
{
    chassert(with_stat.has_value() == with_data.has_value());

    if (with_stat.has_value())
    {
        chassert(list_request_type.has_value());
        return OpNum::FilteredListWithStatsAndData;
    }

    if (list_request_type.has_value())
        return OpNum::FilteredList;

    return OpNum::List;
}

void ZooKeeperListRequest::writeImpl(WriteBuffer & out) const
{
    const auto op_num = getOpNum();

    Coordination::write(path, out);
    Coordination::write(has_watch, out);

    if (op_num == OpNum::FilteredList || op_num == OpNum::FilteredListWithStatsAndData)
        Coordination::write(static_cast<uint8_t>(list_request_type.value()), out);

    if (op_num == OpNum::FilteredListWithStatsAndData)
    {
        Coordination::write(with_stat.value(), out);
        Coordination::write(with_data.value(), out);
    }
}

size_t ZooKeeperListRequest::sizeImpl() const
{
    const auto op_num = getOpNum();

    size_t size = Coordination::size(path) + Coordination::size(has_watch);

    if (op_num == OpNum::FilteredList || op_num == OpNum::FilteredListWithStatsAndData)
        size += Coordination::size(static_cast<uint8_t>(list_request_type.value()));

    if (op_num == OpNum::FilteredListWithStatsAndData)
        size += Coordination::size(with_stat.value()) + Coordination::size(with_data.value());

    return size;
}

void ZooKeeperListRequest::readImpl(ReadBuffer & in)
{
    const auto op_num = getOpNum();

    Coordination::read(path, in);
    Coordination::read(has_watch, in);

    if (op_num == OpNum::FilteredList || op_num == OpNum::FilteredListWithStatsAndData)
    {
        uint8_t read_request_type{0};
        Coordination::read(read_request_type, in);
        list_request_type = static_cast<ListRequestType>(read_request_type);
    }

    if (op_num == OpNum::FilteredListWithStatsAndData)
    {
        Coordination::read(with_stat.value(), in);
        Coordination::read(with_data.value(), in);
    }
}

std::string ZooKeeperListRequest::toStringImpl(bool /*short_format*/) const
{
    const auto op_num = getOpNum();

    if (op_num == OpNum::FilteredListWithStatsAndData)
        return fmt::format(
            "path = {}\n"
            "list_request_type = {}\n"
            "with_stat = {}\n"
            "with_data = {}",
            path,
            list_request_type.value(),
            with_stat.value(),
            with_data.value());

    if (op_num == OpNum::FilteredList)
        return fmt::format(
            "path = {}\n"
            "list_request_type = {}",
            path,
            list_request_type.value());

    return fmt::format("path = {}", path);
}

void ZooKeeperListResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(names, in);
    Coordination::read(stat, in);
}

void ZooKeeperListResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(names, out);
    Coordination::write(stat, out);
}

size_t ZooKeeperListResponse::sizeImpl() const
{
    return Coordination::size(names) + Coordination::size(stat);
}

void ZooKeeperFilteredListWithStatsAndDataResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(names, in);
    Coordination::read(stat, in);
    Coordination::read(stats, in);
    Coordination::read(data, in);
}

void ZooKeeperFilteredListWithStatsAndDataResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(names, out);
    Coordination::write(stat, out);
    Coordination::write(stats, out);
    Coordination::write(data, out);
}

size_t ZooKeeperFilteredListWithStatsAndDataResponse::sizeImpl() const
{
    return Coordination::size(names) + Coordination::size(stat) + Coordination::size(stats) + Coordination::size(data);
}

void ZooKeeperSimpleListResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(names, in);
}

void ZooKeeperSimpleListResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(names, out);
}

size_t ZooKeeperSimpleListResponse::sizeImpl() const
{
    return Coordination::size(names);
}

void ZooKeeperSetACLRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(acls, out);
    Coordination::write(version, out);
}

size_t ZooKeeperSetACLRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(acls) + Coordination::size(version);
}

void ZooKeeperSetACLRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(acls, in);
    Coordination::read(version, in);
}

std::string ZooKeeperSetACLRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format("path = {}\nversion = {}", path, version);
}

void ZooKeeperSetACLResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(stat, out);
}

size_t ZooKeeperSetACLResponse::sizeImpl() const
{
    return Coordination::size(stat);
}

void ZooKeeperSetACLResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(stat, in);
}

void ZooKeeperGetACLRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
}

void ZooKeeperGetACLRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
}

size_t ZooKeeperGetACLRequest::sizeImpl() const
{
    return Coordination::size(path);
}

std::string ZooKeeperGetACLRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format("path = {}", path);
}

void ZooKeeperGetACLResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(acl, out);
    Coordination::write(stat, out);
}

size_t ZooKeeperGetACLResponse::sizeImpl() const
{
    return Coordination::size(acl) + Coordination::size(stat);
}

void ZooKeeperGetACLResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(acl, in);
    Coordination::read(stat, in);
}

void ZooKeeperCheckWatchRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);

    int32_t type_representation = 0;
    Coordination::read(type_representation, in);
    type = static_cast<CheckWatchType>(type_representation);
}

void ZooKeeperCheckWatchRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(static_cast<Int32>(type), out);
}

size_t ZooKeeperCheckWatchRequest::sizeImpl() const
{
    return sizeof(type) + Coordination::size(path);
}

std::string ZooKeeperCheckWatchRequest::toStringImpl(bool /*short_format*/) const
{
    String result = fmt::format("path: {}\n", path);
    result += fmt::format("type: {}\n", String(magic_enum::enum_name(type)));
    return result;
}

ZooKeeperResponsePtr ZooKeeperCheckWatchRequest::makeResponse() const
{
    return std::make_shared<ZooKeeperCheckWatchResponse>();
}

void ZooKeeperCheckWatchResponse::readImpl(ReadBuffer &)
{
}

void ZooKeeperCheckWatchResponse::writeImpl(WriteBuffer &) const
{
}

size_t ZooKeeperCheckWatchResponse::sizeImpl() const
{
    return 0;
}

void ZooKeeperRemoveWatchRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    int32_t type_representation = 0;
    Coordination::read(type_representation, in);
    type = static_cast<WatchType>(type_representation);
}

void ZooKeeperRemoveWatchRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(static_cast<Int32>(type), out);
}

size_t ZooKeeperRemoveWatchRequest::sizeImpl() const
{
    return sizeof(type) + Coordination::size(path);
}

std::string ZooKeeperRemoveWatchRequest::toStringImpl(bool /*short_format*/) const
{
    String result = fmt::format("path: {}\n", path);
    result += fmt::format("type: {}\n", static_cast<Int32>(type));
    return result;
}

ZooKeeperResponsePtr ZooKeeperRemoveWatchRequest::makeResponse() const
{
    return std::make_shared<ZooKeeperRemoveWatchResponse>();
}

void ZooKeeperRemoveWatchResponse::readImpl(ReadBuffer &)
{
}

void ZooKeeperRemoveWatchResponse::writeImpl(WriteBuffer &) const
{
}

size_t ZooKeeperRemoveWatchResponse::sizeImpl() const
{
    return 0;
}

void ZooKeeperAddWatchRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    int32_t mode_representation = 0;
    Coordination::read(mode_representation, in);
    mode = static_cast<AddWatchMode>(mode_representation);
}

void ZooKeeperAddWatchRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(static_cast<Int32>(mode), out);
}

size_t ZooKeeperAddWatchRequest::sizeImpl() const
{
    return sizeof(mode) + Coordination::size(path);
}

std::string ZooKeeperAddWatchRequest::toStringImpl(bool /*short_format*/) const
{
    String result = fmt::format("path: {}\n", path);
    result += fmt::format("mode: {}\n", static_cast<Int32>(mode));
    return result;
}

ZooKeeperResponsePtr ZooKeeperAddWatchRequest::makeResponse() const
{
    return std::make_shared<ZooKeeperAddWatchResponse>();
}

void ZooKeeperAddWatchResponse::readImpl(ReadBuffer & in)
{
    int32_t err = 0;
    Coordination::read(err, in);
}

void ZooKeeperAddWatchResponse::writeImpl(WriteBuffer & out) const
{
    /// The Java ZooKeeper client uses ErrorResponse as the response type for
    /// addWatch, which expects a 4-byte error code in the response body.
    /// Without it, the client gets EOFException and disconnects.
    Coordination::write(static_cast<int32_t>(error), out);
}

size_t ZooKeeperAddWatchResponse::sizeImpl() const
{
    return sizeof(int32_t);
}

void ZooKeeperSetWatchesRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(zxid, in);

    Coordination::read(data_watches, in);
    Coordination::read(exist_watches, in);
    Coordination::read(child_watches, in);
}

void ZooKeeperSetWatchesRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(zxid, out);

    Coordination::write(data_watches, out);
    Coordination::write(exist_watches, out);
    Coordination::write(child_watches, out);
}

size_t ZooKeeperSetWatchesRequest::sizeImpl() const
{
    return sizeof(zxid) + Coordination::size(data_watches) + Coordination::size(exist_watches) + Coordination::size(child_watches);
}

std::string ZooKeeperSetWatchesRequest::toStringImpl(bool /*short_format*/) const
{
    String result = fmt::format("zxid: {}\n", zxid);

    for (const auto & elem : data_watches)
        result += fmt::format("data_watch: {}\n", elem);

    for (const auto & elem : exist_watches)
        result += fmt::format("exist_watch: {}\n", elem);

    for (const auto & elem : child_watches)
        result += fmt::format("child_watch: {}\n", elem);
    return result;
}

ZooKeeperResponsePtr ZooKeeperSetWatchesRequest::makeResponse() const
{
    return std::make_shared<ZooKeeperSetWatchResponse>();
}

void ZooKeeperSetWatches2Request::readImpl(ReadBuffer & in)
{
    Coordination::read(zxid, in);

    Coordination::read(data_watches, in);
    Coordination::read(exist_watches, in);
    Coordination::read(child_watches, in);

    Coordination::read(persistent_watches, in);
    Coordination::read(persistent_recursive_watches, in);
}

void ZooKeeperSetWatches2Request::writeImpl(WriteBuffer & out) const
{
    Coordination::write(zxid, out);

    Coordination::write(data_watches, out);
    Coordination::write(exist_watches, out);
    Coordination::write(child_watches, out);

    Coordination::write(persistent_watches, out);
    Coordination::write(persistent_recursive_watches, out);
}

size_t ZooKeeperSetWatches2Request::sizeImpl() const
{
    return sizeof(zxid) + Coordination::size(data_watches) + Coordination::size(exist_watches) + Coordination::size(child_watches) + Coordination::size(persistent_watches) + Coordination::size(persistent_recursive_watches);
}

std::string ZooKeeperSetWatches2Request::toStringImpl(bool /*short_format*/) const
{
    String result = fmt::format("zxid: {}\n", zxid);

    for (const auto & elem : data_watches)
        result += fmt::format("data_watch: {}\n", elem);

    for (const auto & elem : exist_watches)
        result += fmt::format("exist_watch: {}\n", elem);

    for (const auto & elem : child_watches)
        result += fmt::format("child_watch: {}\n", elem);

    for (const auto & elem : persistent_watches)
        result += fmt::format("persistent_watches: {}\n", elem);

    for (const auto & elem : persistent_recursive_watches)
        result += fmt::format("persistent_recursive_watches: {}\n", elem);

    return result;
}

ZooKeeperResponsePtr ZooKeeperSetWatches2Request::makeResponse() const
{
    return std::make_shared<ZooKeeperSetWatch2Response>();
}

void ZooKeeperSetWatchResponse::readImpl(ReadBuffer &)
{
}

void ZooKeeperSetWatchResponse::writeImpl(WriteBuffer &) const
{
}

size_t ZooKeeperSetWatchResponse::sizeImpl() const
{
    return 0;
}

void ZooKeeperSetWatch2Response::readImpl(ReadBuffer &)
{
}

void ZooKeeperSetWatch2Response::writeImpl(WriteBuffer &) const
{
}

size_t ZooKeeperSetWatch2Response::sizeImpl() const
{
    return 0;
}

OpNum ZooKeeperCheckRequest::getOpNum() const
{
    if (not_exists)
        return OpNum::CheckNotExists;

    if (stat_to_check.has_value())
        return OpNum::CheckStat;

    return OpNum::Check;
}

void ZooKeeperCheckRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(version, out);

    if (getOpNum() == OpNum::CheckStat)
    {
        chassert(stat_to_check.has_value());
        Coordination::write(stat_to_check.value(), out);
    }
}

size_t ZooKeeperCheckRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(version) + (stat_to_check.has_value() ? Coordination::size(stat_to_check.value()) : 0);
}

void ZooKeeperCheckRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(version, in);

    if (stat_to_check)
        Coordination::read(stat_to_check.value(), in);
}

std::string ZooKeeperCheckRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format("path = {}\nversion = {}", path, version);
}

void ZooKeeperErrorResponse::readImpl(ReadBuffer & in)
{
    Coordination::Error read_error = {};
    Coordination::read(read_error, in);

    if (read_error != error)
        throw Exception(Error::ZMARSHALLINGERROR, "Error code in ErrorResponse ({}) doesn't match error code in header ({})", read_error, error);
}

void ZooKeeperErrorResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(error, out);
}

size_t ZooKeeperErrorResponse::sizeImpl() const
{
    return Coordination::size(error);
}

ZooKeeperRequestPtr ZooKeeperRequest::cloneForMulti(const ACLs &) const
{
    throw Exception::fromMessage(Error::ZBADARGUMENTS, "Illegal command as part of multi ZooKeeper request");
}

ZooKeeperRequestPtr ZooKeeperCreateRequest::cloneForMulti(const ACLs & default_acls) const
{
    auto result = std::make_shared<ZooKeeperCreateRequest>(*this);
    if (result->acls.empty())
        result->acls = default_acls;
    return result;
}

std::optional<ZooKeeperMultiRequest::OperationType> ZooKeeperMultiRequest::getOperationType(OpNum op_num)
{
    switch (op_num)
    {
        case OpNum::Create:
        case OpNum::Create2:
        case OpNum::CreateContainer:
        case OpNum::CreateTTL:
        case OpNum::CreateIfNotExists:
        case OpNum::Remove:
        case OpNum::TryRemove:
        case OpNum::RemoveRecursive:
        case OpNum::Set:
        case OpNum::Check:
        case OpNum::CheckNotExists:
        case OpNum::CheckStat:
            return OperationType::Write;

        case OpNum::Get:
        case OpNum::Exists:
        case OpNum::SimpleList:
        case OpNum::List:
        case OpNum::FilteredList:
        case OpNum::FilteredListWithStatsAndData:
        case OpNum::ListRecursive:
        case OpNum::ListWithOptions:
        case OpNum::ListWithOptionsV2:
            return OperationType::Read;

        case OpNum::Close:
        case OpNum::Error:
        case OpNum::GetACL:
        case OpNum::SetACL:
        case OpNum::Sync:
        case OpNum::Heartbeat:
        case OpNum::Multi:
        case OpNum::Reconfig:
        case OpNum::CheckWatch:
        case OpNum::RemoveWatch:
        case OpNum::MultiRead:
        case OpNum::Auth:
        case OpNum::SetWatch:
        case OpNum::SetWatch2:
        case OpNum::AddWatch:
        case OpNum::EnablePipelinedRequests:
        case OpNum::SessionID:
            return std::nullopt;
    }
}

void ZooKeeperMultiRequest::checkOperationType(OperationType type)
{
    if (operation_type.has_value() && *operation_type != type)
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "Cannot mix read and write commands in a multi ZooKeeper request");

    operation_type = type;
}

OpNum ZooKeeperMultiRequest::getOpNum() const
{
    return !operation_type.has_value() || *operation_type == OperationType::Write ? OpNum::Multi : OpNum::MultiRead;
}

ZooKeeperMultiRequest::ZooKeeperMultiRequest(const Requests & generic_requests, const ACLs & default_acls)
    : ZooKeeperMultiRequest(std::span{generic_requests}, default_acls)
{}

ZooKeeperMultiRequest::ZooKeeperMultiRequest(std::span<const Coordination::RequestPtr> generic_requests, const ACLs & default_acls)
{
    /// Convert nested Requests to ZooKeeperRequests.
    /// Note that deep copy is required to avoid modifying path in presence of chroot prefix.
    requests.reserve(generic_requests.size());

    for (const auto & generic_request : generic_requests)
    {
        const auto * zk_request = dynamic_cast<const ZooKeeperRequest *>(generic_request.get());
        if (!zk_request)
            throw Exception::fromMessage(Error::ZBADARGUMENTS, "Illegal command as part of multi ZooKeeper request");

        const auto type = getOperationType(zk_request->getOpNum());
        if (!type)
            throw Exception::fromMessage(Error::ZBADARGUMENTS, "Illegal command as part of multi ZooKeeper request");

        checkOperationType(*type);
        requests.push_back(zk_request->cloneForMulti(default_acls));
    }
}

void ZooKeeperMultiRequest::writeImpl(WriteBuffer & out) const
{
    for (const auto & request : requests)
    {
        const auto & zk_request = dynamic_cast<const ZooKeeperRequest &>(*request);

        bool done = false;
        int32_t error = -1;

        Coordination::write(zk_request.getOpNum(), out);
        Coordination::write(done, out);
        Coordination::write(error, out);

        zk_request.writeImpl(out);
    }

    OpNum op_num = OpNum::Error;
    bool done = true;
    int32_t error = -1;

    Coordination::write(op_num, out);
    Coordination::write(done, out);
    Coordination::write(error, out);
}

void ZooKeeperMultiRequest::addRootPath(const String & root_path)
{
    cached_size_impl.reset();
    MultiRequest<ZooKeeperRequestPtr>::addRootPath(root_path);
}

size_t ZooKeeperMultiRequest::sizeImpl() const
{
    if (cached_size_impl)
    {
        chassert(*cached_size_impl == computeSizeImpl());
        return *cached_size_impl;
    }
    cached_size_impl = computeSizeImpl();
    return *cached_size_impl;
}

size_t ZooKeeperMultiRequest::computeSizeImpl() const
{
    size_t total_size = 0;
    for (const auto & zk_request : requests)
    {
        bool done = false;
        int32_t error = -1;

        total_size
            += Coordination::size(zk_request->getOpNum()) + Coordination::size(done) + Coordination::size(error) + zk_request->sizeImpl();
    }

    OpNum op_num = OpNum::Error;
    bool done = true;
    int32_t error = -1;

    return total_size + Coordination::size(op_num) + Coordination::size(done) + Coordination::size(error);
}

void ZooKeeperMultiRequest::readImpl(ReadBuffer & in)
{
    readImpl(in, /*request_validator=*/{});
}

void ZooKeeperMultiRequest::readImpl(ReadBuffer & in, RequestValidator request_validator)
{
    cached_size_impl.reset();
    while (true)
    {
        OpNum op_num = {};
        bool done = false;
        int32_t error = 0;
        Coordination::read(op_num, in);
        Coordination::read(done, in);
        Coordination::read(error, in);

        if (done)
        {
            if (op_num != OpNum::Error)
                throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Unexpected op_num received at the end of results for multi transaction");
            if (error != -1)
                throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Unexpected error value received at the end of results for multi transaction");
            break;
        }

        ZooKeeperRequestPtr request = ZooKeeperRequestFactory::instance().get(op_num);
        request->readImpl(in);

        const auto type = getOperationType(request->getOpNum());
        if (!type)
            throw Exception::fromMessage(Error::ZBADARGUMENTS, "Illegal command as part of multi ZooKeeper request");

        checkOperationType(*type);

        if (request_validator)
            request_validator(*request);
        requests.push_back(request);

        if (in.eof())
            throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Not enough results received for multi transaction");
    }
}

std::string ZooKeeperMultiRequest::toStringImpl(bool short_format) const
{
    auto out = fmt::memory_buffer();
    static constexpr size_t subrequests_to_print_in_short_format = 5;
    std::span requests_to_print{requests};
    if (short_format && requests_to_print.size() > subrequests_to_print_in_short_format)
    {
        fmt::format_to(std::back_inserter(out), "Subrequests size = {}\nFirst {} requests\n", requests.size(), subrequests_to_print_in_short_format);
        requests_to_print = requests_to_print.subspan(0, subrequests_to_print_in_short_format);
    }

    for (const auto & request : requests_to_print)
    {
        const auto & zk_request = dynamic_cast<const ZooKeeperRequest &>(*request);
        fmt::format_to(std::back_inserter(out), "SubRequest\n{}\n", zk_request.toString());
    }
    return {out.data(), out.size()};
}

bool ZooKeeperMultiRequest::isReadRequest() const
{
    return getOpNum() == OpNum::MultiRead;
}

void ZooKeeperMultiResponse::readImpl(ReadBuffer & in)
{
    for (auto & response : responses)
    {
        OpNum op_num = {};
        bool done = false;
        Error op_error = {};

        Coordination::read(op_num, in);
        Coordination::read(done, in);
        Coordination::read(op_error, in);

        if (done)
            throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Not enough results received for multi transaction");

        /// op_num == -1 is special for multi transaction.
        /// For unknown reason, error code is duplicated in header and in response body.

        if (op_num == OpNum::Error)
            response = std::make_shared<ZooKeeperErrorResponse>();

        if (op_error != Error::ZOK)
            response->error = op_error;

        if (op_error == Error::ZOK || op_num == OpNum::Error)
            dynamic_cast<ZooKeeperResponse &>(*response).readImpl(in);

        response->zxid = zxid;
    }

    /// The failed-multi aggregate error is not sent on the wire; derive it from the
    /// per-operation errors just read.
    promoteMultiResponseError(*this);

    /// Footer.
    {
        OpNum op_num = {};
        bool done = false;
        int32_t error_read = 0;

        Coordination::read(op_num, in);
        Coordination::read(done, in);
        Coordination::read(error_read, in);

        if (!done)
            throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Too many results received for multi transaction");
        if (op_num != OpNum::Error)
            throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Unexpected op_num received at the end of results for multi transaction");
        if (error_read != -1)
            throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Unexpected error value received at the end of results for multi transaction");
    }
}

void promoteMultiResponseError(MultiResponse & response)
{
    if (response.error != Error::ZOK)
        return;

    /// A failed multi leaves the aggregate ZOK, with the real error on the failing operation
    /// and ZRUNTIMEINCONSISTENCY on the operations after it; promote the first real error.
    for (const auto & sub : response.responses)
    {
        if (sub->error != Error::ZOK && sub->error != Error::ZRUNTIMEINCONSISTENCY)
        {
            response.error = sub->error;
            break;
        }
    }
}

void ZooKeeperMultiResponse::writeImpl(WriteBuffer & out) const
{
    for (const auto & response : responses)
    {
        const ZooKeeperResponse & zk_response = dynamic_cast<const ZooKeeperResponse &>(*response);
        OpNum op_num = zk_response.getOpNum();
        bool done = false;
        Error op_error = zk_response.error;

        Coordination::write(op_num, out);
        Coordination::write(done, out);
        Coordination::write(op_error, out);
        if (op_error == Error::ZOK || op_num == OpNum::Error)
            zk_response.writeImpl(out);
    }

    /// Footer.
    {
        OpNum op_num = OpNum::Error;
        bool done = true;
        int32_t error_read = - 1;

        Coordination::write(op_num, out);
        Coordination::write(done, out);
        Coordination::write(error_read, out);
    }
}

size_t ZooKeeperMultiResponse::sizeImpl() const
{
    size_t total_size = 0;
    for (const auto & response : responses)
    {
        const ZooKeeperResponse & zk_response = dynamic_cast<const ZooKeeperResponse &>(*response);
        OpNum op_num = zk_response.getOpNum();
        bool done = false;
        Error op_error = zk_response.error;

        total_size += Coordination::size(op_num) + Coordination::size(done) + Coordination::size(op_error);
        if (op_error == Error::ZOK || op_num == OpNum::Error)
            total_size += zk_response.sizeImpl();
    }

    /// Footer.
    OpNum op_num = OpNum::Error;
    bool done = true;
    int32_t error_read = - 1;

    return total_size + Coordination::size(op_num) + Coordination::size(done) + Coordination::size(error_read);
}

OpNum ZooKeeperWatchResponse::getOpNum() const
{
    chassert(false);
    throw Exception::fromMessage(Error::ZRUNTIMEINCONSISTENCY, "OpNum for watch response doesn't exist");
}

void ZooKeeperCloseResponse::readImpl(ReadBuffer &)
{
    throw Exception::fromMessage(Error::ZRUNTIMEINCONSISTENCY, "Received response for close request");
}

ZooKeeperResponsePtr ZooKeeperHeartbeatRequest::makeResponse() const { return std::make_shared<ZooKeeperHeartbeatResponse>(); }
ZooKeeperResponsePtr ZooKeeperSyncRequest::makeResponse() const { return std::make_shared<ZooKeeperSyncResponse>(); }
ZooKeeperResponsePtr ZooKeeperAuthRequest::makeResponse() const { return std::make_shared<ZooKeeperAuthResponse>(); }
ZooKeeperResponsePtr ZooKeeperRemoveRecursiveRequest::makeResponse() const { return std::make_shared<ZooKeeperRemoveRecursiveResponse>(); }
ZooKeeperResponsePtr ZooKeeperExistsRequest::makeResponse() const { return std::make_shared<ZooKeeperExistsResponse>(); }
ZooKeeperResponsePtr ZooKeeperGetRequest::makeResponse() const { return std::make_shared<ZooKeeperGetResponse>(); }
ZooKeeperResponsePtr ZooKeeperSetRequest::makeResponse() const { return std::make_shared<ZooKeeperSetResponse>(); }
ZooKeeperResponsePtr ZooKeeperReconfigRequest::makeResponse() const { return std::make_shared<ZooKeeperReconfigResponse>(); }

ZooKeeperResponsePtr ZooKeeperListRequest::makeResponse() const
{
    const auto op_num = getOpNum();

    if (op_num == OpNum::FilteredListWithStatsAndData)
        return std::make_shared<ZooKeeperFilteredListWithStatsAndDataResponse>();

    return std::make_shared<ZooKeeperListResponse>();
}

ZooKeeperResponsePtr ZooKeeperSimpleListRequest::makeResponse() const
{
    return std::make_shared<ZooKeeperSimpleListResponse>();
}

ZooKeeperResponsePtr ZooKeeperRemoveRequest::makeResponse() const
{
    const auto op_num = getOpNum();

    if (op_num == OpNum::TryRemove)
        return std::make_shared<ZooKeeperTryRemoveResponse>();

    return std::make_shared<ZooKeeperRemoveResponse>();
}

ZooKeeperResponsePtr ZooKeeperCreateRequest::makeResponse() const
{
    const auto op_num = getOpNum();

    if (op_num == OpNum::CreateTTL)
        return std::make_shared<ZooKeeperCreateTTLResponse>();

    if (op_num == OpNum::CreateContainer)
        return std::make_shared<ZooKeeperCreateContainerResponse>();

    if (op_num == OpNum::Create2)
        return std::make_shared<ZooKeeperCreate2Response>();

    if (op_num == OpNum::CreateIfNotExists)
        return std::make_shared<ZooKeeperCreateIfNotExistsResponse>();

    return std::make_shared<ZooKeeperCreateResponse>();
}

ZooKeeperResponsePtr ZooKeeperCheckRequest::makeResponse() const
{
    const auto op_num = getOpNum();

    if (op_num == OpNum::CheckNotExists)
        return std::make_shared<ZooKeeperCheckNotExistsResponse>();

    if (op_num == OpNum::CheckStat)
        return std::make_shared<ZooKeeperCheckStatResponse>();

    return std::make_shared<ZooKeeperCheckResponse>();
}

ZooKeeperResponsePtr ZooKeeperMultiRequest::makeResponse() const
{
    const auto op_num = getOpNum();

    if (op_num == OpNum::MultiRead)
        return std::make_shared<ZooKeeperMultiReadResponse>(requests);

    return std::make_shared<ZooKeeperMultiWriteResponse>(requests);
}

ZooKeeperResponsePtr ZooKeeperCloseRequest::makeResponse() const { return std::make_shared<ZooKeeperCloseResponse>(); }
ZooKeeperResponsePtr ZooKeeperEnablePipelinedRequestsRequest::makeResponse() const { return std::make_shared<ZooKeeperEnablePipelinedRequestsResponse>(); }
ZooKeeperResponsePtr ZooKeeperSetACLRequest::makeResponse() const { return std::make_shared<ZooKeeperSetACLResponse>(); }
ZooKeeperResponsePtr ZooKeeperGetACLRequest::makeResponse() const { return std::make_shared<ZooKeeperGetACLResponse>(); }

void ZooKeeperSessionIDRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(internal_id, out);
    Coordination::write(session_timeout_ms, out);
    Coordination::write(server_id, out);
}

size_t ZooKeeperSessionIDRequest::sizeImpl() const
{
    return Coordination::size(internal_id) + Coordination::size(session_timeout_ms) + Coordination::size(server_id);
}

void ZooKeeperSessionIDRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(internal_id, in);
    Coordination::read(session_timeout_ms, in);
    Coordination::read(server_id, in);
}

Coordination::ZooKeeperResponsePtr ZooKeeperSessionIDRequest::makeResponse() const
{
    auto response = std::make_shared<ZooKeeperSessionIDResponse>();
    response->server_id = server_id;
    response->internal_id = internal_id;
    return std::move(response);
}

void ZooKeeperSessionIDResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(internal_id, in);
    Coordination::read(session_id, in);
    Coordination::read(server_id, in);
}

void ZooKeeperSessionIDResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(internal_id, out);
    Coordination::write(session_id, out);
    Coordination::write(server_id, out);
}

size_t ZooKeeperSessionIDResponse::sizeImpl() const
{
    return Coordination::size(internal_id) + Coordination::size(session_id) + Coordination::size(server_id);
}


void ZooKeeperRequest::createLogElements(LogElements & elems) const
{
    elems.emplace_back();
    auto & elem =  elems.back();
    elem.xid = xid;
    elem.has_watch = has_watch;
    elem.op_num = static_cast<uint32_t>(getOpNum());
    elem.path = getPath();
    elem.request_idx = static_cast<uint32_t>(elems.size() - 1);
}


void ZooKeeperCreateRequest::createLogElements(LogElements & elems) const
{
    ZooKeeperRequest::createLogElements(elems);
    auto & elem =  elems.back();
    elem.data = data;
    elem.is_ephemeral = is_ephemeral;
    elem.is_sequential = is_sequential;
}

void ZooKeeperRemoveRequest::createLogElements(LogElements & elems) const
{
    ZooKeeperRequest::createLogElements(elems);
    auto & elem =  elems.back();
    elem.version = version;
}

void ZooKeeperSetRequest::createLogElements(LogElements & elems) const
{
    ZooKeeperRequest::createLogElements(elems);
    auto & elem =  elems.back();
    elem.data = data;
    elem.version = version;
}

void ZooKeeperCheckRequest::createLogElements(LogElements & elems) const
{
    ZooKeeperRequest::createLogElements(elems);
    auto & elem =  elems.back();
    elem.version = version;
}

void ZooKeeperMultiRequest::createLogElements(LogElements & elems) const
{
    ZooKeeperRequest::createLogElements(elems);
    elems.back().requests_size = static_cast<uint32_t>(requests.size());
    for (const auto & request : requests)
    {
        auto & req = dynamic_cast<ZooKeeperRequest &>(*request);
        chassert(!req.xid || req.xid == xid);
        req.createLogElements(elems);
    }
}


void ZooKeeperResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    auto & elem =  elems[idx];
    chassert(!elem.xid || elem.xid == xid);
    elem.xid = xid;
    int32_t response_op = tryGetOpNum();

    [[maybe_unused]] const bool is_filtered_list = (elem.op_num == static_cast<int32_t>(Coordination::OpNum::FilteredList)
        && response_op == static_cast<int32_t>(Coordination::OpNum::List))
        || (elem.op_num == static_cast<int32_t>(Coordination::OpNum::FilteredListWithStatsAndData)
        && response_op == static_cast<int32_t>(Coordination::OpNum::FilteredListWithStatsAndData));
    chassert(!elem.op_num || elem.op_num == response_op || is_filtered_list || response_op < 0);
    elem.op_num = response_op;

    elem.zxid = zxid;
    elem.error = static_cast<Int32>(error);
}

void ZooKeeperWatchResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    ZooKeeperResponse::fillLogElements(elems, idx);
    auto & elem =  elems[idx];
    elem.watch_type = type;
    elem.watch_state = state;
    elem.path = path;
}

void ZooKeeperCreateResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    ZooKeeperResponse::fillLogElements(elems, idx);
    auto & elem =  elems[idx];
    elem.path_created = path_created;
}

void ZooKeeperCreate2Response::fillLogElements(LogElements & elems, size_t idx) const
{
    Coordination::ZooKeeperCreateResponse::fillLogElements(elems, idx);
    auto & elem =  elems[idx];
    elem.stat = zstat;
}

void ZooKeeperExistsResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    ZooKeeperResponse::fillLogElements(elems, idx);
    auto & elem =  elems[idx];
    elem.stat = stat;
}

void ZooKeeperGetResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    ZooKeeperResponse::fillLogElements(elems, idx);
    auto & elem =  elems[idx];
    elem.data = data;
    elem.stat = stat;
}

void ZooKeeperSetResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    ZooKeeperResponse::fillLogElements(elems, idx);
    auto & elem =  elems[idx];
    elem.stat = stat;
}

void ZooKeeperListResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    ZooKeeperResponse::fillLogElements(elems, idx);
    auto & elem =  elems[idx];
    elem.stat = stat;
    elem.children = names;
}

void ZooKeeperListRecursiveRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(path, out);
    Coordination::write(children_nodes_limit, out);
}

void ZooKeeperListRecursiveRequest::readImpl(ReadBuffer & in)
{
    Coordination::read(path, in);
    Coordination::read(children_nodes_limit, in);
}

std::string ZooKeeperListRecursiveRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "path = {}\n"
        "children_nodes_limit = {}",
        path,
        children_nodes_limit);
}

size_t ZooKeeperListRecursiveRequest::sizeImpl() const
{
    return Coordination::size(path) + Coordination::size(children_nodes_limit);
}

void ZooKeeperListRecursiveResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(children, in);
}

void ZooKeeperListRecursiveResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(children, out);
}

namespace
{

constexpr int32_t list_with_options_v1_version = 1;

bool readListWithOptionsBool(ReadBuffer & in)
{
    uint8_t value{};
    Coordination::read(value, in);
    if (value > 1)
        throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Invalid ListWithOptions Boolean value");
    return value;
}

void writeListWithOptionsFields(WriteBuffer & out, const ZooKeeperRequest & request, const ListWithOptionsRequest & body, bool write_cursor)
{
    body.options.validate();
    Coordination::write(body.path, out);
    Coordination::write(request.has_watch, out);
    Coordination::write(static_cast<uint8_t>(body.options.filter), out);
    Coordination::write(body.options.with_stat, out);
    Coordination::write(body.options.with_data, out);
    Coordination::write(body.options.recursive, out);
    Coordination::write(body.options.max_results, out);
    Coordination::write(body.options.shuffle, out);
    if (write_cursor)
        Coordination::write(String(body.options.startAfter()), out);
}

void readListWithOptionsFields(ReadBuffer & in, ZooKeeperRequest & request, ListWithOptionsRequest & body, bool read_cursor)
{
    uint8_t raw_filter{};
    Coordination::read(body.path, in);
    request.has_watch = readListWithOptionsBool(in);
    Coordination::read(raw_filter, in);
    body.options.with_stat = readListWithOptionsBool(in);
    body.options.with_data = readListWithOptionsBool(in);
    body.options.recursive = readListWithOptionsBool(in);
    Coordination::read(body.options.max_results, in);
    body.options.shuffle = readListWithOptionsBool(in);
    if (read_cursor)
    {
        String cursor;
        Coordination::read(cursor, in);
        body.options.start_after = std::move(cursor);
    }
    body.options.filter = static_cast<ListRequestType>(raw_filter);

    try
    {
        body.options.validate();
        if (body.path.empty() || body.path[0] != '/')
            throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Invalid ListWithOptions path");
    }
    catch (const Exception & e)
    {
        if (e.code == Error::ZMARSHALLINGERROR)
            throw;
        throw Exception::fromMessage(Error::ZMARSHALLINGERROR, e.message());
    }
}

size_t listWithOptionsFieldsSize(const ZooKeeperRequest & request, const ListWithOptionsRequest & body, bool include_cursor)
{
    size_t size = Coordination::size(body.path) + Coordination::size(request.has_watch)
        + Coordination::size(static_cast<uint8_t>(body.options.filter)) + Coordination::size(body.options.with_stat)
        + Coordination::size(body.options.with_data) + Coordination::size(body.options.recursive) + Coordination::size(body.options.max_results)
        + Coordination::size(body.options.shuffle);
    if (include_cursor)
        size += Coordination::size(String(body.options.startAfter()));
    return size;
}

}

void ZooKeeperListWithOptionsRequest::writeImpl(WriteBuffer & out) const
{
    Coordination::write(list_with_options_v1_version, out);
    writeListWithOptionsFields(out, *this, *this, /*write_cursor=*/ false);
}

void ZooKeeperListWithOptionsRequest::readImpl(ReadBuffer & in)
{
    int32_t raw_version{};
    Coordination::read(raw_version, in);
    if (raw_version != list_with_options_v1_version)
        throw Exception(raw_version > 0 ? Error::ZUNIMPLEMENTED : Error::ZMARSHALLINGERROR, "Unsupported ListWithOptions version {}", raw_version);

    readListWithOptionsFields(in, *this, *this, /*read_cursor=*/ false);
}

std::string ZooKeeperListWithOptionsRequest::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "path = {}\n"
        "has_watch = {}\n"
        "filter = {}\n"
        "with_stat = {}\n"
        "with_data = {}\n"
        "recursive = {}\n"
        "max_results = {}\n"
        "shuffle = {}",
        path,
        has_watch,
        static_cast<uint8_t>(options.filter),
        options.with_stat,
        options.with_data,
        options.recursive,
        options.max_results,
        options.shuffle);
}

size_t ZooKeeperListWithOptionsRequest::sizeImpl() const
{
    return Coordination::size(list_with_options_v1_version) + listWithOptionsFieldsSize(*this, *this, /*include_cursor=*/ false);
}

ZooKeeperResponsePtr ZooKeeperListWithOptionsRequest::makeResponse() const
{
    auto response = std::make_shared<ZooKeeperListWithOptionsResponse>();
    response->expected_with_stat = options.with_stat;
    response->expected_with_data = options.with_data;
    return response;
}

void ZooKeeperListWithOptionsV2Request::writeImpl(WriteBuffer & out) const
{
    writeListWithOptionsFields(out, *this, *this, /*write_cursor=*/ true);
}

void ZooKeeperListWithOptionsV2Request::readImpl(ReadBuffer & in)
{
    readListWithOptionsFields(in, *this, *this, /*read_cursor=*/ true);
}

std::string ZooKeeperListWithOptionsV2Request::toStringImpl(bool /*short_format*/) const
{
    return fmt::format(
        "path = {}\n"
        "has_watch = {}\n"
        "filter = {}\n"
        "with_stat = {}\n"
        "with_data = {}\n"
        "recursive = {}\n"
        "max_results = {}\n"
        "shuffle = {}\n"
        "start_after = {}",
        path,
        has_watch,
        static_cast<uint8_t>(options.filter),
        options.with_stat,
        options.with_data,
        options.recursive,
        options.max_results,
        options.shuffle,
        options.startAfter());
}

size_t ZooKeeperListWithOptionsV2Request::sizeImpl() const
{
    return listWithOptionsFieldsSize(*this, *this, /*include_cursor=*/ true);
}

ZooKeeperResponsePtr ZooKeeperListWithOptionsV2Request::makeResponse() const
{
    auto response = std::make_shared<ZooKeeperListWithOptionsV2Response>();
    response->expected_with_stat = options.with_stat;
    response->expected_with_data = options.with_data;
    return response;
}

ZooKeeperRequestPtr makeZooKeeperListWithOptionsRequest(const String & path, const ListOptions & options)
{
    if (listWithOptionsOpNum(options) == OpNum::ListWithOptionsV2)
    {
        auto request = std::make_shared<ZooKeeperListWithOptionsV2Request>();
        request->path = path;
        request->options = options;
        return request;
    }

    auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
    request->path = path;
    request->options = options;
    return request;
}

void ZooKeeperListWithOptionsResponse::readImpl(ReadBuffer & in)
{
    Coordination::read(names, in);
    Coordination::read(stat, in);
    Coordination::read(stats, in);
    Coordination::read(data, in);
    truncated = readListWithOptionsBool(in);

    const bool valid_stats = expected_with_stat ? stats.size() == names.size() : stats.empty();
    const bool valid_data = expected_with_data ? data.size() == names.size() : data.empty();
    if (!valid_stats || !valid_data)
        throw Exception::fromMessage(Error::ZMARSHALLINGERROR, "Invalid ListWithOptions response vectors");
}

void ZooKeeperListWithOptionsResponse::writeImpl(WriteBuffer & out) const
{
    Coordination::write(names, out);
    Coordination::write(stat, out);
    Coordination::write(stats, out);
    Coordination::write(data, out);
    Coordination::write(truncated, out);
}

size_t ZooKeeperListWithOptionsResponse::sizeImpl() const
{
    return Coordination::size(names) + Coordination::size(stat) + Coordination::size(stats) + Coordination::size(data) + Coordination::size(truncated);
}

size_t ZooKeeperListRecursiveResponse::sizeImpl() const
{
    return Coordination::size(children);
}

ZooKeeperResponsePtr ZooKeeperListRecursiveRequest::makeResponse() const
{
    return std::make_shared<ZooKeeperListRecursiveResponse>();
}

void ZooKeeperMultiResponse::fillLogElements(LogElements & elems, size_t idx) const
{
    chassert(idx == 0);
    chassert(elems.size() == responses.size() + 1);
    ZooKeeperResponse::fillLogElements(elems, idx);
    for (const auto & response : responses)
    {
        auto & resp = dynamic_cast<ZooKeeperResponse &>(*response);
        chassert(!resp.xid || resp.xid == xid);
        chassert(!resp.zxid || resp.zxid == zxid);
        resp.xid = xid;
        resp.zxid = zxid;
        resp.fillLogElements(elems, ++idx);
    }
}


void ZooKeeperRequestFactory::registerRequest(OpNum op_num, Creator creator)
{
    if (!op_num_to_request.try_emplace(op_num, creator).second)
        throw Coordination::Exception(Coordination::Error::ZRUNTIMEINCONSISTENCY,
            "Request type {} already registered", op_num);
}

std::shared_ptr<ZooKeeperRequest> ZooKeeperRequest::read(ReadBuffer & in)
{
    XID xid = 0;
    OpNum op_num = {};

    Coordination::read(xid, in);
    Coordination::read(op_num, in);

    auto request = ZooKeeperRequestFactory::instance().get(op_num);
    request->xid = xid;
    request->readImpl(in);

    return request;
}

ZooKeeperRequestPtr ZooKeeperRequestFactory::get(OpNum op_num) const
{
    auto it = op_num_to_request.find(op_num);
    if (it == op_num_to_request.end())
        throw Exception(Error::ZBADARGUMENTS, "Unknown operation type {}", op_num);

    auto request = it->second();
    return request;
}

ZooKeeperRequestFactory & ZooKeeperRequestFactory::instance()
{
    static ZooKeeperRequestFactory factory;
    return factory;
}

template<OpNum num, typename RequestT>
void registerZooKeeperRequest(ZooKeeperRequestFactory & factory)
{
    factory.registerRequest(num, []
    {
        auto res = std::make_shared<RequestT>();

        if constexpr (num == OpNum::MultiRead)
            res->operation_type = ZooKeeperMultiRequest::OperationType::Read;
        else if constexpr (num == OpNum::Multi)
            res->operation_type = ZooKeeperMultiRequest::OperationType::Write;
        else if constexpr (num == OpNum::CheckNotExists || num == OpNum::CreateIfNotExists)
            res->not_exists = true;
        else if constexpr (num == OpNum::Create2)
            res->include_stats = true;
        else if constexpr (num == OpNum::CreateTTL)
            res->include_ttl = true;
        else if constexpr (num == OpNum::CreateContainer)
            res->is_container = true;
        else if constexpr (num == OpNum::CheckStat)
            res->stat_to_check.emplace();
        else if constexpr (num == OpNum::TryRemove)
            res->try_remove = true;
        else if constexpr (num == OpNum::FilteredList)
            res->list_request_type.emplace();
        else if constexpr (num == OpNum::FilteredListWithStatsAndData)
        {
            res->list_request_type.emplace();
            res->with_stat.emplace();
            res->with_data.emplace();
        }

        return res;
    });
}

ZooKeeperRequestFactory::ZooKeeperRequestFactory()
{
    registerZooKeeperRequest<OpNum::Heartbeat, ZooKeeperHeartbeatRequest>(*this);
    registerZooKeeperRequest<OpNum::Sync, ZooKeeperSyncRequest>(*this);
    registerZooKeeperRequest<OpNum::Auth, ZooKeeperAuthRequest>(*this);
    registerZooKeeperRequest<OpNum::Close, ZooKeeperCloseRequest>(*this);
    registerZooKeeperRequest<OpNum::Create, ZooKeeperCreateRequest>(*this);
    registerZooKeeperRequest<OpNum::Create2, ZooKeeperCreateRequest>(*this);
    registerZooKeeperRequest<OpNum::CreateContainer, ZooKeeperCreateRequest>(*this);
    registerZooKeeperRequest<OpNum::CreateTTL, ZooKeeperCreateRequest>(*this);
    registerZooKeeperRequest<OpNum::Remove, ZooKeeperRemoveRequest>(*this);
    registerZooKeeperRequest<OpNum::TryRemove, ZooKeeperRemoveRequest>(*this);
    registerZooKeeperRequest<OpNum::Exists, ZooKeeperExistsRequest>(*this);
    registerZooKeeperRequest<OpNum::Get, ZooKeeperGetRequest>(*this);
    registerZooKeeperRequest<OpNum::Set, ZooKeeperSetRequest>(*this);
    registerZooKeeperRequest<OpNum::SimpleList, ZooKeeperSimpleListRequest>(*this);
    registerZooKeeperRequest<OpNum::List, ZooKeeperListRequest>(*this);
    registerZooKeeperRequest<OpNum::Check, ZooKeeperCheckRequest>(*this);
    registerZooKeeperRequest<OpNum::CheckNotExists, ZooKeeperCheckRequest>(*this);
    registerZooKeeperRequest<OpNum::CheckStat, ZooKeeperCheckRequest>(*this);
    registerZooKeeperRequest<OpNum::Reconfig, ZooKeeperReconfigRequest>(*this);
    registerZooKeeperRequest<OpNum::Multi, ZooKeeperMultiRequest>(*this);
    registerZooKeeperRequest<OpNum::MultiRead, ZooKeeperMultiRequest>(*this);
    registerZooKeeperRequest<OpNum::CreateIfNotExists, ZooKeeperCreateRequest>(*this);
    registerZooKeeperRequest<OpNum::SessionID, ZooKeeperSessionIDRequest>(*this);
    registerZooKeeperRequest<OpNum::GetACL, ZooKeeperGetACLRequest>(*this);
    registerZooKeeperRequest<OpNum::SetACL, ZooKeeperSetACLRequest>(*this);
    registerZooKeeperRequest<OpNum::FilteredList, ZooKeeperListRequest>(*this);
    registerZooKeeperRequest<OpNum::FilteredListWithStatsAndData, ZooKeeperListRequest>(*this);
    registerZooKeeperRequest<OpNum::RemoveRecursive, ZooKeeperRemoveRecursiveRequest>(*this);
    registerZooKeeperRequest<OpNum::ListRecursive, ZooKeeperListRecursiveRequest>(*this);
    registerZooKeeperRequest<OpNum::ListWithOptions, ZooKeeperListWithOptionsRequest>(*this);
    registerZooKeeperRequest<OpNum::EnablePipelinedRequests, ZooKeeperEnablePipelinedRequestsRequest>(*this);
    registerZooKeeperRequest<OpNum::ListWithOptionsV2, ZooKeeperListWithOptionsV2Request>(*this);
    registerZooKeeperRequest<OpNum::AddWatch, ZooKeeperAddWatchRequest>(*this);
    registerZooKeeperRequest<OpNum::CheckWatch, ZooKeeperCheckWatchRequest>(*this);
    registerZooKeeperRequest<OpNum::RemoveWatch, ZooKeeperRemoveWatchRequest>(*this);
    registerZooKeeperRequest<OpNum::SetWatch, ZooKeeperSetWatchesRequest>(*this);
    registerZooKeeperRequest<OpNum::SetWatch2, ZooKeeperSetWatches2Request>(*this);
}

PathMatchResult matchPath(std::string_view path, std::string_view match_to)
{
    using enum PathMatchResult;

    if (path.ends_with('/'))
        path.remove_suffix(1);

    if (match_to.ends_with('/'))
        match_to.remove_suffix(1);

    auto [first_it, second_it] = std::mismatch(path.begin(), path.end(), match_to.begin(), match_to.end());

    if (second_it != match_to.end())
        return NOT_MATCH;

    if (first_it == path.end())
        return EXACT;

    return *first_it == '/' ? IS_CHILD : NOT_MATCH;
}

namespace
{
size_t findLastSlash(std::string_view path)
{
    if (path.empty())
        return std::string::npos;

    for (size_t i = path.size() - 1; i > 0; --i)
    {
        if (path[i] == '/')
            return i;
    }

    if (path[0] == '/')
        return 0;

    return std::string::npos;
}
}

std::string_view parentNodePath(std::string_view path)
{
    auto rslash_pos = findLastSlash(path);
    if (rslash_pos > 0)
        return path.substr(0, rslash_pos);
    return "/";
}

std::string_view getBaseNodeName(std::string_view path)
{
    size_t basename_start = findLastSlash(path);
    return path.substr(basename_start + 1, path.size() - basename_start - 1);
}

/// Thread-local storage for current component name
static thread_local StaticString current_component;

ComponentGuard::ComponentGuard(StaticString component)
    : previous_component(current_component)
{
    current_component = component;
}

ComponentGuard::~ComponentGuard()
{
    current_component = previous_component;
}

StaticString getCurrentComponent()
{
    return current_component;
}

}

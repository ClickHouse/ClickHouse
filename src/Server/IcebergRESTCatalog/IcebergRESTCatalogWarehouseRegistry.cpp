#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouseRegistry.h>

#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>

#include <Poco/Util/AbstractConfiguration.h>

namespace CurrentMetrics
{
    extern const Metric IcebergRESTCatalogWarehouseCacheSize;
    extern const Metric IcebergRESTCatalogWarehouseCacheEntries;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int S3_ERROR;
}

IcebergRESTCatalogWarehouseRegistry::IcebergRESTCatalogWarehouseRegistry(ContextPtr context_)
    : context(std::move(context_))
    , keeper_config(getIcebergRESTCatalogKeeperConfig(*context))
    , log(getLogger("IcebergRESTCatalogWarehouseRegistry"))
    , warehouses(
          "LRU",
          CurrentMetrics::IcebergRESTCatalogWarehouseCacheSize,
          CurrentMetrics::IcebergRESTCatalogWarehouseCacheEntries,
          MAX_CACHED_WAREHOUSES,
          MAX_CACHED_WAREHOUSES,
          CacheBase<String, Entry>::DEFAULT_SIZE_RATIO)
{
}

IcebergRESTCatalogWarehousePtr IcebergRESTCatalogWarehouseRegistry::tryGet(const String & name) const
{
    /// Guard against requests like `GET /v1/config?warehouse=`.
    if (name.empty())
        return nullptr;

    auto component_guard = Coordination::setCurrentComponent("IcebergRESTCatalogWarehouseRegistry::tryGet");
    const auto path = keeper_config.warehousePath(name);
    String data;
    Coordination::Stat stat;
    /// A plain read may lag behind a write from another catalog server.
    /// TODO: Set a watch on the node, so a cached warehouse needs no Keeper request.
    auto zookeeper = keeper_config.getZooKeeper(*context);
    zookeeper->sync(path);
    const bool exists = zookeeper->tryGet(path, data, &stat);

    if (!exists)
    {
        warehouses.remove(name);
        return nullptr;
    }

    if (const auto cached = warehouses.get(name); cached && cached->mzxid == stat.mzxid)
        return cached->warehouse;

    const auto definition = IcebergRESTCatalogWarehouseDefinition::fromKeeperData(data, path);
    /// Config can change after warehouse was created. A refused warehouse is not cached, so each request checks again.
    validateServerCredentialLocation(definition);
    auto entry = std::make_shared<Entry>(Entry{createIcebergRESTCatalogWarehouse(context, name, definition, keeper_config), stat.mzxid});
    warehouses.set(name, entry);
    LOG_INFO(log, "Added warehouse {}", name);
    return entry->warehouse;
}

std::optional<IcebergRESTCatalogWarehouseDefinition> IcebergRESTCatalogWarehouseRegistry::tryGetDefinition(const String & name) const
{
    auto component_guard = Coordination::setCurrentComponent("IcebergRESTCatalogWarehouseRegistry::tryGetDefinition");
    const auto path = keeper_config.warehousePath(name);
    String data;
    auto zookeeper = keeper_config.getZooKeeper(*context);
    zookeeper->sync(path);
    if (!zookeeper->tryGet(path, data))
        return std::nullopt;
    return IcebergRESTCatalogWarehouseDefinition::fromKeeperData(data, path);
}

std::map<String, IcebergRESTCatalogWarehouseDefinition> IcebergRESTCatalogWarehouseRegistry::list() const
{
    auto component_guard = Coordination::setCurrentComponent("IcebergRESTCatalogWarehouseRegistry::list");
    auto zookeeper = keeper_config.getZooKeeper(*context);

    zookeeper->sync(keeper_config.zookeeper_path);

    /// The parent node is created with the first warehouse.
    Strings children;
    const auto code = zookeeper->tryGetChildren(keeper_config.zookeeper_path, children);
    if (code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, keeper_config.zookeeper_path);

    std::map<String, IcebergRESTCatalogWarehouseDefinition> result;
    for (const auto & child : children)
    {
        const auto name = unescapeForFileName(child);
        const auto path = keeper_config.warehousePath(name);
        String data;
        /// A warehouse dropped after the listing is skipped.
        if (zookeeper->tryGet(path, data))
            result.emplace(name, IcebergRESTCatalogWarehouseDefinition::fromKeeperData(data, path));
    }
    return result;
}

void IcebergRESTCatalogWarehouseRegistry::checkStorageAccess(const String & name, const IcebergRESTCatalogWarehouseDefinition & definition) const
{
    try
    {
        createIcebergRESTCatalogWarehouse(context, name, definition, keeper_config)->checkStorageAccess();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::S3_ERROR)
            throw;
        /// S3 message can name role of server. Keep it in server log only.
        if (definition.credential.usesServerIdentity())
        {
            LOG_WARNING(log, "The server role cannot access the location of warehouse {}: {}", name, e.message());
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The server cannot access the location of warehouse {}. See the server log for the reason",
                name);
        }
        /// A wrong role or location is a client mistake. `BAD_ARGUMENTS` becomes a 400 response with the S3 message.
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The role cannot access the location of warehouse {}: {}", name, e.message());
    }
}

void IcebergRESTCatalogWarehouseRegistry::validateServerCredentialLocation(const IcebergRESTCatalogWarehouseDefinition & definition) const
{
    if (!definition.credential.usesServerIdentity())
        return;

    static constexpr auto section = "iceberg_rest_catalog.server_credentials_allowed_locations";
    const auto & config = context->getConfigRef();

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(section, keys);

    /// Every entry is checked, so a config mistake is reported for each request.
    bool allowed = false;
    for (const auto & key : keys)
    {
        /// Key repeats as `location`, `location[1]` and so on.
        if (key != "location" && !key.starts_with("location["))
            throw Exception(
                ErrorCodes::INVALID_CONFIG_PARAMETER, "Unknown key `{}` in `{}` in server config. Only `location` is allowed", key, section);

        const auto value = config.getString(fmt::format("{}.{}", section, key));
        /// A value without a bucket, such as `s3://`, would allow every location.
        if (!value.starts_with("s3://") || IcebergRESTCatalogS3Location::parse(value).bucket.empty())
            throw Exception(
                ErrorCodes::INVALID_CONFIG_PARAMETER, "`{}.{}` in server config must be an `s3://` location with a bucket", section, key);

        const auto location = stripTrailingSlashes(value);
        if (definition.base_location == location || definition.base_location.starts_with(location + "/"))
            allowed = true;
    }

    if (!allowed)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Credential type '{}' is allowed only for a base location inside a `location` of `{}` in server config",
            IcebergRESTCatalogWarehouseCredential::TYPE_SERVER,
            section);
}

IcebergRESTCatalogWarehouseRegistry::CreateResult
IcebergRESTCatalogWarehouseRegistry::create(const String & name, IcebergRESTCatalogWarehouseDefinition definition)
{
    auto component_guard = Coordination::setCurrentComponent("IcebergRESTCatalogWarehouseRegistry::create");
    auto zookeeper = keeper_config.getZooKeeper(*context);
    const auto path = keeper_config.warehousePath(name);
    zookeeper->createAncestors(path);

    /// Definition of an existing warehouse is not used. Its location and role are not checked.
    if (zookeeper->exists(path))
        return CreateResult::AlreadyExists;

    /// Each create bumps version of parent node. Version is read before the overlap check.
    Coordination::Stat parent_stat;
    zookeeper->sync(keeper_config.zookeeper_path);
    zookeeper->get(keeper_config.zookeeper_path, &parent_stat);

    /// Tables stay inside base location of their warehouse. Disjoint base locations keep tables of two warehouses apart.
    for (const auto & [other_name, other] : list())
        if (other_name != name && locationsOverlap(definition.base_location, other.base_location))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Base location {} overlaps base location {} of warehouse {}",
                definition.base_location,
                other.base_location,
                other_name);

    validateServerCredentialLocation(definition);
    /// Nothing is stored until the role has been assumed and the location has been read.
    checkStorageAccess(name, definition);

    definition.uuid = UUIDHelpers::generateV4();

    /// The warehouse node and its uuid subtree are created atomically, so a crash cannot leave a half-made warehouse.
    const auto root = path + "/" + toString(definition.uuid);
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(path, definition.toKeeperData(), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(root, "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(root + "/namespaces", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(root + "/tables_by_uuid", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(root + "/locations", "", zkutil::CreateMode::Persistent));
    /// Version check fails this create if another warehouse was created after the overlap check started.
    /// It goes last, so an existing warehouse name is reported first.
    ops.emplace_back(zkutil::makeSetRequest(keeper_config.zookeeper_path, "", parent_stat.version));
    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses);
    if (code == Coordination::Error::ZNODEEXISTS)
        return CreateResult::AlreadyExists;
    if (code == Coordination::Error::ZBADVERSION)
        return CreateResult::Conflict;
    zkutil::KeeperMultiException::check(code, ops, responses);

    LOG_INFO(log, "Created warehouse {} at {}", name, definition.base_location);
    return CreateResult::Created;
}

IcebergRESTCatalogWarehouseRegistry::ReplaceCredentialResult
IcebergRESTCatalogWarehouseRegistry::replaceCredential(const String & name, const IcebergRESTCatalogWarehouseCredential & credential)
{
    return updateCredential(
        name,
        {.type = credential.type,
         .role_arn = credential.role_arn,
         .external_id = credential.external_id,
         .role_session_name = credential.role_session_name});
}

IcebergRESTCatalogWarehouseRegistry::ReplaceCredentialResult
IcebergRESTCatalogWarehouseRegistry::updateCredential(const String & name, const CredentialChanges & changes)
{
    auto component_guard = Coordination::setCurrentComponent("IcebergRESTCatalogWarehouseRegistry::updateCredential");
    auto zookeeper = keeper_config.getZooKeeper(*context);
    const auto path = keeper_config.warehousePath(name);

    String data;
    Coordination::Stat stat;
    zookeeper->sync(path);
    if (!zookeeper->tryGet(path, data, &stat))
        return ReplaceCredentialResult::NotFound;

    auto definition = IcebergRESTCatalogWarehouseDefinition::fromKeeperData(data, path);
    if (changes.type)
        definition.credential.type = *changes.type;
    if (changes.role_arn)
        definition.credential.role_arn = *changes.role_arn;
    if (changes.external_id)
        definition.credential.external_id = *changes.external_id;
    if (changes.role_session_name)
        definition.credential.role_session_name = *changes.role_session_name;
    /// Identity comes from environment of server, so a field here would be silently unused.
    if (definition.credential.usesServerIdentity()
        && !(definition.credential.role_arn.empty() && definition.credential.external_id.empty()
            && definition.credential.role_session_name.empty()))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Credential type '{}' does not accept `role_arn`, `external_id` or `role_session_name`",
            IcebergRESTCatalogWarehouseCredential::TYPE_SERVER);
    definition.validate();
    validateServerCredentialLocation(definition);
    checkStorageAccess(name, definition);

    /// The version check keeps a concurrent change from being overwritten.
    /// The version restarts when the warehouse is dropped and created again. The uuid node check covers that case.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCheckRequest(path + "/" + toString(definition.uuid), -1));
    ops.emplace_back(zkutil::makeSetRequest(path, definition.toKeeperData(), stat.version));
    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses);
    if (code == Coordination::Error::ZNONODE)
        return ReplaceCredentialResult::NotFound;
    if (code == Coordination::Error::ZBADVERSION)
        return ReplaceCredentialResult::Conflict;
    zkutil::KeeperMultiException::check(code, ops, responses);

    LOG_INFO(log, "Replaced the credential of warehouse {}", name);
    return ReplaceCredentialResult::Replaced;
}

IcebergRESTCatalogWarehouseRegistry::DropResult IcebergRESTCatalogWarehouseRegistry::drop(const String & name)
{
    auto component_guard = Coordination::setCurrentComponent("IcebergRESTCatalogWarehouseRegistry::drop");
    auto zookeeper = keeper_config.getZooKeeper(*context);
    const auto path = keeper_config.warehousePath(name);

    const auto definition = tryGetDefinition(name);
    if (!definition)
        return DropResult::NotFound;
    const auto root = path + "/" + toString(definition->uuid);

    /// Keeper refuses to remove a node with children, so a warehouse with namespaces fails on the first request and nothing is removed.
    /// A warehouse dropped and created again in between has another uuid, so the first request finds no node.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(root + "/namespaces", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(root + "/tables_by_uuid", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(root + "/locations", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(root, -1));
    ops.emplace_back(zkutil::makeRemoveRequest(path, -1));
    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses);
    if (code == Coordination::Error::ZNONODE)
        return DropResult::NotFound;
    if (code == Coordination::Error::ZNOTEMPTY)
        return DropResult::NotEmpty;
    zkutil::KeeperMultiException::check(code, ops, responses);

    warehouses.remove(name);
    LOG_INFO(log, "Dropped warehouse {}", name);
    return DropResult::Dropped;
}

}

#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouse.h>

#include "config.h"

#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Server/IcebergRESTCatalog/KeeperIcebergRESTCatalogStore.h>

#if USE_AWS_S3
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.h>
#include <IO/S3/URI.h>
#endif

#include <fmt/format.h>

#include <ranges>

namespace DB
{

#if USE_AWS_S3
namespace Setting
{
    extern const SettingsBool s3_validate_request_settings;
}

namespace S3AuthSetting
{
    extern const S3AuthSettingsString external_id;
    extern const S3AuthSettingsString role_arn;
    extern const S3AuthSettingsString role_session_name;
}
#endif

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

constexpr std::string_view S3_SCHEME = "s3://";

using S3Location = IcebergRESTCatalogWarehouse::S3Location;

/// Splits `s3://<bucket>/<key>` into the bucket and the key. The key may be empty.
S3Location parseS3Location(const String & location)
{
    /// TODO: support s3a:// and s3n://
    if (!location.starts_with(S3_SCHEME))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Location {} is not an s3:// URI", location);
    const auto slash = location.find('/', S3_SCHEME.size());
    if (slash == String::npos)
        return S3Location{.bucket = location.substr(S3_SCHEME.size()), .key = ""};
    return S3Location{.bucket = location.substr(S3_SCHEME.size(), slash - S3_SCHEME.size()), .key = location.substr(slash + 1)};
}

bool hasReservedComponent(const String & location)
{
    for (const auto part : std::views::split(parseS3Location(location).key, '/'))
        if (std::string_view(part.begin(), part.end()) == RESERVED_TABLES_DIRECTORY)
            return true;
    return false;
}

/// True if `location` is the directory that catalog assigns to the table with `uuid`.
bool isCatalogTableLocation(const String & location, const String & uuid)
{
    const auto suffix = fmt::format("/{}/{}", RESERVED_TABLES_DIRECTORY, uuid);
    if (uuid.empty() || !location.ends_with(suffix))
        return false;
    /// A reserved component in parent would put this directory inside the directory of another table.
    return !hasReservedComponent(location.substr(0, location.size() - suffix.size()));
}

/// S3 client of the warehouse. It accesses the bucket with the warehouse credential.
/// The endpoint comes from `url_scheme_mappers` in the server config, AWS by default.
ObjectStoragePtr createObjectStorage([[maybe_unused]] ContextPtr context, [[maybe_unused]] const IcebergRESTCatalogWarehouseDefinition & definition)
{
#if USE_AWS_S3
    const auto & credential = definition.credential;
    S3::URI url(definition.base_location);

    /// Same initialization as `StorageS3Configuration`: the `<s3>` server config, the proxy resolver,
    /// the request throttlers, then the per-endpoint `<s3><endpoint>` overrides.
    auto s3_settings = std::make_unique<S3Settings>();
    s3_settings->loadFromConfigForObjectStorage(
        context->getConfigRef(), "s3", context->getSettingsRef(), url.uri.getScheme(), context->getSettingsRef()[Setting::s3_validate_request_settings]);
    if (auto endpoint_settings = context->getStorageS3Settings().getSettings(url.uri.toString(), context->getUserName()))
    {
        s3_settings->auth_settings.updateIfChanged(endpoint_settings->auth_settings);
        s3_settings->request_settings.updateIfChanged(endpoint_settings->request_settings);
    }
    /// The server signs the STS `AssumeRole` call with its own identity, then uses the assumed role for S3.
    s3_settings->auth_settings[S3AuthSetting::role_arn] = credential.role_arn;
    s3_settings->auth_settings[S3AuthSetting::external_id] = credential.external_id;
    s3_settings->auth_settings[S3AuthSetting::role_session_name] = credential.role_session_name;

    auto client = getClient(url, *s3_settings, context, /*for_disk_s3*/ false);
    return std::make_shared<S3ObjectStorage>(
        std::move(client),
        std::move(s3_settings),
        url,
        S3Capabilities{},
        /*key_generator*/ nullptr,
        /*disk_name*/ "IcebergRESTCatalog",
        /*for_disk_s3*/ false,
        /*credentials_refresh_callback*/ S3ObjectStorage::S3CredentialsRefreshCallback{},
        /*client_restricts_server_credentials*/ context->shouldRestrictUserQueryS3Credentials());
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The Iceberg REST catalog needs S3 support, but this build has none");
#endif
}

}

IcebergRESTCatalogWarehouse::IcebergRESTCatalogWarehouse(
    String name_, String base_location_, KeeperIcebergRESTCatalogStorePtr store_, ObjectStoragePtr object_storage_)
    : name(std::move(name_)), base_location(std::move(base_location_)), object_storage(std::move(object_storage_)), store(std::move(store_))
{
    /// The warehouse has one S3 client, bound to one bucket. Every location must be in that bucket.
    validateLocation(parseS3Location(base_location));
}

void IcebergRESTCatalogWarehouse::validateLocation(const String & location) const
{
    validateLocation(parseS3Location(location));

    /// Base locations of warehouses are disjoint, so tables of two warehouses never overlap.
    if (!stripTrailingSlashes(location).starts_with(base_location + "/"))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Location {} is outside base location {} of warehouse {}", location, base_location, name);
}

void IcebergRESTCatalogWarehouse::validateLocation(const S3Location & location) const
{
    if (location.bucket != object_storage->getObjectsNamespace())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Location s3://{}/{} is outside bucket '{}' of warehouse {}",
            location.bucket,
            location.key,
            object_storage->getObjectsNamespace(),
            name);
    /// `S3ObjectStorage` re-parses a key of the form `<scheme>://<bucket>/...` and writes to the embedded bucket.
    if (location.key.contains("://"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Location s3://{}/{} contains an embedded URI", location.bucket, location.key);

    /// Some clients normalize paths, so `a//b`, `a/./b` and `a/x/../b` would all name `a/b` for them.
    /// The overlap check compares strings, so only one spelling of a location is allowed.
    const String key = stripTrailingSlashes(location.key);
    for (const auto part : std::views::split(key, '/'))
    {
        const std::string_view segment(part.begin(), part.end());
        if (segment.empty() || segment == "." || segment == "..")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Location s3://{}/{} contains an empty, '.' or '..' path segment",
                location.bucket,
                location.key);
    }
}

String IcebergRESTCatalogWarehouse::assignTableLocation(const std::map<String, String> & namespace_properties, const String & uuid) const
{
    const auto it = namespace_properties.find("location");
    const auto & parent = it != namespace_properties.end() ? it->second : base_location;
    return fmt::format("{}/{}/{}", stripTrailingSlashes(parent), RESERVED_TABLES_DIRECTORY, uuid);
}

void IcebergRESTCatalogWarehouse::validateNamespaceLocation(const String & location) const
{
    validateLocation(location);

    /// TODO: a base location with reserved component makes each client location invalid. Reject such a warehouse at creation?
    if (hasReservedComponent(location))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Location {} contains reserved path component '{}'", location, RESERVED_TABLES_DIRECTORY);
}

void IcebergRESTCatalogWarehouse::validateTableLocation(const String & location, const String & uuid) const
{
    /// Only catalog makes a path of this form, and uuid ties it to this table.
    if (isCatalogTableLocation(location, uuid))
        validateLocation(location);
    else
        validateNamespaceLocation(location);
}

String IcebergRESTCatalogWarehouse::objectKey(const String & location) const
{
    auto parsed = parseS3Location(location);
    validateLocation(parsed);
    return std::move(parsed.key);
}

IcebergRESTCatalogWarehouse::CreateNamespaceResult IcebergRESTCatalogWarehouse::createNamespace(const IcebergNamespaceName & ns, const std::map<String, String> & properties) const
{
    return store->createNamespace(ns, properties);
}

bool IcebergRESTCatalogWarehouse::namespaceExists(const IcebergNamespaceName & ns) const
{
    return store->namespaceExists(ns);
}

IcebergRESTCatalogWarehouse::DropNamespaceResult IcebergRESTCatalogWarehouse::dropNamespace(const IcebergNamespaceName & ns) const
{
    return store->dropNamespace(ns);
}

std::optional<IcebergNamespaceState> IcebergRESTCatalogWarehouse::getNamespace(const IcebergNamespaceName & ns) const
{
    return store->getNamespace(ns);
}

std::optional<UpdateNamespacePropertiesResult> IcebergRESTCatalogWarehouse::updateNamespaceProperties(
    const IcebergNamespaceName & ns, const std::map<String, String> & updates, const std::set<String> & removals) const
{
    return store->updateNamespaceProperties(ns, updates, removals);
}

std::vector<IcebergNamespaceName> IcebergRESTCatalogWarehouse::listNamespaces(const IcebergNamespaceName & parent) const
{
    return store->listNamespaces(parent);
}

IcebergRESTCatalogWarehouse::CreateTableOutcome IcebergRESTCatalogWarehouse::createTable(
    const IcebergNamespaceName & ns,
    const String & namespace_uuid,
    const String & table,
    const IcebergTablePointer & pointer,
    const String & table_root,
    std::optional<ZooKeeperNodeVersion> staged_version) const
{
    return store->createTable(ns, namespace_uuid, table, pointer, table_root, staged_version);
}

void IcebergRESTCatalogWarehouse::stageTable(
    const String & namespace_uuid, const String & table, const String & uuid, const String & location) const
{
    store->stageTable(namespace_uuid, table, uuid, location);
}

std::optional<IcebergRESTCatalogWarehouse::StagedTable>
IcebergRESTCatalogWarehouse::getStagedTable(const String & namespace_uuid, const String & table) const
{
    return store->getStagedTable(namespace_uuid, table);
}

std::optional<IcebergRESTCatalogWarehouse::CreateTableOutcome> IcebergRESTCatalogWarehouse::checkForLocationConflict(
    const IcebergNamespaceName & ns, const String & table, const String & table_root) const
{
    return store->checkForLocationConflict(ns, table, table_root);
}

std::optional<IcebergTablePointer> IcebergRESTCatalogWarehouse::getTable(const IcebergNamespaceName & ns, const String & table) const
{
    return store->getTable(ns, table);
}

bool IcebergRESTCatalogWarehouse::tableExists(const IcebergNamespaceName & ns, const String & table) const
{
    return store->tableExists(ns, table);
}

std::optional<Strings> IcebergRESTCatalogWarehouse::listTables(const IcebergNamespaceName & ns) const
{
    return store->listTables(ns);
}

bool IcebergRESTCatalogWarehouse::dropTable(const IcebergNamespaceName & ns, const String & table) const
{
    return store->dropTable(ns, table);
}

IcebergRESTCatalogWarehouse::RenameTableResult IcebergRESTCatalogWarehouse::renameTable(
    const IcebergNamespaceName & source_ns, const String & source, const IcebergNamespaceName & dest_ns, const String & dest) const
{
    return store->renameTable(source_ns, source, dest_ns, dest);
}

IcebergRESTCatalogWarehouse::UpdateTablesResult IcebergRESTCatalogWarehouse::updateTables(const std::vector<TableUpdate> & updates) const
{
    return store->updateTables(updates);
}

void IcebergRESTCatalogWarehouse::checkStorageAccess() const
{
#if USE_AWS_S3
    /// The credentials stay empty when STS refuses the role. S3 requests are then sent anonymously, and a public bucket accepts them.
    const auto credentials = object_storage->getS3StorageClient()->getCredentials();
    if (credentials.GetAWSAccessKeyId().empty() || credentials.GetAWSSecretKey().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot assume the role of warehouse {}. See the server log for the STS error", name);
#endif

    /// The trailing slash keeps the listing inside the warehouse. A role can be restricted to this prefix.
    auto prefix = objectKey(base_location);
    if (!prefix.empty())
        prefix += '/';

    RelativePathsWithMetadata children;
    object_storage->listObjects(prefix, children, /*max_keys*/ 1);
}

String stripTrailingSlashes(String location)
{
    while (location.ends_with('/'))
        location.pop_back();
    return location;
}

IcebergRESTCatalogWarehousePtr createIcebergRESTCatalogWarehouse(
    ContextPtr context, const String & name, const IcebergRESTCatalogWarehouseDefinition & definition, const IcebergRESTCatalogKeeperConfig & keeper_config)
{
    auto store = std::make_shared<KeeperIcebergRESTCatalogStore>(
        [context, keeper_config] { return keeper_config.getZooKeeper(*context); },
        keeper_config.warehousePath(name) + "/" + toString(definition.uuid));
    auto object_storage = createObjectStorage(context, definition);
    return std::make_shared<const IcebergRESTCatalogWarehouse>(name, definition.base_location, std::move(store), std::move(object_storage));
}

}

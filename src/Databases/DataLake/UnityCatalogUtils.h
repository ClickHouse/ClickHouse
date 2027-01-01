#pragma once
#include "config.h"

#if USE_PARQUET

#include <unordered_set>
#include <Core/Types.h>
#include <Databases/DataLake/ICatalog.h>
#include <IO/StorageCredentialsProvider.h>
#include <Parsers/StorageID.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Common/logger_useful.h>

namespace DataLake
{

/// Delta schema fields -> Unity `ColumnInfo` array; `type_json` must match what the read path parses back.
Poco::JSON::Array::Ptr buildUnityColumnsFromDeltaSchema(const Poco::JSON::Array::Ptr & fields);

/// Body of `POST /tables` registering an external Delta table.
Poco::JSON::Object::Ptr buildUnityCreateTableBody(
    const String & catalog_name,
    const String & schema_name,
    const String & table_name,
    const String & storage_location,
    Poco::JSON::Array::Ptr columns);

/// Throws unless Unity reports this table, by its `table_id`, as the table `table_uuid` and, by its
/// `table_type`, as external, i.e. one whose log may be committed directly. Managed tables are owned by the catalog.
void checkUnityDirectCommitIsAllowed(const Poco::JSON::Object::Ptr & table_json, const String & full_table_name, const DB::UUID & table_uuid);

/// Percent-encodes a dot-separated Unity full name (`catalog.schema[.table]`) as one URL path segment.
String encodeUnityFullName(const String & full_name);

/// The key is present and its value is not null or empty.
bool hasValueAndItsNotNone(const std::string & value, const Poco::JSON::Object::Ptr & object);

/// The credentials for `storage_type` from a response of `temporary-table-credentials`. `std::nullopt` if it has none.
std::optional<DB::StorageCredentials> parseUnityStorageCredentials(const Poco::JSON::Object::Ptr & response, StorageType storage_type);

/// The temporary credentials of a Delta table. Keeps the catalog alive while a storage uses them.
template <typename Catalog>
class UnityTableCredentialsSource final : public DB::ICredentialsSource
{
public:
    UnityTableCredentialsSource(
        std::shared_ptr<const Catalog> catalog_, String unity_table_id_, StorageType storage_type_, String operation_)
        : catalog(std::move(catalog_))
        , unity_table_id(std::move(unity_table_id_))
        , storage_type(storage_type_)
        , operation(std::move(operation_))
    {
    }

    std::optional<DB::StorageCredentials> fetch() override
    {
        LOG_DEBUG(getLogger("UnityTableCredentialsSource"), "Update {} credentials in the catalog", operation);
        return catalog->requestTableCredentials(unity_table_id, storage_type, operation);
    }

private:
    const std::shared_ptr<const Catalog> catalog;
    const String unity_table_id;
    const StorageType storage_type;
    const String operation;
};

/// The `table_id` in Unity of a table of `DataLakeCatalog`, which is its UUID.
String getUnityTableID(const DB::StorageID & storage_id);

/// The provider of the credentials for writes, which `source` requests. Throws if it gives none.
DB::StorageCredentialsProviderPtr createUnityWriteCredentialsProvider(DB::CredentialsSourcePtr source, const DB::StorageID & storage_id);

/// `securable_kind` and `data_source_format` values that the Delta-only Unity catalog accepts.
inline const std::unordered_set<std::string> UNITY_DELTA_SECURABLE_KINDS = {"TABLE_DELTA", "TABLE_DELTA_EXTERNAL"};
inline constexpr auto UNITY_DELTA_DATA_SOURCE_FORMAT = "DELTA";

/// The rule of the Delta-only Unity catalog for a Delta table.
/// `securable_kind` and `data_source_format` must name Delta when present. At least one must be present.
bool isUnityDeltaTable(const Poco::JSON::Object::Ptr & table_json);

/// Whether a `GET /schemas` entry belongs to catalog `catalog_name`. Unity stores names in lowercase.
bool isUnitySchemaOfCatalog(const Poco::JSON::Object::Ptr & schema_info, const String & catalog_name);

/// Throws if a listing returns a `next_page_token` it already returned, which would repeat pages forever.
void checkUnityPageTokenIsNew(std::unordered_set<String> & seen_tokens, const String & token, const String & listing);

}

#endif

#pragma once
#include "config.h"

#if USE_PARQUET

#include <unordered_set>
#include <Core/Types.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Databases/DataLake/ICatalog.h>
#include <Common/Exception.h>
#include <memory>
#include <string>

namespace DB::ErrorCodes
{
    extern const int DATALAKE_DATABASE_ERROR;
}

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

/// The key is present and its value is not null or empty.
bool hasValueAndItsNotNone(const std::string & value, const Poco::JSON::Object::Ptr & object);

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

/// Whether a Unity table (`GET /tables/{name}` response) has a Delta table feature that makes the catalog
/// the source of truth for its latest commits (`delta.feature.catalogManaged` and the preview name).
bool isUnityDeltaCatalogManagedTable(const Poco::JSON::Object::Ptr & table_json);

/// The route of the Unity Delta-Tables `load_table` endpoint, relative to the `.../api/2.1/unity-catalog` base.
std::string getUnityDeltaTableRoute(const std::string & catalog_name, const std::string & schema_name, const std::string & table_name);

/// Parses the response of the Unity Delta-Tables `load_table` endpoint into the catalog's commits of a
/// catalog-managed Delta table: sorted ascending, contiguous, and not newer than `latest-table-version`.
DeltaCatalogCommits parseDeltaCatalogCommits(const Poco::JSON::Object::Ptr & object, const std::string & full_table_name);

/// A provider that holds the catalog weakly (a table must not keep a detached catalog alive) and calls
/// `Catalog::getDeltaCatalogCommits(schema, table)` on every snapshot refresh.
template <typename Catalog>
DeltaCatalogCommitsProvider makeDeltaCatalogCommitsProvider(const Catalog & catalog, const std::string & schema_name, const std::string & table_name)
{
    std::weak_ptr<const ICatalog> weak_catalog = catalog.shared_from_this();
    return [weak_catalog, schema_name, table_name]() -> DeltaCatalogCommits
    {
        auto locked = weak_catalog.lock();
        if (!locked)
            throw DB::Exception(
                DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                "Unity catalog of catalog-managed Delta table `{}.{}` was detached", schema_name, table_name);
        return std::static_pointer_cast<const Catalog>(locked)->getDeltaCatalogCommits(schema_name, table_name);
    };
}

}

#endif

#pragma once
#include "config.h"

#if USE_AWS_S3 && USE_AVRO

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/AWS/Credentials.h>
#include <IO/AWS/HTTPClient.h>
#include <IO/AWS/ServiceClient.h>
#include <base/types.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <expected>
#include <optional>


/// A client of the Data Catalog of AWS Glue: https://docs.aws.amazon.com/glue/latest/webapi/API_Operations.html
/// It has only the operations, and only the members of their structures, that the catalog of ClickHouse uses.
namespace DataLake::Glue
{

using Parameters = DB::MapWithMemoryTracking<String, String>;

struct Column
{
    String name;
    String type;
    /// Not set if the column has no comment.
    std::optional<String> comment;
    Parameters parameters;
};

using Columns = DB::VectorWithMemoryTracking<Column>;

struct Table
{
    String name;
    String description;
    String owner;
    String table_type;
    std::optional<Int64> retention;
    /// The version of the table, for an update that takes place only if the table has not changed since.
    std::optional<String> version_id;
    Parameters parameters;

    /// `Location` and `Columns` of the storage descriptor.
    String location;
    Columns columns;

    /// The storage descriptor and the partition keys as the service returned them, with all of their members:
    /// an update of the table has to send them back as they are. nullptr if the table has none.
    Poco::JSON::Object::Ptr storage_descriptor;
    Poco::JSON::Array::Ptr partition_keys;
};

using Tables = DB::VectorWithMemoryTracking<Table>;

/// What `CreateTable` and `UpdateTable` take. The members that are empty or not set are not sent.
struct TableInput
{
    String name;
    String description;
    String owner;
    String table_type;
    std::optional<Int64> retention;
    Parameters parameters;

    /// `Location` and `Columns` of the storage descriptor. The other members of the storage descriptor
    /// are taken from `storage_descriptor` if it is not nullptr.
    String location;
    Columns columns;
    Poco::JSON::Object::Ptr storage_descriptor;
    Poco::JSON::Array::Ptr partition_keys;
};

/// The errors that the catalog tells apart.
enum class ErrorType : uint8_t
{
    ACCESS_DENIED,
    VALIDATION,
    ALREADY_EXISTS,
    CONCURRENT_MODIFICATION,
    ENTITY_NOT_FOUND,
    INVALID_INPUT,
    /// Every other error: of Glue, of AWS in general, or of the network.
    OTHER,
};

struct Error
{
    ErrorType type = ErrorType::OTHER;
    /// The name of the error as Glue reported it, such as `EntityNotFoundException`. Empty if there is no name.
    String name;
    String message;
    /// Zero if there was no response.
    int http_status = 0;
};

template <typename Result>
using Outcome = std::expected<Result, Error>;

struct GetDatabasesResult
{
    DB::VectorWithMemoryTracking<String> names;
    /// Empty if there are no more databases.
    String next_token;
};

struct GetTablesResult
{
    Tables tables;
    /// Empty if there are no more tables.
    String next_token;
};

struct Database
{
    String name;
    String location_uri;
};

class Client
{
public:
    /// `endpoint_override` is the endpoint of a service that is compatible with Glue, such as a mock.
    /// If it is empty, the endpoint is the one of Glue in `region`.
    Client(
        DB::AWS::HTTPClientPtr http_client_,
        DB::AWS::CredentialsProviderPtr credentials_provider_,
        const String & region,
        const String & endpoint_override,
        const String & user_agent);

    /// `max_results` is the size of a page; zero means the default of the service.
    Outcome<GetDatabasesResult> getDatabases(const String & next_token, size_t max_results) const;
    Outcome<GetTablesResult> getTables(const String & database_name, const String & next_token, size_t max_results) const;

    Outcome<Database> getDatabase(const String & name) const;
    Outcome<Table> getTable(const String & database_name, const String & name) const;

    Outcome<void> createDatabase(const String & name) const;
    Outcome<void> createTable(const String & database_name, const TableInput & table_input) const;
    Outcome<void> deleteTable(const String & database_name, const String & name) const;

    /// Updates the table only if its version is still `version_id`.
    /// `request_was_retried` tells whether the request was sent more than once: then an earlier attempt
    /// could have updated the table, even if the outcome is an error.
    Outcome<void> updateTable(
        const String & database_name, const TableInput & table_input, const String & version_id, bool & request_was_retried) const;

    const String & getEndpoint() const { return configuration.endpoint; }

    /// The body of a request with a table: `TableInput` of `CreateTable` and of `UpdateTable`.
    static Poco::JSON::Object::Ptr toJSON(const TableInput & table_input);
    static Table tableFromJSON(const Poco::JSON::Object::Ptr & object);

    /// The endpoint of Glue in a region: `https` and a host such as `glue.us-east-1.amazonaws.com`.
    /// The variants of the endpoint, with FIPS or with both IPv4 and IPv6, are chosen as all the clients of AWS do:
    /// by `AWS_USE_FIPS_ENDPOINT` and `AWS_USE_DUALSTACK_ENDPOINT`, or by `use_fips_endpoint` and `use_dualstack_endpoint` of the profile.
    /// A region that is named as its FIPS variant (`fips-us-gov-west-1`, `us-gov-west-1-fips`) gives the FIPS endpoint of the region.
    /// Throws if the name cannot be a region: it is a part of the name of the host.
    static String getEndpointForRegion(const String & region_or_fips_variant);

    /// The endpoint of a client that is not given one: the endpoint that the environment or the profile sets
    /// for Glue (`AWS_ENDPOINT_URL_GLUE`, `AWS_ENDPOINT_URL`, `endpoint_url`: see `DB::AWS::getConfiguredEndpoint`),
    /// or else the endpoint of the region.
    /// Throws if that endpoint is a custom one and the FIPS or the dual-stack endpoints are asked for.
    static String getDefaultEndpoint(const String & region);

    /// The endpoint of a client: the given one, or else the default one.
    /// Throws if the endpoint is a custom one and the FIPS or the dual-stack endpoints are asked for
    /// (by the environment, the profile, or a region that is named as its FIPS variant), as the AWS SDKs do.
    static String getEndpoint(const String & region, const String & endpoint_override);

private:
    /// Sends the request of an operation, such as `GetTable`, and returns the object of the response.
    Outcome<Poco::JSON::Object::Ptr> call(std::string_view operation, const Poco::JSON::Object & body, bool * request_was_retried = nullptr) const;

    const DB::AWS::HTTPClientPtr http_client;
    const DB::AWS::CredentialsProviderPtr credentials_provider;
    DB::AWS::ServiceClient::Configuration configuration;
};

}

#endif

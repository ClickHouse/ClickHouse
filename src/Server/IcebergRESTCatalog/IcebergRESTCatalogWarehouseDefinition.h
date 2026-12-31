#pragma once

#include <base/types.h>
#include <Core/UUID.h>

#include <Poco/JSON/Object.h>

namespace DB
{

/// Bucket and key of `s3://<bucket>/<key>`. Key may be empty.
struct IcebergRESTCatalogS3Location
{
    String bucket;
    String key;

    static IcebergRESTCatalogS3Location parse(const String & location);
};

/// How the server accesses the warehouse storage.
struct IcebergRESTCatalogWarehouseCredential
{
    /// IAM role that the server assumes.
    static constexpr auto TYPE_AWS_ROLE = "aws_role";

    /// Web identity of the server itself: `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`.
    static constexpr auto TYPE_SERVER = "server";

    /// Access key of the warehouse. It needs no STS, so it works on every S3-compatible store.
    static constexpr auto TYPE_STATIC_KEY = "static_key";

    enum class Type : uint8_t
    {
        AwsRole,
        Server,
        StaticKey,
    };
    Type type = Type::AwsRole;

    [[nodiscard]] bool usesServerIdentity() const { return type == Type::Server; }
    [[nodiscard]] bool usesStaticKey() const { return type == Type::StaticKey; }
    /// A static key has no table scope, so the server never gives it to a client. It needs a role for temporary keys.
    [[nodiscard]] bool canVendCredentials() const { return !usesStaticKey() || !role_arn.empty(); }

    /// For `aws_role`, the server uses this role for everything.
    /// For `static_key`, it is optional. The server uses it only to vend credentials.
    String role_arn;
    String external_id;
    String role_session_name;

    /// Only for `static_key`. `session_token` is optional, temporary keys have it.
    String access_key_id;
    String secret_access_key;
    String session_token;

    /// `role_session_name`, or `ClickHouseSession` if it is empty. ClickHouse S3 clients use same default.
    [[nodiscard]] String getSessionName() const;

    /// Shape of the `credential` object in the management API: `{"type": "aws_role", "role_arn": ..., ...}`, `{"type": "server"}`
    /// or `{"type": "static_key", "access_key_id": ..., "secret_access_key": ..., ...}`.
    static IcebergRESTCatalogWarehouseCredential fromJSON(const Poco::JSON::Object & json);
    /// With `hide_secrets`, `external_id`, `role_session_name` and all fields of `static_key` are shown as `[HIDDEN]`,
    /// like `SHOW CREATE DATABASE` does for `DataLakeCatalog`.
    [[nodiscard]] Poco::JSON::Object::Ptr toJSON(bool hide_secrets) const;
};

/// Definition of a warehouse of the Iceberg REST catalog (RFC: issue #114697), stored on its Keeper root node.
struct IcebergRESTCatalogWarehouseDefinition
{
    /// Identity of this incarnation of the warehouse. A warehouse dropped and created again under the same name gets a new one.
    UUID uuid = UUIDHelpers::Nil;
    /// Default storage prefix for tables, without trailing slashes.
    String base_location;
    IcebergRESTCatalogWarehouseCredential credential;

    /// Parses `{"base_location": "s3://...", "credential": {...}}`. Other keys, such as `name`, are ignored.
    static IcebergRESTCatalogWarehouseDefinition fromJSON(const Poco::JSON::Object & json);
    /// Rules shared by management API and `CREATE ICEBERG WAREHOUSE`. Removes trailing slashes from `base_location`.
    void validate();
    /// Response of the management API: `{"name": ..., "base_location": ..., "credential": {...}}` with secrets hidden.
    [[nodiscard]] Poco::JSON::Object::Ptr toJSON(const String & name) const;

    /// Data of the warehouse root node: the JSON above plus the `format_version` and `uuid` fields.
    [[nodiscard]] String toKeeperData() const;
    static IcebergRESTCatalogWarehouseDefinition fromKeeperData(const String & data, const String & path);

    /// A warehouse name is a URL path segment, a Keeper node name and a SQL identifier. Allowed: `[A-Za-z0-9_-]`, 1 to 64 bytes.
    static void validateName(const String & name);
};

}

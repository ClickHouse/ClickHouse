#pragma once

#include <base/types.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouseDefinition.h>

#include <map>
#include <memory>

namespace DB::S3
{
class Client;
class AWSAssumeRoleClient;
class AssumeRoleResult;
}

namespace DB::IcebergRESTCatalog
{

enum class VendedAccessLevel : uint8_t
{
    ReadOnly,
    ReadWrite,
};

/// Temporary S3 credentials for one table, shaped as an Iceberg REST `StorageCredential`.
struct VendedCredentials
{
    /// Table location.
    String prefix;
    /// S3 properties with key names from Iceberg REST spec, such as `s3.access-key-id`.
    std::map<String, String> config;
};

/// Issues temporary S3 credentials for tables of one warehouse (RFC: issue #114697).
class CredentialVendor
{
public:
    /// The vendor asks STS for temporary keys of `vending_role_`.
    /// - Credential type `aws_role`: `vending_role_` is the role from the warehouse definition.
    ///   `sts_client_` signs the request with the AWS credentials of the server. `web_identity_token_file_` is empty.
    /// - Credential type `server`: `vending_role_` is the role of the server itself.
    ///   The request is not signed. It has the token from `web_identity_token_file_` instead.
    CredentialVendor(
        const std::shared_ptr<S3::AWSAssumeRoleClient> & sts_client_,
        IcebergRESTCatalogWarehouseCredential vending_role_,
        String web_identity_token_file_,
        const std::shared_ptr<const S3::Client> & warehouse_s3_client_);

    /// Calls STS for new credentials each time.
    [[nodiscard]] VendedCredentials vend(const String & location, VendedAccessLevel access) const;

private:
    [[nodiscard]] S3::AssumeRoleResult assumeRole(const String & location, VendedAccessLevel access) const;
    [[nodiscard]] String buildSessionPolicy(const String & bucket, const String & key, VendedAccessLevel access) const;
    [[nodiscard]] VendedCredentials toVendedCredentials(const String & location, const S3::AssumeRoleResult & sts_result) const;

    const std::shared_ptr<S3::AWSAssumeRoleClient> sts_client;
    const IcebergRESTCatalogWarehouseCredential vending_role;
    const String web_identity_token_file;
    const std::shared_ptr<const S3::Client> warehouse_s3_client;
};

using CredentialVendorPtr = std::shared_ptr<const CredentialVendor>;

}

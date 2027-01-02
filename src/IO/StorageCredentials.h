#pragma once

#include <Common/SecretString.h>
#include <base/types.h>

#include <chrono>
#include <memory>
#include <optional>
#include <variant>

namespace DB
{

/// Keys that sign the requests to S3 and to the storages with a compatible API.
struct AWSKeys
{
    String access_key_id;
    SecretString secret_access_key;
    SecretString session_token;

    [[nodiscard]] bool empty() const { return access_key_id.empty() || secret_access_key.empty(); }
};

/// A token that is sent in the `Authorization` header, for example an OAuth token of GCS.
struct BearerToken
{
    SecretString token;

    [[nodiscard]] bool empty() const { return token.empty(); }
};

/// A shared access signature of Azure, which is a part of the URL.
struct AzureSASToken
{
    SecretString token;

    [[nodiscard]] bool empty() const { return token.empty(); }
};

/// What authenticates the requests to an object storage. Does not depend on where it came from.
struct StorageCredentials
{
    std::variant<AWSKeys, BearerToken, AzureSASToken> value;

    /// `std::nullopt` if they do not expire, or if their source does not tell when.
    std::optional<std::chrono::system_clock::time_point> expires_at = std::nullopt;
};

[[nodiscard]] inline bool isEmpty(const StorageCredentials & credentials)
{
    return std::visit([](const auto & value) { return value.empty(); }, credentials.value);
}

/// Where new credentials come from, such as a data lake catalog that vends temporary ones.
/// It only requests them: `StorageCredentialsProvider` stores them, and decides when to request.
class ICredentialsSource
{
public:
    virtual ~ICredentialsSource() = default;

    /// Called when the current credentials are rejected or expire soon. `std::nullopt` if the source has no credentials.
    [[nodiscard]] virtual std::optional<StorageCredentials> fetch() = 0;
};

using CredentialsSourcePtr = std::shared_ptr<ICredentialsSource>;

}

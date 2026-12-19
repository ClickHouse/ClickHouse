#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/DateTime.h>

#include <Common/SecretString.h>
#include <base/types.h>

#include <memory>
#include <optional>


namespace DB::AWS
{

/// The secrets are kept in memory that is excluded from core dumps.
struct Credentials
{
    String access_key_id;
    SecretString secret_access_key;
    SecretString session_token;
    /// The credentials that have no expiration time are valid forever.
    std::optional<TimePoint> expiration;

    Credentials() = default;

    Credentials(std::string_view access_key_id_, std::string_view secret_access_key_, std::string_view session_token_ = {})
        : access_key_id(access_key_id_), secret_access_key(secret_access_key_), session_token(session_token_)
    {
    }

    Credentials(
        std::string_view access_key_id_, std::string_view secret_access_key_, std::string_view session_token_, TimePoint expiration_)
        : access_key_id(access_key_id_), secret_access_key(secret_access_key_), session_token(session_token_), expiration(expiration_)
    {
    }

    /// There are no credentials at all.
    [[nodiscard]] bool isEmpty() const { return access_key_id.empty() && secret_access_key.empty(); }
    /// Both the access key and the secret key are there. A request is signed only with complete credentials:
    /// otherwise it is sent without a signature, as an anonymous one.
    [[nodiscard]] bool isComplete() const { return !access_key_id.empty() && !secret_access_key.empty(); }
    [[nodiscard]] bool isExpired() const { return expiration && *expiration <= std::chrono::system_clock::now(); }
    [[nodiscard]] bool isExpiredOrEmpty() const { return isEmpty() || isExpired(); }

    bool operator==(const Credentials & other) const = default;
};

class ICredentialsProvider
{
public:
    virtual ~ICredentialsProvider() = default;

    /// Returns empty credentials if the provider has none. It can make requests to obtain or to refresh the credentials.
    virtual Credentials getCredentials() = 0;

    /// Asks the provider to obtain the credentials anew on the next call: the service has just rejected the current ones.
    virtual void setNeedRefresh() {}
};

using CredentialsProviderPtr = std::shared_ptr<ICredentialsProvider>;

/// Always returns the credentials it was created with.
class StaticCredentialsProvider : public ICredentialsProvider
{
public:
    explicit StaticCredentialsProvider(Credentials credentials_) : credentials(std::move(credentials_)) {}

    StaticCredentialsProvider(std::string_view access_key_id, std::string_view secret_access_key, std::string_view session_token = {})
        : credentials(access_key_id, secret_access_key, session_token)
    {
    }

    Credentials getCredentials() override { return credentials; }

private:
    const Credentials credentials;
};

/// Returns empty credentials: the requests are not signed.
class AnonymousCredentialsProvider : public ICredentialsProvider
{
public:
    Credentials getCredentials() override { return {}; }
};

}

#endif

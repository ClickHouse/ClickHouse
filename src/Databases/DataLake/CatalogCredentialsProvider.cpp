#include <Databases/DataLake/CatalogCredentialsProvider.h>

#include "config.h"

#if USE_AWS_S3
#include <IO/S3/RefreshableCredentialsProvider.h>
#endif

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DataLake
{

#if USE_AWS_S3

namespace
{

template <typename Credentials>
std::shared_ptr<Credentials> fetchCredentials(const std::function<std::shared_ptr<IStorageCredentials>()> & fetch)
{
    auto fetched = fetch();
    if (!fetched)
        return nullptr;
    auto credentials = std::dynamic_pointer_cast<Credentials>(fetched);
    if (!credentials)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "The catalog changed the type of the storage credentials of the table");
    return credentials;
}

Aws::Auth::AWSCredentials toAWSCredentials(const S3Credentials & credentials)
{
    return Aws::Auth::AWSCredentials(
        Aws::String(credentials.getAccessKeyId()),
        Aws::String(credentials.getSecretAccessKey()),
        Aws::String(credentials.getSessionToken()));
}

}

CredentialsProviderPtr makeCredentialsProvider(
    const std::shared_ptr<IStorageCredentials> & initial_credentials, std::function<std::shared_ptr<IStorageCredentials>()> fetch)
{
    if (const auto * initial_keys = dynamic_cast<const S3Credentials *>(initial_credentials.get()))
    {
        if (initial_keys->isEmpty())
            return nullptr;
        return std::make_shared<DB::S3::RefreshableCredentialsProvider>(
            toAWSCredentials(*initial_keys),
            [fetch_ = std::move(fetch)]() -> std::optional<Aws::Auth::AWSCredentials>
            {
                auto fetched = fetchCredentials<S3Credentials>(fetch_);
                if (!fetched || fetched->isEmpty())
                    return std::nullopt;
                return toAWSCredentials(*fetched);
            });
    }

    if (const auto * initial_token = dynamic_cast<const GCSCredentials *>(initial_credentials.get()))
    {
        return std::make_shared<DB::S3::GCSTokenCredentialsProvider>(
            DB::SecretString(initial_token->getToken()),
            [fetch_ = std::move(fetch)]() -> std::optional<DB::SecretString>
            {
                auto fetched = fetchCredentials<GCSCredentials>(fetch_);
                if (!fetched)
                    return std::nullopt;
                return DB::SecretString(fetched->getToken());
            });
    }

    return nullptr;
}

#else

CredentialsProviderPtr makeCredentialsProvider(
    const std::shared_ptr<IStorageCredentials> &, std::function<std::shared_ptr<IStorageCredentials>()>)
{
    return nullptr;
}

#endif

}

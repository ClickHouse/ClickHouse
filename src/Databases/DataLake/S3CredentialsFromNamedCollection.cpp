#include <Databases/DataLake/S3CredentialsFromNamedCollection.h>

#include <Databases/DataLake/DataLakeConstants.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/SecretString.h>

#include <array>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace DataLake
{

namespace
{

/// Keys of an S3 named collection that set an authentication other than the access key.
constexpr std::array UNSUPPORTED_S3_COLLECTION_KEYS
    = {"role_arn",
       "role_session_name",
       "external_id",
       "http_client",
       "service_account",
       "metadata_service",
       "request_token_path",
       "google_adc_client_id",
       "google_adc_client_secret",
       "google_adc_refresh_token",
       "google_service_account_key"};

}

std::shared_ptr<S3Credentials> getS3CredentialsFromNamedCollection(const DB::NamedCollection & collection)
{
    for (const auto * key : UNSUPPORTED_S3_COLLECTION_KEYS)
    {
        if (collection.has(key))
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "The key `{}` of the named collection `{}` is not supported by the `{}` database engine: "
                "only `access_key_id`, `secret_access_key` and `session_token` of the collection are used",
                key,
                collection.getName(),
                DATABASE_ENGINE_NAME);
    }

    if (collection.getOrDefault<bool>("no_sign_request", false) || collection.getOrDefault<UInt64>("use_environment_credentials", 0) != 0)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "The keys `no_sign_request` and `use_environment_credentials` of the named collection `{}` are not supported "
            "by the `{}` database engine: only `access_key_id`, `secret_access_key` and `session_token` of the collection are used",
            collection.getName(),
            DATABASE_ENGINE_NAME);

    const auto access_key_id = collection.getOrDefault<String>("access_key_id", "");
    const auto secret_access_key = collection.getOrDefault<DB::SecretString>("secret_access_key");
    const auto session_token = collection.getOrDefault<DB::SecretString>("session_token");
    if (access_key_id.empty() || secret_access_key.empty())
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "The named collection `{}` must have the keys `access_key_id` and `secret_access_key` "
            "to be used for the storage credentials of the `{}` database engine",
            collection.getName(),
            DATABASE_ENGINE_NAME);

    return std::make_shared<S3Credentials>(access_key_id, secret_access_key, session_token);
}

std::shared_ptr<S3Credentials> getS3CredentialsFromNamedCollection(const String & collection_name)
{
    /// The database was authorized when it was created. Its readers need no grants on the collection.
    const auto collection = DB::NamedCollectionFactory::instance().get(collection_name, DB::Context::getGlobalContextInstance());
    return getS3CredentialsFromNamedCollection(*collection);
}

}

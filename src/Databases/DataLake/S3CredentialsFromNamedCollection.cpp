#include <Databases/DataLake/S3CredentialsFromNamedCollection.h>

#include <Databases/DataLake/DataLakeConstants.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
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

std::string_view trimTrailingSlashes(std::string_view endpoint)
{
    while (endpoint.ends_with('/'))
        endpoint.remove_suffix(1);
    return endpoint;
}

}

DB::NamedCollectionPtr getStorageCredentialsCollection(const String & collection_name)
{
    return DB::NamedCollectionFactory::instance().get(collection_name, DB::Context::getGlobalContextInstance());
}

void checkS3StorageType(const String & collection_name, DB::DatabaseDataLakeStorageType type)
{
    if (type != DB::DatabaseDataLakeStorageType::S3)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "The named collection `{}` with S3 credentials is an argument of the database engine, "
            "but the table is not stored on S3",
            collection_name);
}

void checkS3CollectionURL(const DB::NamedCollection & collection, std::string_view destination, const DB::ContextPtr & ddl_context)
{
    /// An `ALTER NAMED COLLECTION` can lock or change the URL without changing the keys.
    if (collection.has("url")
        && (destination.empty() || trimTrailingSlashes(collection.get<String>("url")) != trimTrailingSlashes(destination)))
    {
        if (ddl_context)
            DB::checkNamedCollectionOverride(collection, "url", ddl_context, DB::s3DatabaseSecretArguments());
        else
            DB::checkNamedCollectionOverrideLock(collection, "url");
    }
}

S3Credentials getS3CredentialsFromNamedCollection(
    const DB::NamedCollection & collection, std::string_view storage_endpoint, const DB::ContextPtr & ddl_context)
{
    if (!storage_endpoint.empty())
        checkS3CollectionURL(collection, storage_endpoint, ddl_context);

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

    if (collection.getOrDefault<bool>("no_sign_request", false) || collection.getOrDefault<bool>("use_environment_credentials", false))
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

    return S3Credentials(access_key_id, secret_access_key, session_token);
}

void addNamedCollectionCredentialsToEngineArgs(const S3Credentials & credentials, DB::ASTs & args)
{
    if (args.size() != 1)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Storage credentials specified in AST already");

    const auto add = [&](const String & name, std::string_view value)
    {
        args.push_back(
            DB::makeASTOperator("equals", DB::make_intrusive<DB::ASTIdentifier>(name), DB::make_intrusive<DB::ASTLiteral>(String(value))));
    };
    add("access_key_id", credentials.getAccessKeyId());
    add("secret_access_key", credentials.getSecretAccessKey());
    if (!credentials.getSessionToken().empty())
        add("session_token", credentials.getSessionToken());
}

}

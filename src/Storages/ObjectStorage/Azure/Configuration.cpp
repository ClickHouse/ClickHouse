#include "config.h"
#include <Poco/URI.h>
#include <Disks/IDisk.h>


#if USE_AZURE_BLOB_STORAGE

#include <Common/assert_cast.h>
#include <Common/StringUtils.h>
#include <Storages/ObjectStorage/Azure/Configuration.h>
#include <azure/storage/common/storage_credential.hpp>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/Azure/AzureSecretArguments.h>
#include <Disks/IO/ReadBufferFromAzureBlobStorage.h>
#include <Disks/IO/WriteBufferFromAzureBlobStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Formats/FormatFactory.h>
#include <IO/parseURI.h>
#include <azure/storage/blobs.hpp>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <azure/identity/managed_identity_credential.hpp>
#include <azure/identity/workload_identity_credential.hpp>
#include <azure/identity/client_secret_credential.hpp>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Common/RemoteHostFilter.h>
#include <Common/logger_useful.h>
#include <IO/StorageCredentialsProvider.h>

#include <atomic>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/ObjectStorage/Utils.h>
#include <TableFunctions/ITableFunction.h>
#include <base/scope_guard.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool azure_create_new_file_on_insert;
    extern const SettingsBool azure_ignore_file_doesnt_exist;
    extern const SettingsUInt64 azure_list_object_keys_size;
    extern const SettingsBool azure_skip_empty_files;
    extern const SettingsBool azure_skip_hidden_files;
    extern const SettingsBool azure_throw_on_zero_files_match;
    extern const SettingsBool azure_truncate_on_insert;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_azure;
}

namespace ServerSetting
{
    extern const ServerSettingsBool s3_load_table_anonymously_if_credentials_restricted;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

[[clang::no_destroy]] const std::unordered_set<std::string_view> required_configuration_keys = {
    "blob_path",
    "container",
};

[[clang::no_destroy]] const std::unordered_set<std::string_view> optional_configuration_keys = {
    "format",
    "compression",
    "structure",
    "compression_method",
    "account_name",
    "account_key",
    "connection_string",
    "storage_account_url",
    "partition_strategy",
    "partition_columns_in_data_file",
    "client_id",
    "tenant_id",
    "version_id",
};

static constexpr std::string_view metadata_key_prefix = "metadata.";

/// Azure requires metadata names to be valid C# identifiers.
static void validateBlobMetadataName(const String & name)
{
    auto is_start = [](char c) { return isAlphaASCII(c) || c == '_'; };
    if (name.empty() || !is_start(name[0])
        || !std::all_of(name.begin() + 1, name.end(), [&](char c) { return is_start(c) || isNumericASCII(c); }))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid Azure blob metadata name `{}`: it must start with a letter or underscore "
            "and contain only letters, digits and underscores",
            name);
}

/// The value is sent verbatim in an `x-ms-meta-*` header of an authenticated request.
static void validateBlobMetadataValue(const String & name, const String & value)
{
    if (value.empty() || !std::all_of(value.begin(), value.end(), isPrintableASCII))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid value of Azure blob metadata `{}`: it must be non-empty and contain only printable ASCII characters",
            name);
}

String StorageAzureConfiguration::getRawURI() const
{
    /// A disk adds a key prefix that the URL does not name.
    if (disk)
        return {};
    return ITableFunction::getAzureURIForAccessCheck(connection_params.getContainerURLWithoutSAS(), blob_path.path);
}

String StorageAzureConfiguration::getURIForAccessCheck(const String & write_path) const
{
    if (disk)
        return {};
    return ITableFunction::getAzureURIForAccessCheck(connection_params.getContainerURLWithoutSAS(), write_path);
}

SecretArgumentsSpec StorageAzureConfiguration::getSecretArgumentsSpec() const
{
    return azureTableEngineSecretArguments();
}

void StorageAzureConfiguration::check(ContextPtr context)
{
    auto url = parseURI(connection_params.getConnectionURLWithoutQuery());
    context->getGlobalContext()->getRemoteHostFilter().checkURL(url);

    /// A listing returns only blobs with a current version, so a deleted blob would be skipped silently.
    /// The read path also has the globs that hive partitioning and a queue add to the path.
    if (!blob_version_id.empty() && (blob_path.hasGlobs() || getPathForRead().hasGlobs()))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The `version_id` argument reads a version of a single blob, so it cannot be used with a path that "
            "lists blobs (globs, hive partitioning or a queue): {}",
            getPathForRead().path);

    StorageObjectStorageConfiguration::check(context);
}

StorageObjectStorageQuerySettings StorageAzureConfiguration::getQuerySettings(const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    return StorageObjectStorageQuerySettings{
        .truncate_on_insert = settings[Setting::azure_truncate_on_insert],
        .create_new_file_on_insert = settings[Setting::azure_create_new_file_on_insert],
        .schema_inference_use_cache = settings[Setting::schema_inference_use_cache_for_azure],
        .schema_inference_mode = settings[Setting::schema_inference_mode],
        .skip_empty_files = settings[Setting::azure_skip_empty_files],
        .list_object_keys_size = settings[Setting::azure_list_object_keys_size],
        .throw_on_zero_files_match = settings[Setting::azure_throw_on_zero_files_match],
        .ignore_non_existent_file = settings[Setting::azure_ignore_file_doesnt_exist],
        .skip_hidden_files = settings[Setting::azure_skip_hidden_files],
    };
}

ObjectStoragePtr StorageAzureConfiguration::createObjectStorage(ContextPtr context, bool is_readonly, StorageCredentialsProviderPtr credentials_provider) /// NOLINT
{
    assertInitialized();
    check(context);

    connection_params.anonymous_fallback_for_server_credentials = connection_params.forbid_implicit_credentials
        && is_loading_from_existing_metadata
        && (context->getGlobalContext()->getServerSettings()[ServerSetting::s3_load_table_anonymously_if_credentials_restricted]
            || force_anonymous_load_fallback);

    if (connection_params.anonymous_fallback_for_server_credentials && connection_params.checkOrDropServerManagedCredentials())
        LOG_WARNING(
            getLogger("StorageAzureConfiguration"),
            "Loading this table with an Azure client that has no credentials: its definition uses the server's "
            "own identity, which is restricted for user queries "
            "(s3_allow_server_credentials_in_user_queries = 0). It stays inaccessible until its credentials "
            "resolve to a permitted source; set s3_load_table_anonymously_if_credentials_restricted = 0 to "
            "fail loading instead.");

    /// Applies a SAS token of the credentials provider to the parameters. Returns false if the credentials have no token.
    auto apply_sas_token = [](const StorageCredentials & credentials, AzureBlobStorage::ConnectionParams & params)
    {
        const auto * sas_token = std::get_if<AzureSASToken>(&credentials.value);
        if (!sas_token)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected credentials type for Azure storage");
        if (sas_token->empty())
            return false;
        std::string sas{std::string_view(sas_token->token)};
        if (sas.front() == '?')
            sas.erase(0, 1);
        params.endpoint.sas_auth = std::move(sas);
        return true;
    };

    /// The provider may hold other credentials than those of the table definition, for example the ones for writes.
    auto storage_connection_params = connection_params;
    if (credentials_provider)
        apply_sas_token(credentials_provider->get(), storage_connection_params);

    auto settings = AzureBlobStorage::getRequestSettings(context->getSettingsRef());
    auto client = AzureBlobStorage::getContainerClient(storage_connection_params, is_readonly);

    AzureBlobStorage::ConnectionParamsRefreshCallback credentials_refresher;
    if (credentials_provider)
    {
        /// The generation of the credentials that the refreshed parameters were last built from. The provider requests new
        /// credentials only if nobody did it after this generation, so concurrent rejected requests ask the source once.
        auto applied_generation = std::make_shared<std::atomic<UInt64>>(credentials_provider->getGeneration());
        credentials_refresher = [credentials_provider, applied_generation, apply_sas_token, params = storage_connection_params]()
            -> std::optional<AzureBlobStorage::ConnectionParams>
        {
            if (!credentials_provider->refreshRejected(applied_generation->load()))
                return {};

            const auto generation = credentials_provider->getGeneration();
            auto new_params = params;
            if (!apply_sas_token(credentials_provider->get(), new_params))
                return {};
            applied_generation->store(generation);
            return new_params;
        };
    }

    return std::make_unique<AzureObjectStorage>(
        "AzureBlobStorage",
        std::move(client),
        std::move(settings),
        storage_connection_params,
        storage_connection_params.getContainer(),
        storage_connection_params.getConnectionURL(),
        /*common_key_prefix*/ "",
        blob_version_id,
        std::move(credentials_refresher),
        std::move(credentials_provider));
}

AzureBlobStorage::ConnectionParams getAzureConnectionParams(
    const String & connection_url,
    const String & container_name,
    const std::optional<String> & account_name,
    const std::optional<String> & account_key,
    const std::optional<String> & client_id,
    const std::optional<String> & tenant_id,
    ContextPtr local_context)
{
    AzureBlobStorage::ConnectionParams connection_params;
    auto request_settings = AzureBlobStorage::getRequestSettings(local_context->getSettingsRef());

    if (client_id || tenant_id)
    {
        if (!client_id || !tenant_id)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Both 'client_id' and 'tenant_id' need to be provided, but '{}' is missing", client_id ? "tenant_id" : "client_id");

        /// Same heuristic as AzureBlobStorage::isConnectionString: a URL starts with http.
        if (!connection_url.empty() && !connection_url.starts_with("http") && !connection_url.starts_with("abfss"))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Azure workload identity cannot be used with a connection_string; pass storage_account_url instead");

        connection_params.endpoint.storage_account_url = connection_url;
        connection_params.endpoint.container_name = container_name;
        Azure::Identity::WorkloadIdentityCredentialOptions options;
        options.ClientId = *client_id;
        options.TenantId = *tenant_id;
        connection_params.auth_method = std::make_shared<Azure::Identity::WorkloadIdentityCredential>(options);
        connection_params.workload_identity_client_id = *client_id;
        connection_params.workload_identity_tenant_id = *tenant_id;
    }

    if (account_name || account_key)
    {
        if (connection_params.auth_method.index() != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Both 'extra_credentials' with 'client_id' and 'tenant_id' and account credentials provided. Choose only one");

        if (!account_name || !account_key)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Both 'account_name' and 'account_key' need to be provided, but '{}' is missing", account_name ? "account_key" : "account_name");

        connection_params.endpoint.storage_account_url = connection_url;
        connection_params.endpoint.container_name = container_name;
        connection_params.endpoint.account_name = account_name.value_or("");
        connection_params.endpoint.account_key = account_key.value_or("");
        connection_params.endpoint.add_account_name_to_url = false;
        connection_params.auth_method = std::make_shared<Azure::Storage::StorageSharedKeyCredential>(*account_name, *account_key);
    }

    if (connection_params.auth_method.index() == 0)
    {
        AzureBlobStorage::processURL(connection_url, container_name, connection_params.endpoint, connection_params.auth_method);
    }

    connection_params.client_options = AzureBlobStorage::getClientOptions(local_context, local_context->getSettingsRef(), *request_settings, /*for_disk=*/ false);

    /// Captured here because the client is built later, sometimes from the global context.
    connection_params.forbid_implicit_credentials = local_context->shouldRestrictUserQueryS3Credentials();
    connection_params.follows_session_restriction = true;

    return connection_params;
}

void AzureStorageParsedArguments::fillBlobsFromURLCommon(String & connection_url, const String & suffix, const String & full_suffix)
{
    String container_name;

    auto pos_container = connection_url.find(suffix);

    if (pos_container != std::string::npos)
    {
        size_t host_end = pos_container + suffix.size();
        String container_blob_path = host_end < connection_url.size() ? connection_url.substr(host_end + 1) : "";
        connection_url.resize(host_end);
        auto pos_blob_path = container_blob_path.find('/');

        if (pos_blob_path != std::string::npos)
        {
            container_name = container_blob_path.substr(0, pos_blob_path);
            blob_path = container_blob_path.substr(pos_blob_path);
        }
    }

    /// Added for Unity Catalog on top of AzureBlobStorage
    // Sample abfss url : abfss://mycontainer@mydatalakestorage.dfs.core.windows.net/subdirectory/file.txt
    /// `abfs` and `abfss` name the same ADLS Gen2 storage; both carry `://` so a near-prefix scheme like `abfsx://` is not matched.
    if (connection_url.starts_with("abfss://") || connection_url.starts_with("abfs://"))
    {
        auto pos_slash = connection_url.find("://");
        auto pos_at = connection_url.find('@');
        auto pos_dot = connection_url.find('.');
        auto pos_net = connection_url.find(suffix);

        if (pos_slash == std::string::npos || pos_at == std::string::npos|| pos_dot == std::string::npos || pos_net == std::string::npos
            || pos_at <= pos_slash + 3 || pos_dot <= pos_at + 1)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect url format for an abfs/abfss url {}", connection_url);
        }
        auto container_name_abfss = connection_url.substr(pos_slash+3, pos_at-pos_slash-3);
        auto name = connection_url.substr(pos_at+1, pos_dot-pos_at-1);

        connection_params.endpoint.storage_account_url = "https://" + name + full_suffix;

        if (!container_name.empty())
        {
            blob_path.path = container_name + blob_path.path;
        }
        connection_params.endpoint.container_name = container_name_abfss;
    }
}


void AzureStorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    validateNamedCollection(collection, required_configuration_keys, optional_configuration_keys, isAzureBlobMetadataKey);

    String connection_url;
    String container_name;
    std::optional<String> account_name;
    std::optional<String> account_key;
    std::optional<String> client_id;
    std::optional<String> tenant_id;

    if (collection.has("connection_string"))
        connection_url = collection.get<String>("connection_string");
    else if (collection.has("storage_account_url"))
        connection_url = collection.get<String>("storage_account_url");

    container_name = collection.get<String>("container");
    blob_path = collection.get<String>("blob_path");

    if (collection.has("account_name"))
        account_name = collection.get<String>("account_name");

    if (collection.has("account_key"))
        account_key = collection.get<String>("account_key");

    if (collection.has("client_id"))
        client_id = collection.get<String>("client_id");

    if (collection.has("tenant_id"))
        tenant_id = collection.get<String>("tenant_id");

    structure = collection.getOrDefault<String>("structure", "auto");
    format = collection.getOrDefault<String>("format", format);
    if (collection.hasAny({"compression_method", "compression"}))
    {
        compression_method = collection.getOrDefault<String>("compression_method", collection.getOrDefault<String>("compression", "auto"));
        compression_method_user_provided = true;
    }
    blob_version_id = collection.getOrDefault<String>("version_id", "");

    if (collection.has("partition_strategy"))
    {
        const auto partition_strategy_name = collection.get<std::string>("partition_strategy");
        const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);

        if (!partition_strategy_type_opt)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy {} is not supported", partition_strategy_name);
        }

        partition_strategy_type = partition_strategy_type_opt.value();
        partition_strategy_was_set = true;
    }

    if (collection.has("partition_columns_in_data_file"))
    {
        partition_columns_in_data_file = collection.get<bool>("partition_columns_in_data_file");
        partition_columns_in_data_file_was_set = true;
    }
    else
        partition_columns_in_data_file = partition_strategy_type != PartitionStrategyFactory::StrategyType::HIVE;

    connection_params = getAzureConnectionParams(connection_url, container_name, account_name, account_key, client_id, tenant_id, context);

    for (const auto & key : collection.getKeys())
    {
        if (!isAzureBlobMetadataKey(key))
            continue;
        String name = key.substr(metadata_key_prefix.size());
        validateBlobMetadataName(name);
        String value = collection.get<String>(key);
        validateBlobMetadataValue(name, value);

        /// Azure metadata names are case-insensitive, and the SDK sends them in lowercase.
        toLowerASCII(name);
        if (!connection_params.blob_metadata.emplace(name, std::move(value)).second)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Duplicate Azure blob metadata name `{}`: metadata names are case-insensitive",
                name);
    }
}

static ASTPtr extractExtraCredentials(ASTs & args)
{
    for (size_t i = 0; i != args.size(); ++i)
    {
        const auto * ast_function = args[i]->as<ASTFunction>();
        if (ast_function && ast_function->name == "extra_credentials")
        {
            auto credentials = args[i];
            args.erase(args.begin() + i);
            return credentials;
        }
    }
    return nullptr;
}

/// Returns the number of arguments before the trailing `identifier = value` arguments.
static size_t countPositionalArguments(const ASTs & args)
{
    size_t count = args.size();
    while (count > 0)
    {
        const auto * function = args[count - 1]->as<ASTFunction>();
        if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2
            || !function->arguments->children[0]->as<ASTIdentifier>())
            break;
        --count;
    }
    return count;
}

bool AzureStorageParsedArguments::collectCredentials(
    ASTPtr maybe_credentials, std::optional<String> & client_id, std::optional<String> & tenant_id, ContextPtr local_context)
{
    if (!maybe_credentials)
        return false;

    client_id = {};
    tenant_id = {};

    const auto * credentials_ast_function = maybe_credentials->as<ASTFunction>();
    if (!credentials_ast_function || credentials_ast_function->name != "extra_credentials")
        return false;

    const auto * credentials_function_args_expr = assert_cast<const ASTExpressionList *>(credentials_ast_function->arguments.get());
    auto credentials_function_args = credentials_function_args_expr->children;

    for (auto & credential_arg : credentials_function_args)
    {
        const auto * credential_ast = credential_arg->as<ASTFunction>();
        if (!credential_ast || credential_ast->name != "equals")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credentials argument is incorrect");

        auto * credential_args_expr = assert_cast<ASTExpressionList *>(credential_ast->arguments.get());
        auto & credential_args = credential_args_expr->children;
        if (credential_args.size() != 2)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Credentials argument is incorrect: expected 2 arguments, got {}",
                credential_args.size());

        credential_args[0] = evaluateConstantExpressionOrIdentifierAsLiteral(credential_args[0], local_context);
        auto arg_name_value = credential_args[0]->as<ASTLiteral>()->value;
        if (arg_name_value.getType() != Field::Types::Which::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as credential name");
        auto arg_name = arg_name_value.safeGet<String>();

        credential_args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(credential_args[1], local_context);
        auto arg_value = credential_args[1]->as<ASTLiteral>()->value;
        if (arg_value.getType() != Field::Types::Which::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as credential value");
        else if (arg_name == "client_id")
            client_id = arg_value.safeGet<String>();
        else if (arg_name == "tenant_id")
            tenant_id = arg_value.safeGet<String>();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid credential argument found: {}", arg_name);
    }

    return true;
}

void AzureStorageParsedArguments::fromDisk(DiskPtr disk, ASTs & args, ContextPtr context, bool with_structure)
{
    auto object_storage = getInnermostObjectStorage(disk->getObjectStorage());
    const auto & azure_object_storage = assert_cast<const AzureObjectStorage &>(*object_storage);

    connection_params = azure_object_storage.getConnectionParameters();
    ParseFromDiskResult parsing_result = parseFromDisk(args, with_structure, context, disk->getPath());

    blob_path = "/" + parsing_result.path_suffix;

    if (parsing_result.format.has_value())
        format = *parsing_result.format;
    if (parsing_result.compression_method.has_value())
        compression_method = *parsing_result.compression_method;
    if (parsing_result.structure.has_value())
        structure = *parsing_result.structure;
}

void AzureStorageParsedArguments::initializeForOneLake(ASTs & args, ContextPtr context, bool use_blob_endpoint)
{
    if (args.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only one argument should be provided in OneLake catalog");

    String connection_url = checkAndGetLiteralArgument<String>(args[0], "connection_string/storage_account_url");

    const String full_suffix = use_blob_endpoint ? ".blob.fabric.microsoft.com" : ".dfs.fabric.microsoft.com";
    fillBlobsFromURLCommon(connection_url, ".com", full_suffix);

    connection_params.endpoint.container_already_exists = true;

    auto request_settings = AzureBlobStorage::getRequestSettings(context->getSettingsRef());
    connection_params.client_options = AzureBlobStorage::getClientOptions(context, context->getSettingsRef(), *request_settings, /*for_disk=*/ false);
}

void AzureStorageParsedArguments::fromAST(ASTs & engine_args, ContextPtr context, bool with_structure)
{
    auto extra_credentials = extractExtraCredentials(engine_args);
    /// engine_args is the persisted engine definition; keep the credentials in it.
    SCOPE_EXIT({
        if (extra_credentials)
            engine_args.push_back(extra_credentials);
    });

    const size_t count = countPositionalArguments(engine_args);
    /// Like the positional arguments, the key-value arguments are persisted with evaluated values.
    for (size_t i = count; i < engine_args.size(); ++i)
    {
        const auto & key_value = engine_args[i]->as<ASTFunction &>().arguments->children;
        engine_args[i] = makeASTOperator("equals", key_value[0], evaluateConstantExpressionOrIdentifierAsLiteral(key_value[1], context));
    }
    const auto key_value_args = parseKeyValueArguments(ASTs(engine_args.begin() + count, engine_args.end()), context);
    for (const auto & [key, _] : key_value_args)
    {
        if (key != "partition_strategy" && key != "partition_columns_in_data_file" && key != "version_id")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected key-value argument `{}`: only `partition_strategy`, `partition_columns_in_data_file` "
                "and `version_id` can be passed as key-value arguments",
                key);
    }

    if (!key_value_args.empty() && count < 3)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Key-value arguments require at least three positional arguments: "
            "connection string or storage account URL, container name and blob path");

    if (count == 0 || count > AzureStorageParsedArguments::getMaxNumberOfArguments(with_structure))
    {
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage AzureBlobStorage requires 1 to {} arguments. All supported signatures:\n{}",
            AzureStorageParsedArguments::getMaxNumberOfArguments(with_structure),
            AzureStorageParsedArguments::getSignatures(with_structure));
    }

    for (size_t i = 0; i < count; ++i)
        engine_args[i] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[i], context);

    /// This is only for lightweight loading of tables, so does not contain credentials
    /// for listing tables of Unity Catalog
    if (count == 1)
    {
        connection_params.endpoint.storage_account_url
            = checkAndGetLiteralArgument<String>(engine_args[0], "connection_string/storage_account_url");
        connection_params.endpoint.container_already_exists = true;
        return;
    }

    if (count == 2)
    {
        String connection_url = checkAndGetLiteralArgument<String>(engine_args[0], "connection_string/storage_account_url");
        String sas_token = checkAndGetLiteralArgument<String>(engine_args[1], "sas_token");
        fillBlobsFromURLCommon(connection_url, ".net", ".blob.core.windows.net");
        connection_params.endpoint.sas_auth = sas_token;

        return;
    }

    std::unordered_map<std::string_view, size_t> engine_args_to_idx;


    String connection_url = checkAndGetLiteralArgument<String>(engine_args[0], "connection_string/storage_account_url");
    String container_name = checkAndGetLiteralArgument<String>(engine_args[1], "container");
    blob_path = checkAndGetLiteralArgument<String>(engine_args[2], "blobpath");

    std::optional<String> account_name;
    std::optional<String> account_key;
    std::optional<String> client_id;
    std::optional<String> tenant_id;

    collectCredentials(extra_credentials, client_id, tenant_id, context);

    auto is_format_arg = [] (const std::string & s) -> bool
    {
        return s == "auto" || FormatFactory::instance().getAllFormats().contains(Poco::toLower(s));
    };

    if (count == 4)
    {
        auto fourth_arg = checkAndGetLiteralArgument<String>(engine_args[3], "format/account_name");
        if (is_format_arg(fourth_arg))
        {
            format = fourth_arg;
        }
        else
        {
            if (with_structure)
                structure = fourth_arg;
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Unknown format or account name specified without account key: {}", fourth_arg);
        }
    }
    else if (count == 5)
    {
        auto fourth_arg = checkAndGetLiteralArgument<String>(engine_args[3], "format/account_name");
        if (is_format_arg(fourth_arg))
        {
            format = fourth_arg;
            compression_method = checkAndGetLiteralArgument<String>(engine_args[4], "compression");
            compression_method_user_provided = true;
        }
        else
        {
            account_name = fourth_arg;
            account_key = checkAndGetLiteralArgument<String>(engine_args[4], "account_key");
        }
    }
    else if (count == 6)
    {
        auto fourth_arg = checkAndGetLiteralArgument<String>(engine_args[3], "format/account_name");
        if (is_format_arg(fourth_arg))
        {
            format = fourth_arg;
            compression_method = checkAndGetLiteralArgument<String>(engine_args[4], "compression");
            compression_method_user_provided = true;

            auto sixth_arg = checkAndGetLiteralArgument<String>(engine_args[5], "partition_strategy/structure");
            if (magic_enum::enum_contains<PartitionStrategyFactory::StrategyType>(sixth_arg, magic_enum::case_insensitive))
            {
                partition_strategy_type
                    = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(sixth_arg, magic_enum::case_insensitive).value();
                partition_strategy_was_set = true;
            }
            else
            {
                if (with_structure)
                {
                    structure = sixth_arg;
                }
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown partition strategy {}", sixth_arg);
            }
        }
        else
        {
            account_name = fourth_arg;
            account_key = checkAndGetLiteralArgument<String>(engine_args[4], "account_key");
            auto sixth_arg = checkAndGetLiteralArgument<String>(engine_args[5], "format/structure");
            if (is_format_arg(sixth_arg))
            {
                format = sixth_arg;
            }
            else
            {
                if (with_structure)
                    structure = sixth_arg;
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown format {}", sixth_arg);
            }
        }
    }
    else if (count == 7)
    {
        const auto fourth_arg = checkAndGetLiteralArgument<String>(engine_args[3], "format/account_name");

        if (is_format_arg(fourth_arg))
        {
            format = fourth_arg;
            compression_method = checkAndGetLiteralArgument<String>(engine_args[4], "compression");
            compression_method_user_provided = true;
            const auto partition_strategy_name = checkAndGetLiteralArgument<String>(engine_args[5], "partition_strategy");
            const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);

            if (!partition_strategy_type_opt)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown partition strategy {}", partition_strategy_name);
            }

            partition_strategy_type = partition_strategy_type_opt.value();
            partition_strategy_was_set = true;

            /// If it's of type String, then it is not `partition_columns_in_data_file`
            if (const auto seventh_arg = tryGetLiteralArgument<String>(engine_args[6], "structure/partition_columns_in_data_file"))
            {
                if (with_structure)
                {
                    structure = seventh_arg.value();
                }
                else
                {
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected `partition_columns_in_data_file` of type boolean, but found: {}", seventh_arg.value());
                }
            }
            else
            {
                partition_columns_in_data_file = checkAndGetLiteralArgument<bool>(engine_args[6], "partition_columns_in_data_file");
                partition_columns_in_data_file_was_set = true;
            }
        }
        else
        {
            if (!with_structure && is_format_arg(fourth_arg))
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Format and compression must be last arguments");
            }

            account_name = fourth_arg;
            account_key = checkAndGetLiteralArgument<String>(engine_args[4], "account_key");
            auto sixth_arg = checkAndGetLiteralArgument<String>(engine_args[5], "format/account_name");
            if (!is_format_arg(sixth_arg))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown format {}", sixth_arg);
            format = sixth_arg;
            compression_method = checkAndGetLiteralArgument<String>(engine_args[6], "compression");
            compression_method_user_provided = true;
        }
    }
    else if (count == 8)
    {
        auto fourth_arg = checkAndGetLiteralArgument<String>(engine_args[3], "format/account_name");

        if (is_format_arg(fourth_arg))
        {
            if (!with_structure)
            {
                /// If the fourth argument is a format, then it means a connection string is being used.
                /// When using a connection string, the function only accepts 8 arguments in case `with_structure=true`
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid sequence / combination of arguments");
            }
            format = fourth_arg;
            compression_method = checkAndGetLiteralArgument<String>(engine_args[4], "compression");
            compression_method_user_provided = true;
            const auto partition_strategy_name = checkAndGetLiteralArgument<String>(engine_args[5], "partition_strategy");
            const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);

            if (!partition_strategy_type_opt)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown partition strategy {}", partition_strategy_name);
            }

            partition_strategy_type = partition_strategy_type_opt.value();
            partition_strategy_was_set = true;
            partition_columns_in_data_file = checkAndGetLiteralArgument<bool>(engine_args[6], "partition_columns_in_data_file");
            partition_columns_in_data_file_was_set = true;
            structure = checkAndGetLiteralArgument<String>(engine_args[7], "structure");
        }
        else
        {
            account_name = fourth_arg;
            account_key = checkAndGetLiteralArgument<String>(engine_args[4], "account_key");
            auto sixth_arg = checkAndGetLiteralArgument<String>(engine_args[5], "format");
            if (!is_format_arg(sixth_arg))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown format {}", sixth_arg);
            format = sixth_arg;
            compression_method = checkAndGetLiteralArgument<String>(engine_args[6], "compression");
            compression_method_user_provided = true;

            auto eighth_arg = checkAndGetLiteralArgument<String>(engine_args[7], "partition_strategy/structure");
            if (magic_enum::enum_contains<PartitionStrategyFactory::StrategyType>(eighth_arg, magic_enum::case_insensitive))
            {
                partition_strategy_type
                    = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(eighth_arg, magic_enum::case_insensitive).value();
                partition_strategy_was_set = true;
            }
            else
            {
                if (with_structure)
                {
                    structure = eighth_arg;
                }
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown partition strategy {}", eighth_arg);
            }
        }
    }
    else if (count == 9)
    {
        auto fourth_arg = checkAndGetLiteralArgument<String>(engine_args[3], "format/account_name");
        account_name = fourth_arg;
        account_key = checkAndGetLiteralArgument<String>(engine_args[4], "account_key");
        auto sixth_arg = checkAndGetLiteralArgument<String>(engine_args[5], "format");
        if (!is_format_arg(sixth_arg))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown format {}", sixth_arg);
        format = sixth_arg;
        compression_method = checkAndGetLiteralArgument<String>(engine_args[6], "compression");
        compression_method_user_provided = true;

        const auto partition_strategy_name = checkAndGetLiteralArgument<String>(engine_args[7], "partition_strategy");
        const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);

        if (!partition_strategy_type_opt)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown partition strategy {}", partition_strategy_name);
        }
        partition_strategy_type = partition_strategy_type_opt.value();
        partition_strategy_was_set = true;
        /// If it's of type String, then it is not `partition_columns_in_data_file`
        if (const auto nineth_arg = tryGetLiteralArgument<String>(engine_args[8], "structure/partition_columns_in_data_file"))
        {
            if (with_structure)
            {
                structure = nineth_arg.value();
            }
            else
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected `partition_columns_in_data_file` of type boolean, but found: {}", nineth_arg.value());
            }
        }
        else
        {
            partition_columns_in_data_file = checkAndGetLiteralArgument<bool>(engine_args[8], "partition_columns_in_data_file");
            partition_columns_in_data_file_was_set = true;
        }
    }
    else if (count == 10 && with_structure)
    {
        auto fourth_arg = checkAndGetLiteralArgument<String>(engine_args[3], "format/account_name");
        account_name = fourth_arg;
        account_key = checkAndGetLiteralArgument<String>(engine_args[4], "account_key");
        auto sixth_arg = checkAndGetLiteralArgument<String>(engine_args[5], "format");
        if (!is_format_arg(sixth_arg))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown format {}", sixth_arg);
        format = sixth_arg;
        compression_method = checkAndGetLiteralArgument<String>(engine_args[6], "compression");
        compression_method_user_provided = true;

        const auto partition_strategy_name = checkAndGetLiteralArgument<String>(engine_args[7], "partition_strategy");
        const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);

        if (!partition_strategy_type_opt)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown partition strategy {}", partition_strategy_name);
        }
        partition_strategy_type = partition_strategy_type_opt.value();
        partition_strategy_was_set = true;
        partition_columns_in_data_file = checkAndGetLiteralArgument<bool>(engine_args[8], "partition_columns_in_data_file");
        partition_columns_in_data_file_was_set = true;
        structure = checkAndGetLiteralArgument<String>(engine_args[9], "structure");
    }

    if (auto it = key_value_args.find("partition_strategy"); it != key_value_args.end())
    {
        if (partition_strategy_was_set)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "`partition_strategy` is specified both as a positional and as a key-value argument");

        const auto & partition_strategy_name = it->second.safeGet<String>();
        const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);
        if (!partition_strategy_type_opt)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown partition strategy {}", partition_strategy_name);

        partition_strategy_type = partition_strategy_type_opt.value();
        partition_strategy_was_set = true;
    }

    if (auto it = key_value_args.find("partition_columns_in_data_file"); it != key_value_args.end())
    {
        if (partition_columns_in_data_file_was_set)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`partition_columns_in_data_file` is specified both as a positional and as a key-value argument");

        partition_columns_in_data_file = it->second.safeGet<bool>();
        partition_columns_in_data_file_was_set = true;
    }

    if (auto it = key_value_args.find("version_id"); it != key_value_args.end())
        blob_version_id = it->second.safeGet<String>();

    /// A key-value strategy gets the same default as the named-collection form.
    if (key_value_args.contains("partition_strategy") && !partition_columns_in_data_file_was_set)
        partition_columns_in_data_file = partition_strategy_type != PartitionStrategyFactory::StrategyType::HIVE;

    connection_params = getAzureConnectionParams(connection_url, container_name, account_name, account_key, client_id, tenant_id, context);
}

static void addStructureAndFormatToArgsIfNeededAzure(
    ASTs & args,
    const String & structure_,
    const String & format_,
    ContextPtr context,
    bool with_structure,
    bool is_replayed_definition)
{
    if (auto collection = tryGetNamedCollectionWithOverrides(args, context, azureTableEngineSecretArguments(), true, nullptr, nullptr, nullptr, is_replayed_definition))
    {
        /// In case of named collection, just add key-value pairs "format='...', structure='...'"
        /// at the end of arguments to override existed format and structure with "auto" values.
        if (collection->getOrDefault<String>("format", "auto") == "auto")
        {
            ASTs format_equal_func_args = {make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format_)};
            auto format_equal_func = makeASTOperator("equals", std::move(format_equal_func_args));
            args.push_back(format_equal_func);
        }
        if (with_structure && collection->getOrDefault<String>("structure", "auto") == "auto")
        {
            ASTs structure_equal_func_args = {make_intrusive<ASTIdentifier>("structure"), make_intrusive<ASTLiteral>(structure_)};
            auto structure_equal_func = makeASTOperator("equals", std::move(structure_equal_func_args));
            args.push_back(structure_equal_func);
        }
    }
    else
    {
        /// extra_credentials is not a constant expression; take it out while rewriting.
        auto extra_credentials = extractExtraCredentials(args);

        /// The trailing key-value arguments are appended back after the positional ones.
        const size_t count = countPositionalArguments(args);
        ASTs key_value_args(args.begin() + count, args.end());
        args.resize(count);

        if (args.size() < 3 || args.size() > AzureStorageParsedArguments::getMaxNumberOfArguments())
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Expected 3 to {} arguments in table function azureBlobStorage, got {}",
                AzureStorageParsedArguments::getMaxNumberOfArguments(),
                args.size());

        for (auto & arg : args)
            arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

        auto structure_literal = make_intrusive<ASTLiteral>(structure_);
        auto format_literal = make_intrusive<ASTLiteral>(format_);
        auto is_format_arg = [] (const std::string & s) -> bool
        {
            return s == "auto" || FormatFactory::instance().getAllFormats().contains(Poco::toLower(s));
        };

        /// (connection_string, container_name, blobpath)
        if (args.size() == 3)
        {
            args.push_back(format_literal);
            if (with_structure)
            {
                /// Add compression = "auto" before structure argument.
                args.push_back(make_intrusive<ASTLiteral>("auto"));
                args.push_back(structure_literal);
            }
        }
        /// (connection_string, container_name, blobpath, structure) or
        /// (connection_string, container_name, blobpath, format)
        /// We can distinguish them by looking at the 4-th argument: check if it's format name or not.
        else if (args.size() == 4)
        {
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/account_name/structure");
            /// (..., format) -> (..., format, compression, structure)
            if (is_format_arg(fourth_arg))
            {
                if (fourth_arg == "auto")
                    args[3] = format_literal;
                if (with_structure)
                {
                    /// Add compression=auto before structure argument.
                    args.push_back(make_intrusive<ASTLiteral>("auto"));
                    args.push_back(structure_literal);
                }
            }
            /// (..., structure) -> (..., format, compression, structure)
            else if (with_structure)
            {
                auto structure_arg = args.back();
                args[3] = format_literal;
                /// Add compression=auto before structure argument.
                args.push_back(make_intrusive<ASTLiteral>("auto"));
                if (fourth_arg == "auto")
                    args.push_back(structure_literal);
                else
                    args.push_back(structure_arg);
            }
        }
        /// (connection_string, container_name, blobpath, format, compression) or
        /// (storage_account_url, container_name, blobpath, account_name, account_key)
        /// We can distinguish them by looking at the 4-th argument: check if it's format name or not.
        else if (args.size() == 5)
        {
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/account_name");
            /// (..., format, compression) -> (..., format, compression, structure)
            if (is_format_arg(fourth_arg))
            {
                if (fourth_arg == "auto")
                    args[3] = format_literal;
                if (with_structure)
                    args.push_back(structure_literal);
            }
            /// (..., account_name, account_key) -> (..., account_name, account_key, format, compression, structure)
            else
            {
                args.push_back(format_literal);
                if (with_structure)
                {
                    /// Add compression=auto before structure argument.
                    args.push_back(make_intrusive<ASTLiteral>("auto"));
                    args.push_back(structure_literal);
                }
            }
        }
        /// (connection_string, container_name, blobpath, format, compression, structure) or
        /// (storage_account_url, container_name, blobpath, account_name, account_key, structure) or
        /// (storage_account_url, container_name, blobpath, account_name, account_key, format)
        else if (args.size() == 6)
        {
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/account_name");
            auto sixth_arg = checkAndGetLiteralArgument<String>(args[5], "format/structure");

            /// (..., format, compression, structure)
            if (is_format_arg(fourth_arg))
            {
                if (fourth_arg == "auto")
                    args[3] = format_literal;
                if (with_structure && checkAndGetLiteralArgument<String>(args[5], "structure") == "auto")
                    args[5] = structure_literal;
            }
            /// (..., account_name, account_key, format) -> (..., account_name, account_key, format, compression, structure)
            else if (is_format_arg(sixth_arg))
            {
                if (sixth_arg == "auto")
                    args[5] = format_literal;
                if (with_structure)
                {
                    /// Add compression=auto before structure argument.
                    args.push_back(make_intrusive<ASTLiteral>("auto"));
                    args.push_back(structure_literal);
                }
            }
            /// (..., account_name, account_key, structure) -> (..., account_name, account_key, format, compression, structure)
            else if (with_structure)
            {
                auto structure_arg = args.back();
                args[5] = format_literal;
                /// Add compression=auto before structure argument.
                args.push_back(make_intrusive<ASTLiteral>("auto"));
                if (sixth_arg == "auto")
                    args.push_back(structure_literal);
                else
                    args.push_back(structure_arg);
            }
        }
        /// (connection_string, container_name, blobpath, format, compression, partition_strategy, structure) or
        /// (connection_string, container_name, blobpath, format, compression, partition_strategy, partition_columns_in_data_file) or
        /// (storage_account_url, container_name, blobpath, account_name, account_key, format, compression)
        else if (args.size() == 7)
        {
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/account_name");
            if (is_format_arg(fourth_arg))
            {
                if (fourth_arg == "auto")
                    args[3] = format_literal;
                /// (..., partition_strategy, structure)
                if (const auto seventh_arg = tryGetLiteralArgument<String>(args[6], "structure/partition_columns_in_data_file"))
                {
                    if (with_structure && *seventh_arg == "auto")
                        args[6] = structure_literal;
                }
                /// (..., partition_strategy, partition_columns_in_data_file) -> (..., partition_strategy, partition_columns_in_data_file, structure)
                else if (with_structure)
                    args.push_back(structure_literal);
            }
            /// (..., account_name, account_key, format, compression) -> (..., account_name, account_key, format, compression, structure)
            else
            {
                if (checkAndGetLiteralArgument<String>(args[5], "format") == "auto")
                    args[5] = format_literal;
                if (with_structure)
                    args.push_back(structure_literal);
            }
        }
        /// (storage_account_url, container_name, blobpath, account_name, account_key, format, compression, structure)
        else if (args.size() == 8)
        {
            if (checkAndGetLiteralArgument<String>(args[5], "format") == "auto")
                args[5] = format_literal;
            if (with_structure && checkAndGetLiteralArgument<String>(args[7], "structure") == "auto")
                args[7] = structure_literal;
        }

        args.insert(args.end(), key_value_args.begin(), key_value_args.end());
        if (extra_credentials)
            args.push_back(extra_credentials);
    }
}

void StorageAzureConfiguration::initializeFromParsedArguments(const AzureStorageParsedArguments & parsed_arguments)
{
    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);
    blob_path = parsed_arguments.blob_path;
    connection_params = parsed_arguments.connection_params;
    blob_version_id = parsed_arguments.blob_version_id;

    /// A data lake table has many files, and a version ID belongs to one blob.
    if (!blob_version_id.empty() && isDataLakeConfiguration())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `version_id` argument cannot be used with a data lake table");
}

std::string StorageAzureConfiguration::getMetadataLocationURI() const
{
    /// `abfss://` is served by the Data Lake Storage endpoint of the same account, both for
    /// Fabric (`onelake.dfs.fabric.microsoft.com`) and for regular storage accounts
    /// (`account.dfs.core.windows.net`), so the Blob label of the configured endpoint is rewritten.
    static constexpr std::string_view blob_label = ".blob.";
    static constexpr std::string_view dfs_label = ".dfs.";

    std::string host = Poco::URI(connection_params.endpoint.storage_account_url).getHost();
    if (const auto blob_label_pos = host.find(blob_label); blob_label_pos != std::string::npos)
        host.replace(blob_label_pos, blob_label.size(), dfs_label);

    return fmt::format("abfss://{}@{}/{}", getNamespace(), host, getRawPath().path);
}

void StorageAzureConfiguration::addStructureAndFormatToArgsIfNeeded(
    ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure)
{
    /// The OneLake signature is a single storage URL: the account and the container are
    /// derived from it, and the format is dictated by the data lake metadata, so the
    /// `azureBlobStorage` signatures do not apply and there is nothing to add.
    if (is_onelake)
        return;

    if (disk)
    {
        if (format == "auto")
        {
            ASTs format_equal_func_args = {make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format_)};
            auto format_equal_func = makeASTFunction("equals", std::move(format_equal_func_args));
            args.push_back(format_equal_func);
        }
        if (structure == "auto")
        {
            ASTs structure_equal_func_args = {make_intrusive<ASTIdentifier>("structure"), make_intrusive<ASTLiteral>(structure_)};
            auto structure_equal_func = makeASTFunction("equals", std::move(structure_equal_func_args));
            args.push_back(structure_equal_func);
        }
        return;
    }
    addStructureAndFormatToArgsIfNeededAzure(args, structure_, format_, context, with_structure, is_replayed_definition);
}

void StorageAzureConfiguration::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    AzureStorageParsedArguments parsed_arguments;
    parsed_arguments.fromNamedCollection(collection, context);
    initializeFromParsedArguments(parsed_arguments);
    setPaths({parsed_arguments.blob_path});
}

void StorageAzureConfiguration::fromAST(ASTs & engine_args, ContextPtr context, bool with_structure)
{
    AzureStorageParsedArguments parsed_arguments;
    if (is_onelake)
    {
        parsed_arguments.initializeForOneLake(engine_args, context, onelake_use_blob_endpoint);
        if (onelake_access_token_provider)
        {
            /// Refresh-token mode (`onelake_refresh_token`): the catalog client renews access
            /// tokens with the refresh token, and every storage request asks it for a valid one.
            parsed_arguments.connection_params.auth_method = std::make_shared<AzureBlobStorage::TokenProviderCredential>(
                onelake_access_token_provider
            );
        }
        else if (!onelake_access_token.empty())
        {
            /// Pre-obtained bearer token from `onelake_bearer_token`.
            /// Use epoch as the expiry time. There is no refresh -- the database must be
            /// recreated with a new token once it expires.
            parsed_arguments.connection_params.auth_method = std::make_shared<AzureBlobStorage::StaticCredential>(
                onelake_access_token,
                std::chrono::system_clock::time_point{}
            );
        }
        else
        {
            parsed_arguments.connection_params.auth_method = std::make_shared<Azure::Identity::ClientSecretCredential>(
                onelake_tenant_id,
                onelake_client_id,
                std::string(onelake_client_secret)
            );
        }
    }
    else
    {
        parsed_arguments.fromAST(engine_args, context, with_structure);
    }
    initializeFromParsedArguments(parsed_arguments);
    setPaths({parsed_arguments.blob_path});
}

void StorageAzureConfiguration::fromDisk(const String & disk_name, ASTs & args, ContextPtr context, bool with_structure)
{
    AzureStorageParsedArguments parsed_arguments;
    disk = context->getDisk(disk_name);
    parsed_arguments.fromDisk(disk, args, context, with_structure);
    initializeFromParsedArguments(parsed_arguments);
    setPathForRead(parsed_arguments.blob_path.path + "/");
    setPaths({parsed_arguments.blob_path.path + "/"});
}


}
#endif

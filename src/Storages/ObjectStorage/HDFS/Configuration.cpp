#include <Storages/ObjectStorage/HDFS/Configuration.h>

#if USE_HDFS
#include <Common/logger_useful.h>
#include <Common/RemoteHostFilter.h>
#include <Core/Settings.h>
#include <Parsers/IAST.h>
#include <Formats/FormatFactory.h>
#include <IO/parseURI.h>
#include <Disks/DiskObjectStorage/ObjectStorages/HDFS/HDFSObjectStorage.h>

#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>

#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool hdfs_create_new_file_on_insert;
    extern const SettingsUInt64 hdfs_split_on_write_by_size_bytes;
    extern const SettingsBool hdfs_ignore_file_doesnt_exist;
    extern const SettingsUInt64 hdfs_replication;
    extern const SettingsBool hdfs_skip_empty_files;
    extern const SettingsBool hdfs_skip_hidden_files;
    extern const SettingsBool hdfs_throw_on_zero_files_match;
    extern const SettingsBool hdfs_truncate_on_insert;
    extern const SettingsUInt64 remote_read_min_bytes_for_seek;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_hdfs;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

static constexpr std::array<std::string_view, 6> named_collection_keys
    = {"url", "filename", "format", "compression_method", "compression", "structure"};

SecretArgumentsSpec hdfsSecretArguments()
{
    return {.destination_keys = {"url"}};
}

SecretArgumentsSpec StorageHDFSConfiguration::getSecretArgumentsSpec() const
{
    return hdfsSecretArguments();
}

void StorageHDFSConfiguration::check(ContextPtr context)
{
    context->getRemoteHostFilter().checkURL(parseURI(url));
    checkHDFSURL(fs::path(url) / path.path.substr(1));
    StorageObjectStorageConfiguration::check(context);
}

ObjectStoragePtr StorageHDFSConfiguration::createObjectStorage( /// NOLINT
    ContextPtr context,
    bool /* is_readonly */,
    CredentialsConfigurationCallback /*refresh_credentials_callback*/)
{
    assertInitialized();
    const auto & settings = context->getSettingsRef();
    auto hdfs_settings = std::make_unique<HDFSObjectStorageSettings>(settings[Setting::remote_read_min_bytes_for_seek], settings[Setting::hdfs_replication]);
    hdfs_settings->read_only = read_only;
    return std::make_shared<HDFSObjectStorage>(
        url, std::move(hdfs_settings), context->getConfigRefSlow(), /* lazy_initialize */true);
}

StorageObjectStorageQuerySettings StorageHDFSConfiguration::getQuerySettings(const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    return StorageObjectStorageQuerySettings{
        .truncate_on_insert = settings[Setting::hdfs_truncate_on_insert],
        .create_new_file_on_insert = settings[Setting::hdfs_create_new_file_on_insert],
        .split_on_write_by_size_bytes = settings[Setting::hdfs_split_on_write_by_size_bytes],
        .schema_inference_use_cache = settings[Setting::schema_inference_use_cache_for_hdfs],
        .schema_inference_mode = settings[Setting::schema_inference_mode],
        .skip_empty_files = settings[Setting::hdfs_skip_empty_files],
        .list_object_keys_size = 0, /// HDFS does not support listing in batches.
        .throw_on_zero_files_match = settings[Setting::hdfs_throw_on_zero_files_match],
        .ignore_non_existent_file = settings[Setting::hdfs_ignore_file_doesnt_exist],
        .skip_hidden_files = settings[Setting::hdfs_skip_hidden_files],
    };
}

void HDFSStorageParsedArguments::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    if (args.empty() || args.size() > getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage HDFS requires 1 to {} arguments. All supported signatures:\n{}",
            getMaxNumberOfArguments(with_structure),
            getSignatures(with_structure));

    url_str = checkAndGetLiteralArgument<String>(args[0], "url");

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    if (args.size() > 1)
    {
        format = checkAndGetLiteralArgument<String>(args[1], "format_name");
    }

    if (with_structure)
    {
        if (args.size() > 2)
        {
            structure = checkAndGetLiteralArgument<String>(args[2], "structure");
        }
        if (args.size() > 3)
        {
            compression_method = checkAndGetLiteralArgument<String>(args[3], "compression_method");
            compression_method_user_provided = true;
        }
    }
    else if (args.size() > 2)
    {
        compression_method = checkAndGetLiteralArgument<String>(args[2], "compression_method");
        compression_method_user_provided = true;
    }
}

void HDFSStorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr /*context*/)
{
    auto filename = collection.getOrDefault<String>("filename", "");
    if (!filename.empty())
        url_str = appendFilenameToNamedCollectionURL(collection.get<String>("url"), filename);
    else
        url_str = collection.get<String>("url");

    format = collection.getOrDefault<String>("format", "auto");
    if (collection.hasAny({"compression_method", "compression"}))
    {
        compression_method = collection.getOrDefault<String>("compression_method",
                                                             collection.getOrDefault<String>("compression", "auto"));
        compression_method_user_provided = true;
    }
    structure = collection.getOrDefault<String>("structure", "auto");
}

void StorageHDFSConfiguration::setURL(const std::string & url_)
{
    auto pos = url_.find("//");
    if (pos == std::string::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bad HDFS URL: {}. It should have the following structure 'hdfs://<host_name>:<port>/path'", url_);

    pos = url_.find('/', pos + 2);
    if (pos == std::string::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bad HDFS URL: {}. It should have the following structure 'hdfs://<host_name>:<port>/path'", url_);

    path = url_.substr(pos + 1);
    if (!path.path.starts_with('/'))
        path = '/' + path.path;

    url = url_.substr(0, pos);
    setPaths({path});

    LOG_TRACE(getLogger("StorageHDFSConfiguration"), "Using URL: {}, path: {}", url, path.path);
}

static void addStructureAndFormatToArgsIfNeededHDFS(
    ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure, bool is_replayed_definition)
{
    if (auto collection = tryGetNamedCollectionWithOverrides(args, context, hdfsSecretArguments(), true, nullptr, nullptr, nullptr, is_replayed_definition))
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
        size_t count = args.size();
        if (count == 0 || count > HDFSStorageParsedArguments::getMaxNumberOfArguments())
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Expected 1 to {} arguments in table function hdfs, got {}",
                HDFSStorageParsedArguments::getMaxNumberOfArguments(),
                count);

        auto format_literal = make_intrusive<ASTLiteral>(format_);
        auto structure_literal = make_intrusive<ASTLiteral>(structure_);

        for (auto & arg : args)
            arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

        /// hdfs(url)
        if (count == 1)
        {
            /// Add format=auto before structure argument.
            args.push_back(format_literal);
            if (with_structure)
                args.push_back(structure_literal);
        }
        /// hdfs(url, format)
        else if (count == 2)
        {
            if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
                args.back() = format_literal;
            if (with_structure)
                args.push_back(structure_literal);
        }
        /// hdfs(url, format, structure)
        /// hdfs(url, format, structure, compression_method)
        /// hdfs(url, format, compression_method)
        else if (count >= 3)
        {
            if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
                args[1] = format_literal;
            if (with_structure && checkAndGetLiteralArgument<String>(args[2], "structure") == "auto")
                args[2] = structure_literal;
        }
    }
}

void StorageHDFSConfiguration::initializeFromParsedArguments(const HDFSStorageParsedArguments & parsed_arguments)
{
    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);
}

void StorageHDFSConfiguration::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    HDFSStorageParsedArguments parsed_arguments;
    parsed_arguments.fromAST(args, context, with_structure);
    initializeFromParsedArguments(parsed_arguments);
    setURL(parsed_arguments.url_str);
}

void StorageHDFSConfiguration::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    /// A stored definition keeps loading with the keys it was created with.
    if (!is_replayed_definition && !arguments_from_stored_definition)
        validateNamedCollectionOverrides(collection, named_collection_keys, context);

    HDFSStorageParsedArguments parsed_arguments;
    parsed_arguments.fromNamedCollection(collection, context);
    initializeFromParsedArguments(parsed_arguments);
    setURL(parsed_arguments.url_str);
}

void StorageHDFSConfiguration::addStructureAndFormatToArgsIfNeeded(
    ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure)
{
    addStructureAndFormatToArgsIfNeededHDFS(args, structure_, format_, context, with_structure, is_replayed_definition);
}
}

#endif

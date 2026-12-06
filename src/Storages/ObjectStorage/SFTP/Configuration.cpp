#include <Storages/ObjectStorage/SFTP/Configuration.h>

#if USE_SSH

#include <Common/NamedCollections/NamedCollections.h>
#include <Common/RemoteHostFilter.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPObjectStorage.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/checkAndGetLiteralArgument.h>


namespace DB
{

namespace Setting
{
    extern const SettingsSeconds receive_timeout;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_sftp;
    extern const SettingsBool sftp_skip_empty_files;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

struct ParsedSFTPURL
{
    String user;
    String host;
    UInt16 port = 22;
    String path;
};

/// Parses `sftp://[user@]host[:port]/path`. The host can be an IPv6 address in square brackets.
/// The path is not parsed as a part of a URI, because it can contain globs.
ParsedSFTPURL parseSFTPURL(const String & url)
{
    static constexpr std::string_view scheme = "sftp://";
    auto bad_url = [&]
    {
        return Exception(ErrorCodes::BAD_ARGUMENTS,
            "Bad SFTP URL: {}. It should have the following structure: 'sftp://[user@]host[:port]/path'", url);
    };

    if (!url.starts_with(scheme))
        throw bad_url();

    size_t path_begin = url.find('/', scheme.size());
    if (path_begin == std::string::npos)
        throw bad_url();

    ParsedSFTPURL result;
    result.path = url.substr(path_begin);

    std::string_view authority(url.data() + scheme.size(), path_begin - scheme.size());
    if (size_t at = authority.rfind('@'); at != std::string_view::npos)
    {
        result.user = String(authority.substr(0, at));
        authority.remove_prefix(at + 1);
    }

    std::string_view port;
    if (authority.starts_with('['))
    {
        size_t closing_bracket = authority.find(']');
        if (closing_bracket == std::string_view::npos)
            throw bad_url();
        result.host = String(authority.substr(1, closing_bracket - 1));
        std::string_view rest = authority.substr(closing_bracket + 1);
        if (!rest.empty())
        {
            if (!rest.starts_with(':'))
                throw bad_url();
            port = rest.substr(1);
        }
    }
    else
    {
        size_t colon = authority.find(':');
        result.host = String(authority.substr(0, colon));
        if (colon != std::string_view::npos)
            port = authority.substr(colon + 1);
    }

    if (result.host.empty())
        throw bad_url();

    if (!port.empty())
    {
        UInt16 parsed_port = 0;
        if (!tryParse(parsed_port, port) || parsed_port == 0)
            throw bad_url();
        result.port = parsed_port;
    }

    return result;
}

}

void SFTPStorageParsedArguments::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    if (args.size() < min_number_of_arguments || args.size() > getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage SFTP requires {} to {} arguments. All supported signatures:\n{}",
            min_number_of_arguments,
            getMaxNumberOfArguments(with_structure),
            getSignatures(with_structure));

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    url = checkAndGetLiteralArgument<String>(args[0], "url");
    user = checkAndGetLiteralArgument<String>(args[1], "user");
    password = checkAndGetLiteralArgument<String>(args[2], "password");

    if (args.size() > 3)
        format = checkAndGetLiteralArgument<String>(args[3], "format");

    if (with_structure)
    {
        if (args.size() > 4)
            structure = checkAndGetLiteralArgument<String>(args[4], "structure");
        if (args.size() > 5)
            compression_method = checkAndGetLiteralArgument<String>(args[5], "compression_method");
    }
    else if (args.size() > 4)
    {
        compression_method = checkAndGetLiteralArgument<String>(args[4], "compression_method");
    }
}

void SFTPStorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr /* context */)
{
    url = collection.get<String>("url");
    user = collection.getOrDefault<String>("user", "");
    password = collection.getOrDefault<String>("password", "");
    format = collection.getOrDefault<String>("format", "auto");
    compression_method = collection.getOrDefault<String>("compression_method", collection.getOrDefault<String>("compression", "auto"));
    structure = collection.getOrDefault<String>("structure", "auto");
}

void StorageSFTPConfiguration::initializeFromParsedArguments(const SFTPStorageParsedArguments & parsed_arguments)
{
    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);

    auto parsed_url = parseSFTPURL(parsed_arguments.url);
    if (!parsed_arguments.user.empty() && !parsed_url.user.empty() && parsed_arguments.user != parsed_url.user)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The user in the SFTP URL ({}) differs from the user in the arguments ({})", parsed_url.user, parsed_arguments.user);

    url = parsed_arguments.url;
    connection_parameters.host = parsed_url.host;
    connection_parameters.port = parsed_url.port;
    connection_parameters.user = parsed_arguments.user.empty() ? parsed_url.user : parsed_arguments.user;
    connection_parameters.password = parsed_arguments.password;

    path = parsed_url.path;
    setPaths({path});
}

void StorageSFTPConfiguration::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    SFTPStorageParsedArguments parsed_arguments;
    parsed_arguments.fromAST(args, context, with_structure);
    initializeFromParsedArguments(parsed_arguments);
}

void StorageSFTPConfiguration::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    SFTPStorageParsedArguments parsed_arguments;
    parsed_arguments.fromNamedCollection(collection, context);
    initializeFromParsedArguments(parsed_arguments);
}

void StorageSFTPConfiguration::check(ContextPtr context)
{
    context->getRemoteHostFilter().checkHostAndPort(connection_parameters.host, std::to_string(connection_parameters.port));
    StorageObjectStorageConfiguration::check(context);
}

ObjectStoragePtr StorageSFTPConfiguration::createObjectStorage( /// NOLINT
    ContextPtr context,
    bool /* is_readonly */,
    CredentialsConfigurationCallback /* refresh_credentials_callback */)
{
    assertInitialized();
    auto parameters = connection_parameters;
    parameters.timeout_sec = context->getSettingsRef()[Setting::receive_timeout].totalSeconds();
    return std::make_shared<SFTPObjectStorage>(parameters);
}

StorageObjectStorageQuerySettings StorageSFTPConfiguration::getQuerySettings(const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    return StorageObjectStorageQuerySettings{
        .truncate_on_insert = false,
        .create_new_file_on_insert = false,
        .schema_inference_use_cache = settings[Setting::schema_inference_use_cache_for_sftp],
        .schema_inference_mode = settings[Setting::schema_inference_mode],
        .skip_empty_files = settings[Setting::sftp_skip_empty_files],
        .list_object_keys_size = 0, /// SFTP does not support listing in batches.
        .throw_on_zero_files_match = false,
        .ignore_non_existent_file = false,
        .skip_hidden_files = false,
    };
}

void StorageSFTPConfiguration::addStructureAndFormatToArgsIfNeeded(
    ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure)
{
    if (auto collection = tryGetNamedCollectionWithOverrides(args, context, true, nullptr, nullptr, nullptr, is_replayed_definition))
    {
        /// In case of named collection, just add key-value pairs "format='...', structure='...'"
        /// at the end of arguments to override existed format and structure with "auto" values.
        if (collection->getOrDefault<String>("format", "auto") == "auto")
        {
            ASTs format_equal_func_args = {make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format_)};
            args.push_back(makeASTOperator("equals", std::move(format_equal_func_args)));
        }
        if (with_structure && collection->getOrDefault<String>("structure", "auto") == "auto")
        {
            ASTs structure_equal_func_args = {make_intrusive<ASTIdentifier>("structure"), make_intrusive<ASTLiteral>(structure_)};
            args.push_back(makeASTOperator("equals", std::move(structure_equal_func_args)));
        }
        return;
    }

    size_t count = args.size();
    if (count < SFTPStorageParsedArguments::min_number_of_arguments || count > SFTPStorageParsedArguments::getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Expected {} to {} arguments in table function sftp, got {}",
            SFTPStorageParsedArguments::min_number_of_arguments,
            SFTPStorageParsedArguments::getMaxNumberOfArguments(with_structure),
            count);

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    auto format_literal = make_intrusive<ASTLiteral>(format_);
    auto structure_literal = make_intrusive<ASTLiteral>(structure_);

    /// sftp(url, user, password)
    if (count == 3)
    {
        args.push_back(format_literal);
        if (with_structure)
            args.push_back(structure_literal);
    }
    /// sftp(url, user, password, format)
    else if (count == 4)
    {
        if (checkAndGetLiteralArgument<String>(args[3], "format") == "auto")
            args[3] = format_literal;
        if (with_structure)
            args.push_back(structure_literal);
    }
    /// sftp(url, user, password, format, structure)
    /// sftp(url, user, password, format, structure, compression_method)
    /// sftp(url, user, password, format, compression_method)
    else
    {
        if (checkAndGetLiteralArgument<String>(args[3], "format") == "auto")
            args[3] = format_literal;
        if (with_structure && checkAndGetLiteralArgument<String>(args[4], "structure") == "auto")
            args[4] = structure_literal;
    }
}

}

#endif

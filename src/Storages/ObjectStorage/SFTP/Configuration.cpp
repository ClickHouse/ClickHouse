#include <Storages/ObjectStorage/SFTP/Configuration.h>

#if USE_SSH

#include <Common/RemoteHostFilter.h>
#include <Common/SipHash.h>
#include <Common/randomSeed.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/maskURIPassword.h>
#include <Common/parseGlobs.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPObjectStorage.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/StorageURL.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <Poco/URI.h>

#include <boost/algorithm/string/predicate.hpp>


namespace DB
{

namespace Setting
{
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_sftp;
    extern const SettingsBool sftp_ignore_file_doesnt_exist;
    extern const SettingsBool sftp_skip_empty_files;
    extern const SettingsBool sftp_strict_host_key_checking;
    extern const SettingsBool sftp_throw_on_zero_files_match;
}

namespace ServerSetting
{
    extern const ServerSettingsString sftp_known_hosts_file;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

constexpr std::string_view SFTP_SCHEME = "sftp://";

const std::unordered_set<std::string_view> named_arguments = {"user", "password", "private_key", "private_key_passphrase", "host_key"};

const ValidateKeysSet required_collection_keys = {"url"};
const ValidateKeysSet optional_collection_keys = {
    "filename", "format", "compression_method", "compression", "structure",
    "user", "password", "private_key", "private_key_passphrase", "host_key"};

[[noreturn]] void throwBadURL(String url, std::string_view reason)
{
    /// The URL may have the password in it.
    maskURIPassword(url);
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Bad SFTP URL '{}': {}. It should have the following structure: 'sftp://[user[:password]@]host[:port]/path'", url, reason);
}

/// A server takes repeated separators for one. But the files that a path with wildcards finds are compared with the path
/// as text, and their paths are made of the names in the listings of directories: `/dir//*.csv` would find nothing in `/dir`.
String collapseRepeatedSeparators(std::string_view path)
{
    String result;
    result.reserve(path.size());
    for (const char c : path)
    {
        if (c == '/' && result.ends_with('/'))
            continue;
        result.push_back(c);
    }
    return result;
}

/// What the current component of a path can be: a set, with all the choices of the alternatives in braces
/// before this point of the path in it.
class PossibleComponents
{
public:
    void add(char c)
    {
        if (c == '/')
        {
            finishComponent();
            states = EMPTY;
        }
        else if (c == '.')
        {
            states = static_cast<UInt8>(
                ((states & EMPTY) ? DOT : 0) | ((states & DOT) ? TWO_DOTS : 0) | ((states & (TWO_DOTS | NAME)) ? NAME : 0));
        }
        else
        {
            /// Also a wildcard: what it matches is a name from a listing.
            states = NAME;
        }
    }

    void add(std::string_view text)
    {
        for (const char c : text)
            add(c);
    }

    void addName()
    {
        states = NAME;
    }

    void finishComponent()
    {
        not_listed |= states & (EMPTY | DOT | TWO_DOTS);
    }

    void unite(const PossibleComponents & other)
    {
        states |= other.states;
        not_listed |= other.not_listed;
    }

    static PossibleComponents none()
    {
        PossibleComponents result;
        result.states = 0;
        return result;
    }

    /// A component that was found and that no listing of a directory has, if there was one.
    [[nodiscard]] std::optional<std::string_view> getNotListed() const
    {
        if (not_listed & DOT)
            return "a component '.'";
        if (not_listed & TWO_DOTS)
            return "a component '..'";
        if (not_listed & EMPTY)
            return "an empty component (a separator at the end of the path or of an alternative in braces, or an empty alternative)";
        return {};
    }

private:
    static constexpr UInt8 EMPTY = 1;
    static constexpr UInt8 DOT = 2;
    static constexpr UInt8 TWO_DOTS = 4;
    /// Anything else: it can be the name of a file or of a directory.
    static constexpr UInt8 NAME = 8;

    UInt8 states = EMPTY;
    UInt8 not_listed = 0;
};

/// The groups in braces that `makeRegexpPatternFromGlobs` takes for wildcards: a range of numbers `{N..M}`,
/// and alternatives `{abc,def}`. Other braces are characters of a name for it.
bool isRangeGlob(std::string_view group)
{
    const size_t dots = group.find("..");
    return dots != std::string_view::npos && dots != 0 && dots + 2 != group.size()
        && std::all_of(group.begin(), group.begin() + dots, isNumericASCII)
        && std::all_of(group.begin() + dots + 2, group.end(), isNumericASCII);
}

bool isEnumGlob(std::string_view group)
{
    return group.size() >= 2 && group.front() != ',' && group.back() != ',';
}

/// For the same reason a component `.` or `..`, or an empty one, matches nothing where the path is compared with listings:
/// no listing of a directory has them. It is so from the component with the first wildcard to the end of the path,
/// and a component can also be one of these with only some choice of the alternatives in braces: `/dir/{.,sub}/*.csv`
/// would silently read the files of `/dir/sub` and not the ones of `/dir`. Such a path is refused.
///
/// Before the component with the first wildcard they are fine: this part of the path is sent to the server as it is.
/// And a path whose only wildcard is one group of alternatives is not compared with listings: every alternative
/// is read as a path of its own (see `StorageObjectStorageSource::createFileIterator`).
void checkWildcardsMatchListedNames(const String & url, std::string_view path)
{
    const size_t first_wildcard = path.find_first_of("*?{");
    if (first_wildcard == std::string_view::npos || hasExactlyOneBracketsExpansion(String(path)))
        return;

    /// The path starts with a separator.
    std::string_view compared = path.substr(path.rfind('/', first_wildcard) + 1);

    PossibleComponents components;
    for (size_t i = 0; i < compared.size();)
    {
        if (compared[i] == '{')
        {
            const size_t end = compared.find_first_of("{}", i + 1);
            if (end != std::string_view::npos && compared[end] == '}')
            {
                const std::string_view group = compared.substr(i + 1, end - i - 1);
                if (isRangeGlob(group))
                {
                    components.addName();
                    i = end + 1;
                    continue;
                }
                if (isEnumGlob(group))
                {
                    PossibleComponents after_group = PossibleComponents::none();
                    for (size_t alternative_begin = 0; alternative_begin <= group.size();)
                    {
                        const size_t comma = std::min(group.find(',', alternative_begin), group.size());
                        PossibleComponents after_alternative = components;
                        after_alternative.add(group.substr(alternative_begin, comma - alternative_begin));
                        after_group.unite(after_alternative);
                        alternative_begin = comma + 1;
                    }
                    components = after_group;
                    i = end + 1;
                    continue;
                }
            }
        }

        components.add(compared[i]);
        ++i;
    }
    components.finishComponent();

    if (const auto not_listed = components.getNotListed())
    {
        /// The URL may have the password in it.
        String masked_url = url;
        maskURIPassword(masked_url);
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The path of the SFTP URL '{}' has {} in the part that starts with its first wildcard. This part is compared "
            "with the names in the listings of directories, so it would match nothing, and the files would be silently "
            "left out. Put it before the component with the first wildcard, or remove it",
            masked_url, *not_listed);
    }
}

String decodeURIComponent(const String & url, std::string_view component)
{
    String result;
    try
    {
        Poco::URI::decode(component, result);
    }
    catch (const Poco::Exception &)
    {
        throwBadURL(url, "the user name or the password is not a valid percent-encoded string");
    }
    return result;
}

}


SFTPURL SFTPURL::parse(const String & url)
{
    if (url.size() < SFTP_SCHEME.size() || !boost::iequals(std::string_view(url).substr(0, SFTP_SCHEME.size()), SFTP_SCHEME))
        throwBadURL(url, "it does not start with 'sftp://'");

    /// The path is not parsed as the path of a URL: the characters `?` and `#` in it are the ones of file names and globs.
    const size_t path_begin = url.find('/', SFTP_SCHEME.size());
    if (path_begin == String::npos)
        throwBadURL(url, "there is no path");

    SFTPURL result;
    result.path = collapseRepeatedSeparators(std::string_view(url).substr(path_begin));
    checkWildcardsMatchListedNames(url, result.path);

    std::string_view authority = std::string_view(url).substr(SFTP_SCHEME.size(), path_begin - SFTP_SCHEME.size());
    std::string_view user_as_written;

    /// The URL is shown with its password hidden the way the URLs of the `url` table function are hidden: there the
    /// authority ends at `?` and `#`, and `|` separates the failover options. Such characters in the password would
    /// leave it shown, and they are not allowed in a host name.
    if (authority.find_first_of("?#|") != std::string_view::npos)
        throwBadURL(url, "the part before the path has a character '?', '#' or '|', which must be percent-encoded "
            "in the user name or the password (as '%3F', '%23' and '%7C')");

    /// The last one: a password with `@` in it is not always percent-encoded.
    if (const size_t at = authority.rfind('@'); at != std::string_view::npos)
    {
        std::string_view user_info = authority.substr(0, at);
        authority = authority.substr(at + 1);

        const size_t colon = user_info.find(':');
        user_as_written = user_info.substr(0, colon);
        result.user = decodeURIComponent(url, user_as_written);
        if (colon != std::string_view::npos)
            result.password = decodeURIComponent(url, user_info.substr(colon + 1));
    }

    std::string_view host = authority;
    std::string_view port;
    if (authority.starts_with('['))
    {
        /// An IPv6 address.
        const size_t bracket = authority.find(']');
        if (bracket == std::string_view::npos)
            throwBadURL(url, "the IPv6 address is not closed with ']'");
        host = authority.substr(1, bracket - 1);
        std::string_view rest = authority.substr(bracket + 1);
        if (!rest.empty())
        {
            if (rest.front() != ':')
                throwBadURL(url, "there is something other than the port after the IPv6 address");
            port = rest.substr(1);
        }
    }
    else if (const size_t colon = authority.rfind(':'); colon != std::string_view::npos)
    {
        host = authority.substr(0, colon);
        port = authority.substr(colon + 1);
    }

    if (host.empty())
        throwBadURL(url, "there is no host");

    /// Neither globs nor anything that libssh would take for more than a host name.
    if (host.find_first_of("{}*?@/\\ \t\r\n") != std::string_view::npos)
        throwBadURL(url, "the host name has characters that are not allowed");

    result.host = host;

    if (authority.ends_with(':'))
        throwBadURL(url, "the port is empty");

    if (!port.empty())
    {
        UInt64 port_number = 0;
        if (port.size() > 5 || !std::all_of(port.begin(), port.end(), isNumericASCII)
            || !tryParse(port_number, port) || port_number == 0 || port_number > 65535)
            throwBadURL(url, "the port is not a number from 1 to 65535");
        result.port = static_cast<UInt16>(port_number);
        result.port_is_explicit = true;
    }

    result.endpoint = String(SFTP_SCHEME);
    if (!user_as_written.empty())
    {
        result.endpoint += user_as_written;
        result.endpoint += '@';
    }
    result.endpoint += authority;

    return result;
}


SecretArgumentsSpec sftpSecretArguments(size_t url_offset)
{
    /// The URL is masked the same way as the one of the `url` table function, which reads `sftp://` URLs too.
    SecretArgumentsSpec spec = urlSecretArguments(url_offset);
    spec.secret_keys = {"password", "private_key", "private_key_passphrase"};
    return spec;
}

void SFTPStorageParsedArguments::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    ASTs named_asts;
    if (auto first_named_argument = getFirstKeyValueArgument(args); first_named_argument != args.end())
    {
        named_asts = ASTs(first_named_argument, args.end());
        args.erase(first_named_argument, args.end());
    }

    if (args.empty() || args.size() > getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage SFTP requires 1 to {} positional arguments. All supported signatures:\n{}",
            getMaxNumberOfArguments(with_structure),
            getSignatures(with_structure));

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    url = checkAndGetLiteralArgument<String>(args[0], "url");

    if (args.size() > 1)
        format = checkAndGetLiteralArgument<String>(args[1], "format");

    if (with_structure)
    {
        if (args.size() > 2)
        {
            structure = checkAndGetLiteralArgument<String>(args[2], "structure");
            structure_argument_position = 2;
        }
        if (args.size() > 3)
            compression_method = checkAndGetLiteralArgument<String>(args[3], "compression_method");
    }
    else if (args.size() > 2)
    {
        compression_method = checkAndGetLiteralArgument<String>(args[2], "compression_method");
    }

    for (const auto & [name, value] : parseKeyValueArguments(named_asts, context))
    {
        if (!named_arguments.contains(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Unknown named argument `{}` of storage SFTP. All supported signatures:\n{}", name, getSignatures(with_structure));

        if (value.getType() != Field::Types::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of the named argument `{}` of storage SFTP must be a string", name);
        const String & string_value = value.safeGet<String>();

        if (name == "user")
            user = string_value;
        else if (name == "password")
            password = string_value;
        else if (name == "private_key")
            private_key = string_value;
        else if (name == "private_key_passphrase")
            private_key_passphrase = string_value;
        else if (name == "host_key")
            host_key = string_value;
    }

    /// The arguments are stored and sent to other servers as they were written.
    args.insert(args.end(), named_asts.begin(), named_asts.end());
}

void SFTPStorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr /* context */)
{
    validateNamedCollection(collection, required_collection_keys, optional_collection_keys);

    url = collection.get<String>("url");
    if (auto filename = collection.getOrDefault<String>("filename", ""); !filename.empty())
        url = appendFilenameToNamedCollectionURL(url, filename);

    format = collection.getOrDefault<String>("format", "auto");
    compression_method = collection.getOrDefault<String>("compression_method", collection.getOrDefault<String>("compression", "auto"));
    structure = collection.getOrDefault<String>("structure", "auto");

    if (collection.has("user"))
        user = collection.get<String>("user");
    if (collection.has("password"))
        password = collection.get<SecretString>("password");
    private_key = collection.getOrDefault<SecretString>("private_key", {});
    private_key_passphrase = collection.getOrDefault<SecretString>("private_key_passphrase", {});
    host_key = collection.getOrDefault<String>("host_key", "");
}


void StorageSFTPConfiguration::initializeFromParsedArguments(const SFTPStorageParsedArguments & parsed_arguments)
{
    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);

    SFTPURL parsed_url = SFTPURL::parse(parsed_arguments.url);
    host = parsed_url.host;
    port = parsed_url.port;
    port_is_explicit = parsed_url.port_is_explicit;
    endpoint = parsed_url.endpoint;

    /// The credentials given separately are for the cases when the ones in the URL are inconvenient.
    user = parsed_arguments.user.value_or(parsed_url.user);
    password = parsed_arguments.password.value_or(parsed_url.password);
    private_key = parsed_arguments.private_key;
    private_key_passphrase = parsed_arguments.private_key_passphrase;
    host_key = parsed_arguments.host_key;

    /// The user is a part of what the data source is: the same path can be different files for different users.
    if (parsed_arguments.user && *parsed_arguments.user != parsed_url.user)
    {
        String encoded_user;
        Poco::URI::encode(user, "@:/?#[]", encoded_user);
        endpoint = String("sftp://") + encoded_user + "@" + (host.contains(':') ? "[" + host + "]" : host);
        if (port != 22)
            endpoint += ":" + std::to_string(port);
    }

    path = parsed_url.path;
    setPaths({path});

    {
        static const std::pair<UInt64, UInt64> credentials_hash_key{randomSeed(), randomSeed()};
        SipHash hash(credentials_hash_key.first, credentials_hash_key.second);
        for (const std::string_view credential : {std::string_view(password), std::string_view(private_key)})
        {
            hash.update(credential.size());
            hash.update(credential);
        }
        credentials_identity = getHexUIntLowercase(hash.get128());
    }

    LOG_TRACE(getLogger("StorageSFTPConfiguration"), "Using SFTP server {}, path: {}", endpoint, path.path);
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

String StorageSFTPConfiguration::getDataSourceDescription() const
{
    /// The paths that start with `/~/` (the repeated separators are already replaced with one).
    if (path.path.starts_with("/~/") || path.path == "/~")
        return endpoint + "#credentials=" + credentials_identity;
    return endpoint;
}

void StorageSFTPConfiguration::check(ContextPtr context)
{
    context->getRemoteHostFilter().checkHostAndPort(host, std::to_string(port));
    StorageObjectStorageConfiguration::check(context);
}

ObjectStoragePtr StorageSFTPConfiguration::createObjectStorage(
    ContextPtr context, bool /* is_readonly */, CredentialsConfigurationCallback /* refresh_credentials_callback */)
{
    assertInitialized();
    const auto & settings = context->getSettingsRef();

    SFTPConnectionParameters parameters;
    parameters.host = host;
    parameters.port = port;
    parameters.port_is_explicit = port_is_explicit;
    parameters.user = user;
    parameters.password = password;
    parameters.private_key = private_key;
    parameters.private_key_passphrase = private_key_passphrase;
    parameters.host_key = host_key;
    parameters.known_hosts_file = context->getServerSettings()[ServerSetting::sftp_known_hosts_file];

    /// To connect to a server whose key is not known is the choice that a query makes for itself, with a setting.
    /// A table is read by other sessions, and it is loaded again after a restart, while its definition does not keep
    /// the settings of the session that has created it. Its connections are shared by the queries that read it,
    /// so the choice of one of them would become the choice of all. So a table always verifies the host key.
    ///
    /// If a table is read on a cluster, the other servers read their own table of the same name, which verifies
    /// the host key the same way. If the read were ever sent to them as a call of the table function instead,
    /// that query would enable the setting (see `getSettingsToForceOnClusterNodes`).
    parameters.strict_host_key_checking_is_forced = belongs_to_table;
    parameters.strict_host_key_checking = belongs_to_table || settings[Setting::sftp_strict_host_key_checking];

    if (context->getApplicationType() == Context::ApplicationType::LOCAL)
    {
        /// `clickhouse-local` is run by a user for themselves, so it connects the way their `ssh` does:
        /// with the configuration files of `ssh`, the `ssh-agent`, and the keys and the known hosts of the user.
        parameters.use_local_ssh_configuration = true;
    }
    else if (user.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The user name for SFTP server {} is not specified. Put it into the URL ('sftp://user@host/path') or pass it as `user = '...'`",
            endpoint);
    }

    return std::make_shared<SFTPObjectStorage>(
        std::move(parameters), SFTPObjectStorage::getClientSettings(context), endpoint, context->getSchedulePool());
}

SettingsChanges StorageSFTPConfiguration::getSettingsToForceOnClusterNodes() const
{
    /// A table always verifies the host key, on every server that reads it, whatever the reading query has set.
    if (belongs_to_table)
        return {SettingChange{"sftp_strict_host_key_checking", true}};
    return {};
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
        .list_object_keys_size = 0, /// A directory is listed as a whole.
        .throw_on_zero_files_match = settings[Setting::sftp_throw_on_zero_files_match],
        .ignore_non_existent_file = settings[Setting::sftp_ignore_file_doesnt_exist],
    };
}

SecretArgumentsSpec StorageSFTPConfiguration::getSecretArgumentsSpec() const
{
    return sftpSecretArguments(0);
}

void StorageSFTPConfiguration::addStructureAndFormatToArgsIfNeeded(
    ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure)
{
    if (auto collection = tryGetNamedCollectionWithOverrides(args, context, getSecretArgumentsSpec(), true, nullptr, nullptr, nullptr, is_replayed_definition))
    {
        /// In case of a named collection, add the key-value pairs `format = '...'` and `structure = '...'`
        /// at the end of the arguments to override the `auto` values.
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

    /// The named arguments stay where they are, at the end.
    ASTs named_asts;
    if (auto first_named_argument = getFirstKeyValueArgument(args); first_named_argument != args.end())
    {
        named_asts = ASTs(first_named_argument, args.end());
        args.erase(first_named_argument, args.end());
    }

    const size_t count = args.size();
    if (count == 0 || count > SFTPStorageParsedArguments::getMaxNumberOfArguments())
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Expected 1 to {} positional arguments in table function sftp, got {}",
            SFTPStorageParsedArguments::getMaxNumberOfArguments(),
            count);

    auto format_literal = make_intrusive<ASTLiteral>(format_);
    auto structure_literal = make_intrusive<ASTLiteral>(structure_);

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    /// sftp(url)
    if (count == 1)
    {
        args.push_back(format_literal);
        if (with_structure)
            args.push_back(structure_literal);
    }
    /// sftp(url, format)
    else if (count == 2)
    {
        if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
            args.back() = format_literal;
        if (with_structure)
            args.push_back(structure_literal);
    }
    /// sftp(url, format, structure)
    /// sftp(url, format, structure, compression_method)
    /// sftp(url, format, compression_method)
    else
    {
        if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
            args[1] = format_literal;
        if (with_structure && checkAndGetLiteralArgument<String>(args[2], "structure") == "auto")
            args[2] = structure_literal;
    }

    args.insert(args.end(), named_asts.begin(), named_asts.end());
}

}

#endif

#include <Storages/ObjectStorage/Azure/AzureSecretArguments.h>

#include <algorithm>
#include <optional>
#include <unordered_set>

#include <IO/CompressionMethod.h>
#include <Common/KnownObjectNames.h>
#include <Common/StringUtils.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Storages/IPartitionStrategy.h>
#include <base/EnumReflection.h>

namespace DB
{

namespace
{

/// Azure reads a value not starting with `http` as a connection string, whose pairs end at ';'. An `abfs[s]` location
/// without one is a single pair, the location itself, so it carries no secret key and is masked as a URL.
bool isABFSLocation(std::string_view value)
{
    return (value.starts_with("abfs://") || value.starts_with("abfss://")) && !value.contains(';');
}

/// The connection string or storage account url with its secrets hidden, or nothing if it can carry a credential that no
/// rule here masks.
std::optional<String> maskAzureConnectionValue(String value)
{
    if (isABFSLocation(value))
    {
        maskURICredentials(value);
        return value;
    }

    static constexpr std::string_view SEPARATOR = "://";
    const size_t separator = value.find(SEPARATOR);
    const std::string_view scheme = std::string_view(value).substr(0, std::min(separator, value.length()));
    /// The scheme grammar `maskURIUserinfo` reads. A connection string does not match it, even when
    /// one of its values embeds an endpoint URL.
    const bool is_url = separator != String::npos && !scheme.empty() && isAlphaASCII(scheme.front())
        && std::ranges::all_of(scheme, [](char c) { return isAlphaNumericASCII(c) || c == '+' || c == '.' || c == '-'; });
    if (!is_url)
    {
        if (value.starts_with("http"))
            return {};
        maskAzureConnectionStringSecrets(value);
        return value;
    }

    /// Userinfo, a query and a fragment each carry a credential of their own (`http://user:key@host`, a SAS `?sig=`).
    const size_t authority_begin = separator + SEPARATOR.length();
    const size_t authority_end = std::min(value.find('/', authority_begin), value.length());
    if ((!equalsCaseInsensitive(scheme, "http") && !equalsCaseInsensitive(scheme, "https"))
        || value.find_first_of("?#") != String::npos || authority_end == authority_begin
        || value.find('@', authority_begin) < authority_end)
        return {};
    return value;
}

/// Hides the secrets of the connection value `value`, which is the argument `index` or, after `key_prefix`, its value.
void maskAzureConnectionArgument(
    FunctionSecretArgumentsFinder & finder, size_t index, const AbstractFunction::Argument & value, const String & key_prefix = {})
{
    String text;
    std::optional<String> masked;
    if (value.tryGetString(&text, /* allow_identifier= */ false))
        masked = maskAzureConnectionValue(text);

    if (!masked)
        finder.markSecretArgument(index, /* argument_is_named= */ !key_prefix.empty());
    else if (*masked != text)
        finder.result.replaced_arguments[index] = key_prefix + quoteString(*masked);
}

/// The keys an Azure named collection accepts (`StorageAzureConfiguration`). An override with any
/// other key, which can name any credential, is rejected only after the statement is logged.
bool isAzureCollectionKey(std::string_view key)
{
    static const std::unordered_set<std::string_view> keys = {"blob_path", "container", "format", "compression", "structure",
        "compression_method", "account_name", "account_key", "connection_string", "storage_account_url", "partition_strategy",
        "partition_columns_in_data_file", "client_id", "tenant_id", "version_id"};
    return keys.contains(key) || isAzureBlobMetadataKey(key);
}

/// Hides the secrets of a `key = value` argument.
void maskAzureKeyValueArgument(FunctionSecretArgumentsFinder & finder, size_t index, const AbstractFunction & equals)
{
    /// Any other left operand can be the credential itself (`'sp=r&sig=...' = 'x'`), so the argument is hidden whole.
    String key;
    if (!equals.arguments || equals.arguments->size() != 2
        || !FunctionSecretArgumentsFinder::tryGetStringFromArgument(*equals.arguments->at(0), &key) || !isAzureCollectionKey(key))
    {
        finder.markSecretArgument(index);
        return;
    }

    const auto value = equals.arguments->at(1);
    if (key == "connection_string" || key == "storage_account_url")
        maskAzureConnectionArgument(finder, index, *value, (equals.arguments->at(0)->isIdentifier() ? key : quoteString(key)) + " = ");
    /// A value that is no plain literal can nest a credential.
    else if (key == "account_key"
             || !(FunctionSecretArgumentsFinder::tryGetStringFromArgument(*value, nullptr) || value->tryGetLiteralText(nullptr)))
        finder.markSecretArgument(index, /* argument_is_named= */ true);
}

/// Whether an argument after the blob path is a format, compression, partition strategy, flag or structure, and so no credential.
bool isAzureNonSecretArgument(const AbstractFunction::Argument & argument)
{
    String value;
    if (!FunctionSecretArgumentsFinder::tryGetStringFromArgument(argument, &value))
        return argument.tryGetLiteralText(&value) && !value.contains('\''); /// An array literal can hold the key.
    return value == "auto" || KnownFormatNames::instance().exists(value) || isKnownCompressionMethodHint(value)
        || magic_enum::enum_contains<PartitionStrategyFactory::StrategyType>(value, magic_enum::case_insensitive)
        /// A column list has a space between a name and its type, an account key has none.
        || std::ranges::any_of(value, isWhitespaceASCII);
}

/// Hides the secrets of the positional arguments `(url, container, blob_path, ...)`, given by their raw indexes. The
/// two-argument shape takes a shared access signature beside the url (`endpoint.sas_auth`), the longer ones an `account_key`
/// after the account name. A misplaced key is rejected only after the statement is logged, so it is looked for in every slot
/// after the blob path.
void maskAzurePositionalArguments(FunctionSecretArgumentsFinder & finder, const std::vector<size_t> & positional)
{
    const auto & arguments = *finder.function->arguments;
    if (positional.empty())
        return;

    maskAzureConnectionArgument(finder, positional[0], *arguments.at(positional[0]));

    if (positional.size() == 2)
    {
        finder.markSecretArgument(positional[1]);
        return;
    }

    auto can_be_secret = [&](size_t slot)
    { return slot < positional.size() && !isAzureNonSecretArgument(*arguments.at(positional[slot])); };

    static constexpr size_t ACCOUNT_NAME_SLOT = 3;
    for (size_t slot = ACCOUNT_NAME_SLOT; slot < positional.size(); ++slot)
    {
        const bool is_account_name = slot == ACCOUNT_NAME_SLOT && can_be_secret(slot + 1);
        if (!is_account_name && can_be_secret(slot))
            finder.markSecretArgument(positional[slot]);
    }
}

/// Reads `(named_collection, key = value, ...)` or `(url, container, blob_path, ...)` from the argument `start` on, after the
/// cluster name. An argument is judged on its own: an invalid statement is logged before validation rejects it.
void findAzureSecretArguments(FunctionSecretArgumentsFinder & finder, size_t start, bool is_backup)
{
    const auto & arguments = *finder.function->arguments;
    const bool is_named_collection = finder.isNamedCollectionName(start);
    std::vector<size_t> positional;
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        const auto argument = arguments.at(i);
        const auto function = argument->getFunction();
        /// Hidden whole, its keys included: a key can be written as anything, a credential too.
        if (function && function->name() == "extra_credentials")
            finder.markSecretArgument(i);
        else if (i < start || argument->isSettings())
            continue;
        else if (function && function->name() == "equals")
            maskAzureKeyValueArgument(finder, i, *function);
        /// A backup destination takes only literals, so anything else can nest a credential.
        else if (function && is_backup)
            finder.markSecretArgument(i);
        else
            positional.push_back(i);
    }

    if (!is_named_collection)
    {
        maskAzurePositionalArguments(finder, positional);
        return;
    }

    /// Only a backup takes a positional argument after the collection name: the file name.
    for (size_t i = is_backup ? 2 : 1; i < positional.size(); ++i)
        finder.markSecretArgument(positional[i]);
}

SecretArgumentsSpec azureSecretArguments(size_t start, bool is_backup)
{
    return {.custom = [=](FunctionSecretArgumentsFinder & finder) { findAzureSecretArguments(finder, start, is_backup); },
            .destination_keys = {"connection_string", "storage_account_url"}};
}

}

SecretArgumentsSpec azureTableFunctionSecretArguments(bool is_cluster_function)
{
    return azureSecretArguments(/* start= */ is_cluster_function ? 1 : 0, /* is_backup= */ false);
}

SecretArgumentsSpec azureTableEngineSecretArguments()
{
    return azureSecretArguments(/* start= */ 0, /* is_backup= */ false);
}

SecretArgumentsSpec azureBackupSecretArguments()
{
    return azureSecretArguments(/* start= */ 0, /* is_backup= */ true);
}

bool isAzureBlobMetadataKey(std::string_view key)
{
    static constexpr std::string_view prefix = "metadata.";
    return key.starts_with(prefix) && key.size() > prefix.size() && key.find('.', prefix.size()) == std::string_view::npos;
}

}

#pragma once
#include <Parsers/IAST_fwd.h>
#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/quoteString.h>
#include <Common/re2.h>

#include <string_view>

#include <fmt/format.h>
#include <fmt/ranges.h>


namespace DB
{

class ASTSetQuery;

/// Keys of a named collection that choose where its stored credentials are sent. Supplying one requires
/// `SHOW NAMED COLLECTIONS SECRETS` on the collection, even if the collection does not store it.
using NamedCollectionDestinationKeys = std::vector<String>;
/// Keys of a named collection that choose which data a dictionary source reads.
using NamedCollectionDataKeys = std::vector<String>;

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/// Throws `BAD_ARGUMENTS` if `key` replaces a stored key (including an alias) that is `NOT OVERRIDABLE`.
/// Does not check privileges. Used where the override was already authorized when the object was created,
/// for example when a dictionary source is loaded in the background.
void checkNamedCollectionOverrideLock(const NamedCollection & collection, const std::string & key);

/// Checks the lock as `checkNamedCollectionOverrideLock` does.
/// Then, replacing a stored key (including an alias) or supplying one of the `destination_keys` of the consumer
/// requires `SHOW NAMED COLLECTIONS SECRETS` in `context`, unless the key replaces a stored key explicitly marked `OVERRIDABLE`.
/// Replacing a stored `'auto'` value of `format` or `structure` is exempt, because ClickHouse appends the inferred values itself.
/// The context is required and must not be null: a caller that loads an already authorized object uses `checkNamedCollectionOverrideLock`.
void checkNamedCollectionOverride(
    const NamedCollection & collection,
    const std::string & key,
    ContextPtr context,
    const NamedCollectionDestinationKeys & destination_keys);

/// Checks the overrides of the stored keys in the source of a dictionary at its creation, attachment or restore.
/// `config_prefix` is the source configuration "<dict_root>.source.<type>" (e.g. "dictionary.source.clickhouse").
/// Every key is checked with `checkNamedCollectionOverride` in `context` with the `destination_keys` of the source type.
/// SQL added to the source over a collection that stores one of the `data_keys` requires `SHOW NAMED COLLECTIONS SECRETS`.
/// `applies_dictionary_settings`: the source applies the `SETTINGS` of the dictionary to its queries.
/// Does nothing if the source does not refer to an existing named collection. Does not register dependencies.
void checkNamedCollectionOverridesInDictionarySource(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    ContextPtr context,
    const NamedCollectionDestinationKeys & destination_keys,
    const NamedCollectionDataKeys & data_keys,
    bool applies_dictionary_settings);

/// Helper function to get named collection for table engine.
/// Table engines have collection name as first argument of ast and other arguments are key-value overrides.
/// If `dependent_table_id` is provided, registers the table as a dependency of the named collection.
/// Checks every override, in the arguments and in `SETTINGS`, with `checkNamedCollectionOverride` and the `destination_keys` of the consumer.
MutableNamedCollectionPtr tryGetNamedCollectionWithOverrides(
    ASTs asts,
    ContextPtr context,
    const NamedCollectionDestinationKeys & destination_keys,
    bool throw_unknown_collection = true,
    std::vector<std::pair<std::string, ASTPtr>> * complex_args = nullptr,
    const StorageID * dependent_table_id = nullptr,
    const ASTSetQuery * settings = nullptr);

/// Helper function to get named collection for dictionary source.
/// Dictionaries have the collection name as the `name` argument of their configuration.
/// Other arguments may add missing keys or replace stored keys that are not `NOT OVERRIDABLE`.
/// Privileges are not checked here: they are checked when the dictionary is created
/// (see `checkNamedCollectionOverridesInDictionarySource`).
/// Also registers the dictionary as a dependency of the named collection, so that
/// DROP NAMED COLLECTION is blocked while the dictionary exists.
/// The dictionary's identity is derived from config_prefix, which has the form
/// "<dict_root>.source.<type>" (e.g. "dictionary.source.clickhouse"); the first
/// component is used as the dictionary root to call StorageID::fromDictionaryConfig.
MutableNamedCollectionPtr tryGetNamedCollectionWithOverrides(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    ContextPtr context);

/// Parses the ast as a key-value pair.
/// Throws an exception if the key cannot be parsed as a string literal.
/// If the value cannot be parsed as a literal or interpreted as a constant expression,
/// falls back to the AST value.
std::pair<std::string, Field> getKeyValueFromAST(ASTPtr ast, ContextPtr context);

/// Parses asts as key value pairs and returns a map of them.
std::map<String, Field> getParamsMapFromAST(ASTs asts, ContextPtr context);

HTTPHeaderEntries getHeadersFromNamedCollection(const NamedCollection & collection);

/// Appends `filename` to the `url` of a named collection. Throws `BAD_ARGUMENTS` if `filename` is absolute:
/// it would replace the whole URL, including the host the stored credentials are sent to.
String appendFilenameToNamedCollectionURL(const String & url, const String & filename);

/// The destination keys of the `MySQL` and `PostgreSQL` engines, table functions, databases and dictionary sources.
inline const NamedCollectionDestinationKeys & mysqlPostgreSQLDestinationKeys()
{
    static const NamedCollectionDestinationKeys keys{"host", "port"};
    return keys;
}

/// The destination keys of the `URL` engine and table function.
/// `headers` is a destination: a `Host` header chooses the virtual host that receives the credentials in the url.
inline const NamedCollectionDestinationKeys & urlDestinationKeys()
{
    static const NamedCollectionDestinationKeys keys{"url", "headers"};
    return keys;
}

/// The destination keys of the `S3` engines, table functions, database and backups.
inline const NamedCollectionDestinationKeys & s3DestinationKeys()
{
    static const NamedCollectionDestinationKeys keys{"url", "metadata_service"};
    return keys;
}

/// The destination keys of the `AzureBlobStorage` engines, table functions and backups.
inline const NamedCollectionDestinationKeys & azureDestinationKeys()
{
    static const NamedCollectionDestinationKeys keys{"connection_string", "storage_account_url"};
    return keys;
}

/// The destination keys of the `HDFS` engines and table functions.
inline const NamedCollectionDestinationKeys & hdfsDestinationKeys()
{
    static const NamedCollectionDestinationKeys keys{"url"};
    return keys;
}

struct ExternalDatabaseEqualKeysSet
{
    static constexpr std::array<std::pair<std::string_view, std::string_view>, 5> equal_keys{
        std::pair{"username", "user"}, std::pair{"database", "db"}, std::pair{"hostname", "host"}, std::pair{"addresses_expr", "host"}, std::pair{"addresses_expr", "hostname"}};
};
struct MongoDBEqualKeysSet
{
    static constexpr std::array<std::pair<std::string_view, std::string_view>, 4> equal_keys{
        std::pair{"username", "user"}, std::pair{"database", "db"}, std::pair{"hostname", "host"}, std::pair{"table", "collection"}};
};
struct RedisEqualKeysSet
{
    static constexpr std::array<std::pair<std::string_view, std::string_view>, 4> equal_keys{std::pair{"hostname", "host"}};
};

template <typename EqualKeys> struct NamedCollectionValidateKey
{
    NamedCollectionValidateKey() = default;
    NamedCollectionValidateKey(const char * value_) : value(value_) {} /// NOLINT(google-explicit-constructor)
    NamedCollectionValidateKey(std::string_view value_) : value(value_) {} /// NOLINT(google-explicit-constructor)
    NamedCollectionValidateKey(const String & value_) : value(value_) {} /// NOLINT(google-explicit-constructor)

    std::string_view value;

    bool operator==(const auto & other) const
    {
        if (value == other.value)
            return true;

        for (const auto & equal : EqualKeys::equal_keys)
        {
            if (((equal.first == value) && (equal.second == other.value)) || ((equal.first == other.value) && (equal.second == value)))
            {
                return true;
            }
        }
        return false;
    }

    bool operator<(const auto & other) const
    {
        std::string_view canonical_self = value;
        std::string_view canonical_other = other.value;
        for (const auto & equal : EqualKeys::equal_keys)
        {
            if ((equal.first == value) || (equal.second == value))
                canonical_self = std::max(canonical_self, std::max(equal.first, equal.second));
            if ((equal.first == other.value) || (equal.second == other.value))
                canonical_other = std::max(canonical_other, std::max(equal.first, equal.second));
        }

        return canonical_self < canonical_other;
    }
};

template <typename T>
std::ostream & operator << (std::ostream & ostr, const NamedCollectionValidateKey<T> & key)
{
    ostr << key.value;
    return ostr;
}

template <class keys_cmp> using ValidateKeysMultiset = std::multiset<NamedCollectionValidateKey<keys_cmp>, std::less<NamedCollectionValidateKey<keys_cmp>>>;
using ValidateKeysSet = std::multiset<std::string_view>;

template <typename Keys = ValidateKeysSet>
void validateNamedCollection(
    const NamedCollection & collection,
    const Keys & required_keys,
    const Keys & optional_keys,
    const std::vector<std::shared_ptr<re2::RE2>> & optional_regex_keys = {})
{
    NamedCollection::Keys keys = collection.getKeys();
    auto required_keys_copy = required_keys;

    for (const auto & key : keys)
    {
        if (required_keys_copy.contains(key))
        {
            required_keys_copy.erase(key);
            continue;
        }

        if (optional_keys.contains(key))
        {
            continue;
        }

        if (required_keys.contains(key))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate key {} in named collection", key);

        auto match = std::find_if(
            optional_regex_keys.begin(), optional_regex_keys.end(),
            [&](const std::shared_ptr<re2::RE2> & regex) { return re2::RE2::PartialMatch(key, *regex); })
            != optional_regex_keys.end();

        if (!match)
        {
             throw Exception(
                 ErrorCodes::BAD_ARGUMENTS,
                 "Unexpected key `{}` in named collection. Required keys: {}, optional keys: {}",
                 backQuoteIfNeed(key), fmt::join(required_keys, ", "), fmt::join(optional_keys, ", "));
        }
    }

    if (!required_keys_copy.empty())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Required keys ({}) are not specified. All required keys: {}, optional keys: {}",
            fmt::join(required_keys_copy, ", "), fmt::join(required_keys, ", "), fmt::join(optional_keys, ", "));
    }
}

}

template <typename T>
struct fmt::formatter<DB::NamedCollectionValidateKey<T>>
{
    constexpr static auto parse(format_parse_context & context)
    {
        return context.begin();
    }

    template <typename FormatContext>
    auto format(const DB::NamedCollectionValidateKey<T> & elem, FormatContext & context) const
    {
        return fmt::format_to(context.out(), "{}", elem.value);
    }
};

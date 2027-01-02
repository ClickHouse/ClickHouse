#pragma once
#include <Parsers/IAST_fwd.h>
#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Parsers/StorageID.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Common/re2.h>

#include <span>
#include <string_view>

#include <fmt/format.h>
#include <fmt/ranges.h>


namespace DB
{

class ASTSetQuery;

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/// The `SecretArgumentsSpec` of the MySQL and PostgreSQL families (and `Remote` databases): `password` at
/// `password_slot` of the explicit form, and as an override with the TLS credentials given as the contents
/// of a certificate or a key file (see `credentialsPathKeyFor`).
SecretArgumentsSpec mysqlPostgreSQLSecretArguments(size_t password_slot);

/// The named collection that the arguments of a table engine or a table function name: the first one, if it is an identifier.
std::optional<std::string> getNamedCollectionName(const ASTs & asts);

/// Throws `BAD_ARGUMENTS` if `key` replaces a stored key (including an alias) that is `NOT OVERRIDABLE`.
/// Does not check privileges. Used where the override was already authorized when the object was created,
/// for example when a dictionary source is loaded in the background.
void checkNamedCollectionOverrideLock(const NamedCollection & collection, const std::string & key);

/// Checks the lock as `checkNamedCollectionOverrideLock` does.
/// Then, replacing a stored key (including an alias) or supplying one of the `destination_keys` of `spec` of the consumer
/// requires `SHOW NAMED COLLECTIONS SECRETS` in `context`, unless the key replaces a stored key explicitly marked `OVERRIDABLE`.
/// Replacing a stored `'auto'` value of `format` or `structure` is exempt, because ClickHouse appends the inferred values itself.
/// The context is required and must not be null: a caller that loads an already authorized object uses `checkNamedCollectionOverrideLock`.
/// If `is_replayed_definition`, such a stored `'auto'` may be replaced even if it is `NOT OVERRIDABLE`.
void checkNamedCollectionOverride(
    const NamedCollection & collection,
    const std::string & key,
    ContextPtr context,
    const SecretArgumentsSpec & spec,
    bool is_replayed_definition = false);

/// The initiator of a `*Cluster` table function sends an inferred value over a `NOT OVERRIDABLE` `'auto'` only to a cluster with
/// a secret, and a node accepts one only on a query authenticated by that secret: any client can send a secondary query.
bool isSecondaryQueryAuthenticatedByClusterSecret(const ContextPtr & context);
/// Whether the initiator sends such a value to `cluster_name`: it has a secret and `cluster_function_send_not_overridable_auto` is set.
bool sendNotOverridableAutoToCluster(const ContextPtr & context, const String & cluster_name);

/// Appends `format = '<format>'` and, if `with_structure`, `structure = '<structure>'` to the arguments of a named collection,
/// for each of these keys whose value in `collection` is `'auto'` or absent. Skips a `NOT OVERRIDABLE` key unless `replace_not_overridable`.
void addInferredFormatAndStructureToNamedCollectionArgs(
    ASTs & args,
    const NamedCollection & collection,
    const String & format,
    const String & structure,
    bool with_structure,
    bool replace_not_overridable);

/// Checks the overrides of the stored keys in the source of a dictionary at its creation, attachment or restore.
/// `config_prefix` is the source configuration "<dict_root>.source.<type>" (e.g. "dictionary.source.clickhouse").
/// Every key is checked with `checkNamedCollectionOverride` in `context` with the `spec` of the source type.
/// SQL added to the source over a collection that stores one of the `data_keys` of `spec` requires `SHOW NAMED COLLECTIONS SECRETS`.
/// Does nothing if the source does not refer to an existing named collection. Does not register dependencies.
void checkNamedCollectionOverridesInDictionarySource(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    ContextPtr context,
    const SecretArgumentsSpec & spec);

/// Throws `BAD_ARGUMENTS` for a key that the query passed over the collection (see `isQueryOverridden`) and that is not in
/// `allowed_keys`. With `throw_on_unknown_storage_setting` disabled in `context`, such a key is ignored with a warning instead.
void validateNamedCollectionOverrides(
    const NamedCollection & collection, std::span<const std::string_view> allowed_keys, const ContextPtr & context);

/// Helper function to get named collection for table engine.
/// Table engines have collection name as first argument of ast and other arguments are key-value overrides.
/// If `dependent_table_id` is provided, `asts` is the definition of that table: registers the table as a dependency of the
/// named collection, and replaces in `asts` an override value that is an expression with a string literal of the value it
/// evaluated to, so that loading the table again does not evaluate it again.
/// Checks every override, in the arguments and in `SETTINGS`, with `checkNamedCollectionOverride` and the `spec` of the consumer.
MutableNamedCollectionPtr tryGetNamedCollectionWithOverrides(
    ASTs asts,
    ContextPtr context,
    const SecretArgumentsSpec & spec,
    bool throw_unknown_collection = true,
    VectorWithMemoryTracking<std::pair<std::string, ASTPtr>> * complex_args = nullptr,
    const StorageID * dependent_table_id = nullptr,
    const ASTSetQuery * settings = nullptr,
    bool is_replayed_definition = false);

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
/// `register_dependency` is disabled to look at the collection of a dictionary that is not created yet.
MutableNamedCollectionPtr tryGetNamedCollectionWithOverrides(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    ContextPtr context,
    bool register_dependency = true);

/// Parses the ast as a key-value pair.
/// Throws an exception if the key cannot be parsed as a string literal.
/// If the value cannot be parsed as a literal or interpreted as a constant expression,
/// falls back to the AST value.
std::pair<std::string, Field> getKeyValueFromAST(ASTPtr ast, ContextPtr context);

/// Parses asts as key value pairs and returns a map of them.
std::map<String, Field> getParamsMapFromAST(const ASTs & asts, ContextPtr context);

HTTPHeaderEntries getHeadersFromNamedCollection(const NamedCollection & collection);

/// Appends `filename` to the `url` of a named collection. Throws `BAD_ARGUMENTS` if `filename` is absolute:
/// it would replace the whole URL, including the host the stored credentials are sent to.
String appendFilenameToNamedCollectionURL(const String & url, const String & filename);

/// Whether `key` is a key of the headers that `getHeadersFromNamedCollection` reads: `headers.header.name` and
/// `headers.header.value`, or `headers.header[N].name` and `headers.header[N].value` (Poco lists the repeated
/// `header` elements of a configuration file as `header`, `header[1]`, `header[2]`).
bool isNamedCollectionHeaderKey(const String & key);

/// Whether `key` is a header key (see `isNamedCollectionHeaderKey`) that sets a header value, which is secret.
bool isNamedCollectionHeaderValueKey(const String & key);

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
    const std::function<bool(const String &)> & is_optional_key = {})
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

        if (!is_optional_key || !is_optional_key(key))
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

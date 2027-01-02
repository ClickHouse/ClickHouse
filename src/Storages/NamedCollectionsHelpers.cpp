#include <Storages/NamedCollectionsHelpers.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Access/ContextAccess.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Databases/IDatabase.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Storages/StorageFactory.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/assert_cast.h>
#include <Common/FieldVisitorToString.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <algorithm>
#include <filesystem>

namespace DB
{
namespace Setting
{
    extern const SettingsBool throw_on_unknown_storage_setting;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{
    std::optional<std::pair<std::string, std::variant<Field, ASTPtr>>>
    getKeyValueFromASTImpl(ASTPtr ast, bool fallback_to_ast_value, ContextPtr context)
    {
        const auto * function = ast->as<ASTFunction>();
        if (!function || function->name != "equals")
            return std::nullopt;

        const auto * function_args_expr = assert_cast<const ASTExpressionList *>(function->arguments.get());
        const auto & function_args = function_args_expr->children;

        if (function_args.size() != 2)
            return std::nullopt;

        auto literal_key = evaluateConstantExpressionOrIdentifierAsLiteral(function_args[0], context);
        auto key = checkAndGetLiteralArgument<String>(literal_key, "key");

        ASTPtr literal_value;
        try
        {
            if (key == "database" || key == "db")
                literal_value = evaluateConstantExpressionForDatabaseName(function_args[1], context);
            else
                literal_value = evaluateConstantExpressionOrIdentifierAsLiteral(function_args[1], context);
        }
        catch (...)
        {
            if (fallback_to_ast_value)
                return std::pair{key, function_args[1]};
            throw;
        }

        auto value = literal_value->as<ASTLiteral>()->value;

        /// A named collection value is stored as text, and an aggregate state has no text
        /// representation: fieldToString() on it raises a LOGICAL_ERROR (an abort under
        /// debug/sanitizers). The value comes from the query, so this is a user error.
        if (value.getType() == Field::Types::AggregateFunctionState)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Value of key '{}' cannot be an aggregate function state", key);

        return std::pair{key, Field(value)};
    }

    /// `XMLConfiguration` accepts indexes, escapes and redundant dots in paths. Compare the
    /// underlying key names so these spellings cannot disguise an override as a new key.
    /// With `keep_indexes`, `name[N]` stays a different element than `name` (the same as `name[0]`).
    String normalizeKey(std::string_view key, bool keep_indexes = false)
    {
        String normalized;
        for (size_t i = 0; i < key.size(); ++i)
        {
            if (key[i] == '[')
            {
                auto end = key.find(']', i);
                if (end == std::string_view::npos)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid named collection key '{}'", key);
                const auto index = key.substr(i, end - i + 1);
                if (keep_indexes && index != "[0]")
                    normalized += index;
                i = end;
            }
            else if (key[i] == '\\' && i + 1 < key.size())
            {
                ++i;
                normalized += key[i];
            }
            else if (key[i] != '.' || (!normalized.empty() && normalized.back() != '.'))
                normalized += key[i];
        }
        if (!normalized.empty() && normalized.back() == '.')
            normalized.pop_back();
        return normalized;
    }

    /// The property of the Kafka client that a `Kafka` key sets, and whether the key is a flat `kafka_*` table setting.
    /// `KafkaConfigLoader` sets the properties from nested collection keys (`kafka.<property>`, `kafka.consumer.<property>`
    /// and `kafka.producer.<property>`, with `_` converted to `.`), and the non-empty flat settings overwrite them afterwards.
    struct KafkaProperty
    {
        String name;
        bool is_flat_setting;
    };

    std::optional<KafkaProperty> getKafkaProperty(std::string_view key)
    {
        static constexpr auto flat_settings = std::to_array<std::pair<std::string_view, std::string_view>>({
            {"kafka_security_protocol", "security.protocol"},
            {"kafka_sasl_mechanism", "sasl.mechanism"},
            {"kafka_sasl_username", "sasl.username"},
            {"kafka_sasl_password", "sasl.password"},
            {"kafka_broker_list", "metadata.broker.list"},
            {"kafka_compression_codec", "compression.codec"},
            {"kafka_compression_level", "compression.level"},
            {"kafka_autodetect_client_rack", "client.rack"},
        });

        for (const auto & [setting, property] : flat_settings)
        {
            if (key == setting)
                return KafkaProperty{String(property), true};
        }

        for (const std::string_view prefix : {"kafka.consumer.", "kafka.producer.", "kafka."})
        {
            if (!key.starts_with(prefix))
                continue;

            KafkaProperty property{String(key.substr(prefix.size())), false};
            /// `log_level` is the only property of the Kafka client with an underscore.
            if (property.name != "log_level")
                std::ranges::replace(property.name, '_', '.');
            if (property.name == "bootstrap.servers")
                property.name = "metadata.broker.list";
            return property;
        }
        return std::nullopt;
    }

    bool areEquivalentKeys(std::string_view key, std::string_view other)
    {
        if (NamedCollectionValidateKey<ExternalDatabaseEqualKeysSet>{key} == NamedCollectionValidateKey<ExternalDatabaseEqualKeysSet>{other}
            || NamedCollectionValidateKey<MongoDBEqualKeysSet>{key} == NamedCollectionValidateKey<MongoDBEqualKeysSet>{other})
            return true;

        static constexpr auto equal_keys = std::to_array<std::pair<std::string_view, std::string_view>>({
            {"ssl_ca_pem", "ssl_ca"},
            {"ssl_cert_pem", "ssl_cert"},
            {"ssl_key_pem", "ssl_key"},
            {"sslrootcert_pem", "sslrootcert"},
            {"sslcert_pem", "sslcert"},
            {"sslkey_pem", "sslkey"},
            {"nats_credentials", "nats_credential_file"},
            {"nats_url", "nats_server_list"},
            {"rabbitmq_host_port", "rabbitmq_address"},
            {"http_method", "method"},
            /// The `HTTP` dictionary source requests `url` + `endpoint`, so each of them changes where the stored credentials are sent.
            {"url", "endpoint"},
            {"compression_method", "compression"},
            {"storage_account_url", "connection_string"},
            {"user", "credentials.user"},
            {"password", "credentials.password"},
        });

        for (const auto & [first, second] : equal_keys)
        {
            if ((key == first && other == second) || (key == second && other == first))
                return true;
        }

        /// A flat `Kafka` setting and a nested collection key that set the same property of the Kafka client replace each other.
        const auto kafka_property = getKafkaProperty(key);
        const auto other_kafka_property = getKafkaProperty(other);
        if (kafka_property && other_kafka_property && kafka_property->name == other_kafka_property->name
            && (kafka_property->is_flat_setting || other_kafka_property->is_flat_setting))
            return true;

        /// Configuration values include the text of their descendants. Replacing a subtree,
        /// or adding a child of an alias, can therefore replace a stored value as well.
        const auto key_root = key.substr(0, key.find('.'));
        const auto other_root = other.substr(0, other.find('.'));
        if (key_root != key || other_root != other)
            return areEquivalentKeys(key_root, other_root);
        return false;
    }

    /// Whether `key` sets the destination `destination`. Every spelling of a Kafka client property is the same destination.
    bool isDestinationKey(std::string_view key, std::string_view destination)
    {
        if (areEquivalentKeys(key, destination))
            return true;
        const auto key_property = getKafkaProperty(key);
        const auto destination_property = getKafkaProperty(destination);
        return key_property && destination_property && key_property->name == destination_property->name;
    }

    struct StoredKeyOverride
    {
        /// Replaces a stored key without an explicit `OVERRIDABLE`, which requires `SHOW NAMED COLLECTIONS SECRETS`.
        bool requires_privilege = false;
        /// Replaces a stored key explicitly marked `OVERRIDABLE` with the same spelling: the creator of the collection
        /// allows anyone to replace it. An alias such as `addresses_expr` for `host` can set more than the stored key,
        /// and another index such as `headers.header[1].name` for `headers.header.name` adds a new element.
        bool explicitly_overridable = false;
    };

    /// Throws if `key` replaces a stored key that is `NOT OVERRIDABLE`, unless a replayed definition replaces a stored `'auto'`.
    StoredKeyOverride checkOverrideLockAndFindStoredKey(const NamedCollection & collection, const std::string & key, bool is_replayed_definition)
    {
        StoredKeyOverride result;
        const auto normalized_key = normalizeKey(key);
        const auto indexed_key = normalizeKey(key, /* keep_indexes= */ true);
        for (const auto & stored_key : collection.getKeys())
        {
            if (!areEquivalentKeys(normalized_key, normalizeKey(stored_key)))
                continue;

            /// ClickHouse appends the inferred `format` and `structure` to the arguments and parses them again.
            /// Replacing the stored value `'auto'` neither hides a stored value nor redirects credentials, so it is not an override.
            const bool replaces_auto = (stored_key == "format" || stored_key == "structure")
                && collection.getOrDefault<String>(stored_key, "") == "auto";

            if (!collection.isOverridable(stored_key, /* default_value= */ true) && !(replaces_auto && is_replayed_definition))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Override not allowed for '{}'", stored_key);

            if (replaces_auto)
                continue;

            if (!collection.isOverridable(stored_key, /* default_value= */ false))
                result.requires_privilege = true;
            else if (normalizeKey(stored_key, /* keep_indexes= */ true) == indexed_key)
                result.explicitly_overridable = true;
        }
        return result;
    }

    bool hasExpression(const Poco::Util::AbstractConfiguration & config, const std::string & prefix)
    {
        Poco::Util::AbstractConfiguration::Keys keys;
        config.keys(prefix, keys);
        return std::ranges::any_of(
            keys, [&](const std::string & key) { return key == "expression" || hasExpression(config, prefix + "." + key); });
    }

    bool addsSQLToSource(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const NamedCollection & collection,
        const SecretArgumentsSpec & spec)
    {
        for (const auto * key : {"where", "query", "invalidate_query", "update_field"})
        {
            if (config.has(config_prefix + "." + key))
                return true;
        }

        if (spec.applies_dictionary_settings)
        {
            /// Only the loader reads `dictionary_lazy_load`.
            Poco::Util::AbstractConfiguration::Keys settings;
            config.keys(config_prefix.substr(0, config_prefix.rfind('.')) + ".settings", settings);
            if (std::ranges::any_of(settings, [](const std::string & setting) { return setting != "dictionary_lazy_load"; }))
                return true;
        }

        /// A stored `query` is sent instead of the expressions.
        if (!collection.getOrDefault<String>("query", "").empty())
            return false;
        return hasExpression(config, config_prefix.substr(0, config_prefix.find('.')) + ".structure");
    }
}

std::optional<std::string> getNamedCollectionName(const ASTs & asts)
{
    if (asts.empty())
        return std::nullopt;

    const auto * identifier = asts[0]->as<ASTIdentifier>();
    if (!identifier)
        return std::nullopt;

    return identifier->name();
}

void checkNamedCollectionOverrideLock(const NamedCollection & collection, const std::string & key)
{
    checkOverrideLockAndFindStoredKey(collection, key, /* is_replayed_definition= */ false);
}

void checkNamedCollectionOverride(
    const NamedCollection & collection, const std::string & key, ContextPtr context, const SecretArgumentsSpec & spec, bool is_replayed_definition)
{
    if (!context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Checking an override of named collection key '{}' requires a context", key);
    const auto stored_key_override = checkOverrideLockAndFindStoredKey(collection, key, is_replayed_definition);
    /// A destination the collection does not store would send the stored credentials wherever the user chooses.
    const auto normalized_key = normalizeKey(key);
    const bool is_destination = std::ranges::any_of(
        spec.destination_keys, [&](const String & destination) { return isDestinationKey(normalized_key, destination); });
    if (stored_key_override.requires_privilege || (is_destination && !stored_key_override.explicitly_overridable))
        context->checkAccess(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS, collection.getName());
}

void checkNamedCollectionOverridesInDictionarySource(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, ContextPtr context, const SecretArgumentsSpec & spec)
{
    auto collection_name = config.getString(config_prefix + ".name", "");
    if (collection_name.empty())
        return;

    /// A missing collection is reported when the dictionary source is created.
    auto collection = NamedCollectionFactory::instance().tryGet(collection_name, context);
    if (!collection)
        return;

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);
    for (const auto & key : keys)
    {
        /// The 'name' key identifies the named collection itself and is not a data key to override.
        if (key == "name")
            continue;

        checkNamedCollectionOverride(*collection, key, context, spec);

        /// The `MySQL` and `PostgreSQL` sources read `replica` elements, which set the host and the port of a replica
        /// that receives the stored credentials. Each of their keys overrides the stored key of the same name.
        if (key.starts_with("replica"))
        {
            Poco::Util::AbstractConfiguration::Keys replica_keys;
            config.keys(config_prefix + "." + key, replica_keys);
            for (const auto & replica_key : replica_keys)
                checkNamedCollectionOverride(*collection, replica_key, context, spec);
        }
    }

    const bool stores_data_key = std::ranges::any_of(spec.data_keys, [&](const String & key)
        { return collection->has(key) && !collection->isOverridable(key, /* default_value= */ false); });
    if (stores_data_key && addsSQLToSource(config, config_prefix, *collection, spec))
        context->checkAccess(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS, collection_name);
}

void validateNamedCollectionOverrides(
    const NamedCollection & collection, std::span<const std::string_view> allowed_keys, const ContextPtr & context)
{
    const bool throw_on_unknown = context->getSettingsRef()[Setting::throw_on_unknown_storage_setting];
    for (const auto & key : collection.getKeys())
    {
        if (!collection.isQueryOverridden(key) || std::ranges::find(allowed_keys, key) != allowed_keys.end())
            continue;

        if (throw_on_unknown)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected key `{}` in named collection: only {} can be passed as key-value arguments. "
                "Set `throw_on_unknown_storage_setting = 0` to ignore it",
                key, fmt::join(allowed_keys, ", "));

        LOG_WARNING(
            getLogger("NamedCollectionsHelpers"),
            "Ignoring unknown key `{}` passed over named collection {}, because `throw_on_unknown_storage_setting` is disabled",
            key, collection.getName());
    }
}

std::pair<String, Field> getKeyValueFromAST(ASTPtr ast, ContextPtr context)
{
    auto res = getKeyValueFromASTImpl(ast, true, context);

    if (!res || !std::holds_alternative<Field>(res->second))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to get key value from ast '{}'", ast->formatForErrorMessage());

    return {res->first, std::get<Field>(res->second)};
}

std::map<String, Field> getParamsMapFromAST(const ASTs & asts, ContextPtr context)
{
    std::map<String, Field> params;
    for (const auto & ast : asts)
    {
        auto [key, value] = getKeyValueFromAST(ast, context);
        bool inserted = params.emplace(key, value).second;
        if (!inserted)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicated key '{}' in params", key);
    }

    return params;
}

MutableNamedCollectionPtr tryGetNamedCollectionWithOverrides(
    ASTs asts,
    ContextPtr context,
    const SecretArgumentsSpec & spec,
    bool throw_unknown_collection,
    VectorWithMemoryTracking<std::pair<std::string, ASTPtr>> * complex_args,
    const StorageID * dependent_table_id,
    const ASTSetQuery * settings,
    String * used_named_collection_name,
    bool is_replayed_definition)
{
    if (asts.empty())
        return nullptr;

    auto collection_name = getNamedCollectionName(asts);
    if (!collection_name.has_value())
        return nullptr;

    NamedCollectionPtr collection;
    if (dependent_table_id)
    {
        /// `getAndAddDependency` reads the collection without the check of the checked accessors.
        NamedCollectionFactory::checkAccess(*collection_name, context);
        NamedCollectionFactory::instance().loadIfNot();
        collection = NamedCollectionFactory::instance().getAndAddDependency(*collection_name, throw_unknown_collection, *dependent_table_id);
    }
    else if (throw_unknown_collection)
        collection = NamedCollectionFactory::instance().get(*collection_name, context);
    else
        collection = NamedCollectionFactory::instance().tryGet(*collection_name, context);

    if (!collection)
        return nullptr;

    if (settings)
    {
        for (const auto & change : settings->changes)
            checkNamedCollectionOverride(*collection, change.name, context, spec);
    }

    if (used_named_collection_name)
        *used_named_collection_name = *collection_name;

    auto collection_copy = collection->duplicate();

    if (asts.size() == 1)
    {
        return collection_copy;
    }

    for (auto it = std::next(asts.begin()); it != asts.end(); ++it)
    {
        auto value_override = getKeyValueFromASTImpl(*it, /* fallback_to_ast_value */ complex_args != nullptr, context);

        if (!value_override)
        {
            const auto * function = (*it)->as<ASTFunction>();
            if (!function)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected key-value argument or function");
            checkNamedCollectionOverride(*collection, function->name, context, spec);
            continue;
        }
        checkNamedCollectionOverride(*collection, value_override->first, context, spec, is_replayed_definition);

        if (const ASTPtr * value = std::get_if<ASTPtr>(&value_override->second))
        {
            complex_args->emplace_back(value_override->first, *value);
            continue;
        }

        const auto & [key, value] = *value_override;
        const auto value_string = fieldToString(std::get<Field>(value));
        /// Marked before the value is written: the mark remembers the stored value the override
        /// replaces, so consumers can tell an override that drops a collection-provided value
        /// from one that never had anything to drop (see `StorageMySQL::getSSLParams`).
        collection_copy->markQueryOverridden(key);
        collection_copy->setOrUpdate<String>(key, value_string, {});

        /// The definition of a table keeps the value an expression had when the table was created.
        if (dependent_table_id)
        {
            auto & value_ast = (*it)->as<ASTFunction &>().arguments->children[1];
            if (!value_ast->as<ASTLiteral>() && !value_ast->as<ASTIdentifier>())
                value_ast = make_intrusive<ASTLiteral>(value_string);
        }
    }

    return collection_copy;
}

std::optional<std::string> tryGetUsedNamedCollectionName(const String & engine_name, const ASTs & asts)
{
    /// Only engines that resolve their arguments through named collections can reference one by an
    /// identifier as the first argument; for other engines an identifier means something else (a
    /// cluster name for `Distributed`, a database name for `Buffer`, ...), and a collection that
    /// happens to have the same name must not be considered used by the table.
    const auto & storages = StorageFactory::instance().getAllStorages();
    auto it = storages.find(engine_name);
    if (it == storages.end() || !it->second.features.supports_named_collections)
        return std::nullopt;

    /// For most of these engines, whether a collection with that name currently exists is
    /// deliberately not checked: the identifier can only reference a named collection, so the signal
    /// is stable across restarts, and a dependency on a collection that is missing right now protects
    /// the table when the collection is created (or recreated after an unchecked drop) later. A
    /// dependency on a collection that never appears is harmless.
    auto collection_name = getNamedCollectionName(asts);
    if (!collection_name)
        return std::nullopt;

    if (it->second.features.named_collection_argument_is_ambiguous)
    {
        /// For `Remote` the same identifier is also a valid positional argument (a cluster name), so
        /// the flag alone does not prove that the table uses a collection. Replicate the decision the
        /// engine's own argument parsing would make on the same AST — which is exactly what a
        /// non-lazy load of the same metadata does.
        ///
        /// `SETTINGS` are not positional arguments: `parseRemoteFunctionArguments` collects them
        /// separately before it looks at the argument shape, so they are skipped here as well.
        ASTs positional_args;
        for (const auto & ast : asts)
        {
            if (!ast->as<ASTSetQuery>())
                positional_args.push_back(ast);
        }

        /// A `key = value` second argument occurs only in the named-collection form: no positional
        /// signature of `Remote` accepts one there, so the engine reports a missing collection
        /// instead of reparsing the arguments positionally (`throw_unknown_collection` in
        /// `parseRemoteFunctionArguments`). The shape alone proves the reference, and the dependency
        /// is registered without looking at the collection namespace, exactly like for the engines
        /// whose first identifier is never ambiguous - so a collection that is missing at load time
        /// (say, after a drop with `check_named_collection_dependencies = 0`) is protected when it is
        /// recreated later.
        ///
        /// A single identifier (`Remote(x)`) is a collection reference exactly when a collection with
        /// that name exists at the moment the engine resolves the arguments, and a cluster name
        /// otherwise. A lazy proxy resolves them only at its first access, which may happen after the
        /// collection is created (or recreated after a drop with `check_named_collection_dependencies = 0`),
        /// so whether the collection exists at load time proves nothing. The dependency is registered
        /// conservatively: while the proxy is not materialized, a collection with that name is exactly
        /// what the table will resolve through. If the table has already been materialized as a
        /// cluster reference, the dependency only makes a same-named collection harder to drop.
        ///
        /// Otherwise the resolver (`tryGetNamedCollectionWithOverrides`) takes the first identifier for a
        /// collection whenever one with that name exists, and accepts any function after it: a non-`equals`
        /// function such as `rand()` is checked as an override of a key with the function name and
        /// skipped. `parseRemoteFunctionArguments` runs the resolver before it considers the positional
        /// signatures, so this holds for a table function as well: `Remote(nc, numbers(1))` resolves
        /// through `nc` when it exists, exactly like `Remote(nc, rand())`. The dependency is registered
        /// conservatively, for the same reason as for a single identifier; for a positional
        /// `Remote(cluster, numbers(1))` it only makes a collection named like the cluster harder to
        /// drop - and such a collection, once created, is what the table resolves through. A literal or
        /// an identifier after the first argument (`Remote(cluster, system, one)`) is rejected by the
        /// resolver of a collection, so such a list is always positional.
        if (positional_args.size() >= 2)
        {
            const auto * second_arg = positional_args[1]->as<ASTFunction>();
            if (!second_arg || second_arg->name != "equals")
            {
                for (size_t i = 1; i < positional_args.size(); ++i)
                {
                    const auto * function = positional_args[i]->as<ASTFunction>();
                    if (!function)
                        return std::nullopt;
                }
            }
        }
    }

    return collection_name;
}

namespace
{

void collectNestedTableFunctionNamedCollections(const ASTPtr & ast, std::vector<String> & collection_names, bool in_table_position = true);

/// Whether the arguments of `remote` / `Remote`, whose first argument is the identifier `collection_name`,
/// are resolved through the collection rather than positionally. The form is certain when the second
/// argument is a `key = value` override (see `tryGetUsedNamedCollectionName`); otherwise
/// `parseRemoteFunctionArguments` takes it exactly when the collection exists, so decide the same way.
bool isRemoteNamedCollectionForm(const ASTs & args, const String & collection_name)
{
    ASTs positional_args;
    for (const auto & arg : args)
    {
        if (!arg->as<ASTSetQuery>())
            positional_args.push_back(arg);
    }
    const auto * second_arg = positional_args.size() >= 2 ? positional_args[1]->as<ASTFunction>() : nullptr;
    if (second_arg && second_arg->name == "equals")
        return true;
    return NamedCollectionFactory::instance().existsInStorage(collection_name);
}

/// In the named-collection form of `remote`, the resolver of a collection (`tryGetNamedCollectionWithOverrides`)
/// skips a non-`equals` function after the collection name, so such an argument is not a nested target:
/// `remote(nc, url(nc_unused))` reads what `nc` names and never resolves `nc_unused`. Only the values of
/// the `key = value` overrides can hold nested targets then.
void collectRemoteOverrideNamedCollections(const ASTs & args, std::vector<String> & collection_names)
{
    for (const auto & arg : args)
    {
        const auto * arg_function = arg->as<ASTFunction>();
        if (arg_function && arg_function->name == "equals")
            collectNestedTableFunctionNamedCollections(arg, collection_names, /* in_table_position = */ true);
    }
}

/// `in_table_position` tells whether `ast` stands where a table function can be: the root of the walk,
/// an argument of a table function (a nested target such as `remote('addr', url(nc, ...))`), or the
/// table expression of a `SELECT` (the `FROM` of `view(SELECT ...)`). Elsewhere a function with the name
/// of a table function is an ordinary function call - e.g. `url(nc)` calling a lambda named `url` in
/// the stored `SELECT` of `view` - and does not reference a collection.
void collectNestedTableFunctionNamedCollections(const ASTPtr & ast, std::vector<String> & collection_names, bool in_table_position)
{
    if (!ast)
        return;

    bool children_in_table_position = false;
    if (ast->as<ASTExpressionList>())
        children_in_table_position = in_table_position;
    else if (ast->as<ASTTableExpression>())
        children_in_table_position = true;
    /// A `key = value` override among the arguments of a table function: the value can be a table function
    /// target, such as `remote(nc, database = url(nc_inner))`.
    else if (const auto * equals = ast->as<ASTFunction>(); equals && equals->name == "equals" && in_table_position)
        children_in_table_position = true;

    if (const auto * function = ast->as<ASTFunction>(); function && function->arguments && in_table_position
        && TableFunctionFactory::instance().isTableFunctionName(function->name))
    {
        children_in_table_position = true;
        /// Decided from the AST, exactly like the engine arguments of a lazily loaded table, and not from
        /// whether a collection with that name exists right now: a target persisted while its collection
        /// was missing (after a drop with `check_named_collection_dependencies = 0`) resolves it at read
        /// time, so the collection must be protected as soon as it is created again.
        if (auto table_function = TableFunctionFactory::instance().tryGet(function->name, nullptr))
        {
            const auto & args = function->arguments->children;
            if (auto collection_name = table_function->getNamedCollectionReferencedByArguments(args))
            {
                /// In the named-collection form, a non-`equals` function argument is not a nested target, see
                /// `collectRemoteOverrideNamedCollections`. In the positional form a function among the
                /// arguments is the target, so it is walked - conservatively, as the collection is registered too.
                const bool named_collection_form = (function->name == "remote" || function->name == "remoteSecure")
                    && isRemoteNamedCollectionForm(args, *collection_name);

                collection_names.push_back(std::move(*collection_name));

                if (named_collection_form)
                {
                    collectRemoteOverrideNamedCollections(args, collection_names);
                    return;
                }
            }
        }
    }

    for (const auto & child : ast->children)
        collectNestedTableFunctionNamedCollections(child, collection_names, children_in_table_position);
}

}

void addNestedTableFunctionNamedCollectionDependencies(const ASTPtr & ast, const StorageID & dependent_table_id)
{
    std::vector<String> collection_names;
    collectNestedTableFunctionNamedCollections(ast, collection_names);
    for (const auto & collection_name : collection_names)
        NamedCollectionFactory::instance().addDependency(collection_name, dependent_table_id);
}

std::vector<String> getNamedCollectionsReferencedByEngine(const ASTFunction & engine)
{
    std::vector<String> collection_names;
    if (!engine.arguments)
        return collection_names;

    const auto & engine_name = engine.name;
    const auto & engine_args = engine.arguments->children;
    const bool is_remote = engine_name == "Remote" || engine_name == "RemoteSecure";
    bool named_collection_form = false;
    if (auto collection_name = tryGetUsedNamedCollectionName(engine_name, engine_args))
    {
        named_collection_form = is_remote && isRemoteNamedCollectionForm(engine_args, *collection_name);
        collection_names.push_back(std::move(*collection_name));
    }

    /// The table function target of a `Remote` table can reference collections of its own, see
    /// `registerStorageRemote`.
    if (named_collection_form)
        collectRemoteOverrideNamedCollections(engine_args, collection_names);
    else if (is_remote)
        collectNestedTableFunctionNamedCollections(engine.arguments, collection_names);

    return collection_names;
}

std::vector<String> getNamedCollectionsReferencedByTableDefinition(const ASTCreateQuery & create)
{
    std::vector<String> collection_names;

    if (create.storage && create.storage->engine && create.storage->engine->arguments)
        collection_names = getNamedCollectionsReferencedByEngine(*create.storage->engine);

    if (create.as_table_function)
        collectNestedTableFunctionNamedCollections(create.as_table_function->ptr(), collection_names);

    /// The source of a dictionary references a collection by its `name` key, see
    /// `getNamedCollectionsReferencedByDictionaryConfig`. The parser lowercases the keys.
    if (create.is_dictionary && create.dictionary && create.dictionary->source && create.dictionary->source->elements)
    {
        for (const auto & child : create.dictionary->source->elements->children)
        {
            const auto * pair = child->as<ASTPair>();
            if (!pair || pair->first != "name" || !pair->second)
                continue;
            if (const auto * identifier = pair->second->as<ASTIdentifier>())
                collection_names.push_back(identifier->name());
            /// The same conversion as `buildConfigurationFromFunctionWithKeyValueArguments`, which turns any
            /// scalar literal into the configuration text: `NAME 123` resolves the collection `123`.
            else if (const auto * literal = pair->second->as<ASTLiteral>(); literal && literal->value.getType() != Field::Types::Array)
                collection_names.push_back(convertFieldToString(literal->value));
            /// Metadata written before 22.10 can keep a zero-argument function such as `currentDatabase()`,
            /// which `buildConfigurationFromFunctionWithKeyValueArguments` still evaluates while the server
            /// starts. Evaluate it the same way, so a failed startup load of such a dictionary still blocks
            /// dropping the collection it resolves on the next startup. An unknown function, or one that
            /// cannot be evaluated without arguments, makes the definition unloadable: the loader throws
            /// for it in the same place, so it references no collection. Throwing here instead would make
            /// `ATTACH`, `RENAME` and `UNDROP` of such a table fail, and stop the scheduling of the remaining
            /// tables of a startup load.
            else if (const auto * function = pair->second->as<ASTFunction>())
            {
                auto global_context = Context::getGlobalContextInstance();
                if (auto builder = FunctionFactory::instance().tryGet(function->name, global_context))
                {
                    try
                    {
                        auto function_base = builder->build({});
                        function_base->prepare({});
                        auto result = function_base->execute({}, function_base->getResultType(), 1, /* dry_run = */ false);
                        Field value;
                        result->get(0, value);
                        collection_names.push_back(convertFieldToString(value));
                    }
                    catch (const Exception & e)
                    {
                        if (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
                            throw;
                    }
                }
            }
        }
    }

    return collection_names;
}

MutableNamedCollectionPtr tryGetNamedCollectionWithOverrides(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, ContextPtr context, bool register_dependency)
{
    auto collection_name = config.getString(config_prefix + ".name", "");
    if (collection_name.empty())
        return nullptr;

    const auto & collection = NamedCollectionFactory::instance().get(collection_name, context);
    auto collection_copy = collection->duplicate();

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);
    for (const auto & key : keys)
    {
        /// The 'name' key identifies the named collection itself and is not a data key to override.
        if (key == "name")
            continue;

        checkNamedCollectionOverrideLock(*collection, key);

        /// The keys of a dictionary created with a DDL query come from the query, so mark them the
        /// same way as the AST-based overload above: `StorageMySQL::getSSLParams` distinguishes a
        /// credential supplied at the point of use from one defined in the collection itself.
        /// Marked before the value is written so the mark remembers the replaced stored value.
        collection_copy->markQueryOverridden(key);
        collection_copy->setOrUpdate<String>(key, config.getString(config_prefix + '.' + key), {});
    }

    if (!register_dependency)
        return collection_copy;

    /// Register the dictionary that uses this named collection as a dependency,
    /// so that DROP NAMED COLLECTION is blocked while the dictionary exists.
    /// config_prefix is "<dict_root>.source.<type>" (e.g. "dictionary.source.clickhouse"),
    /// where the dictionary root is always the first component.
    auto dot = config_prefix.find('.');
    if (dot == std::string::npos)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected config_prefix to have dotted components, got: {}", config_prefix);
    auto dict_id = StorageID::fromDictionaryConfig(config, config_prefix.substr(0, dot));
    NamedCollectionFactory::instance().addDependency(collection_name, dict_id);

    return collection_copy;
}

std::vector<String> getNamedCollectionsReferencedByDictionaryConfig(
    const Poco::Util::AbstractConfiguration & config, const std::string & key_in_config)
{
    std::vector<String> collection_names;
    const auto source_prefix = key_in_config + ".source";
    Poco::Util::AbstractConfiguration::Keys source_types;
    config.keys(source_prefix, source_types);
    for (const auto & source_type : source_types)
    {
        auto collection_name = config.getString(source_prefix + "." + source_type + ".name", "");
        if (!collection_name.empty())
            collection_names.push_back(std::move(collection_name));
    }
    return collection_names;
}

std::vector<String> getCollectionsOfSameNameConfigDictionary(
    const ContextPtr & context, const IDatabase & database, const String & database_name, const String & table_name)
{
    std::vector<String> result;

    const auto & dictionaries_loader = context->getExternalDictionariesLoader();
    const auto dictionary_name = database_name + "." + table_name;
    if (!dictionaries_loader.has(dictionary_name))
        return result;

    const auto load_result = dictionaries_loader.getLoadResult(dictionary_name);
    if (!load_result.config)
        return result;

    auto dictionary_collections = getNamedCollectionsReferencedByDictionaryConfig(*load_result.config->config, load_result.config->key_in_config);
    if (dictionary_collections.empty())
        return result;

    std::vector<String> table_collections;
    if (const auto create_query = database.tryGetCreateTableQuery(table_name, context))
        table_collections = getNamedCollectionsReferencedByTableDefinition(create_query->as<const ASTCreateQuery &>());

    for (auto & collection_name : dictionary_collections)
    {
        if (std::find(table_collections.begin(), table_collections.end(), collection_name) == table_collections.end())
            result.push_back(std::move(collection_name));
    }
    return result;
}

String appendFilenameToNamedCollectionURL(const String & url, const String & filename)
{
    if (filename.starts_with('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The file name '{}' must be relative to the `url` of the named collection", filename);
    return (std::filesystem::path(url) / filename).string();
}

HTTPHeaderEntries getHeadersFromNamedCollection(const NamedCollection & collection)
{
    HTTPHeaderEntries headers;
    auto keys = collection.getKeys(0, "headers");
    for (const auto & key : keys)
        headers.emplace_back(collection.get<String>(key + ".name"), collection.get<String>(key + ".value"));
    return headers;
}

bool isNamedCollectionHeaderKey(const String & key)
{
    static const re2::RE2 header_key(R"(headers\.header(\[[0-9]*\])?\.(name|value))");
    return re2::RE2::FullMatch(key, header_key);
}

bool isNamedCollectionHeaderValueKey(const String & key)
{
    return key.ends_with(".value") && isNamedCollectionHeaderKey(key);
}

SecretArgumentsSpec mysqlPostgreSQLSecretArguments(size_t password_slot)
{
    return {
        .positional_secret_slots = {password_slot},
        .secret_keys = {"password", "ssl_ca_pem", "ssl_cert_pem", "ssl_key_pem", "ssl_key_passphrase", "sslrootcert_pem", "sslcert_pem", "sslkey_pem"},
        /// A first identifier is a named collection or an identifier host (`mysql(localhost, ...)`). Too few
        /// arguments to reach the password slot make it no valid explicit form, so the extra positionals are
        /// invalid overrides of a collection (`MySQL(creds, 'password')`), logged before validation: hide them.
        .custom = [password_slot](FunctionSecretArgumentsFinder & finder)
        {
            if (!finder.isNamedCollectionName(0) || finder.function->arguments->size() > password_slot)
                return;
            for (const size_t index : finder.classifyPositionalArguments())
                if (index != 0)
                    finder.markSecretArgument(index);
        },
        .destination_keys = {"host", "port"},
    };
}

}

#include <Storages/NamedCollectionsHelpers.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Access/ContextAccess.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/assert_cast.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <algorithm>
#include <array>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{
    std::optional<std::string> getCollectionName(ASTs asts)
    {
        if (asts.empty())
            return std::nullopt;

        const auto * identifier = asts[0]->as<ASTIdentifier>();
        if (!identifier)
            return std::nullopt;

        return identifier->name();
    }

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
    String normalizeKey(std::string_view key)
    {
        String normalized;
        for (size_t i = 0; i < key.size(); ++i)
        {
            if (key[i] == '[')
            {
                auto end = key.find(']', i);
                if (end == std::string_view::npos)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid named collection key '{}'", key);
                i = end;
            }
            else if (key[i] == '\\' && i + 1 < key.size())
                normalized += key[++i];
            else if (key[i] != '.' || (!normalized.empty() && normalized.back() != '.'))
                normalized += key[i];
        }
        if (!normalized.empty() && normalized.back() == '.')
            normalized.pop_back();
        return normalized;
    }

    /// The librdkafka property that a `Kafka` key sets, and whether the key is a flat `kafka_*` table setting.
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
            /// `log_level` is the only librdkafka property with an underscore.
            if (property.name != "log_level")
                std::ranges::replace(property.name, '_', '.');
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

        /// A flat `Kafka` setting and a nested collection key that set the same librdkafka property replace each other.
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

    /// Throws if `key` replaces a stored key that is `NOT OVERRIDABLE`, unless a replayed definition replaces a stored `'auto'`.
    /// Returns whether `key` replaces a stored key that requires the privilege `SHOW NAMED COLLECTIONS SECRETS`.
    bool checkOverrideLockAndFindStoredKey(const NamedCollection & collection, const std::string & key, bool is_replayed_definition)
    {
        bool overrides_stored_key = false;
        const auto normalized_key = normalizeKey(key);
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

            overrides_stored_key = true;
        }
        return overrides_stored_key;
    }

    /// Keys of a named collection that confine which data a SQL dictionary source reads: the server builds the
    /// `SELECT ... FROM db.schema.table [WHERE ...]` (or runs `query`) from them. A `NOT OVERRIDABLE` value of any
    /// of these pins the dictionary to a fixed set of rows.
    bool dictionarySourceIsConfinedByLock(const NamedCollection & collection)
    {
        static constexpr std::array<std::string_view, 4> confining_keys = {"table", "db", "schema", "query"};
        for (const auto & stored_key : collection.getKeys())
        {
            const auto normalized_key = normalizeKey(stored_key);
            const bool is_confining
                = std::ranges::any_of(confining_keys, [&](std::string_view key) { return areEquivalentKeys(normalized_key, key); });
            if (is_confining && !collection.isOverridable(stored_key, /* default_value= */ true))
                return true;
        }
        return false;
    }

    /// An attribute/id/range `EXPRESSION`, or a source `WHERE` / `QUERY` / `UPDATE_FIELD` / `INVALIDATE_QUERY`, is
    /// raw SQL that the server runs on the dictionary source verbatim (see `ExternalQueryBuilder`). Unlike a column
    /// name or the source `table`, it is neither quoted nor confined to the pinned table, so a subquery in it reads
    /// whatever the source credentials can reach. Returns a description of the first such element, or an empty string
    /// if there is none. If `source_has_custom_query`, the structure expressions and `where` are not reported: the
    /// custom `query` replaces the composed `SELECT ... FROM table` entirely, and `ExternalQueryBuilder` then never
    /// embeds them into the SQL it sends to the source (it refuses `where` together with `query` altogether), while
    /// `update_field` and `invalidate_query` still run on the source verbatim.
    std::string findRawSourceSQLInDictionary(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & dict_root,
        const std::string & source_prefix,
        bool source_has_custom_query)
    {
        const auto has_non_empty = [&](const std::string & path)
        { return config.has(path) && !config.getString(path, "").empty(); };

        const std::string structure_prefix = dict_root + ".structure";

        if (!source_has_custom_query)
        {
            if (has_non_empty(structure_prefix + ".id.expression"))
                return "id EXPRESSION";
            if (has_non_empty(structure_prefix + ".range_min.expression"))
                return "RANGE MIN EXPRESSION";
            if (has_non_empty(structure_prefix + ".range_max.expression"))
                return "RANGE MAX EXPRESSION";

            /// Attributes repeat as `attribute`, `attribute[1]`, ...; the composite key columns live under `structure.key`.
            for (const std::string & container : {structure_prefix, structure_prefix + ".key"})
            {
                if (!config.has(container))
                    continue;

                Poco::Util::AbstractConfiguration::Keys children;
                config.keys(container, children);
                for (const auto & child : children)
                    if ((child == "attribute" || child.starts_with("attribute[")) && has_non_empty(container + "." + child + ".expression"))
                        return "attribute EXPRESSION";
            }

            if (has_non_empty(source_prefix + ".where"))
                return "source WHERE";
        }

        if (has_non_empty(source_prefix + ".query"))
            return "source QUERY";
        /// `composeUpdateCondition` writes `update_field` into the remote `WHERE` verbatim, and `invalidate_query`
        /// is a whole query the server runs on the source as is, so both carry arbitrary SQL just like `where`.
        if (has_non_empty(source_prefix + ".update_field"))
            return "source UPDATE_FIELD";
        if (has_non_empty(source_prefix + ".invalidate_query"))
            return "source INVALIDATE_QUERY";

        return {};
    }

    /// Whether the dictionary source will run a custom `query` - from the source configuration or stored in the
    /// collection - instead of a `SELECT ... FROM table` composed by the server.
    bool sourceHasCustomQuery(
        const Poco::Util::AbstractConfiguration & config, const std::string & source_prefix, const NamedCollection & collection)
    {
        if (!config.getString(source_prefix + ".query", "").empty())
            return true;

        for (const auto & stored_key : collection.getKeys())
            if (areEquivalentKeys(normalizeKey(stored_key), "query") && !collection.getOrDefault<String>(stored_key, "").empty())
                return true;

        return false;
    }

    /// Rejects raw SQL in a dictionary whose source is confined by a `NOT OVERRIDABLE` key of `collection`.
    /// Such SQL runs on the source verbatim (see `ExternalQueryBuilder`), so it could read outside the pinned
    /// table (for example a subquery), bypassing the lock. `config_prefix` is "<dict_root>.source.<type>", so
    /// its first component is the dictionary root under which the structure lives.
    void checkRawSourceSQLUnderLock(
        const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, const NamedCollection & collection)
    {
        if (!dictionarySourceIsConfinedByLock(collection))
            return;

        const auto dict_root = config_prefix.substr(0, config_prefix.find('.'));
        const auto raw_sql
            = findRawSourceSQLInDictionary(config, dict_root, config_prefix, sourceHasCustomQuery(config, config_prefix, collection));
        if (!raw_sql.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "A dictionary {} is raw SQL executed on the source of named collection '{}', which has a NOT OVERRIDABLE "
                "key confining the data it may read. Remove it, or mark the key OVERRIDABLE in the collection.",
                raw_sql, collection.getName());
    }
}

void checkNamedCollectionOverrideLock(const NamedCollection & collection, const std::string & key)
{
    checkOverrideLockAndFindStoredKey(collection, key, /* is_replayed_definition= */ false);
}

void checkNamedCollectionOverride(const NamedCollection & collection, const std::string & key, ContextPtr context, bool is_replayed_definition)
{
    if (!context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Checking an override of named collection key '{}' requires a context", key);
    if (checkOverrideLockAndFindStoredKey(collection, key, is_replayed_definition))
        context->checkAccess(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS, collection.getName());
}

void checkNamedCollectionOverridesInDictionarySource(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, ContextPtr context, bool is_replayed_definition)
{
    auto collection_name = config.getString(config_prefix + ".name", "");
    if (collection_name.empty())
        return;

    NamedCollectionFactory::instance().loadIfNot();

    /// A missing collection is reported when the dictionary source is created.
    auto collection = NamedCollectionFactory::instance().tryGet(collection_name);
    if (!collection)
        return;

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);
    for (const auto & key : keys)
    {
        /// The 'name' key identifies the named collection itself and is not a data key to override.
        if (key == "name")
            continue;

        checkNamedCollectionOverride(*collection, key, context, is_replayed_definition);
    }

    /// A free-form expression or `WHERE` / `QUERY` is raw SQL that runs on the source and is not a named collection
    /// key, so the override check above never sees it. When the collection pins the data with a `NOT OVERRIDABLE`
    /// key, such SQL could still read outside the pinned table, bypassing the lock, so it is rejected together with
    /// the lock it would evade. A replayed definition is exempt here so that attach, restore and server startup can
    /// still load the metadata; the lock is enforced anyway every time the dictionary source is created
    /// (see `tryGetNamedCollectionWithOverrides` below), so the raw SQL of a dictionary created before the key was
    /// locked never runs on the source again - its load is rejected instead.
    if (!is_replayed_definition)
        checkRawSourceSQLUnderLock(config, config_prefix, *collection);
}

std::pair<String, Field> getKeyValueFromAST(ASTPtr ast, ContextPtr context)
{
    auto res = getKeyValueFromASTImpl(ast, true, context);

    if (!res || !std::holds_alternative<Field>(res->second))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to get key value from ast '{}'", ast->formatForErrorMessage());

    return {res->first, std::get<Field>(res->second)};
}

std::map<String, Field> getParamsMapFromAST(ASTs asts, ContextPtr context)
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
    bool throw_unknown_collection,
    VectorWithMemoryTracking<std::pair<std::string, ASTPtr>> * complex_args,
    const StorageID * dependent_table_id,
    const ASTSetQuery * settings,
    bool is_replayed_definition)
{
    if (asts.empty())
        return nullptr;

    NamedCollectionFactory::instance().loadIfNot();

    auto collection_name = getCollectionName(asts);
    if (!collection_name.has_value())
        return nullptr;

    context->checkAccess(AccessType::NAMED_COLLECTION, *collection_name);

    NamedCollectionPtr collection;
    if (throw_unknown_collection)
        collection = NamedCollectionFactory::instance().get(*collection_name);
    else
        collection = NamedCollectionFactory::instance().tryGet(*collection_name);

    if (!collection)
        return nullptr;

    if (settings)
    {
        for (const auto & change : settings->changes)
            checkNamedCollectionOverride(*collection, change.name, context);
    }

    auto collection_copy = collection->duplicate();

    if (asts.size() == 1)
    {
        if (dependent_table_id)
            NamedCollectionFactory::instance().addDependency(*collection_name, *dependent_table_id);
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
            checkNamedCollectionOverride(*collection, function->name, context);
            continue;
        }
        checkNamedCollectionOverride(*collection, value_override->first, context, is_replayed_definition);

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

    if (dependent_table_id)
        NamedCollectionFactory::instance().addDependency(*collection_name, *dependent_table_id);

    return collection_copy;
}

MutableNamedCollectionPtr tryGetNamedCollectionWithOverrides(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, ContextPtr context)
{
    auto collection_name = config.getString(config_prefix + ".name", "");
    if (collection_name.empty())
        return nullptr;

    context->checkAccess(AccessType::NAMED_COLLECTION, collection_name);

    const auto & collection = NamedCollectionFactory::instance().get(collection_name);

    /// Enforced on every load, like `checkNamedCollectionOverrideLock` below, so that locking a confining key
    /// of the collection also revokes the raw SQL of dictionaries that were created before the lock: their
    /// stored definition still attaches, but the source refuses to load until the raw SQL is removed or the
    /// key is marked OVERRIDABLE again.
    checkRawSourceSQLUnderLock(config, config_prefix, *collection);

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

HTTPHeaderEntries getHeadersFromNamedCollection(const NamedCollection & collection)
{
    HTTPHeaderEntries headers;
    auto keys = collection.getKeys(0, "headers");
    for (const auto & key : keys)
        headers.emplace_back(collection.get<String>(key + ".name"), collection.get<String>(key + ".value"));
    return headers;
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
    };
}

}

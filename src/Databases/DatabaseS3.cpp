#include "config.h"

#if USE_AWS_S3

#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseS3.h>
#include <Databases/TableFunctionDatabaseTable.h>

#include <Access/ContextAccess.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>
#include <Common/RemoteHostFilter.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <IO/S3/URI.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/IStorage.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/S3/S3PositionalArguments.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <filesystem>

namespace fs = std::filesystem;

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

[[clang::no_destroy]] static const std::unordered_set<std::string_view> optional_configuration_keys = {
    "url",
    "access_key_id",
    "secret_access_key",
    "no_sign_request",
    "use_environment_credentials"
};

namespace ErrorCodes
{
    extern const int UNKNOWN_TABLE;
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int UNACCEPTABLE_URL;
    extern const int S3_ERROR;

    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

DatabaseS3::DatabaseS3(const String & name_, const Configuration& config_, ContextPtr context_)
    : IDatabase(name_)
    , WithContext(context_->getGlobalContext())
    , config(config_)
    , log(getLogger("DatabaseS3(" + name_ + ")"))
{
}

std::string DatabaseS3::getFullUrl(const std::string & name) const
{
    if (!config.url_prefix.empty())
        return fs::path(config.url_prefix) / name;

    return name;
}

bool DatabaseS3::checkUrl(const std::string & url, ContextPtr context_, bool throw_on_error) const
{
    try
    {
        S3::URI uri(url);
        uri.checkNoUserInfo();
        uri.checkRemoteHostFilter(context_->getGlobalContext()->getRemoteHostFilter());
    }
    catch (...)
    {
        if (throw_on_error)
            throw;
        return false;
    }
    return true;
}

bool DatabaseS3::isTableExist(const String & name, ContextPtr context_) const
{
    return checkUrl(getFullUrl(name), context_, false);
}

namespace
{

ASTPtr makeS3FunctionAST(const String & url, const DatabaseS3::Configuration & config)
{
    auto function = make_intrusive<ASTFunction>();
    function->name = "s3";
    function->arguments = make_intrusive<ASTExpressionList>();
    function->children.push_back(function->arguments);

    function->arguments->children.push_back(make_intrusive<ASTLiteral>(url));
    if (config.no_sign_request)
    {
        function->arguments->children.push_back(make_intrusive<ASTLiteral>("NOSIGN"));
    }
    else if (config.access_key_id.has_value() && config.secret_access_key.has_value())
    {
        addS3CredentialArguments(
            function->arguments->children, config.access_key_id.value(), String(*config.secret_access_key), /* session_token= */ "",
            /* with_structure= */ true);
    }
    /// With `use_environment_credentials`, the positional `s3(url)` form uses the environment credentials by default.

    return function;
}

}

StoragePtr DatabaseS3::getTableImpl(const String & name, ContextPtr context_) const
{
    /// Not cached across sessions: the built S3 client depends on the per-session
    /// `s3_allow_server_credentials_in_user_queries`, so reuse could let an allowed session prime a client for a
    /// restricted one. Rebuild every time. Caching can return once it keys on the credential mode.
    auto url = getFullUrl(name);
    checkUrl(url, context_, /* throw_on_error */true);

    /// Resolving reads the object with the credentials of this database, so it requires a grant on the table first.
    context_->getAccess()->checkAnyAccessToTable(getDatabaseName(), name);

    return makeTableFunctionDatabaseTable(
        StorageID(getDatabaseName(), name),
        [url, name, database_config = config](const ContextPtr & context, bool is_insert_query) -> TableFunctionDelegate
        {
            auto function = makeS3FunctionAST(url, database_config);

            /// The table is referenced by an identifier, which cannot be sent to replicas as a `-Cluster` table function.
            ContextMutablePtr context_copy = Context::createCopy(context);
            context_copy->setSetting("parallel_replicas_for_cluster_engines", Field(false));

            auto table_function = TableFunctionFactory::instance().get(function, context_copy);
            if (!table_function)
                return {};

            /// TableFunctionS3 throws exceptions, if table cannot be created.
            auto storage = table_function->execute(
                function, context_copy, name, /*cached_columns_=*/{}, /*use_global_context=*/false, is_insert_query);
            return {std::move(table_function), std::move(storage)};
        },
        context_);
}

StoragePtr DatabaseS3::getTable(const String & name, ContextPtr context_) const
{
    /// Rethrow all exceptions from TableFunctionS3 to show correct error to user.
    if (auto storage = getTableImpl(name, context_))
        return storage;

    throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} doesn't exist",
                    backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(name));
}

StoragePtr DatabaseS3::tryGetTable(const String & name, ContextPtr context_) const
{
    try
    {
        return getTableImpl(name, context_);
    }
    catch (const Exception & e)
    {
        /// Ignore exceptions thrown by TableFunctionS3, which indicate that there is no table.
        if (e.code() == ErrorCodes::BAD_ARGUMENTS
            || e.code() == ErrorCodes::S3_ERROR
            || e.code() == ErrorCodes::FILE_DOESNT_EXIST
            || e.code() == ErrorCodes::UNACCEPTABLE_URL)
        {
            return nullptr;
        }
        throw;
    }
    catch (const Poco::URISyntaxException &)
    {
        return nullptr;
    }
}

bool DatabaseS3::empty() const
{
    return true;
}

ASTPtr DatabaseS3::getCreateDatabaseQueryImpl() const
{
    const auto & settings = getContext()->getSettingsRef();
    ParserCreateQuery parser;

    std::string creation_args;
    creation_args += quoteString(config.url_prefix);
    if (config.no_sign_request)
        creation_args += ", 'NOSIGN'";
    else if (config.access_key_id.has_value() && config.secret_access_key.has_value())
        creation_args += fmt::format(", {}, {}", quoteString(config.access_key_id.value()), quoteString(config.secret_access_key.value()));
    else if (config.use_environment_credentials)
        creation_args += ", use_environment_credentials = 1";

    const String query = fmt::format("CREATE DATABASE {} ENGINE = S3({})", backQuoteIfNeed(database_name), creation_args);
    ASTPtr ast
        = parseQuery(parser, query.data(), query.data() + query.size(), "", 0, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

    if (!comment.empty())
    {
        auto & ast_create_query = ast->as<ASTCreateQuery &>();
        ast_create_query.set(ast_create_query.comment, make_intrusive<ASTLiteral>(comment));
    }

    return ast;
}

void DatabaseS3::shutdown()
{
}

DatabaseS3::Configuration DatabaseS3::parseArguments(ASTs engine_args, ContextPtr context_)
{
    Configuration result;

    if (auto named_collection = tryGetNamedCollectionWithOverrides(engine_args, context_, s3DatabaseSecretArguments()))
    {
        auto & collection = *named_collection;

        validateNamedCollection(collection, {}, optional_configuration_keys);

        result.url_prefix = collection.getOrDefault<String>("url", "");
        result.no_sign_request = collection.getOrDefault<bool>("no_sign_request", false);
        result.use_environment_credentials = collection.getOrDefault<bool>("use_environment_credentials", false);

        auto key_id = collection.getOrDefault<String>("access_key_id", "");
        auto secret_key = collection.getOrDefault<SecretString>("secret_access_key");

        if (!key_id.empty())
            result.access_key_id = key_id;

        if (!secret_key.empty())
            result.secret_access_key = std::move(secret_key);

        /// A URL-only collection is anonymous; record it as NOSIGN so `getTableImpl` does not flatten it to
        /// the positional `s3(url)` form, whose built-in `use_environment_credentials = 1` default would
        /// resolve the server's credentials.
        const bool has_complete_keys = result.access_key_id.has_value() && result.secret_access_key.has_value();
        if (!result.no_sign_request && !has_complete_keys
            && !collection.getOrDefault<bool>("use_environment_credentials", false))
        {
            result.no_sign_request = true;
        }
    }
    else
    {
        const std::string supported_signature =
            " - S3()\n"
            " - S3('url')\n"
            " - S3('url', 'NOSIGN')\n"
            " - S3('url', 'access_key_id', 'secret_access_key')\n";
        const auto error_message =
            fmt::format("Engine DatabaseS3 must have the following arguments signature\n{}", supported_signature);

        /// Accept a `use_environment_credentials = N` key-value argument (emitted by
        /// `getCreateDatabaseQueryImpl` for a named-collection database that opted in) so that form round-trips.
        auto is_use_environment_credentials_kv = [&](const ASTPtr & arg)
        {
            const auto * func = arg->as<ASTFunction>();
            if (!func || func->name != "equals" || !func->arguments || func->arguments->children.size() != 2)
                return false;
            const auto * key = func->arguments->children[0]->as<ASTIdentifier>();
            if (!key || key->name() != "use_environment_credentials")
                return false;
            const auto * value = func->arguments->children[1]->as<ASTLiteral>();
            if (!value)
                return false;
            result.use_environment_credentials = value->value.safeGet<UInt64>() != 0;
            return true;
        };
        engine_args.erase(
            std::remove_if(engine_args.begin(), engine_args.end(), is_use_environment_credentials_kv),
            engine_args.end());

        for (auto & arg : engine_args)
            arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context_);

        if (engine_args.size() > 3)
            throw Exception::createRuntime(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, error_message.c_str());

        if (engine_args.empty())
            return result;

        result.url_prefix = checkAndGetLiteralArgument<String>(engine_args[0], "url");

        // url, NOSIGN
        if (engine_args.size() == 2)
        {
            auto second_arg = checkAndGetLiteralArgument<String>(engine_args[1], "NOSIGN");
            if (isS3NoSignArgument(second_arg))
                result.no_sign_request = true;
            else
                throw Exception::createRuntime(ErrorCodes::BAD_ARGUMENTS, error_message.c_str());
        }

        // url, access_key_id, secret_access_key
        if (engine_args.size() == 3)
        {
            auto key_id = checkAndGetLiteralArgument<String>(engine_args[1], "access_key_id");
            auto secret_key = checkAndGetLiteralArgument<String>(engine_args[2], "secret_access_key");

            if (key_id.empty() || secret_key.empty() || isS3NoSignArgument(key_id))
                throw Exception::createRuntime(ErrorCodes::BAD_ARGUMENTS, error_message.c_str());

            result.access_key_id = key_id;
            result.secret_access_key.emplace(secret_key);
        }
    }

    return result;
}

/**
 * Returns an empty vector because the database is read-only and no tables can be backed up
 */
std::vector<std::pair<ASTPtr, StoragePtr>> DatabaseS3::getTablesForBackup(const FilterByNameFunction &, const ContextPtr &) const
{
    return {};
}

/**
 *
 * Returns an empty iterator because the database does not have its own tables
 * But only caches them for quick access
 */
DatabaseTablesIteratorPtr DatabaseS3::getTablesIterator(ContextPtr, const FilterByNameFunction &, bool) const
{
    return std::make_unique<DatabaseTablesSnapshotIterator>(Tables{}, getDatabaseName());
}

void registerDatabaseS3(DatabaseFactory & factory);
void registerDatabaseS3(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        auto * engine_define = args.create_query.storage;
        const ASTFunction * engine = engine_define->engine;

        DatabaseS3::Configuration config;

        if (engine->arguments && !engine->arguments->children.empty())
        {
            ASTs & engine_args = engine->arguments->children;
            config = DatabaseS3::parseArguments(engine_args, args.context);
        }

        /// A definition stored by an older version may have user information in the URL prefix, and must keep its tables. It is
        /// removed here, so table lookups and the `s3` table function get the URL without it. New SQL may not have it.
        if (S3::URI::removeUserInfo(config.url_prefix))
        {
            if (!args.isLoadingFromExistingMetadata() && !args.create_query.attach_short_syntax)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "User information is not supported in an S3 URL");

            LOG_WARNING(
                getLogger("DatabaseS3"),
                "The URL of database {} has user information. User information is not supported in an S3 URL, so it is ignored. "
                "Remove it from the database definition or from its named collection.",
                backQuoteIfNeed(args.database_name));
        }

        return std::make_shared<DatabaseS3>(args.database_name, config, args.context);
    };
    factory.registerDatabase("S3", create_fn, s3DatabaseSecretArguments(), {
        .supports_arguments = true,
        .is_external = true,
        .source_access_type = AccessTypeObjects::Source::S3,
        .named_collection_argument = true,
    }, Documentation{
        .description = R"DOCS_MD(
The `S3` database engine exposes objects in Amazon S3 and S3-compatible object storage as tables. A table name is resolved as an object URL through the [`s3`](/reference/functions/table-functions/s3) table function.

## Creating a database {#creating-a-database}

```sql
CREATE DATABASE s3_data
ENGINE = S3([url[, NOSIGN | access_key_id, secret_access_key]]);
```

The engine can also take a named collection. Supported configuration keys are `url`, `access_key_id`, `secret_access_key`, `no_sign_request`, and `use_environment_credentials`.

## Usage {#usage}

With a base URL, table names are object paths relative to that URL:

```sql
CREATE DATABASE s3_data
ENGINE = S3('https://bucket.s3.amazonaws.com/data/', 'NOSIGN');

SELECT * FROM s3_data.`events.parquet`;
```

Without a base URL, use the full object URL as the table name. The schema and format are inferred in the same way as for the `s3` table function. The database owns no table definitions and does not support table DDL.

## Access control {#access-control}

S3 URLs are checked against the server's remote-host filter. Creating this database requires `READ` and `WRITE` source grants on `S3`, regardless of [`table_engines_require_grant`](/reference/settings/server-settings/settings/other#table_engines_require_grant), for example:

```sql
GRANT READ, WRITE ON S3 TO user_name;
```

Reading a table also requires the `READ` source grant on `S3`; writing to it (`INSERT`, `TRUNCATE`) requires both `READ` and `WRITE`.

See the [`SOURCES` privileges](/reference/statements/grant#sources) for version and compatibility details.

## See also {#see-also}

- [`s3` table function](/reference/functions/table-functions/s3)
- [Using S3 with ClickHouse](/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse)
- [Filesystem database engine](/reference/engines/database-engines/filesystem)
- [HDFS database engine](/reference/engines/database-engines/hdfs)
)DOCS_MD",
        .syntax = "ENGINE = S3([config_or_url[, access_key_id, secret_access_key]])",
        .related = {"Filesystem", "HDFS"}});
}
}
#endif

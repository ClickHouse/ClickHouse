#include <Storages/Distributed/parseRemoteFunctionArguments.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageDistributed.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/typeid_cast.h>
#include <Common/parseRemoteDescription.h>
#include <Common/parseAddress.h>
#include <Common/quoteString.h>
#include <Common/RemoteHostFilter.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Defines.h>
#include <Core/Settings.h>

#include <algorithm>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 table_function_remote_max_addresses;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_FUNCTION;
    extern const int SYNTAX_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// In the table function position a call to no function can only be a table function.
void throwIfUnknownTableFunction(const ASTPtr & ast, const ContextPtr & context)
{
    const auto * function = ast->as<ASTFunction>();
    if (!function)
        return;
    const String & name = function->name;
    /// `untuple` and `grouping` are implemented by the analyzer and registered in no factory.
    if (name == "untuple" || name == "grouping")
        return;
    if (TableFunctionFactory::instance().isTableFunctionName(name) || FunctionFactory::instance().has(name)
        || AggregateFunctionFactory::instance().isAggregateFunctionName(name)
        || UserDefinedSQLFunctionFactory::instance().has(name) || UserDefinedExecutableFunctionFactory::has(name, context))
        return;
    throw Exception(ErrorCodes::UNKNOWN_FUNCTION, "Unknown table function {}{}", name, TableFunctionFactory::instance().getHintsMessage(name));
}

}

std::optional<QualifiedTableName> tryParseRemoteDatabaseArgument(const String & argument, bool is_string_literal)
{
    /// Every string accepted before keeps its meaning, so stored definitions are read as they were written.
    if (auto name = QualifiedTableName::tryParseFromString(argument); name || !is_string_literal)
        return name;

    /// A name with a dot has no other spelling. Such a string has two dots, so it was rejected before.
    ReadBufferFromString buf(argument);
    QualifiedTableName name;
    if (!tryReadBackQuotedString(name.database, buf) || !checkChar('.', buf) || !tryReadBackQuotedString(name.table, buf)
        || !buf.eof() || name.database.empty() || name.table.empty())
        return {};
    return name;
}

ASTs formatRemoteTableArguments(const String & database, const String & table)
{
    if (QualifiedTableName::tryParseFromString(database) == QualifiedTableName{.database = {}, .table = database})
        return {make_intrusive<ASTLiteral>(database), make_intrusive<ASTLiteral>(table)};

    String qualified_name = backQuote(database) + '.' + backQuote(table);
    if (tryParseRemoteDatabaseArgument(qualified_name, /* is_string_literal= */ true) != QualifiedTableName{.database = database, .table = table})
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write the remote table {}.{} as an argument", backQuote(database), backQuote(table));
    return {make_intrusive<ASTLiteral>(qualified_name)};
}

ParsedRemoteFunctionArguments parseRemoteFunctionArguments(
    ASTs & all_args,
    ContextPtr context,
    const std::string & name,
    bool is_cluster_function,
    bool secure,
    const PreformattedMessage & help_message,
    const StorageID * dependent_table_id,
    const RemoteDescriptionCaller & caller,
    bool limit_total_addresses)
{
    ParsedRemoteFunctionArguments result;
    ClusterPtr & cluster = result.cluster;
    ASTPtr & sharding_key = result.sharding_key;
    ASTPtr & remote_table_function_ptr = result.remote_table_function_ptr;

    /// A SETTINGS clause is parsed as an ASTSetQuery argument, e.g.
    /// clusterAllReplicas('default', system.query_log, SETTINGS skip_unavailable_shards = 1).
    /// Extract such arguments into `result.settings_changes` and parse the rest positionally.
    /// The SETTINGS clause is intentionally left in the AST, so the definition of a table
    /// created over the function (CREATE TABLE ... AS remote(...)) survives SHOW CREATE TABLE
    /// and server restarts. The remaining arguments are processed through a copy that is
    /// written back before returning, because parsing normalizes some of them in place
    /// (e.g. evaluates constant expressions into literals) and callers persist that.
    ASTs args;
    std::vector<size_t> positional_arg_indexes;
    args.reserve(all_args.size());
    positional_arg_indexes.reserve(all_args.size());
    for (size_t i = 0; i < all_args.size(); ++i)
    {
        if (const auto * settings_ast = all_args[i]->as<ASTSetQuery>())
        {
            result.settings_changes.insert(
                result.settings_changes.end(), settings_ast->changes.begin(), settings_ast->changes.end());
        }
        else
        {
            args.push_back(all_args[i]);
            positional_arg_indexes.push_back(i);
        }
    }

    String cluster_name;
    String cluster_description;
    String database = "system";
    String table = "one"; /// The table containing one row is used by default for queries without explicit table specification.
    String username = "default";
    String password;

    /**
     * Number of arguments for remote function is 6.
     * Number of arguments for cluster function is 4.
     * For now named collection can be used only for remote as cluster does not require credentials.
     */
    size_t max_args = is_cluster_function ? 4 : 6;
    NamedCollectionPtr named_collection;
    VectorWithMemoryTracking<std::pair<std::string, ASTPtr>> complex_args;
    /// A `key = value` second argument occurs only in the named-collection form: no positional
    /// signature accepts one there. So a missing collection must be reported rather than let the
    /// call fall through and be reparsed positionally, which can only misinterpret it.
    const auto * second_arg_function = args.size() >= 2 ? args[1]->as<ASTFunction>() : nullptr;
    const bool throw_unknown_collection = second_arg_function && second_arg_function->name == "equals";
    if (!is_cluster_function)
    {
        /// Reading the named collection evaluates each override on its own, so check the table function slot first.
        for (size_t i = 1; i < args.size(); ++i)
        {
            const auto * equals = args[i]->as<ASTFunction>();
            if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                continue;
            const auto & key = equals->arguments->children[0];
            String key_name;
            if (const auto * literal = key->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                key_name = literal->value.safeGet<String>();
            /// Outside the named collection form the argument can be a sharding key such as `rand() % 2 = 0`, which is not a constant.
            else if (!tryGetIdentifierNameInto(key, key_name) && throw_unknown_collection)
                key_name = checkAndGetLiteralArgument<String>(evaluateConstantExpressionOrIdentifierAsLiteral(key, context), "key");
            if (key_name == "database" || key_name == "db")
                throwIfUnknownTableFunction(equals->arguments->children[1], context);
        }
        named_collection = tryGetNamedCollectionWithOverrides(args, context, remoteSecretArguments(), throw_unknown_collection, &complex_args, dependent_table_id);
    }

    if (named_collection)
    {
        /// Simple literal overrides are already merged into `named_collection` by
        /// tryGetNamedCollectionWithOverrides; only the complex (non-literal) overrides arrive in
        /// `complex_args`. Load the collection's own values first and apply the complex overrides on
        /// top, so that e.g. remote(nc, sharding_key = rand()) keeps the collection's database.
        database = named_collection->getAnyOrDefault<String>({"db", "database"}, "default");

        for (const auto & [arg_name, arg_ast] : complex_args)
        {
            if (arg_name == "database" || arg_name == "db")
            {
                /// A table function is allowed here (remote(nc, database = mysql(...))), mirroring the
                /// positional signature remote('addr', table_function()). Any other expression is a
                /// database name, so a non-function node never reaches TableFunctionFactory::get().
                const auto * function = arg_ast->as<ASTFunction>();
                if (function && TableFunctionFactory::instance().isTableFunctionName(function->name))
                    remote_table_function_ptr = arg_ast;
                else
                {
                    throwIfUnknownTableFunction(arg_ast, context);
                    database = checkAndGetLiteralArgument<String>(
                        evaluateConstantExpressionForDatabaseName(arg_ast, context), "database");
                }
            }
            else if (arg_name == "sharding_key")
                sharding_key = arg_ast;
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected argument representation for {}", arg_name);
        }

        /// The overrides keep the values of their expressions, as the positional arguments below do: callers store
        /// the arguments as the definition of a table, and whoever loads it has to get the same target and the
        /// same addresses as the ones the user who created the table was checked for.
        for (size_t i = 1; i < args.size(); ++i)
        {
            auto * equals = args[i]->as<ASTFunction>();
            if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                continue;

            auto & key_ast = equals->arguments->children[0];
            auto & value_ast = equals->arguments->children[1];

            const String key = checkAndGetLiteralArgument<String>(evaluateConstantExpressionOrIdentifierAsLiteral(key_ast, context), "key");
            if (!key_ast->as<ASTLiteral>() && !key_ast->as<ASTIdentifier>())
                key_ast = make_intrusive<ASTLiteral>(key);

            /// A name means the same whenever it is read, and a complex override (a table function, a sharding key)
            /// is not a value.
            if (value_ast->as<ASTLiteral>() || value_ast->as<ASTIdentifier>()
                || std::ranges::any_of(complex_args, [&](const auto & complex_arg) { return complex_arg.second.get() == value_ast.get(); }))
                continue;

            value_ast = make_intrusive<ASTLiteral>(named_collection->get<String>(key));
        }

        /// A `table` key is meaningless when the target is a table function, so it is required only
        /// otherwise: remote(nc, database = merge(...)) needs no dummy `table` in the collection.
        ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> required_keys{"addresses_expr", "host", "hostname"};
        ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> optional_keys{"username", "user", "password", "sharding_key", "port", "database", "db"};
        if (remote_table_function_ptr)
            optional_keys.insert("table");
        else
            required_keys.insert("table");
        validateNamedCollection<ValidateKeysMultiset<ExternalDatabaseEqualKeysSet>>(*named_collection, required_keys, optional_keys);

        cluster_description = named_collection->getOrDefault<String>("addresses_expr", "");
        if (cluster_description.empty() && named_collection->hasAny({"host", "hostname"}))
            cluster_description = named_collection->has("port")
                ? named_collection->getAny<String>({"host", "hostname"}) + ':' + toString(named_collection->get<UInt64>("port"))
                : named_collection->getAny<String>({"host", "hostname"});
        if (remote_table_function_ptr)
        {
            /// Match the positional remote('addr', table_function()) form: the parsed table id stays at
            /// the meaningless parser default (`system.one`), which the callers rely on (it takes part
            /// in the local-shard access check of `TableFunctionRemote`, while the engine skips it in
            /// favor of analyzing the function itself).
            database = "system";
        }
        else
            table = named_collection->get<String>("table");
        username = named_collection->getAnyOrDefault<String>({"username", "user"}, "default");
        password = named_collection->getOrDefault<String>("password", "");

        /// A literal override such as `sharding_key = 0` is merged into the collection as text, a complex one is set above.
        if (!sharding_key && named_collection->has("sharding_key"))
        {
            ParserExpression parser;
            sharding_key = parseQuery(
                parser,
                named_collection->get<String>("sharding_key"),
                "sharding key",
                0,
                DBMS_DEFAULT_MAX_PARSER_DEPTH,
                DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        }
    }
    else
    {
        /// Supported signatures:
        /// remote('addresses_expr')
        /// remote('addresses_expr', db.table)
        /// remote('addresses_expr', 'db', 'table')
        /// remote('addresses_expr', db.table, 'user')
        /// remote('addresses_expr', 'db', 'table', 'user')
        /// remote('addresses_expr', db.table, 'user', 'password')
        /// remote('addresses_expr', 'db', 'table', 'user', 'password')
        /// remote('addresses_expr', db.table, sharding_key)
        /// remote('addresses_expr', 'db', 'table', sharding_key)
        /// remote('addresses_expr', db.table, 'user', sharding_key)
        /// remote('addresses_expr', 'db', 'table', 'user', sharding_key)
        /// remote('addresses_expr', db.table, 'user', 'password', sharding_key)
        /// remote('addresses_expr', 'db', 'table', 'user', 'password', sharding_key)
        ///
        /// remoteSecure() - same as remote()
        ///
        /// cluster()
        /// cluster('cluster_name')
        /// cluster('cluster_name', db.table)
        /// cluster('cluster_name', 'db', 'table')
        /// cluster('cluster_name', table_function())
        /// cluster('cluster_name', db.table, sharding_key)
        /// cluster('cluster_name', 'db', 'table', sharding_key)
        /// cluster('cluster_name', table_function(), sharding_key)
        ///
        /// clusterAllReplicas() - same as cluster()

        if ((!is_cluster_function && args.empty()) || args.size() > max_args)
            throw Exception(help_message, ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH);

        size_t arg_num = 0;
        auto get_string_literal = [](const IAST & node, String & res)
        {
            const auto * lit = node.as<ASTLiteral>();
            if (!lit)
                return false;

            if (lit->value.getType() != Field::Types::String)
                return false;

            res = lit->value.safeGet<String>();
            return true;
        };

        if (is_cluster_function)
        {
            if (!args.empty())
            {
                args[arg_num] = evaluateConstantExpressionOrIdentifierAsLiteral(args[arg_num], context);
                cluster_name = checkAndGetLiteralArgument<String>(args[arg_num], "cluster_name");
            }
            else
            {
                cluster_name = "default";
            }
        }
        else
        {
            if (!tryGetIdentifierNameInto(args[arg_num], cluster_name))
            {
                if (!get_string_literal(*args[arg_num], cluster_description))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Hosts pattern must be string literal (in single quotes).");
            }
        }

        ++arg_num;

        /// Names of database and table is not necessary.
        if (arg_num < args.size())
        {
            const auto * function = args[arg_num]->as<ASTFunction>();
            if (function && TableFunctionFactory::instance().isTableFunctionName(function->name))
            {
                remote_table_function_ptr = args[arg_num];
                ++arg_num;

                /// Cluster function may have sharding key for insert
                if (is_cluster_function && arg_num < args.size())
                {
                    sharding_key = args[arg_num];
                    ++arg_num;
                }
            }
            else
            {
                throwIfUnknownTableFunction(args[arg_num], context);
                /// `''` is a string literal too, but it is replaced with the name of the current database.
                const auto * written_literal = args[arg_num]->as<ASTLiteral>();
                const bool is_string_literal = written_literal && written_literal->value.getType() == Field::Types::String
                    && !written_literal->value.safeGet<String>().empty();
                args[arg_num] = evaluateConstantExpressionForDatabaseName(args[arg_num], context);
                database = checkAndGetLiteralArgument<String>(args[arg_num], "database");

                ++arg_num;

                auto parsed_name = tryParseRemoteDatabaseArgument(database, is_string_literal);
                if (!parsed_name)
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "Invalid qualified name: {}", database);
                auto qualified_name = std::move(*parsed_name);
                if (qualified_name.database.empty())
                {
                    if (arg_num >= args.size())
                    {
                        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table name was not found in function arguments. {}", static_cast<const std::string>(help_message));
                    }

                    std::swap(qualified_name.database, qualified_name.table);
                    args[arg_num] = evaluateConstantExpressionOrIdentifierAsLiteral(args[arg_num], context);
                    qualified_name.table = checkAndGetLiteralArgument<String>(args[arg_num], "table");
                    ++arg_num;
                }

                database = std::move(qualified_name.database);
                table = std::move(qualified_name.table);

                /// Cluster function may have sharding key for insert
                if (is_cluster_function && arg_num < args.size())
                {
                    sharding_key = args[arg_num];
                    ++arg_num;
                }
            }
        }

        /// Username and password parameters are prohibited in cluster version of the function.
        /// The user name accepts string literals, and additionally bare identifiers when they
        /// are followed by a string-literal password — this is consistent with how the database
        /// and table arguments accept unquoted identifiers, but avoids breaking the historical
        /// behavior of `remote('host', db.table, sharding_key)`, where a bare identifier at the
        /// same position was silently treated as a sharding key. The password must still be a
        /// string literal.
        if (!is_cluster_function)
        {
            bool password_consumed = false;
            if (arg_num < args.size())
            {
                if (get_string_literal(*args[arg_num], username))
                {
                    ++arg_num;
                }
                else if (arg_num + 1 < args.size()
                    && get_string_literal(*args[arg_num + 1], password)
                    && tryGetIdentifierNameInto(args[arg_num], username))
                {
                    arg_num += 2;
                    password_consumed = true;
                }
                else
                {
                    username = "default";
                    sharding_key = args[arg_num];
                    ++arg_num;
                }
            }

            if (arg_num < args.size() && !sharding_key && !password_consumed)
            {
                if (!get_string_literal(*args[arg_num], password))
                {
                    sharding_key = args[arg_num];
                }
                ++arg_num;
            }

            if (arg_num < args.size())
            {
                if (sharding_key)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Arguments `user` and `password` should be string literals (in single quotes)");
                sharding_key = args[arg_num];
                ++arg_num;
            }
        }

        if (arg_num < args.size())
        {
            throw Exception(help_message, ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH);
        }
    }

    if (!cluster_name.empty())
    {
        /// Use an existing cluster from the main config
        if (name != "clusterAllReplicas")
            cluster = context->getCluster(cluster_name);
        else
            cluster = context->getCluster(cluster_name)->getClusterWithReplicasAsShards(context->getSettingsRef());
    }
    else
    {
        /// Create new cluster from the scratch
        size_t max_addresses = context->getSettingsRef()[Setting::table_function_remote_max_addresses];
        /// The limit applies to the total number of addresses, over both the shards and their replicas.
        auto shards = parseRemoteDescriptionWithFailover(cluster_description, max_addresses, caller, limit_total_addresses);

        HostsByShard names;
        names.reserve(shards.size());
        for (auto & shard : shards)
        {
            if (shard.replicas.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Shard contains zero number of replicas");
            names.push_back(std::move(shard.replicas));
        }

        if (names.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Shard list is empty after parsing the first argument");

        auto maybe_secure_port = context->getTCPPortSecure();

        const UInt16 default_port
            = secure ? (maybe_secure_port ? *maybe_secure_port : DBMS_DEFAULT_SECURE_PORT) : context->getTCPPort();

        /// Check host and port against the allowed hosts filter. The address is split with `parseAddress`,
        /// the same helper that `Cluster` uses, because a naive split at the first `:` would tear a
        /// bracketed IPv6 literal such as `[2001:db8::1]:9440` apart and check the nonsensical host `[2001`.
        /// The brackets are stripped, so the filter sees the bare address, as it does for a URL.
        for (const auto & hosts : names)
        {
            for (const auto & host : hosts)
            {
                auto [host_name, port] = parseAddress(host, default_port);
                if (host_name.size() >= 2 && host_name.front() == '[' && host_name.back() == ']')
                    host_name = host_name.substr(1, host_name.size() - 2);
                context->getRemoteHostFilter().checkHostAndPort(host_name, toString(port));
            }
        }

        bool treat_local_as_remote = false;
        bool treat_local_port_as_remote = context->getApplicationType() == Context::ApplicationType::LOCAL;
        ClusterConnectionParameters params{
            username,
            password,
            default_port,
            treat_local_as_remote,
            treat_local_port_as_remote,
            secure,
            /* bind_host= */ "",
            /* priority= */ Priority{1},
            /* cluster_name= */ "",
            /* cluster_secret= */ ""
        };
        cluster = std::make_shared<Cluster>(context->getSettingsRef(), names, params);
    }

    if (!remote_table_function_ptr && table.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of remote table cannot be empty");

    result.remote_table_id.database_name = database;
    result.remote_table_id.table_name = table;

    for (size_t i = 0; i < args.size(); ++i)
        all_args[positional_arg_indexes[i]] = args[i];

    return result;
}

PreformattedMessage getRemoteEngineHelpMessage(bool secure)
{
    return PreformattedMessage::create(
        "Storage engine '{}' requires from 1 to 6 parameters: "
        "<addresses pattern> [, <name of remote database>, <name of remote table>] [, username[, password], sharding_key]",
        secure ? "RemoteSecure" : "Remote");
}

RemoteDescriptionCaller getRemoteEngineDescriptionCaller(bool secure)
{
    return RemoteDescriptionCaller{
        fmt::format("Table engine '{}'", secure ? "RemoteSecure" : "Remote"),
        TABLE_FUNCTION_REMOTE_MAX_ADDRESSES_SETTING,
        /*listing_alternative=*/ {}};
}

bool isRemoteExpressionArgument(const ASTs & all_args, size_t position)
{
    /// Counted as the parser counts them, without a `SETTINGS` clause.
    ASTs args;
    std::optional<size_t> arg_num;
    for (size_t i = 0; i < all_args.size(); ++i)
    {
        if (all_args[i]->as<ASTSetQuery>())
            continue;
        if (i == position)
            arg_num = args.size();
        args.push_back(all_args[i]);
    }
    if (!arg_num || *arg_num == 0)
        return false;

    auto is_table_function = [](const ASTPtr & ast)
    {
        const auto * function = ast->as<ASTFunction>();
        return function && TableFunctionFactory::instance().isTableFunctionName(function->name);
    };
    auto get_string_literal = [](const ASTPtr & ast) -> const String *
    {
        const auto * literal = ast->as<ASTLiteral>();
        return literal && literal->value.getType() == Field::Types::String ? &literal->value.safeGet<String>() : nullptr;
    };

    const ASTPtr & arg = args[*arg_num];

    /// The named collection form: only the overrides `sharding_key` and `database` with a table function are expressions.
    if (const auto * second_arg_function = args[1]->as<ASTFunction>(); second_arg_function && second_arg_function->name == "equals")
    {
        const auto * equals = arg->as<ASTFunction>();
        if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
            return false;
        String key_name;
        if (const auto * key = get_string_literal(equals->arguments->children[0]))
            key_name = *key;
        else if (!tryGetIdentifierNameInto(equals->arguments->children[0], key_name))
            return false;
        return key_name == "sharding_key"
            || ((key_name == "database" || key_name == "db") && is_table_function(equals->arguments->children[1]));
    }

    if (*arg_num == 1)
        return is_table_function(arg);

    /// The table is the second argument if it is a table function or `db.table`, otherwise the third. After it, the user and
    /// the password are string literals, so any other argument is the sharding key.
    const auto * identifier = args[1]->as<ASTIdentifier>();
    const auto * literal = get_string_literal(args[1]);
    const bool table_is_second = is_table_function(args[1]) || (identifier && identifier->name().contains('.'))
        || (literal && literal->contains('.'));
    if (*arg_num == 2 && !table_is_second)
        return false;
    return !get_string_literal(arg);
}

}

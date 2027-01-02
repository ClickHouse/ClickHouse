#include <Storages/StorageFactory.h>
#include <Access/Common/AccessRightsElement.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/FunctionProperties.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Interpreters/misc.h>
#include <WindowFunctions/WindowFunctionFactory.h>
#include <Storages/ConstraintsDescription.h>
#include <Storages/IStorage.h>
#include <Storages/KeyDescription.h>
#include <Storages/StreamingSQLSecurity.h>
#include <Storages/SubcolumnCodecs.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Interpreters/Context.h>
#include <Disks/DiskFromAST.h>
#include <Disks/IStoragePolicy.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Interpreters/DDLTask.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/Exception.h>
#include <Common/SettingsChanges.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <IO/WriteHelpers.h>
#include <Parsers/StorageID.h>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_nondeterministic_engine_arguments;
    extern const SettingsBool cloud_mode;
    extern const SettingsBool database_replicated_allow_only_replicated_engine;
    extern const SettingsBool log_queries;
    extern const SettingsBool throw_on_unknown_storage_setting;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_STORAGE;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_QUERY;
    extern const int NOT_IMPLEMENTED;
    extern const int ENGINE_REQUIRED;
    extern const int FUNCTION_CANNOT_HAVE_PARAMETERS;
    extern const int BAD_ARGUMENTS;
    extern const int DATA_TYPE_CANNOT_BE_USED_IN_TABLES;
    extern const int UNKNOWN_SETTING;
    extern const int ILLEGAL_COLUMN;
}


/// Some types are only for intermediate values of expressions and cannot be used in tables.
void checkAllTypesAreAllowedInTable(const NamesAndTypesList & names_and_types)
{
    for (const auto & elem : names_and_types)
        if (elem.type->cannotBeStoredInTables())
            throw Exception(ErrorCodes::DATA_TYPE_CANNOT_BE_USED_IN_TABLES, "Data type {} of column '{}' cannot be used in tables", elem.type->getName(), elem.name);
}


bool isReplayedTableDefinition(
    LoadingStrictnessLevel mode, const ASTCreateQuery & query, const ContextPtr & local_context)
{
    return !isFreshDefinition(mode) || query.attach_short_syntax || isSecondaryDDLReplay(local_context)
        || local_context->isRecoveryFromStoredMetadata();
}

bool isReplayedNewTableDefinition(const ASTCreateQuery & query, const ContextPtr & local_context)
{
    return isSecondaryDDLReplay(local_context) && !query.attach_short_syntax && !local_context->isRecoveryFromStoredMetadata();
}


namespace
{

/// Finds the first subquery or non-deterministic regular, window or order-dependent aggregate function. Other names, such
/// as `headers`, are skipped, but their arguments are searched.
struct NonDeterministicArgumentMatcher
{
    struct Data
    {
        ContextPtr context;
        std::optional<String> reason;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.reason)
            return;

        if (node->as<ASTSubquery>())
        {
            data.reason = "contains a subquery";
            return;
        }

        const auto * function = node->as<ASTFunction>();
        if (!function)
            return;

        if (const auto properties = tryGetFunctionProperties(function->name, data.context))
        {
            if (!properties->is_deterministic && properties->name != "currentDatabase")
                data.reason = "calls the non-deterministic function " + properties->name;
            return;
        }

        if (WindowFunctionFactory::instance().isWindowFunctionName(function->name))
        {
            data.reason = "calls the non-deterministic function " + function->name;
            return;
        }
        const auto aggregate_properties = AggregateFunctionFactory::instance().tryGetProperties(function->name, function->getNullsAction());
        if (aggregate_properties && aggregate_properties->is_order_dependent)
            data.reason = "calls the non-deterministic function " + function->name;
    }
};

/// Where a node is. A bare name is a name, not a call, as an argument of an engine or of an unknown function such as `headers`,
/// as a side of `key = value` there, and as an element of a tuple or an array that is an engine argument.
enum class ArgumentPosition : uint8_t
{
    Engine,
    UnknownFunction,
    Expression,
};

using Names = UnorderedSetWithMemoryTracking<String>;

/// The part of a name that a lambda parameter or an alias binds: `t` of `t.items`.
const String & firstNamePart(const ASTIdentifier & identifier)
{
    return identifier.name_parts.empty() ? identifier.name() : identifier.name_parts.front();
}

/// `bound` and the names that the parameters of a lambda with `arguments` bind.
Names bindLambdaParameters(const ASTs & arguments, Names bound)
{
    if (const auto * parameters = arguments[0]->as<ASTFunction>(); parameters && parameters->arguments)
    {
        for (const auto & parameter : parameters->arguments->children)
        {
            if (const auto * identifier = parameter->as<ASTIdentifier>())
                bound.insert(identifier->name());
        }
    }
    return bound;
}

/// The aliases of an expression, which the analyzer resolves before a niladic function or a table, without the ones in a lambda,
/// which has its own and sees these. An alias that reaches a cycle through the names in alias expressions can be resolved in
/// another way, so it does not bind a name. `bound` are the lambda parameters in this scope.
class ExpressionAliases
{
public:
    ExpressionAliases(const IAST & root, const Names & bound_, const ExpressionAliases * parent_)
        : bound(bound_)
        , parent(parent_)
    {
        collectAliases(root);

        /// An alias binds once every alias that its expressions name binds. A name of an enclosing scope cannot lead back here.
        UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<String>> named_by;
        UnorderedMapWithMemoryTracking<String, size_t> unbound_names;
        VectorWithMemoryTracking<String> to_bind;
        for (const auto & [alias, nodes] : expressions)
        {
            Names names;
            for (const auto * node : nodes)
                collectNames(*node, /*bound=*/ {}, names);
            size_t count = 0;
            for (const auto & name : names)
            {
                if (expressions.contains(name))
                {
                    named_by[name].push_back(alias);
                    ++count;
                }
            }
            unbound_names[alias] = count;
            if (count == 0)
                to_bind.push_back(alias);
        }
        while (!to_bind.empty())
        {
            String alias = std::move(to_bind.back());
            to_bind.pop_back();
            for (const auto & user : named_by[alias])
            {
                size_t & unbound = unbound_names[user];
                --unbound;
                if (unbound == 0)
                    to_bind.push_back(user);
            }
            binding.insert(std::move(alias));
        }
    }

    [[nodiscard]] bool isAlias(const String & name) const { return findScope(name) != nullptr; }

    [[nodiscard]] bool binds(const ASTIdentifier & identifier) const
    {
        const auto * scope = identifier.compound() ? nullptr : findScope(identifier.name());
        return scope && scope->binding.contains(identifier.name());
    }

    /// On the right side of `IN`, an alias of a name is resolved like that name, in the scope of the alias. A member `a.x` that the
    /// alias `a` does not have is the table `x` of the database `a`.
    [[nodiscard]] bool bindsValue(const ASTIdentifier & identifier) const
    {
        UnorderedSetWithMemoryTracking<const IAST *> checked;
        VectorWithMemoryTracking<std::pair<const ExpressionAliases *, const ASTIdentifier *>> to_check{{this, &identifier}};
        while (!to_check.empty())
        {
            auto [from, name] = to_check.back();
            to_check.pop_back();
            const String & alias = firstNamePart(*name);
            if (from->bound.contains(alias))
                continue;
            const auto * scope = from->findScope(alias);
            if (!scope || !scope->binding.contains(alias) || (name->compound() && DatabaseCatalog::instance().isDatabaseExist(alias)))
                return false;
            for (const auto * node : scope->expressions.at(alias))
            {
                if (node->as<ASTTableIdentifier>())
                    return false;
                const auto * next = node->as<ASTIdentifier>();
                if (next && checked.insert(node).second)
                    to_check.emplace_back(scope, next);
            }
        }
        return true;
    }

private:
    const Names & bound;
    const ExpressionAliases * parent;
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<const IAST *>> expressions;
    Names binding;

    [[nodiscard]] const ExpressionAliases * findScope(const String & name) const
    {
        for (const auto * scope = this; scope; scope = scope->parent)
        {
            if (scope->expressions.contains(name))
                return scope;
        }
        return nullptr;
    }

    void collectAliases(const IAST & node)
    {
        if (auto alias = node.tryGetAlias(); !alias.empty())
            expressions[alias].push_back(&node);
        if (const auto * function = node.as<ASTFunction>(); function && function->name == "lambda")
            return;
        for (const auto & child : node.children)
            collectAliases(*child);
    }

    static void collectNames(const IAST & node, const Names & bound, Names & names)
    {
        const auto * identifier = node.as<ASTIdentifier>();
        if (!identifier)
            identifier = node.as<ASTTableIdentifier>();
        const auto * function = node.as<ASTFunction>();
        if (identifier)
        {
            const auto & name = firstNamePart(*identifier);
            if (!bound.contains(name))
                names.insert(name);
        }
        else if (function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
        {
            const ASTs & arguments = function->arguments->children;
            collectNames(*arguments[1], bindLambdaParameters(arguments, bound), names);
            return;
        }
        else if (function)
        {
            names.insert(function->name);
        }

        for (const auto & child : node.children)
            collectNames(*child, bound, names);
    }
};

/// Why a bare name that neither an enclosing lambda nor an alias binds makes `node` non-deterministic: it calls a niladic
/// function such as `today`, or it is a table on the right side of `IN`. Adds the functions that such names call to `references`.
std::optional<String> findNonDeterministicName(
    const ASTPtr & node, ArgumentPosition position, const Names & bound, const ExpressionAliases * aliases, Names & references,
    const ContextPtr & context);

/// Whether the analyzer calls the function that the name in argument `index` of `function` is: an operand of `f | g`, or the
/// first argument of a higher-order function, as in `arrayMap(f, [1])`.
bool isFunctionReference(const ASTFunction & function, size_t index, const ContextPtr & context)
{
    if (isFunctionComposition(function))
        return true;
    const ASTs & arguments = function.arguments->children;
    if (index != 0 || arguments.size() < 2 || !arguments[0]->as<ASTIdentifier>())
        return false;
    const auto resolver = FunctionFactory::instance().tryGet(function.name, context);
    return resolver && resolver->isHigherOrderFunction();
}

/// `is_function`: a name in `value` is a function that the analyzer calls, see `isFunctionReference`.
std::optional<String> findNonDeterministicNameInExpression(
    const ASTPtr & value, const Names & bound, const ExpressionAliases & aliases, bool is_function, Names & references,
    const ContextPtr & context)
{
    const auto * identifier = value->as<ASTIdentifier>();
    if (!identifier)
        return findNonDeterministicName(value, ArgumentPosition::Expression, bound, &aliases, references, context);
    if (bound.contains(identifier->name()) || aliases.binds(*identifier))
        return {};

    if (is_function)
    {
        const auto properties = tryGetFunctionProperties(identifier->name(), context);
        if (properties && !properties->is_deterministic && properties->name != "currentDatabase")
            return "calls the non-deterministic function " + properties->name;
        references.insert(identifier->name());
        return {};
    }

    const auto resolver = FunctionFactory::instance().tryGet(identifier->name(), context);
    if (resolver && resolver->allowsOmittingParentheses() && !resolver->isDeterministic() && resolver->getName() != "currentDatabase")
        return "calls the non-deterministic function " + resolver->getName();
    return {};
}

std::optional<String> findNonDeterministicName(
    const ASTPtr & node, ArgumentPosition position, const Names & bound, const ExpressionAliases * aliases, Names & references,
    const ContextPtr & context)
{
    const auto * function = node->as<ASTFunction>();
    if (!function || !function->arguments)
        return {};

    const ASTs & arguments = function->arguments->children;
    if (function->name == "lambda" && arguments.size() == 2)
    {
        const Names lambda_bound = bindLambdaParameters(arguments, bound);
        const ExpressionAliases lambda_aliases(*arguments[1], lambda_bound, aliases);
        return findNonDeterministicNameInExpression(
            arguments[1], lambda_bound, lambda_aliases, /*is_function=*/ false, references, context);
    }

    const auto properties = tryGetFunctionProperties(function->name, context);
    /// The arguments of a lambda called by its alias are expressions.
    const bool is_known = properties || isFunctionComposition(*function) || (aliases && aliases->isAlias(function->name));
    const bool reads_names = !is_known
        || (properties && properties->name == "equals" && position != ArgumentPosition::Expression)
        || (properties && position == ArgumentPosition::Engine && (properties->name == "tuple" || properties->name == "array"));
    const auto arguments_position = is_known ? ArgumentPosition::Expression : ArgumentPosition::UnknownFunction;

    /// The outermost known function is evaluated as one expression, with its own aliases.
    std::optional<ExpressionAliases> expression_aliases;
    if (!reads_names && !aliases)
        aliases = &expression_aliases.emplace(*node, bound, nullptr);

    if (functionIsInOrGlobalInOperator(function->name) && arguments.size() == 2)
    {
        const auto * set = arguments[1]->as<ASTIdentifier>();
        if ((set && !bound.contains(firstNamePart(*set)) && !(aliases && aliases->bindsValue(*set))) || arguments[1]->as<ASTTableIdentifier>())
            return "reads a table with IN";
    }

    for (size_t i = 0; i < arguments.size(); ++i)
    {
        auto found = reads_names
            ? findNonDeterministicName(arguments[i], arguments_position, bound, /*aliases=*/ nullptr, references, context)
            : findNonDeterministicNameInExpression(
                arguments[i], bound, *aliases, isFunctionReference(*function, i, context), references, context);
        if (found)
            return found;
    }
    return {};
}

/// Also checks the body of a SQL function that is called by name, see `isFunctionReference`. A SQL function can call itself so.
std::optional<String> findNonDeterministicPart(const ASTPtr & argument, const ContextPtr & context)
{
    const auto & sql_functions = UserDefinedSQLFunctionFactory::instance();
    VectorWithMemoryTracking<ASTPtr> to_check{argument};
    Names checked;
    while (!to_check.empty())
    {
        ASTPtr expression = to_check.back();
        to_check.pop_back();
        if (!sql_functions.empty())
        {
            expression = expression->clone();
            UserDefinedSQLFunctionVisitor::visit(expression, context);
        }

        NonDeterministicArgumentMatcher::Data data{.context = context, .reason = {}};
        ConstInDepthNodeVisitor<NonDeterministicArgumentMatcher, true>(data).visit(expression);
        if (data.reason)
            return data.reason;

        Names references;
        auto reason = findNonDeterministicName(
            expression, ArgumentPosition::Engine, /*bound=*/ {}, /*aliases=*/ nullptr, references, context);
        if (reason)
            return reason;
        for (const auto & name : references)
        {
            const auto definition = sql_functions.tryGet(name);
            const auto * create = definition ? definition->as<ASTCreateSQLFunctionQuery>() : nullptr;
            if (create && create->function_core && checked.insert(name).second)
                to_check.push_back(create->function_core);
        }
    }
    return {};
}

}

void checkEngineArgumentsAreDeterministic(
    const ASTFunction & engine, std::string_view kind, std::string_view object,
    StorageFactory::IsExpressionArgumentFn * is_expression_argument, const ContextPtr & context)
{
    if (!engine.arguments || context->getSettingsRef()[Setting::allow_nondeterministic_engine_arguments])
        return;

    const ASTs & arguments = engine.arguments->children;
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        if (is_expression_argument && is_expression_argument(arguments, i))
            continue;

        const auto reason = findNonDeterministicPart(arguments[i], context);
        /// The argument itself is not in the message: it can hold a secret.
        if (reason)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Argument {} of the {} {} {}. Its value can differ each time the {} is loaded, or be stored in the {} "
                "definition, which writes a secret to the metadata file and to backups. Use a literal value or a named collection "
                "for secrets, or set allow_nondeterministic_engine_arguments = 1",
                i + 1, kind, engine.name, *reason, object, object);
    }
}


void validateColumnsAgainstVirtuals(
    const ColumnsDescription & columns, const VirtualColumnsDescription & virtuals, bool reject_reserved_names, const String & engine_name)
{
    for (const auto & column : columns)
    {
        if (virtuals.tryGet(column.name, VirtualsKind::Persistent, VirtualsMaterializationPlace::All))
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Cannot create table with column '{}' for {} engines because it is reserved for persistent virtual column",
                column.name, engine_name);
        }

        /// An EPHEMERAL column cannot shadow a virtual one: the header would take its type, the data the virtual's.
        if (column.default_desc.kind == ColumnDefaultKind::Ephemeral
            && virtuals.tryGet(column.name, VirtualsKind::Ephemeral, VirtualsMaterializationPlace::All))
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Cannot create table with ephemeral column '{}' for {} engines "
                "because it conflicts with a virtual column of the same name",
                column.name, engine_name);
        }

        if (reject_reserved_names && virtuals.has(column.name))
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Cannot create table with column '{}' for {} engines because it is reserved for a virtual column. "
                "Use another name or enable the setting `allow_reserved_column_names`",
                column.name, engine_name);
        }
    }
}


void checkStorageSettingNames(const StorageFactory::Arguments & args)
{
    if (!args.storage_def || !args.storage_def->settings)
        return;

    const auto local_context = args.getLocalContext();

    if (isReplayedTableDefinition(args.mode, args.query, local_context))
        return;

    /// A name that is neither a setting of this engine nor a query setting of this context is no setting at
    /// all: it is the complement of what `InterpreterSetQuery::applySettingsFromQuery` moves to the query
    /// context, which counts a custom setting the context holds as a query setting.
    const auto & features = StorageFactory::instance().getStorageFeatures(args.engine_name);
    chassert(features.has_builtin_setting_fn != nullptr);
    const Settings & query_settings = local_context->getSettingsRef();
    const bool throw_on_unknown = query_settings[Setting::throw_on_unknown_storage_setting];
    auto check = [&](std::string_view name)
    {
        if (features.has_builtin_setting_fn(name) || query_settings.has(name))
            return;

        if (throw_on_unknown)
            throw Exception(
                ErrorCodes::UNKNOWN_SETTING,
                "Unknown setting '{}': for storage {}. Set `throw_on_unknown_storage_setting = 0` to ignore it",
                name, args.engine_name);

        LOG_WARNING(
            getLogger("StorageFactory"),
            "Ignoring unknown setting '{}' for storage {} of table {}, because `throw_on_unknown_storage_setting` is disabled",
            name, args.engine_name, args.table_id.getNameForLogs());
    };

    for (const auto & change : args.storage_def->settings->changes)
        check(change.name);
    /// `name = DEFAULT` is parsed into `default_settings`, not `changes`, and is serialized back into the stored definition.
    for (const auto & name : args.storage_def->settings->default_settings)
        check(name);
    /// `param_x = ...` lands in `query_parameters` with the prefix stripped, and only a standalone `SET` reads that payload.
    for (const auto & parameter : args.storage_def->settings->query_parameters)
        check(QUERY_PARAMETER_NAME_PREFIX + parameter.first);
}


ContextMutablePtr StorageFactory::Arguments::getContext() const
{
    auto ptr = context.lock();
    if (!ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");
    return ptr;
}

ContextMutablePtr StorageFactory::Arguments::getLocalContext() const
{
    auto ptr = local_context.lock();
    if (!ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");
    return ptr;
}

DiskPtr StorageFactory::Arguments::getDisk(const String & name) const
{
    auto disk = getContext()->getDisk(name);
    /// A short `ATTACH` uses the disk of its own stored definition, so its hosts are exempt like loading at start.
    if (!isLoadingFromExistingMetadata(mode))
    {
        DiskFromAST::ensureDiskIsAllowed(disk, getLocalContext(), /* check_remote_hosts */ !query.attach_short_syntax);
        if (!query.attach_short_syntax)
            DiskFromAST::checkDiskSourceAccess(disk, getLocalContext());
    }
    return disk;
}

StoragePolicyPtr StorageFactory::Arguments::getStoragePolicy(const String & name) const
{
    auto storage_policy = getContext()->getStoragePolicy(name);
    /// A short `ATTACH` uses the policy of its own stored definition, so its hosts are exempt like loading at start.
    if (!isLoadingFromExistingMetadata(mode))
    {
        DiskFromAST::ensureStoragePolicyIsAllowed(name, getLocalContext(), /* check_remote_hosts */ !query.attach_short_syntax);
        if (!query.attach_short_syntax)
            for (const auto & disk : storage_policy->getDisks())
                DiskFromAST::checkDiskSourceAccess(disk, getLocalContext());
    }
    return storage_policy;
}


void StorageFactory::registerStorage(
    const std::string & name, CreatorFn creator_fn, SecretArgumentsSpec secret_arguments, StorageFeatures features, Documentation documentation)
{
    if (features.supports_settings && !features.has_builtin_setting_fn)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "StorageFactory: Storage '{}' supports settings but has_builtin_setting_fn is not provided", name);
    if (!storages.emplace(name, Creator{std::move(creator_fn), features, std::move(documentation), std::move(secret_arguments)}).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "StorageFactory: the storage '{}' is not unique", name);
}


namespace
{

template <typename Func>
void forEachIgnoredClause(const StorageFactory::IgnoredClauses & ignored, ASTStorage & storage, Func && func)
{
    if (ignored.partition_by && storage.partition_by)
        func("PARTITION BY", storage.partition_by);
    if (ignored.primary_key && storage.primary_key)
        func("PRIMARY KEY", storage.primary_key);
    if (ignored.order_by && storage.order_by)
        func("ORDER BY", storage.order_by);
    if (ignored.sample_by && storage.sample_by)
        func("SAMPLE BY", storage.sample_by);
}

}


void StorageFactory::checkEngineFeatures(
    const ASTCreateQuery & query, const ColumnsDescription & columns, LoadingStrictnessLevel mode, const ContextPtr & local_context,
    bool is_system_log_table) const
{
    const auto & name = query.storage->engine->name;
    auto it = storages.find(name);
    if (it == storages.end())
    {
        auto hints = getHints(name);
        if (!hints.empty())
            throw Exception(ErrorCodes::UNKNOWN_STORAGE, "Unknown table engine {}. Maybe you meant: {}", name, toString(hints));
        throw Exception(ErrorCodes::UNKNOWN_STORAGE, "Unknown table engine {}", name);
    }

    const ASTStorage * storage_def = query.storage;

    auto check_feature = [&](String feature_description, FeatureMatcherFn feature_matcher_fn)
    {
        if (!feature_matcher_fn(it->second.features))
        {
            String msg;
            auto supporting_engines = getAllRegisteredNamesByFeatureMatcherFn(feature_matcher_fn);
            for (size_t index = 0; index < supporting_engines.size(); ++index)
            {
                if (index)
                    msg += ", ";
                msg += supporting_engines[index];
            }
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine {} doesn't support {}. "
                            "Currently only the following engines have support for the feature: [{}]",
                            name, feature_description, msg);
        }
    };

    if (storage_def->settings)
        check_feature(
            "SETTINGS clause",
            [](StorageFeatures features) { return features.supports_settings; });

    if (storage_def->partition_by || storage_def->primary_key || storage_def->order_by || storage_def->sample_by)
        check_feature(
            "PARTITION_BY, PRIMARY_KEY, ORDER_BY or SAMPLE_BY clauses",
            [](StorageFeatures features) { return features.supports_sort_order; });

    forEachIgnoredClause(it->second.features.ignored_clauses, *query.storage, [&](std::string_view clause, IAST *)
    {
        /// Older servers accepted these clauses, so a stored definition can have them. A refreshable view re-creates its target
        /// from the stored definition, and a system log creates its table from the server configuration.
        if (mode == LoadingStrictnessLevel::CREATE && !is_system_log_table && !isReplayedTableDefinition(mode, query, local_context)
            && !local_context->getParentTable())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine {} ignores the {} clause, so a new table cannot have it", name, clause);
    });

    if (storage_def->unique_key)
        check_feature(
            "UNIQUE KEY clause",
            [](StorageFeatures features) { return features.supports_unique_key; });

    if (storage_def->ttl_table)
        check_feature(
            "TTL clause",
            [](StorageFeatures features) { return features.supports_ttl; });

    /// Older servers could store a column `TTL` inherited from the source table (see #121335).
    /// Accept it in a replayed definition, so such tables can still load; the `TTL` is ignored.
    if (!columns.getColumnTTLs().empty() && !isReplayedTableDefinition(mode, query, local_context))
        check_feature(
            "TTL clause",
            [](StorageFeatures features) { return features.supports_ttl; });

    checkColumnCodecsAreApplied(name, columns, mode, query, local_context);

    if (query.columns_list && query.columns_list->indices && !query.columns_list->indices->children.empty())
        check_feature(
            "skipping indices",
            [](StorageFeatures features) { return features.supports_skipping_indices; });

    if (query.columns_list && query.columns_list->projections && !query.columns_list->projections->children.empty())
        check_feature(
            "projections",
            [](StorageFeatures features) { return features.supports_projections; });

    if (query.sql_security)
        check_feature(
            "SQL SECURITY clause",
            [](StorageFeatures features) { return features.supports_sql_security || features.parses_background_data_as_definer; });

    if (!it->second.features.supports_quantized_codec && !isReplayedTableDefinition(mode, query, local_context))
    {
        for (const auto & column : columns.getAll())
        {
            if (hasQuantizedCodec(*column.type))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't support the Quantized codec of column {}",
                    name, backQuote(column.name));
        }
    }
}


void StorageFactory::removeIgnoredClauses(ASTStorage & storage) const
{
    if (!storage.engine)
        return;

    auto it = storages.find(storage.engine->name);
    if (it != storages.end())
        forEachIgnoredClause(it->second.features.ignored_clauses, storage, [&](std::string_view, IAST *& clause) { storage.reset(clause); });
}


bool StorageFactory::refusesColumnCodecs(const String & engine_name) const
{
    auto it = storages.find(engine_name);
    return it != storages.end() && !it->second.features.applies_column_codecs && !it->second.features.stores_no_table_data;
}

bool StorageFactory::appliesColumnCodecs(const String & engine_name) const
{
    auto it = storages.find(engine_name);
    return it != storages.end() && it->second.features.applies_column_codecs;
}


void StorageFactory::checkColumnCodecsAreApplied(const String & engine_name, const ColumnsDescription & columns,
    LoadingStrictnessLevel mode, const ASTCreateQuery & query, const ContextPtr & local_context) const
{
    if (!refusesColumnCodecs(engine_name) || isReplayedTableDefinition(mode, query, local_context) || local_context->getParentTable())
        return;

    if (mode != LoadingStrictnessLevel::RESTORE)
    {
        checkColumnCodecsAreApplied(engine_name, columns);
        return;
    }

    /// Older servers accepted and ignored these codecs, so a backup can have them. An ignored encryption codec leaves the data unencrypted.
    ColumnsDescription encrypted_columns;
    for (const auto & column : columns)
        if (hasEncryptingCodec(column, /*current_default=*/ nullptr, /*may_be_sparse=*/ true))
            encrypted_columns.add(column);
    checkColumnCodecsAreApplied(engine_name, encrypted_columns);
}


void StorageFactory::checkColumnCodecsAreApplied(const String & engine_name, const ColumnsDescription & columns) const
{
    if (!refusesColumnCodecs(engine_name))
        return;
    for (const auto & column : columns)
    {
        if (!columns.hasPhysical(column.name))
            continue;
        if (column.codec)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Engine {} doesn't apply column codecs, so column {} cannot have {}",
                engine_name, backQuote(column.name), column.codec->formatForErrorMessage());
        if (!column.subcolumn_codecs.empty())
        {
            const auto & [subcolumn_name, codec] = *column.subcolumn_codecs.begin();
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Engine {} doesn't apply column codecs, so subcolumn {} cannot have {}",
                engine_name, backQuote(column.name + "." + subcolumn_name), codec->formatForErrorMessage());
        }
    }
}


StoragePtr StorageFactory::get(
    const ASTCreateQuery & query,
    const String & relative_data_path,
    ContextMutablePtr local_context,
    ContextMutablePtr context,
    const ColumnsDescription & columns,
    const ConstraintsDescription & constraints,
    LoadingStrictnessLevel mode,
    bool is_restore_from_backup,
    bool is_system_log_table) const
{
    String name;
    String comment;

    ASTStorage * storage_def = query.storage;

    bool has_engine_args = false;

    if (query.is_ordinary_view)
    {
        if (query.storage)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Specifying ENGINE is not allowed for a View");

        name = "View";
    }
    else if (query.is_dictionary)
    {
        if (query.storage)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Specifying ENGINE is not allowed for a Dictionary");

        name = "Dictionary";
    }
    else
    {
        /// Check for some special types, that are not allowed to be stored in tables. Example: NULL data type.
        /// Exception: any type is allowed in View, because plain (non-materialized) View does not store anything itself.
        checkAllTypesAreAllowedInTable(columns.getAll());

        if (query.is_materialized_view)
        {
            name = "MaterializedView";
        }
        else
        {
            if (!query.storage)
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Incorrect CREATE query: storage required");

            if (!storage_def->engine)
                throw Exception(ErrorCodes::ENGINE_REQUIRED, "Incorrect CREATE query: ENGINE required");

            const ASTFunction & engine_def = *storage_def->engine;

            if (engine_def.parameters)
                throw Exception(ErrorCodes::FUNCTION_CANNOT_HAVE_PARAMETERS, "Engine definition cannot take the form of a parametric function");

            if (engine_def.arguments)
                has_engine_args = true;

            name = engine_def.name;

            if (name == "View")
            {
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Direct creation of tables with ENGINE View is not supported, use CREATE VIEW statement");
            }
            if (name == "Loop")
            {
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Direct creation of tables with ENGINE Loop is not supported, use Loop as a table function only");
            }
            if (name == "MaterializedView")
            {
                throw Exception(
                    ErrorCodes::INCORRECT_QUERY,
                    "Direct creation of tables with ENGINE MaterializedView "
                    "is not supported, use CREATE MATERIALIZED VIEW statement");
            }
            checkEngineFeatures(query, columns, mode, local_context, is_system_log_table);

            if (!isReplayedTableDefinition(mode, query, local_context))
            {
                KeyDescription::checkNoAlias(storage_def->partition_by, "PARTITION BY");
                KeyDescription::checkNoAlias(storage_def->primary_key, "PRIMARY KEY");
                KeyDescription::checkNoAlias(storage_def->order_by, "ORDER BY");
                KeyDescription::checkNoAlias(storage_def->unique_key, "UNIQUE KEY");
                KeyDescription::checkNoAlias(storage_def->sample_by, "SAMPLE BY");
                KeyDescription::checkNoAlias(storage_def->ttl_table, "TTL");
                for (const auto & [_, ttl] : columns.getColumnTTLs())
                    KeyDescription::checkNoAlias(ttl.get(), "TTL");
                for (const auto & constraint : constraints.getConstraints())
                    KeyDescription::checkNoAlias(constraint.get(), "CONSTRAINT");
                if (query.columns_list)
                    KeyDescription::checkNoAlias(query.columns_list->indices, "INDEX");
            }
        }
    }

    if (query.comment)
        comment = query.comment->as<ASTLiteral &>().value.safeGet<String>();

    ASTs empty_engine_args;
    Arguments arguments{
        .engine_name = name,
        .engine_args = has_engine_args ? storage_def->engine->arguments->children : empty_engine_args,
        .storage_def = storage_def,
        .query = query,
        .relative_data_path = relative_data_path,
        .table_id = StorageID(query.getDatabase(), query.getTable(), query.uuid),
        .local_context = local_context,
        .context = context,
        .columns = columns,
        .constraints = constraints,
        .mode = mode,
        .comment = comment,
        .is_restore_from_backup = is_restore_from_backup};

    chassert(arguments.getContext() == arguments.getContext()->getGlobalContext());

    /// The storage object and its metadata outlive the query, so route them to the table-lifetime arena instead
    /// of fragmenting the per-CPU query arenas. They stay charged to the query until it ends and are settled then, see
    /// `MemoryTracker::settleDriftOnQueryEnd`, like the data inserted into `Memory`, `Set` and `Join` tables.
    StoragePtr res;
    {
        ScopedJemallocThreadArena table_metadata_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        res = storages.at(name).creator_fn(arguments);
    }
    setCurrentQueryMemoryDriftExpected();

    if (storages.at(name).features.parses_background_data_as_definer)
        StreamingSQLSecurity::initialize(*res, query.sql_security);

    /// A replayed definition was checked when the table was created.
    if (!isReplayedTableDefinition(mode, query, local_context))
        for (const auto & column : columns)
            if (!column.subcolumn_codecs.empty() && !res->supportsSubcolumnCodecs())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Engine {} doesn't support codecs for subcolumns", res->getName());

    if (!empty_engine_args.empty())
    {
        /// Storage creator modified empty arguments list, so we should modify the query
        chassert(storage_def && storage_def->engine && !storage_def->engine->arguments);
        storage_def->engine->arguments = make_intrusive<ASTExpressionList>();  /// NOLINT(clang-analyzer-core.NullDereference)
        storage_def->engine->children.push_back(storage_def->engine->arguments);
        storage_def->engine->arguments->children = empty_engine_args;
    }

    if (local_context->hasQueryContext() && local_context->getSettingsRef()[Setting::log_queries])
        local_context->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Storage, name);

    return res;
}

StorageFactory & StorageFactory::instance()
{
    static StorageFactory ret;
    return ret;
}


std::optional<AccessTypeObjects::Source> StorageFactory::getSourceAccessObject(const String & table_engine) const
{
    if (table_engine.empty())
        return {};
    const auto it = storages.find(table_engine);
    if (it == storages.end())
        throw Exception(ErrorCodes::UNKNOWN_STORAGE, "Unknown table engine {}", table_engine);
    return it->second.features.source_access_type;
}


const StorageFactory::StorageFeatures & StorageFactory::getStorageFeatures(const String & storage_name) const
{
    auto it = storages.find(storage_name);
    if (it == storages.end())
        throw Exception(ErrorCodes::UNKNOWN_STORAGE, "Unknown table engine {}", storage_name);
    return it->second.features;
}

bool StorageFactory::parsesBackgroundDataAsDefiner(const String & storage_name) const
{
    auto it = storages.find(storage_name);
    return it != storages.end() && it->second.features.parses_background_data_as_definer;
}

void StorageFactory::checkTemporaryTableEngine(const String & storage_name, const ContextPtr & context) const
{
    auto it = storages.find(storage_name);
    if (it == storages.end())
        return;

    const auto & features = it->second.features;
    if (!features.supports_temporary)
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Temporary tables cannot be created with the {} table engine", storage_name);

    if (context->getSettingsRef()[Setting::cloud_mode] && features.stores_data_on_disk)
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Temporary tables cannot be created with the {} table engine, because it stores data on the local disk", storage_name);
}

AccessRightsElements StorageFactory::getExportAccess(const ASTCreateQuery & create) const
{
    return collectAccess(create, [](const StorageFeatures & features, const SettingsChanges & changes)
    {
        return features.get_export_access_fn ? features.get_export_access_fn(changes, /* own_engine */ true) : AccessRightsElements{};
    });
}

AccessRightsElements StorageFactory::getCreateAccess(const ASTCreateQuery & create) const
{
    return collectAccess(create, [](const StorageFeatures & features, const SettingsChanges & changes)
    {
        return features.get_create_access_fn ? features.get_create_access_fn(changes) : AccessRightsElements{};
    });
}

void StorageFactory::checkEngineArgumentsAreDeterministic(const ASTCreateQuery & create, const ContextPtr & context) const
{
    auto check = [&](const ASTStorage & storage)
    {
        if (!storage.engine)
            return;
        auto it = storages.find(storage.engine->name);
        if (it != storages.end())
            DB::checkEngineArgumentsAreDeterministic(
                *storage.engine, "table engine", "table", it->second.features.is_expression_argument_fn, context);
    };

    if (create.storage)
        check(*create.storage);
    if (create.targets)
    {
        for (const ASTStorage * inner_engine : create.targets->getInnerEngines())
            check(*inner_engine);
    }
}

AccessRightsElements StorageFactory::collectAccess(
    const ASTCreateQuery & create, const std::function<AccessRightsElements(const StorageFeatures &, const SettingsChanges &)> & access_of) const
{
    AccessRightsElements res;
    auto add = [&](const ASTStorage & storage)
    {
        if (!storage.engine || !storage.settings)
            return;
        auto it = storages.find(storage.engine->name);
        if (it != storages.end())
            res.append_range(access_of(it->second.features, storage.settings->changes));
    };

    if (create.storage)
        add(*create.storage);
    if (create.targets)
    {
        for (const ASTStorage * inner_engine : create.targets->getInnerEngines())
            add(*inner_engine);
    }
    return res;
}

AccessRightsElements StorageFactory::getExportAccess(const SettingsChanges & changes, const String & engine) const
{
    AccessRightsElements res;
    for (const auto & [name, creator] : storages)
    {
        if (creator.features.get_export_access_fn)
            res.append_range(creator.features.get_export_access_fn(changes, name == engine));
    }
    return res;
}

AccessRightsElements StorageFactory::getExportAccessOfAnyEngine(const SettingsChanges & changes) const
{
    AccessRightsElements res;
    for (const auto & [_, creator] : storages)
    {
        if (creator.features.get_export_access_fn)
            res.append_range(creator.features.get_export_access_fn(changes, /* own_engine */ true));
    }
    return res;
}

void throwIfUnreplicatedTableDataNotAllowed(const StorageFactory::Arguments & args)
{
    /// The condition matches the one in the interpreter, so it also covers `SECONDARY_CREATE`,
    /// which is used when other replicas of a `Replicated` database replay the query.
    if (!(isFreshDefinition(args.mode) || args.mode == LoadingStrictnessLevel::SECONDARY_CREATE)
        || !args.getLocalContext()->getSettingsRef()[Setting::database_replicated_allow_only_replicated_engine])
        return;

    auto database = DatabaseCatalog::instance().tryGetDatabase(args.table_id.database_name);
    if (database && database->getEngineName() == "Replicated")
        throw Exception(ErrorCodes::UNKNOWN_STORAGE,
                        "Only tables with a replicated engine or tables which do not store their own data on disk "
                        "are allowed in a Replicated database");
}

}

#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageProxy.h>
#include <Storages/TableLockHolder.h>
#include <Access/Common/AccessType.h>
#include <Access/Common/AccessFlags.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/EnabledRowPolicies.h>

namespace DB
{
namespace Setting
{
    extern const SettingsNameMatchMode database_and_table_name_matching;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

class HashJoin;
using StorageJoinPtr = std::shared_ptr<StorageJoin>;

namespace
{

class ExecutableFunctionJoinGet final : public IExecutableFunction
{
public:
    ExecutableFunctionJoinGet(const char * name_,
                              ContextPtr context_,
                              TableLockHolder table_lock_,
                              StorageJoinPtr storage_join_,
                              const DB::Block & result_columns_)
        : function_name(name_)
        , context(context_)
        , table_lock(std::move(table_lock_))
        , storage_join(std::move(storage_join_))
        , result_columns(result_columns_)
    {}

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override;

    [[nodiscard]] String getName() const override { return function_name; }

private:
    const char * function_name;
    ContextPtr context;
    TableLockHolder table_lock;
    StorageJoinPtr storage_join;
    DB::Block result_columns;
};

class FunctionJoinGet final : public IFunctionBase
{
public:
    FunctionJoinGet(const char * name_,
                    ContextPtr context_,
                    TableLockHolder table_lock_,
                    StorageJoinPtr storage_join_, String attr_name_,
                    DataTypes argument_types_, DataTypePtr return_type_)
        : function_name(name_)
        , context(context_)
        , table_lock(std::move(table_lock_))
        , storage_join(storage_join_)
        , attr_name(std::move(attr_name_))
        , argument_types(std::move(argument_types_))
        , return_type(std::move(return_type_))
    {
    }

    String getName() const override { return function_name; }

    /// A `Join` table is local to the server that holds it and is not kept in sync with anything, so
    /// the same call answers differently on another node. The overload resolver says so already, but
    /// whoever asks the built function - a predicate on its way to a shard, an index analysis - asks
    /// this one, and `IFunctionBase` answers `true` by default. `dictGet` overrides it here as well.
    bool isDeterministic() const override { return false; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return return_type; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override;

private:
    const char * function_name;
    ContextPtr context;
    TableLockHolder table_lock;
    StorageJoinPtr storage_join;
    const String attr_name;
    DataTypes argument_types;
    DataTypePtr return_type;
};

class JoinGetOverloadResolver final : public IFunctionOverloadResolver, WithContext
{
public:
    JoinGetOverloadResolver(const char * name_, bool or_null_, ContextPtr context_)
        : WithContext(context_), function_name(name_), or_null(or_null_) {}

    static FunctionOverloadResolverPtr create(const char * name, bool or_null, ContextPtr context_)
    {
        return std::make_unique<JoinGetOverloadResolver>(name, or_null, std::move(context_));
    }

    bool isDeterministic() const override { return false; }
    String getName() const override { return function_name; }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &) const override;
    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName &) const override { return {}; } // Not used

    /// Documentation-only — `joinGet[OrNull](join_table, attribute_name, key, ...)`
    /// returns the value of the named attribute from the JOIN table for the
    /// given key. The result type is read from the JOIN table's column type
    /// (wrapped in `Nullable` for the OrNull variant).
    String getSignatureString() const override
    {
        return "(const String, const String, Any, ...) -> Any";
    }

    bool useDefaultImplementationForNulls() const override { return false; }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 1}; }

private:
    const char * function_name;
    bool or_null;
};


ColumnPtr ExecutableFunctionJoinGet::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t) const
{
    ColumnsWithTypeAndName keys;
    for (size_t i = 2; i < arguments.size(); ++i)
    {
        auto key = arguments[i];
        keys.emplace_back(std::move(key));
    }
    return storage_join->joinGet(keys, result_columns, context).column;
}

ExecutableFunctionPtr FunctionJoinGet::prepare(const ColumnsWithTypeAndName &) const
{
    Block result_columns {{return_type->createColumn(), return_type, attr_name}};

    Names column_names = storage_join->getKeyNames();
    column_names.push_back(attr_name);
    const auto storage_id = storage_join->getStorageID();
    auto metadata_snapshot = storage_join->getInMemoryMetadataPtr(context, false);
    context->checkAccess(
        AccessType::SELECT,
        storage_id,
        metadata_snapshot->getColumns().getColumnNamesForSelectAccessCheck(column_names, context, storage_id));

    /// The hash table is read as is, so a row policy on the table cannot be applied here any more than in a JOIN.
    auto row_policy_filter = context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
    if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot use {} because a row policy is applied on table {} with the Join engine", function_name, storage_id.getNameForLogs());

    return std::make_unique<ExecutableFunctionJoinGet>(function_name, context, table_lock, storage_join, result_columns);
}

std::pair<std::shared_ptr<StorageJoin>, String>
getJoin(const ColumnsWithTypeAndName & arguments, ContextPtr context)
{
    String join_name;
    if (const auto * name_col = checkAndGetColumnConst<ColumnString>(arguments[0].column.get()))
    {
        join_name = name_col->getValue<String>();
    }
    else
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Illegal type {} of first argument of function joinGet, expected a const string.",
                        arguments[0].type->getName());

    StorageID requested_storage_id = StorageID::createEmpty();
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::database_and_table_name_matching] == NameMatchMode::Standard
        && (join_name.starts_with('"') || join_name.starts_with('`')))
    {
        /// Under `standard` matching the analyzer writes a table identifier with double-quoted parts
        /// in the identifier syntax: parse it with the quoting of the parts, so these stay exact.
        ParserCompoundIdentifier parser;
        ASTPtr ast = parseQuery(
            parser, join_name.data(), join_name.data() + join_name.size(), "joinGet table name",
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        const auto & name_parts = ast->as<const ASTIdentifier &>().name_parts;
        if (name_parts.size() != 1 && name_parts.size() != 2)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Expected the first argument of function joinGet to be a table name with 1 or 2 parts, got {}", join_name);
        requested_storage_id = StorageID(*make_intrusive<ASTTableIdentifier>(name_parts));
    }
    else
    {
        const auto qualified_name = QualifiedTableName::parseFromString(join_name);
        requested_storage_id = StorageID(qualified_name.database, qualified_name.table);
    }
    const auto storage_id = context->resolveStorageID(std::move(requested_storage_id));

    /// Otherwise the errors below would reveal the existence and the engine of a table the user cannot see.
    context->checkAccess(AccessType::SHOW_TABLES, storage_id);
    auto table = DatabaseCatalog::instance().getTable(storage_id, std::const_pointer_cast<Context>(context));
    auto storage_join = castStorage<StorageJoin>(table, DeferredTable::Load);
    if (!storage_join)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Table {} should have engine StorageJoin", join_name);
    /// Resolved on the executing server: a `make_distributed_plan` worker would look it up in its own catalog.
    context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::JoinTable, storage_id.getFullTableName());

    String attr_name;
    if (const auto * name_col = checkAndGetColumnConst<ColumnString>(arguments[1].column.get()))
    {
        attr_name = name_col->getValue<String>();
    }
    else
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Illegal type {} of second argument of function joinGet, expected a const string.",
                        arguments[1].type->getName());
    return std::make_pair(storage_join, attr_name);
}

FunctionBasePtr JoinGetOverloadResolver::buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &) const
{
    if (arguments.size() < 3)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Number of arguments for function '{}' doesn't match: passed {}, should be greater or equal to 3",
            getName() , arguments.size());
    auto [storage_join, attr_name] = getJoin(arguments, getContext());
    DataTypes data_types(arguments.size() - 2);
    DataTypes argument_types(arguments.size());
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        if (i >= 2)
            data_types[i - 2] = arguments[i].type;
        argument_types[i] = arguments[i].type;
    }

    bool effective_or_null = or_null || storage_join->useNulls();
    auto return_type = storage_join->joinGetCheckAndGetReturnType(data_types, attr_name, effective_or_null, getContext());
    auto table_lock = storage_join->lockForShare(getContext()->getInitialQueryId(), getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);

    const char * effective_name = effective_or_null ? "joinGetOrNull" : "joinGet";
    return std::make_unique<FunctionJoinGet>(effective_name, getContext(), table_lock, storage_join, attr_name, argument_types, return_type);
}

}

REGISTER_FUNCTION(JoinGet)
{
    FunctionDocumentation::Description description_joinGet = R"(
Allows you to extract data from a table the same way as from a dictionary.
Gets data from Join tables using the specified join key.

<Note>
Only supports tables created with the `ENGINE = Join(ANY, LEFT, <join_keys>)` [statement](/reference/engines/table-engines/special/join).
</Note>
)";
    FunctionDocumentation::Syntax syntax_joinGet = "joinGet(join_storage_table_name, value_column, join_keys)";
    FunctionDocumentation::Arguments arguments_joinGet = {
        {"join_storage_table_name", "An identifier which indicates where to perform the search. The identifier is searched in the default database (see parameter `default_database` in the config file). To override the default database, use the `USE database_name` query or specify the database and the table through a dot, like `database_name.table_name`.", {"String"}},
        {"value_column", "The name of the column of the table that contains required data.", {"const String"}},
        {"join_keys", "A list of join keys.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_joinGet = {"Returns list of values corresponded to list of keys.", {"Any"}};
    FunctionDocumentation::Examples examples_joinGet = {
    {
        "Usage example",
        R"(
CREATE TABLE id_val(`id` UInt32, `val` UInt32) ENGINE = Join(ANY, LEFT, id);
INSERT INTO id_val VALUES (1,11)(2,12)(4,13);

SELECT joinGet(id_val, 'val', toUInt32(1));
        )",
        R"(
┌─joinGet('id_val', 'val', toUInt32(1))─┐
│                                    11 │
└───────────────────────────────────────┘
        )"
    },
    {
        "Usage with table from current database",
        R"(
SELECT joinGet(id_val, 'val', toUInt32(2));
        )",
        R"(
┌─joinGet('id_val', 'val', toUInt32(2))─┐
│                                    12 │
└───────────────────────────────────────┘
        )"
    },
    {
        "Using arrays as join keys",
        R"(
CREATE TABLE some_table (id1 UInt32, id2 UInt32, name String) ENGINE = Join(ANY, LEFT, id1, id2);
INSERT INTO some_table VALUES (1, 11, 'a') (2, 12, 'b') (3, 13, 'c');

SELECT joinGet(some_table, 'name', toUInt32(1), toUInt32(11));
        )",
        R"(
┌─joinGet('some_table', 'name', toUInt32(1), toUInt32(11))─┐
│ a                                                        │
└──────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_joinGet = {18, 16};
    FunctionDocumentation::Category category_joinGet = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_joinGet = {description_joinGet, syntax_joinGet, arguments_joinGet, {}, returned_value_joinGet, examples_joinGet, introduced_in_joinGet, category_joinGet};

    FunctionDocumentation::Description description_joinGetOrNull = R"(
Allows you to extract data from a table the same way as from a dictionary.
Gets data from Join tables using the specified join key.
Unlike [`joinGet`](#joinGet) it returns `NULL` when the key is missing.

<Note>
Only supports tables created with the `ENGINE = Join(ANY, LEFT, <join_keys>)` [statement](/reference/engines/table-engines/special/join).
</Note>
)";
    FunctionDocumentation::Syntax syntax_joinGetOrNull = "joinGetOrNull(join_storage_table_name, value_column, join_keys)";
    FunctionDocumentation::Arguments arguments_joinGetOrNull = {
        {"join_storage_table_name", "An identifier which indicates where to perform the search. The identifier is searched in the default database (see parameter default_database in the config file). To override the default database, use the `USE database_name` query or specify the database and the table through a dot, like `database_name.table_name`.", {"String"}},
        {"value_column", "The name of the column of the table that contains required data.", {"const String"}},
        {"join_keys", "A list of join keys.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_joinGetOrNull = {"Returns a list of values corresponding to the list of keys, or `NULL` if a key is not found.", {"Any"}};
    FunctionDocumentation::Examples examples_joinGetOrNull = {
    {
        "Usage example",
        R"(
CREATE TABLE id_val(`id` UInt32, `val` UInt32) ENGINE = Join(ANY, LEFT, id);
INSERT INTO id_val VALUES (1,11)(2,12)(4,13);

SELECT joinGetOrNull(id_val, 'val', toUInt32(1)), joinGetOrNull(id_val, 'val', toUInt32(999));
        )",
        R"(
┌─joinGetOrNull('id_val', 'val', toUInt32(1))─┬─joinGetOrNull('id_val', 'val', toUInt32(999))─┐
│                                          11 │                                          ᴺᵁᴸᴸ │
└─────────────────────────────────────────────┴───────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_joinGetOrNull = {20, 4};
    FunctionDocumentation::Category category_joinGetOrNull = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_joinGetOrNull = {description_joinGetOrNull, syntax_joinGetOrNull, arguments_joinGetOrNull, {}, returned_value_joinGetOrNull, examples_joinGetOrNull, introduced_in_joinGetOrNull, category_joinGetOrNull};

    // joinGet
    factory.registerFunction("joinGet",
        [](ContextPtr ctx){ return JoinGetOverloadResolver::create("joinGet", false, std::move(ctx)); },
        documentation_joinGet);
    // joinGetOrNull
    factory.registerFunction("joinGetOrNull",
        [](ContextPtr ctx){ return JoinGetOverloadResolver::create("joinGetOrNull", true, std::move(ctx)); },
        documentation_joinGetOrNull);
}

}

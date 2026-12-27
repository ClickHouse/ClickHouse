#include <Storages/ObjectStorage/DataLakes/DeltaLake/ExpressionVisitor.h>
#include <Functions/FunctionFactory.h>

#if USE_DELTA_KERNEL_RS

#include <Analyzer/FunctionNode.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeMap.h>

#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/tuple.h>
#include <Functions/isNull.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/SetSerialization.h>
#include <Interpreters/Context.h>
#include <IO/WriteHelpers.h>
#include <Processors/Chunk.h>

#include <Common/DateLUTImpl.h>
#include <Common/FailPoint.h>
#include <Common/LocalDate.h>
#include <Common/logger_useful.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>

#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTExpressionList.h>

#include <fmt/ranges.h>
#include <unordered_set>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include "delta_kernel_ffi.hpp"


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int FAULT_INJECTED;
}

namespace DB::FailPoints
{
    extern const char delta_kernel_fail_expression_visitor_make_list[];
}

namespace DeltaLake
{
/// delta-kernel-rs provides ExpressionVisitor API.
/// It requires for us to implement visitor functions:
/// 1. Literal visitors: visitStringLiteral, visitDateTimeLiteral, etc
/// 2. Identifier visitor: visitColumnExpression.
/// 3. Operator visitors: visitIn, visitAnd, visitGreater, etc
/// 4. Function visitors: visitAdd, etc
///
/// This ExpressionVisitor API uses "lists" to represent the expression structure.
/// To explain what it is, let's take this simple example,
/// which we will have in ScanCallback's transform expression,
/// when a table only has ordinary (a, b, d) and partition columns (c - Array(DateLiteral()), e - Tuple(String, Array(Int))):
/// structExpression(
///     ColumnExpr(a),
///     ColumnExpr(b),
///     ArrayLiteral(DateLiteral('2025-12-12'), DateLiteral('2025-01-01')),
///     ColumnExpr(d),
///     TupleLiteral(StringLiteral('Amsterdam'), ArrayLiteral(IntLiteral(12), IntLiteral(1), IntLiteral(2))))
/// So in delta-kernel's "lists" it will look like:
///
///                                       [StructExpression(child_list_id = 1)] -- list_id = 0
///                                                         |
///                                                         |
/// [ColumnExpr(a), ColumnExpr(b), ArrayLiteral(child_list_id = 2), ColumnExpr(c), TupleLiteral(child_list_id = 3)] <-- list_id = 1
///                                     |                              |
///                                     |                              |
///            DateLiteral('2025-12-12'), DateLiteral('2025-01-01')] <----- list_id = 2
///                                                                    |
///                                          [StringLiteral('Amstedam'), ArrayLiteral(child_list_id = 4)] <-- list_id = 3
///                                                                            |
///                                                                            |
///                                                      [IntLiteral(12), IntLiteral{1}, IntLiteral(2)] <-- list_id = 4

/// ExpressionVisitorData holds a state of ExpressionVisitor.
class ExpressionVisitorData
{
private:
    LoggerPtr log = getLogger("DeltaLakeExpressionVisitor");
    /// A counter for expression node lists,
    /// which represent an intermediate parsing result.
    size_t list_counter = 0;
    /// Counter used to form const column names
    /// as temporary names for constant columns at first.
    /// Actual names will be assigned to them once the result expression is formed.
    size_t literal_counter = 0;
    /// Table read schema. Expression transform will be created on top of it.
    const DB::NamesAndTypesList & read_schema;
    /// Result expression schema.
    const DB::NamesAndTypesList & expression_schema;

    const bool enable_logging;

    /// Final parsing result.
    std::shared_ptr<DB::ActionsDAG> dag;
    /// Intermediate parsing result.
    std::map<size_t, DB::ActionsDAG::NodeRawConstPtrs> node_lists;
    /// Input nodes of the columns of the read schema, see `isReadSchemaNode`.
    std::unordered_set<const DB::ActionsDAG::Node *> read_schema_nodes;
    /// Lists of struct patches that already start from the columns of the read schema.
    std::unordered_set<size_t> lists_with_read_schema;
    /// First exception thrown from visitor functions.
    std::exception_ptr visitor_exception;

    DB::ContextPtr context; /// TODO: pass query context

public:

    /// `schema` is the expression schema of result expression.
    explicit ExpressionVisitorData(const DB::NamesAndTypesList & read_schema_, const DB::NamesAndTypesList & expression_schema_, bool enable_logging_)
        : read_schema(read_schema_)
        , expression_schema(expression_schema_)
        , enable_logging(enable_logging_)
        , dag(std::make_shared<DB::ActionsDAG>())
        , context(DB::Context::getGlobalContextInstance())
    {
    }

    [[nodiscard]] bool enableLogging() const { return enable_logging; }

    [[nodiscard]] DB::ContextPtr getContext() const { return context; }

    /// Get result of a parsed scanCallback expression.
    /// Its result is always a Tuple.
    std::shared_ptr<DB::ActionsDAG> getScanCallbackExpressionResult()
    {
        /// In the process of parsing `node_lists` can have size > 1,
        /// but once parsing is finished -
        /// it must have been formed into a single list with a single element.
        if (node_lists.size() != 1)
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Unexpected size of a result expression: {}",
                node_lists.size());
        }
        if (node_lists[0].size() != 1)
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Unexpected size of a result expression at root node: {}",
                node_lists[0].size());
        }

        const auto & nodes = node_lists[0][0]->children;
        if (nodes.size() != expression_schema.size())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Unexpected size of expression list: {} (expected: {})",
                nodes.size(), expression_schema.size());
        }

        auto schema_it = expression_schema.begin();

        DB::ColumnsWithTypeAndName result_columns;

        /// Finalize the result in result_dag with requested schema.
        for (const auto & node : nodes)
        {
            if (enable_logging)
                LOG_TEST(log, "Node type: {}, result name: {}", node->type, node->result_name);

            /// During parsing we assigned temporary const_{i} names
            /// to constant expressions,
            /// because we do not know their names at the moment of parsing,
            /// but once the result expression is formed -
            /// its schema must conform with `schema` passed to constructor of ExpressionVisitorData
            /// (only nullability of types can differ,
            /// because when we parse non-null values, they are assigned non-nullable types).
            /// So we substitute constant column names here.
            DB::ColumnWithTypeAndName column_with_type_and_name;
            if (node->type == DB::ActionsDAG::ActionType::COLUMN)
            {
                DB::ColumnPtr column;
                DB::DataTypePtr type;
                if (schema_it->type->isNullable())
                {
                    type = DB::makeNullable(node->result_type);
                    column = DB::makeNullable(node->column);
                }
                else
                {
                    type = node->result_type;
                    column = node->column;
                }
                column_with_type_and_name = DB::ColumnWithTypeAndName(column, type, schema_it->name);
            }
            else
            {
                if (node->result_name != schema_it->name)
                {
                    throw DB::Exception(
                        DB::ErrorCodes::LOGICAL_ERROR,
                        "Expected column at pos {} to have name {}, got {}",
                        std::distance(expression_schema.begin(), schema_it), schema_it->name, node->result_name);
                }

                column_with_type_and_name = DB::ColumnWithTypeAndName(node->column, node->result_type, node->result_name);
            }

            if (enable_logging)
                LOG_TEST(
                    log, "Added output: {}, type: {}",
                    column_with_type_and_name.name, column_with_type_and_name.type->getTypeId());

            result_columns.push_back(column_with_type_and_name);
            ++schema_it;
        }

        auto result_dag = std::make_shared<DB::ActionsDAG>(result_columns);

        DB::FunctionOverloadResolverPtr function =
            std::make_unique<DB::FunctionToOverloadResolverAdaptor>(
                std::make_shared<DB::FunctionTuple>());
        result_dag->addFunction(function, result_dag->getOutputs(), {});

        return result_dag;
    }

    [[nodiscard]] const LoggerPtr & logger() const { return log; }

    /// Get (the first) exception, which happened during parsing.
    [[nodiscard]] std::exception_ptr getException() const { return visitor_exception; }

    /// Set parsing expression.
    void setException(std::exception_ptr exception)
    {
        if (!visitor_exception)
            visitor_exception = exception;
    }

    /// Create a new node list and return its id.
    size_t makeNewList(size_t capacity_hint)
    {
        fiu_do_on(DB::FailPoints::delta_kernel_fail_expression_visitor_make_list,
        {
            throw DB::Exception(DB::ErrorCodes::FAULT_INJECTED, "Injecting fault for makeNewList");
        });

        size_t id = list_counter;
        ++list_counter;
        auto [it, inserted] = node_lists.emplace(id, DB::ActionsDAG::NodeRawConstPtrs{});
        chassert(inserted);
        if (capacity_hint > 0)
            it->second.reserve(capacity_hint);
        return id;
    }

    /// Add literal (constant) value to the list by `list_id`.
    void addLiteral(size_t list_id, DB::Field value, DB::DataTypePtr type)
    {
        chassert(type);
        auto col = assert_cast<const DB::ColumnConst &>(*type->createColumnConst(0, value)).getPtr();
        const size_t literal_id = literal_counter;
        ++literal_counter;
        auto name = "const_" + DB::toString(literal_id);

        const auto & node = dag->addColumn(std::move(col), std::move(type), std::move(name));

        node_lists[list_id].push_back(&node);

        if (enable_logging)
            LOG_TEST(log, "Added list id {}", list_id);
    }

    /// Add identifier (column name) node to the list by `list_id`.
    void addIdentifier(size_t list_id, const std::string & name)
    {
        std::string column_name;
        if (name.starts_with("`") && name.ends_with("`"))
            column_name = name.substr(1, name.size() - 2);
        else
            column_name = name;

        auto name_and_type = expression_schema.tryGetByName(column_name);
        if (!name_and_type.has_value())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Cannot find column {} in schema ({})",
                name, expression_schema.toString());
        }

        auto column = DB::ColumnWithTypeAndName(
            name_and_type->type->createColumn(),
            name_and_type->type,
            name_and_type->name);

        const auto & node = dag->addInput(std::move(column));

        node_lists[list_id].push_back(&node);

        if (enable_logging)
            LOG_TEST(log, "Added list id {}", list_id);
    }

    /// Add function node to the list by `list_id`.
    /// `child_list_id` is the id of the list which contains function arguments.
    /// So we will extract that child list, remove it from node_lists
    /// and insert back as a part of FunctionNode.
    void addFunction(size_t list_id, size_t child_list_id, DB::FunctionOverloadResolverPtr function)
    {
        auto it = node_lists.find(child_list_id);
        if (it == node_lists.end())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Cannot find child list id {}", child_list_id);
        }

        const auto & node = dag->addFunction(function, std::move(it->second), {});

        node_lists.erase(child_list_id);

        if (enable_logging)
            LOG_TEST(log, "Removed list id {}", child_list_id);

        node_lists[list_id].push_back(&node);

        if (enable_logging)
            LOG_TEST(log, "Added list id {}", list_id);
    }

    /// Once a list by id `list_id` is fully formed
    /// and if this list fully contains literal (constant) arguments,
    /// we might use this list as whole to construct Array or Tuple elements.
    /// In this case we need to extract this list from the node_lists and remove it,
    /// as afterwards it will be inserted as a part of Array(Tuple)Literal via addLiteral().
    template <typename ValueContainer>
    std::pair<ValueContainer, DB::DataTypes> extractLiteralList(size_t list_id)
    {
        auto it = node_lists.find(list_id);
        if (it == node_lists.end())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Cannot find list id {}", list_id);
        }

        ValueContainer values;
        values.reserve(it->second.size());

        DB::DataTypes types;
        types.reserve(it->second.size());

        for (const auto & node : it->second)
        {
            if (node->type != DB::ActionsDAG::ActionType::COLUMN)
            {
                throw DB::Exception(
                    DB::ErrorCodes::LOGICAL_ERROR,
                    "Not a constant column: {} (list id: {})",
                    magic_enum::enum_name(node->type), list_id);
            }

            DB::Field value;
            node->column->get(0, value);
            values.push_back(std::move(value));
            types.push_back(node->result_type);
        }

        node_lists.erase(it);

        if (enable_logging)
            LOG_TEST(log, "Removed list id {}", list_id);

        return std::pair(values, types);
    }

    /// A struct patch starts from the columns of the read schema. The list is filled once, so that a patch that drops
    /// every column leaves it empty.
    void fillWithReadSchemaIfEmpty(size_t list_id)
    {
        if (!lists_with_read_schema.insert(list_id).second)
            return;

        /// `read_schema` is empty when every column of the table is a partition column.
        if (node_lists[list_id].empty())
        {
            for (const auto & elem : read_schema)
            {
                addIdentifier(list_id, elem.name);
                read_schema_nodes.insert(node_lists[list_id].back());
            }
        }
    }

    /// The input columns of the read schema. Field transforms refer to them by name, and an expression of the transform
    /// can be a column with the same name (e.g. `_change_type`, which is dropped and inserted at another position).
    [[nodiscard]] bool isReadSchemaNode(const DB::ActionsDAG::Node * node, const std::string & name) const
    {
        return node->type == DB::ActionsDAG::ActionType::INPUT && node->result_name == name && read_schema_nodes.contains(node);
    }

    /// Whether the list `list_id` of a struct patch has the input column `field_name`.
    [[nodiscard]] bool hasReadSchemaField(size_t list_id, const std::string & field_name)
    {
        auto it = node_lists.find(list_id);
        if (it == node_lists.end())
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot find list id {}", list_id);

        fillWithReadSchemaIfEmpty(list_id);
        return std::any_of(it->second.begin(), it->second.end(), [&](const auto * node) { return isReadSchemaNode(node, field_name); });
    }

    [[nodiscard]] bool isListEmpty(size_t list_id) const
    {
        auto it = node_lists.find(list_id);
        if (it == node_lists.end())
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot find list id {}", list_id);
        return it->second.empty();
    }

    void dropList(size_t list_id)
    {
        if (!node_lists.erase(list_id))
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot find list id {}", list_id);

        if (enable_logging)
            LOG_TEST(log, "Dropped list id {}", list_id);
    }

    /// Replaces the input column `field_name` in the list `to_list_id` with the list `from_list_id`,
    /// or drops it if `from_list_id` is not specified.
    void replaceField(size_t to_list_id, const std::string & field_name, std::optional<size_t> from_list_id)
    {
        auto to_it = node_lists.find(to_list_id);
        if (to_it == node_lists.end())
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot find list id {}", to_list_id);

        fillWithReadSchemaIfEmpty(to_list_id);
        auto & to_list = to_it->second;

        auto field_it = std::find_if(to_list.begin(), to_list.end(), [&](const auto * node) { return isReadSchemaNode(node, field_name); });
        if (field_it == to_list.end())
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Did not find {} in list by id {}", field_name, to_list_id);

        auto insert_pos = to_list.erase(field_it);

        if (from_list_id)
        {
            auto from_it = node_lists.find(*from_list_id);
            if (from_it == node_lists.end())
                throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot find list id {}", *from_list_id);

            auto & from_list = from_it->second;
            to_list.insert(insert_pos, std::make_move_iterator(from_list.begin()), std::make_move_iterator(from_list.end()));
            node_lists.erase(from_it);
        }

        if (enable_logging)
            LOG_TEST(
                log, "Replaced field {} in list id {} with list id {}",
                field_name, to_list_id, from_list_id ? DB::toString(*from_list_id) : "None");
    }

    /// If prepend = true, moves one list in the beginning of another.
    /// If after field name is specified, moves one list after specified field in another list.
    /// If such field does not exists, throws an exception.
    void moveList(
        size_t to_list_id,
        size_t from_list_id,
        const std::string * after_field_name,
        bool prepend)
    {
        auto from_it = node_lists.find(from_list_id);
        if (from_it == node_lists.end())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR, "Cannot find list id {}", from_list_id);
        }

        auto to_it = node_lists.find(to_list_id);
        if (to_it == node_lists.end())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR, "Cannot find list id {}", to_list_id);
        }

        auto & to_list = to_it->second;
        auto & from_list = from_it->second;

        fillWithReadSchemaIfEmpty(to_list_id);

        if (after_field_name)
        {
            size_t pos = 0;
            size_t result_pos = 0;
            for (auto elem_it = to_list.begin(); elem_it != to_list.end(); ++elem_it)
            {
                ++pos;
                const auto * node = *elem_it;
                if (isReadSchemaNode(node, *after_field_name))
                {
                    result_pos = pos;
                    to_list.insert(
                        std::next(elem_it),
                        std::make_move_iterator(from_list.begin()),
                        std::make_move_iterator(from_list.end()));
                    break;
                }
            }
            if (!result_pos)
            {
                throw DB::Exception(
                    DB::ErrorCodes::LOGICAL_ERROR,
                    "Did not find {} in list by id {}", *after_field_name, to_list_id);
            }
        }
        else
        {
            /// FIXME: prepend is suboptimal,
            /// but DB::ActionsDAG::NodeRawConstPtrs is a vector
            /// and changing it to deque is not an option.
            to_list.insert(
                prepend ? to_list.begin() : to_list.end(),
                std::make_move_iterator(from_list.begin()),
                std::make_move_iterator(from_list.end()));
        }

        node_lists.erase(from_it);

        if (enable_logging)
        {
            LOG_TEST(
                log, "Appended to list id {} from list id {} "
                "(size: {}, appended after field: {})",
                to_list_id, from_list_id, to_it->second.size(),
                after_field_name ? *after_field_name : "None");
        }
    }
};

class ExpressionVisitor
{
public:
    static void visit(const ::Expression * expression, ExpressionVisitorData & data)
    {
        auto visitor = createVisitor(data);
        [[maybe_unused]] uintptr_t result = ::visit_expression_ref(expression, &visitor);
        chassert(result == 0, "Unexpected result: " + DB::toString(result));

        if (auto e = data.getException())
            std::rethrow_exception(e);
    }

    static void visit(::SharedExpression * expression, ExpressionVisitorData & data)
    {
        auto visitor = createVisitor(data);
        [[maybe_unused]] uintptr_t result = ::visit_expression(&expression, &visitor);
        chassert(result == 0, "Unexpected result: " + DB::toString(result));

        if (auto e = data.getException())
            std::rethrow_exception(e);
    }

    static void visit(::SharedPredicate * predicate, ExpressionVisitorData & data)
    {
        auto visitor = createVisitor(data);
        [[maybe_unused]] uintptr_t result = ::visit_predicate(&predicate, &visitor);
        chassert(result == 0, "Unexpected result: " + DB::toString(result));

        if (auto e = data.getException())
            std::rethrow_exception(e);
    }

private:
    /// At this moment ExpressionVisitor is used only for partition columns,
    /// where only identifier expressions are allowed (only PARTITION BY col_name, ...),
    /// therefore we leave several visitor function as not implemented
    /// (see throwNotImplemented in createVisitor() below).
    /// They will be implemented once we start using statistics feature from delta-kernel.
    enum NotImplementedMethod
    {
        LT,
        GT,
        EQ,
        DISTINCT,
        IN,
        ADD,
        MINUS,
        MULTIPLY,
        DIVIDE,
        TO_JSON,
        PARSE_JSON,
        MAP_TO_STRUCT,
        COALESCE,
        ARRAY,
        INTERVAL_YEAR_MONTH_LITERAL,
        INTERVAL_DAY_TIME_LITERAL,
    };
    static ::EngineExpressionVisitor createVisitor(ExpressionVisitorData & data)
    {
        return ::EngineExpressionVisitor{
            .data = &data,
            .make_field_list = &makeFieldList,
            .visit_literal_int = &visitSimpleLiteral<int32_t, DB::DataTypeInt32>,
            .visit_literal_long = &visitSimpleLiteral<int64_t, DB::DataTypeInt64>,
            .visit_literal_short = &visitSimpleLiteral<int16_t, DB::DataTypeInt16>,
            .visit_literal_byte = &visitSimpleLiteral<int8_t, DB::DataTypeInt8>,
            .visit_literal_float = &visitSimpleLiteral<float, DB::DataTypeFloat32>,
            .visit_literal_double = &visitSimpleLiteral<double, DB::DataTypeFloat64>,
            .visit_literal_string = &visitStringLiteral,
            .visit_literal_bool = &visitBoolLiteral,
            .visit_literal_timestamp = &visitTimestampLiteral,
            .visit_literal_timestamp_ntz = &visitTimestampNtzLiteral,
            .visit_literal_date = &visitDateLiteral,
            .visit_literal_interval_year_month = &throwNotImplementedLiteral<INTERVAL_YEAR_MONTH_LITERAL, int32_t>,
            .visit_literal_interval_day_time = &throwNotImplementedLiteral<INTERVAL_DAY_TIME_LITERAL, int64_t>,
            .visit_literal_binary = &visitBinaryLiteral,
            .visit_literal_decimal = &visitDecimalLiteral,
            .visit_literal_struct = &visitStructLiteral,
            .visit_literal_array = &visitArrayLiteral,
            .visit_literal_map = &visitMapLiteral,
            .visit_literal_null = &visitNullLiteral,
            .visit_and = &visitFunction<DB::FunctionAnd>,
            .visit_or = &visitFunction<DB::FunctionOr>,
            .visit_not = &visitFunction<DB::FunctionNot>,
            .visit_is_null = &visitFunction<DB::FunctionIsNull>,
            .visit_to_json = &throwNotImplemented<TO_JSON>,
            .visit_parse_json = &throwNotImplementedParseJSON,
            .visit_map_to_struct = &throwNotImplementedMapToStruct,
            .visit_lt = &throwNotImplemented<LT>,
            .visit_gt = &throwNotImplemented<GT>,
            .visit_eq = &throwNotImplemented<EQ>,
            .visit_distinct = &throwNotImplemented<DISTINCT>,
            .visit_in = &throwNotImplemented<IN>,
            .visit_add = &throwNotImplemented<ADD>,
            .visit_minus = &throwNotImplemented<MINUS>,
            .visit_multiply = &throwNotImplemented<MULTIPLY>,
            .visit_divide = &throwNotImplemented<DIVIDE>,
            .visit_coalesce = &throwNotImplemented<COALESCE>,
            .visit_array = &throwNotImplemented<ARRAY>,
            .visit_column = &visitColumnExpression,
            .visit_struct_expr = &visitStructExpression,
            .visit_struct_patch_expr = &visitStructPatchExpression,
            .visit_field_patch = &visitFieldPatch,
            .visit_opaque_expr = &throwNotImplementedOpaqueExpression,
            .visit_opaque_pred = &throwNotImplementedOpaquePredicate,
            .visit_unknown = &throwNotImplementedUnknown,
        };
    }

    static uintptr_t makeFieldList(void * data, uintptr_t capacity_hint)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        uintptr_t list_id = 0;
        visitorImpl(*state, [&]() { list_id = state->makeNewList(capacity_hint); });
        return list_id;
    }

    template <typename Func>
    static void visitorImpl(ExpressionVisitorData & data, Func func)
    {
        /// After the first exception the node lists are incomplete, and `visit` rethrows that exception.
        if (data.getException())
            return;

        try
        {
            func();
        }
        catch (...)
        {
            /// We cannot allow to throw exceptions from visitor functions,
            /// otherwise delta-kernel will panic and call terminate.
            data.setException(std::current_exception());
            DB::tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    template <NotImplementedMethod method>
    static void throwNotImplemented(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t child_list_id)
    {
        UNUSED(sibling_list_id);
        UNUSED(child_list_id);

        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Method {} not implemented", magic_enum::enum_name(method));
        });
    }

    template <NotImplementedMethod method, typename T>
    static void throwNotImplementedLiteral(void * data, uintptr_t sibling_list_id, T value)
    {
        UNUSED(sibling_list_id);
        UNUSED(value);

        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Method {} not implemented", magic_enum::enum_name(method));
        });
    }

    static void throwNotImplementedMapToStruct(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t child_list_id,
        const ::FfiMapToStructOptions * options)
    {
        UNUSED(sibling_list_id);
        UNUSED(child_list_id);
        UNUSED(options);

        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Method {} not implemented", magic_enum::enum_name(MAP_TO_STRUCT));
        });
    }

    static void throwNotImplementedParseJSON(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t child_list_id,
        ::SharedSchema * output_schema)
    {
        UNUSED(sibling_list_id);
        UNUSED(child_list_id);
        ::free_schema(output_schema);

        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Method ParseJSON not implemented");
        });
    }

    static void throwNotImplementedOpaqueExpression(
        void * data,
        uintptr_t sibling_list_id,
        ::SharedOpaqueExpressionOp * op,
        uintptr_t child_list_id)
    {
        UNUSED(sibling_list_id);
        UNUSED(child_list_id);
        ::free_kernel_opaque_expression_op(op);

        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Method OpaqueExpr not implemented");
        });
    }

    static void throwNotImplementedOpaquePredicate(
        void * data,
        uintptr_t sibling_list_id,
        ::SharedOpaquePredicateOp * op,
        uintptr_t child_list_id)
    {
        UNUSED(sibling_list_id);
        UNUSED(child_list_id);
        ::free_kernel_opaque_predicate_op(op);

        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Method OpaquePred not implemented");
        });
    }

    static void throwNotImplementedUnknown(
        void * data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice name)
    {
        UNUSED(data);
        UNUSED(sibling_list_id);

        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Method Unknown not implemented (name: {})",
                KernelUtils::fromDeltaString(name));
        });
    }

    template <typename Func>
    static void visitFunction(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t child_list_id)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(
                    state->logger(),
                    "List id: {}, child list id: {}, type: Function {}",
                    sibling_list_id, child_list_id, Func::name);

            DB::FunctionOverloadResolverPtr function = DB::FunctionFactory::instance().get(Func::name, state->getContext());
            state->addFunction(sibling_list_id, child_list_id, std::move(function));
        });
    }

    static void visitColumnExpression(void * data, uintptr_t sibling_list_id, const ::KernelStringSlice * parts, uintptr_t parts_len)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            /// A nested column is named by its parts joined with dots.
            std::string name_str;
            for (uintptr_t i = 0; i < parts_len; ++i)
            {
                if (i)
                    name_str += '.';
                name_str += KernelUtils::fromDeltaString(parts[i]);
            }

            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, name: {}, type: Column", sibling_list_id, name_str);

            state->addIdentifier(sibling_list_id, name_str);
        });
    }

    static void visitStructExpression(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t child_list_id)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(
                    state->logger(),
                    "List id: {}, child list id: {}, type: StructExpression",
                    sibling_list_id, child_list_id);


            DB::FunctionOverloadResolverPtr function =
                std::make_unique<DB::FunctionToOverloadResolverAdaptor>(
                    std::make_shared<DB::FunctionTuple>());

            state->addFunction(sibling_list_id, child_list_id, std::move(function));
        });
    }

    template <typename T, typename DataType>
    static void visitSimpleLiteral(void * data, uintptr_t sibling_list_id, T value)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: {}", sibling_list_id, DataType::type_id);

            state->addLiteral(sibling_list_id, value, DB::make_intrusive<DataType>());
        });
    }

    static void visitStringLiteral(void * data, uintptr_t sibling_list_id, ::KernelStringSlice value)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            auto value_str = KernelUtils::fromDeltaString(value);
            visitSimpleLiteral<std::string, DB::DataTypeString>(data, sibling_list_id, value_str);
        });
    }

    /// `boolean` maps to ClickHouse `Bool` in the schema, so the literal must carry `Bool` too;
    /// a plain `DataTypeUInt8` would mismatch a `Nullable(Bool)` partition column's advertised type.
    static void visitBoolLiteral(void * data, uintptr_t sibling_list_id, bool value)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: Bool", sibling_list_id);

            state->addLiteral(sibling_list_id, static_cast<UInt8>(value), DB::DataTypeFactory::instance().get("Bool"));
        });
    }

    static void visitDecimalLiteral(
        void * data,
        uintptr_t sibling_list_id,
        int64_t value_ms,
        uint64_t value_ls,
        uint8_t precision,
        uint8_t scale)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            /// From delta-kernel-rs:
            /// "The 128bit integer
            /// is split into the most significant 64 bits in `value_ms`, and the least significant 64
            /// bits in `value_ls`"
            /// The halves are the numerical high and low parts of the value, independent of the byte order of the machine.

            DB::Field value;
            if (precision <= DB::DecimalUtils::max_precision<DB::Decimal32>)
            {
                value = DB::DecimalField<DB::Decimal32>(static_cast<Int32>(value_ls), scale);
                state->addLiteral(sibling_list_id, value, DB::make_intrusive<DB::DataTypeDecimal32>(precision, scale));
            }
            else if (precision <= DB::DecimalUtils::max_precision<DB::Decimal64>)
            {
                value = DB::DecimalField<DB::Decimal64>(value_ls, scale);
                state->addLiteral(sibling_list_id, value, DB::make_intrusive<DB::DataTypeDecimal64>(precision, scale));
            }
            else if (precision <= DB::DecimalUtils::max_precision<DB::Decimal128>)
            {
                const auto combined_value = static_cast<DB::Int128>(
                    (static_cast<DB::UInt128>(static_cast<UInt64>(value_ms)) << 64) | static_cast<DB::UInt128>(value_ls));
                value = DB::DecimalField<DB::Decimal128>(combined_value, scale);
                state->addLiteral(sibling_list_id, value, DB::make_intrusive<DB::DataTypeDecimal128>(precision, scale));
            }

            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: Decimal", sibling_list_id);
        });
    }

    static void visitDateLiteral(void * data, uintptr_t sibling_list_id, int32_t value)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: Date", sibling_list_id);

            const ExtendedDayNum daynum{value};
            state->addLiteral(sibling_list_id, value, DB::make_intrusive<DB::DataTypeDate32>());
        });
    }

    static void visitTimestampLiteral(void * data, uintptr_t sibling_list_id, int64_t value)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: Timestamp", sibling_list_id);

            const auto datetime_value = DB::DecimalField<DB::Decimal64>(value, 6);
            state->addLiteral(sibling_list_id, datetime_value, DB::make_intrusive<DB::DataTypeDateTime64>(6));
        });
    }

    static void visitTimestampNtzLiteral(void * data, uintptr_t sibling_list_id, int64_t value)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: TimestampNtz", sibling_list_id);

            const auto datetime_value = DB::DecimalField<DB::Decimal64>(value, 6);
            state->addLiteral(sibling_list_id, datetime_value, DB::make_intrusive<DB::DataTypeDateTime64>(6));
        });
    }

    static void visitBinaryLiteral(
        void * data, uintptr_t sibling_list_id, const uint8_t * buffer, uintptr_t len)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: Binary", sibling_list_id);

            std::string value(reinterpret_cast<const char *>(buffer), len);
            state->addLiteral(sibling_list_id, value, DB::make_intrusive<DB::DataTypeString>());
        });
    }

    /// Maps a null `type_tag` (see `NullTypeTag` in `ffi/src/expressions/kernel_visitor.rs`) to the
    /// matching ClickHouse type for `Nullable(T)`; tag 12 carries precision/scale, 255/unknown can't.
    static DB::DataTypePtr nullInnerTypeForTag(uint8_t type_tag, uint8_t precision, uint8_t scale)
    {
        switch (type_tag)
        {
            case 0: return DB::DataTypeFactory::instance().get("Bool");  /// boolean (schema maps boolean -> Bool)
            case 1: return DB::make_intrusive<DB::DataTypeInt8>();         /// byte
            case 2: return DB::make_intrusive<DB::DataTypeInt16>();        /// short
            case 3: return DB::make_intrusive<DB::DataTypeInt32>();        /// integer
            case 4: return DB::make_intrusive<DB::DataTypeInt64>();        /// long
            case 5: return DB::make_intrusive<DB::DataTypeFloat32>();      /// float
            case 6: return DB::make_intrusive<DB::DataTypeFloat64>();      /// double
            case 7: return DB::make_intrusive<DB::DataTypeString>();       /// string
            case 8: return DB::make_intrusive<DB::DataTypeString>();       /// binary (schema maps binary -> String)
            case 9: return DB::make_intrusive<DB::DataTypeDate32>();       /// date
            case 10: return DB::make_intrusive<DB::DataTypeDateTime64>(6); /// timestamp
            case 11: return DB::make_intrusive<DB::DataTypeDateTime64>(6); /// timestamp_ntz
            case 12:                                                     /// decimal
                if (precision <= DB::DecimalUtils::max_precision<DB::Decimal32>)
                    return DB::make_intrusive<DB::DataTypeDecimal32>(precision, scale);
                if (precision <= DB::DecimalUtils::max_precision<DB::Decimal64>)
                    return DB::make_intrusive<DB::DataTypeDecimal64>(precision, scale);
                if (precision <= DB::DecimalUtils::max_precision<DB::Decimal128>)
                    return DB::make_intrusive<DB::DataTypeDecimal128>(precision, scale);
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "Unsupported decimal precision {} for null literal", precision);
            default:
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "Unsupported null literal type tag {}", type_tag);
        }
    }

    static void visitNullLiteral(
        void * data,
        uintptr_t sibling_list_id,
        uint8_t type_tag,
        uint8_t precision,
        uint8_t scale)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, type: Null (tag {})", sibling_list_id, type_tag);

            state->addLiteral(
                sibling_list_id,
                DB::Null(),
                DB::make_intrusive<DB::DataTypeNullable>(nullInnerTypeForTag(type_tag, precision, scale)));
        });
    }

    static void visitArrayLiteral(void * data, uintptr_t sibling_list_id, uintptr_t child_list_id)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(state->logger(), "List id: {}, child list id: {}, type: Array", sibling_list_id, child_list_id);

            auto [values, types] = state->extractLiteralList<DB::Array>(child_list_id);
            state->addLiteral(
                sibling_list_id,
                std::move(values),
                DB::make_intrusive<DB::DataTypeArray>(types[0]));
        });
    }

    static void visitStructLiteral(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t child_field_list_id,
        uintptr_t child_value_list_id)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(
                    state->logger(),
                    "List id: {}, child field list id: {}, child value list id: {}, type: Struct",
                    sibling_list_id, child_field_list_id, child_value_list_id);

            auto [values, types] = state->extractLiteralList<DB::Tuple>(child_value_list_id);
            state->addLiteral(sibling_list_id, values, DB::make_intrusive<DB::DataTypeTuple>(types));
        });
    }

    static void visitMapLiteral(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t key_list_id,
        uintptr_t value_list_id)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(
                    state->logger(),
                    "List id: {}, key list id: {}, value list id: {}, type: Map",
                    sibling_list_id, key_list_id, value_list_id);

            auto [keys, key_types] = state->extractLiteralList<DB::Tuple>(key_list_id);
            chassert(keys.size() == key_types.size());

            auto [values, value_types] = state->extractLiteralList<DB::Tuple>(value_list_id);
            chassert(values.size() == value_types.size());

            if (keys.empty())
                throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot have empty keys");

            if (keys.size() != values.size())
            {
                throw DB::Exception(
                    DB::ErrorCodes::LOGICAL_ERROR,
                    "Keys size does not equal values size. Keys: {}, values: {}",
                    keys.size(), values.size());
            }

            DB::Map map;
            map.reserve(keys.size());
            for (size_t i = 0; i < keys.size(); ++i)
            {
                map.emplace_back(DB::Tuple({keys[i], values[i]}));
            }
            state->addLiteral(sibling_list_id, map, DB::make_intrusive<DB::DataTypeMap>(key_types[0], value_types[0]));
        });
    }

    static void visitStructPatchExpression(
        void * data,
        uintptr_t sibling_list_id,
        uintptr_t input_path_list_id,
        uintptr_t prepended_field_list_id,
        uintptr_t field_patch_list_id,
        uintptr_t appended_field_list_id)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            if (state->enableLogging())
                LOG_TEST(
                    state->logger(),
                    "List id: {}, input path list id: {}, prepended field list id: {}, "
                    "field patch list id: {}, appended field list id: {}",
                    sibling_list_id, input_path_list_id, prepended_field_list_id,
                    field_patch_list_id, appended_field_list_id);

            /// The input path is a list of zero or one columns, and the patch applies to the top-level struct when it
            /// is empty.
            if (!state->isListEmpty(input_path_list_id))
            {
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "A struct patch of a nested column is not supported at the moment");
            }
            state->dropList(input_path_list_id);

            /// The field patches were applied to `field_patch_list_id` already, see `visitFieldPatch`. The prepended
            /// fields come before all fields of the input, and the appended fields after them.
            state->fillWithReadSchemaIfEmpty(field_patch_list_id);
            state->moveList(field_patch_list_id, prepended_field_list_id, /* after_field_name */ nullptr, /* prepend */ true);
            state->moveList(field_patch_list_id, appended_field_list_id, /* after_field_name */ nullptr, /* prepend */ false);

            DB::FunctionOverloadResolverPtr function =
                std::make_unique<DB::FunctionToOverloadResolverAdaptor>(
                    std::make_shared<DB::FunctionTuple>());

            state->addFunction(sibling_list_id, field_patch_list_id, std::move(function));
        });
    }

    static void visitFieldPatch(
        void * data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice field_name,
        uintptr_t insertion_expr_list_id,
        bool keep_input,
        bool optional)
    {
        ExpressionVisitorData * state = static_cast<ExpressionVisitorData *>(data);
        visitorImpl(*state, [&]()
        {
            const auto field_name_str = KernelUtils::fromDeltaString(field_name);

            if (state->enableLogging())
                LOG_TEST(
                    state->logger(),
                    "List id: {}, field name: {}, insertion expr list id: {}, keep input: {}, optional: {}",
                    sibling_list_id, field_name_str, insertion_expr_list_id, keep_input, optional);

            /// The patch of an optional field that the input does not have is ignored, with its insertions.
            if (optional && !state->hasReadSchemaField(sibling_list_id, field_name_str))
            {
                state->dropList(insertion_expr_list_id);
                return;
            }

            if (keep_input)
            {
                /// The input field stays, and the insertions follow it.
                state->moveList(sibling_list_id, insertion_expr_list_id, &field_name_str, /* prepend */ false);
            }
            else
            {
                /// The insertions take the place of the input field, which is dropped when there are none, e.g. the
                /// `_change_type` column of the change data feed, which is taken from CDC files physically.
                state->replaceField(sibling_list_id, field_name_str, insertion_expr_list_id);
            }
        });
    }

};

std::vector<DB::Field> getConstValuesFromExpression(const DB::Names & columns, const DB::ActionsDAG & dag)
{
    auto nodes = dag.findInOutputs(columns);
    std::vector<DB::Field> values;
    for (const auto & node : nodes)
    {
        if (node->type != DB::ActionsDAG::ActionType::COLUMN)
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "Not a constant column: {} (column type: {})",
                magic_enum::enum_name(node->type), node->column->getDataType());
        }

        DB::Field value = node->column->getField();
        values.push_back(std::move(value));
    }
    return values;
}

std::shared_ptr<DB::ActionsDAG> visitScanCallbackExpression(
    ::SharedExpression * expression,
    const DB::NamesAndTypesList & read_schema,
    const DB::NamesAndTypesList & expression_schema,
    bool enable_logging)
{
    ExpressionVisitorData data(read_schema, expression_schema, enable_logging);
    ExpressionVisitor::visit(expression, data);
    return data.getScanCallbackExpressionResult();
}

std::shared_ptr<DB::ActionsDAG> visitExpression(
    ::SharedPredicate * expression,
    const DB::NamesAndTypesList & read_schema,
    const DB::NamesAndTypesList & expression_schema)
{
    ExpressionVisitorData data(read_schema, expression_schema, /* enable_logging */true);
    ExpressionVisitor::visit(expression, data);
    return data.getScanCallbackExpressionResult();
}

}

#endif

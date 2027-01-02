#include <Interpreters/OptimizeShardingKeyRewriteInVisitor.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST_erase.h>

namespace
{

using namespace DB;

Field executeFunctionOnField(
    const Field & field,
    const std::string & name,
    const ExpressionActionsPtr & sharding_expr,
    const DataTypePtr & type,
    const std::string & sharding_key_column_name)
{
    ColumnWithTypeAndName column;
    column.column = type->createColumnConst(1, field);
    column.name = name;
    column.type = type;

    Block block{column};
    size_t num_rows = 1;
    sharding_expr->execute(block, num_rows);

    ColumnWithTypeAndName & ret = block.getByName(sharding_key_column_name);
    return (*ret.column)[0];
}

/// The source type of a constant matters for conversions that change the layout of the value while
/// keeping the same `Field` representation - notably `UUID` and `UUID2`, which differ only by the order
/// of the two 64-bit halves. Without the hint `convertFieldToType` leaves such a constant untouched, the
/// sharding expression is then evaluated on the wrong 16 bytes and the shard that owns the row can be
/// pruned. `Nullable`/`LowCardinality` wrappers are stripped because the hint is compared against the
/// destination type of the value itself.
DataTypePtr getSourceTypeHint(const DataTypePtr & type)
{
    if (!type)
        return nullptr;
    return removeNullable(removeLowCardinality(type));
}

/// @param column_value - one of values from IN
/// @param sharding_column_name - name of that column
/// @param from_type_hint - type of the constant `column_value` came from, if known
/// @return true if shard may contain such value (or it is unknown), otherwise false.
bool shardContains(
    Field column_value,
    const std::string & sharding_column_name,
    const OptimizeShardingKeyRewriteInMatcher::Data & data,
    const IDataType * from_type_hint = nullptr)
{
    /// Type of column in storage (used for implicit conversion from i.e. String to Int)
    const DataTypePtr & column_type = data.sharding_key_expr->getSampleBlock().getByName(sharding_column_name).type;

    /// A `Variant` or `Dynamic` constant carries its active value under the declared type. `convertFieldToType` takes the
    /// layout of a `UUID` / `UUID2` value from the single such alternative of a `Variant`, but with a `Dynamic` or with
    /// both alternatives the layout is unknown: keep the value rather than risk routing it to the wrong shard.
    /// The same holds for the `UUID` leaves of an array, a tuple or a map carried by a `Variant` or `Dynamic` (at any
    /// depth): the `Field` does not keep the active alternative, which the runtime set gets from the typed column.
    const auto is_uuid_type = [](const IDataType & t) { return isUUID(t) || isUUID2(t); };
    const auto is_carrier_type = [](const IDataType & t) { return isVariant(t) || isDynamic(t); };
    if (from_type_hint && anyInTypeTree(*from_type_hint, is_carrier_type) && anyInTypeTree(*column_type, is_uuid_type))
    {
        const auto decayed_column_type = removeNullable(removeLowCardinality(column_type));
        const auto * variant_hint = typeid_cast<const DataTypeVariant *>(from_type_hint);
        if (!variant_hint || !is_uuid_type(*decayed_column_type))
            return true;

        bool has_uuid = false;
        bool has_uuid2 = false;
        for (const auto & alternative : variant_hint->getVariants())
        {
            const auto decayed_alternative = removeNullable(removeLowCardinality(alternative));
            has_uuid |= isUUID(decayed_alternative);
            has_uuid2 |= isUUID2(decayed_alternative);
        }
        if (has_uuid && has_uuid2)
            return true;
    }

    /// Implicit conversion.
    column_value = convertFieldToType(column_value, *column_type, from_type_hint);

    /// NULL is not allowed in sharding key,
    /// so it should be safe to assume that shard cannot contain it.
    if (column_value.isNull())
        return false;

    Field sharding_value = executeFunctionOnField(
        column_value, sharding_column_name,
        data.sharding_key_expr, column_type,
        data.sharding_key_column_name);
    /// The value from IN can be non-numeric,
    /// but in this case it should be convertible to numeric type, let's try.
    ///
    /// NOTE: that conversion should not be done for signed types,
    /// since it uses accurate cast, that will return Null,
    /// but we need static_cast<> (as createBlockSelector()).
    if (!isInt64OrUInt64FieldType(sharding_value.getType()))
        sharding_value = convertFieldToType(sharding_value, DataTypeUInt64());
    /// In case of conversion is not possible (NULL), shard cannot contain the value anyway.
    if (sharding_value.isNull())
        return false;

    UInt64 value = sharding_value.safeGet<UInt64>();
    /// createBlockSelector() takes an Int8/Int16/Int32 key as UInt32,
    /// so a negative one must not be sign-extended to 64 bits.
    const auto & sharding_key = data.sharding_key_expr->getSampleBlock().getByName(data.sharding_key_column_name);
    const auto sharding_key_type = removeLowCardinality(sharding_key.type);
    if (sharding_key_type->isValueRepresentedByInteger() && sharding_key_type->getSizeOfValueInMemory() <= sizeof(UInt32))
        value = static_cast<UInt32>(value);
    const auto shard_num = data.slots[value % data.slots.size()] + 1;
    return data.shard_info.shard_num == shard_num;
}

}

namespace DB
{

bool OptimizeShardingKeyRewriteInMatcher::needChildVisit(ASTPtr & /*node*/, const ASTPtr & /*child*/)
{
    return true;
}

void OptimizeShardingKeyRewriteInMatcher::visit(ASTPtr & node, Data & data)
{
    if (auto * function = node->as<ASTFunction>())
        visit(*function, data);
}

void OptimizeShardingKeyRewriteInMatcher::visit(ASTFunction & function, Data & data)
{
    if (function.name != "in")
        return;

    auto * left = function.arguments->children.front().get();
    auto * right = function.arguments->children.back().get();
    auto * identifier = left->as<ASTIdentifier>();
    if (!identifier)
        return;

    auto name = identifier->shortName();
    if (!data.sharding_key_expr->getRequiredColumnsWithTypes().contains(name))
        return;

    /// Without the analyzer only plain literals are rewritten, and a literal carries no data type: a
    /// `toUUID(...)` call stays an `ASTFunction` and is left alone (the shard is kept, never pruned),
    /// while a string literal is parsed into the destination type by text deserialization, which already
    /// yields the right layout for both `UUID` and `UUID2`. So there is no source type to thread here.
    if (auto * tuple_func = right->as<ASTFunction>(); tuple_func && tuple_func->name == "tuple")
    {
        auto * tuple_elements = tuple_func->children.front()->as<ASTExpressionList>();
        std::erase_if(tuple_elements->children, [&](auto & child)
        {
            auto * literal = child->template as<ASTLiteral>();
            return tuple_elements->children.size() > 1 && literal && !shardContains(literal->value, name, data);
        });
    }
    else if (auto * tuple_literal = right->as<ASTLiteral>();
        tuple_literal && tuple_literal->value.getType() == Field::Types::Tuple)
    {
        auto & tuple = tuple_literal->value.safeGet<Tuple>();
        if (tuple.size() > 1)
        {
            Tuple new_tuple;

            for (auto & child : tuple)
                if (shardContains(child, name, data))
                    new_tuple.emplace_back(std::move(child));

            if (new_tuple.empty())
                new_tuple.emplace_back(std::move(tuple.back()));

            tuple_literal->value = std::move(new_tuple);
        }
    }
}


class OptimizeShardingKeyRewriteIn : public InDepthQueryTreeVisitorWithContext<OptimizeShardingKeyRewriteIn>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OptimizeShardingKeyRewriteIn>;

    OptimizeShardingKeyRewriteIn(OptimizeShardingKeyRewriteInVisitor::Data data_, String sharded_table_alias_, ContextPtr context)
        : Base(std::move(context))
        , data(std::move(data_))
        , sharded_table_alias(std::move(sharded_table_alias_))
    {}

    /// Rewrite the set only inside the filtering clauses. Pruning the set to the elements routed to
    /// this shard leaves the value of the expression correct - a row on this shard can only equal an
    /// element routed here - but it changes the expression's name, and every other clause can carry
    /// that name into the header the shard returns to the initiator: the projection directly, and
    /// `GROUP BY` / `ORDER BY` / `LIMIT BY` through the intermediate stages, which ship the
    /// aggregation keys and the `before_order_by` columns and are matched by name on the initiator.
    ///
    /// The join tree is visited too, so a subquery in `FROM` keeps being pruned by its own filters,
    /// but only its table expressions are: the `ON` section of a `JOIN` and the expressions of an
    /// `ARRAY JOIN` belong to a different source, which is not partitioned by the sharding key of this
    /// table even when its columns share their names with it, and the arguments of a table function
    /// are not part of the query stage that is executed on the shard.
    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        if (const auto * query_node = parent->as<QueryNode>())
            return child == query_node->getWhere() || child == query_node->getPrewhere() || child == query_node->getJoinTreeNode();

        if (const auto * join_node = parent->as<JoinNode>())
            return child == join_node->getLeftTableExpressionNode() || child == join_node->getRightTableExpressionNode();

        if (const auto * array_join_node = parent->as<ArrayJoinNode>())
            return child == array_join_node->getTableExpressionNode();

        if (parent->as<TableFunctionNode>())
            return false;

        return true;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();
        if (!function_node || function_node->getFunctionName() != "in")
            return;

        /// An aliased node is shared between the clauses that reference the alias, so rewriting it
        /// through a filter would also rewrite it in the projection or in `ORDER BY`.
        if (node->hasAlias())
            return;

        auto & arguments = function_node->getArguments().getNodes();
        auto * column = arguments[0]->as<ColumnNode>();
        if (!column)
            return;

        /// Only a column of the distributed table itself is partitioned by its sharding key. A column of
        /// another source in the same query (the other side of a `JOIN`, a subquery) can share the name
        /// of the sharding column, but its values are not routed by it.
        auto column_source = column->getColumnSourceOrNull();
        if (!column_source || !(column_source->as<TableNode>() || column_source->as<TableFunctionNode>())
            || column_source->getAlias() != sharded_table_alias)
            return;

        auto name = column->getColumnName();

        if (!data.sharding_key_expr->getRequiredColumnsWithTypes().contains(name))
            return;

        if (auto * constant = arguments[1]->as<ConstantNode>())
        {
            if (isTuple(constant->getResultType()))
            {
                const auto tuple = constant->getValue().safeGet<Tuple>();
                /// `IN ()` with an empty constant tuple is a degenerate query that the
                /// AST-side rewriter (above) also skips via `tuple.size() > 1`. Bail out
                /// before `tuple.back()` below to avoid UB on an empty `Tuple`.
                if (tuple.empty())
                    return;

                /// Per-element source types of the constant tuple: they tell `shardContains` in which layout
                /// the value is encoded, which is what makes `IN (toUUID(...))` over a `UUID2` sharding key
                /// (and the other way around) prune the right shards.
                const auto & element_types = assert_cast<const DataTypeTuple &>(*constant->getResultType()).getElements();

                const bool have_element_types = element_types.size() == tuple.size();

                std::vector<size_t> retained_indices;
                retained_indices.reserve(tuple.size());

                for (size_t i = 0; i < tuple.size(); ++i)
                {
                    auto element_type_hint = have_element_types ? getSourceTypeHint(element_types[i]) : nullptr;
                    if (shardContains(tuple[i], name, data, element_type_hint.get()))
                        retained_indices.push_back(i);
                }

                if (retained_indices.empty())
                    retained_indices.push_back(tuple.size() - 1);

                if (retained_indices.size() == tuple.size())
                    return;

                if (!have_element_types)
                {
                    Tuple new_tuple;
                    new_tuple.reserve(retained_indices.size());
                    for (size_t i : retained_indices)
                        new_tuple.push_back(tuple[i]);
                    arguments[1] = std::make_shared<ConstantNode>(std::move(new_tuple));
                }
                else
                {
                    /// Build the new constant from the retained subcolumns of the original typed column rather
                    /// than from `Field`s: a `Field` loses the active alternative of a `Variant` (a value stored
                    /// under `UUID2` in `Variant(UUID, UUID2)` would be reinserted as `UUID`) and the nested types
                    /// of a `Dynamic`, which would send a different value to the shard.
                    const auto & tuple_column = assert_cast<const ColumnTuple &>(constant->getColumn()->getDataColumn());
                    Columns new_element_columns;
                    DataTypes new_element_types;
                    new_element_columns.reserve(retained_indices.size());
                    new_element_types.reserve(retained_indices.size());
                    for (size_t i : retained_indices)
                    {
                        new_element_columns.push_back(tuple_column.getColumnPtr(i));
                        new_element_types.push_back(element_types[i]);
                    }
                    auto new_column = ColumnConst::create(ColumnTuple::create(std::move(new_element_columns)), 1);
                    arguments[1] = std::make_shared<ConstantNode>(
                        std::move(new_column), make_intrusive<DataTypeTuple>(std::move(new_element_types)));
                }
                rerunFunctionResolve(function_node, getContext());
            }
        }
    }

    OptimizeShardingKeyRewriteInVisitor::Data data;
    String sharded_table_alias;
};

void optimizeShardingKeyRewriteIn(
    QueryTreeNodePtr & node, OptimizeShardingKeyRewriteInVisitor::Data data, const String & sharded_table_alias, ContextPtr context)
{
    /// The alias is the only way to recognize the distributed table in the query for the shard, where
    /// it has been replaced by the remote table. Without it there is nothing to match safely.
    if (sharded_table_alias.empty())
        return;

    OptimizeShardingKeyRewriteIn visitor(std::move(data), sharded_table_alias, std::move(context));
    visitor.visit(node);
}

}

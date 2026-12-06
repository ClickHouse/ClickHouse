#include <Analyzer/IQueryTreeNode.h>
#include <Planner/CollectSets.h>
#include <Functions/FunctionsComparison.h>

#include <Storages/StorageSet.h>
#include <Storages/StorageProxy.h>
#if CLICKHOUSE_CLOUD
#include <Storages/StorageSharedSetJoin.h>
#endif

#include <Analyzer/ConstantNode.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/LambdaNode.h>
#include <DataTypes/DataTypeFunction.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/SetUtils.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Core/Settings.h>
#include <Interpreters/misc.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeVariant.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/Set.h>
#include <Planner/Planner.h>
#include <Interpreters/Context.h>
#include <Planner/PlannerContext.h>

#include <algorithm>
#include <unordered_set>


namespace DB
{
namespace Setting
{
    extern const SettingsBool transform_null_in;
    extern const SettingsBool validate_enum_literals_in_operators;
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/// Whether a `String` of the stored key faces a `FixedString(N, 'representation')` of the probe, at the same position of the nested
/// `Array`, `Tuple` and `Map` types. The stored text cannot match the other spellings of the same bytes.
bool storedStringFacesRepresentedFixedString(const DataTypePtr & probe_type, const DataTypePtr & stored_type)
{
    const DataTypePtr probe = removeLowCardinalityAndNullable(probe_type);
    const DataTypePtr stored = removeLowCardinalityAndNullable(stored_type);

    /// A `Variant` can hold such a value in any of its alternatives.
    if (const auto * probe_variant = typeid_cast<const DataTypeVariant *>(probe.get()))
        return std::ranges::any_of(
            probe_variant->getVariants(), [&](const DataTypePtr & alternative) { return storedStringFacesRepresentedFixedString(alternative, stored_type); });

    if (WhichDataType(stored).isString())
        return hasFixedStringWithTextRepresentation(*probe);

    const auto * probe_array = typeid_cast<const DataTypeArray *>(probe.get());
    const auto * stored_array = typeid_cast<const DataTypeArray *>(stored.get());
    if (probe_array && stored_array)
        return storedStringFacesRepresentedFixedString(probe_array->getNestedType(), stored_array->getNestedType());

    const auto * probe_tuple = typeid_cast<const DataTypeTuple *>(probe.get());
    const auto * stored_tuple = typeid_cast<const DataTypeTuple *>(stored.get());
    if (probe_tuple && stored_tuple && probe_tuple->getElements().size() == stored_tuple->getElements().size())
    {
        for (size_t i = 0; i < probe_tuple->getElements().size(); ++i)
            if (storedStringFacesRepresentedFixedString(probe_tuple->getElements()[i], stored_tuple->getElements()[i]))
                return true;
        return false;
    }

    const auto * probe_map = typeid_cast<const DataTypeMap *>(probe.get());
    const auto * stored_map = typeid_cast<const DataTypeMap *>(stored.get());
    if (probe_map && stored_map)
        return storedStringFacesRepresentedFixedString(probe_map->getKeyType(), stored_map->getKeyType())
            || storedStringFacesRepresentedFixedString(probe_map->getValueType(), stored_map->getValueType());

    return false;
}

/// The value `node` of the subquery, of type `stored_type`, read as `target` like a literal is: a `String` read as a `Variant` is the first alternative
/// that faces a represented `FixedString`, if its text is valid for it, also as an element of a `Tuple`. It gives one value, and no expansion.
QueryTreeNodePtr convertSubqueryElementLikeLiteral(
    const QueryTreeNodePtr & node, const DataTypePtr & stored_type, const DataTypePtr & target, const ContextPtr & query_context)
{
    if (target->equals(*removeLowCardinality(stored_type)))
        return node;

    const auto make_cast = [&](QueryTreeNodePtr value)
    {
        return createResolvedFunction(query_context, "accurateCast", {std::move(value), std::make_shared<ConstantNode>(target->getName(), std::make_shared<DataTypeString>())});
    };

    if (const auto * variant = typeid_cast<const DataTypeVariant *>(target.get());
        variant && isString(removeNullable(removeLowCardinality(stored_type))))
    {
        for (const auto & alternative : variant->getVariants())
        {
            if (!alternative->canBeInsideNullable() || !storedStringFacesRepresentedFixedString(alternative, stored_type))
                continue;
            QueryTreeNodePtr or_null = createResolvedFunction(
                query_context, "accurateCastOrNull",
                {node->clone(), std::make_shared<ConstantNode>(makeNullable(alternative)->getName(), std::make_shared<DataTypeString>())});
            QueryTreeNodePtr is_null = createResolvedFunction(query_context, "isNull", {or_null->clone()});
            return createResolvedFunction(query_context, "if", {std::move(is_null), make_cast(node->clone()), make_cast(std::move(or_null))});
        }
        return make_cast(node);
    }

    const auto * target_tuple = typeid_cast<const DataTypeTuple *>(target.get());
    const DataTypePtr stored_nested = removeLowCardinality(stored_type);
    const auto * stored_tuple = typeid_cast<const DataTypeTuple *>(stored_nested.get());
    if (target_tuple && stored_tuple && hasDynamicOrVariant(*target) && target_tuple->getElements().size() == stored_tuple->getElements().size())
    {
        QueryTreeNodes elements;
        for (size_t j = 0; j < stored_tuple->getElements().size(); ++j)
        {
            auto index_node = std::make_shared<ConstantNode>(static_cast<UInt64>(j + 1), std::make_shared<DataTypeUInt64>());
            QueryTreeNodePtr element = createResolvedFunction(query_context, "tupleElement", {node->clone(), std::move(index_node)});
            elements.push_back(convertSubqueryElementLikeLiteral(element, stored_tuple->getElements()[j], target_tuple->getElements()[j], query_context));
        }
        return make_cast(createResolvedFunction(query_context, "tuple", std::move(elements)));
    }

    return make_cast(node);
}

/// The value `node` of the subquery, of type `stored_type`, read as `target`. A `Variant` is expanded to the value read as each of its alternatives,
/// also as an element of a `Tuple`. `expansion_count` counts the expansions of the subquery, to give each of them its own expression.
QueryTreeNodePtr convertSubqueryValueToTarget(
    const QueryTreeNodePtr & node, const DataTypePtr & stored_type, const DataTypePtr & target, const ContextPtr & query_context, size_t & expansion_count)
{
    if (target->equals(*removeLowCardinality(stored_type)))
        return node;

    /// The values of the expansion are the rows of the `arrayJoin` of an array. Two expansions with the same expression would share one `arrayJoin`,
    /// and the set would miss the pairs of different alternatives. A slice of the length `values_count + expansion_count` is the whole array,
    /// and gives each expansion its own expression.
    const auto join_values = [&](QueryTreeNodes values)
    {
        const size_t values_count = values.size();
        QueryTreeNodePtr all_values = createResolvedFunction(query_context, "array", std::move(values));
        auto slice_start_node = std::make_shared<ConstantNode>(static_cast<UInt64>(1), std::make_shared<DataTypeUInt64>());
        auto slice_length_node = std::make_shared<ConstantNode>(static_cast<UInt64>(values_count + expansion_count), std::make_shared<DataTypeUInt64>());
        ++expansion_count;
        all_values = createResolvedFunction(query_context, "arraySlice", {std::move(all_values), std::move(slice_start_node), std::move(slice_length_node)});
        return createResolvedFunction(query_context, "arrayJoin", {std::move(all_values)});
    };

    if (const auto * variant = typeid_cast<const DataTypeVariant *>(target.get()))
    {
        /// A text that is valid for several alternatives of a `Variant` is read as one of them by the cast to the `Variant`, but the probe
        /// can hold another one: the text of a number is also the text of an identifier, and of any other number. So the set holds the text
        /// read as each alternative that it is valid for, and as the `Variant`, which throws if it is valid for none. A text that is not valid for
        /// an alternative gives the value of the `Variant`: a NULL would match the NULL of the probe if `transform_null_in` is set.
        const auto make_variant_node = [&](QueryTreeNodePtr value)
        {
            auto name_node = std::make_shared<ConstantNode>(target->getName(), std::make_shared<DataTypeString>());
            return createResolvedFunction(query_context, "accurateCast", {std::move(value), std::move(name_node)});
        };
        /// The type of a `Tuple`, an `Array` or a `Map` that holds a `String` cannot be cast to the `Variant` as a whole: it is cast to the
        /// alternatives that hold a represented `FixedString` in the same place, and these are the only ones that it can be cast to.
        const bool is_text = isString(removeNullable(removeLowCardinality(stored_type)));
        QueryTreeNodePtr as_variant;
        if (is_text)
            as_variant = make_variant_node(node->clone());

        QueryTreeNodes values;
        for (const auto & alternative : variant->getVariants())
        {
            if (!is_text && !storedStringFacesRepresentedFixedString(alternative, stored_type))
                continue;
            if (!alternative->canBeInsideNullable())
            {
                /// An `Array` or a `Map` cannot be read as a NULL if its text is not valid: it is cast to the alternative, which throws.
                if (!is_text)
                    values.push_back(make_variant_node(createResolvedFunction(
                        query_context, "accurateCast",
                        {node->clone(), std::make_shared<ConstantNode>(alternative->getName(), std::make_shared<DataTypeString>())})));
                continue;
            }
            auto alternative_name_node
                = std::make_shared<ConstantNode>(makeNullable(alternative)->getName(), std::make_shared<DataTypeString>());
            QueryTreeNodePtr as_alternative = make_variant_node(
                createResolvedFunction(query_context, "accurateCastOrNull", {node->clone(), std::move(alternative_name_node)}));
            QueryTreeNodePtr is_null = createResolvedFunction(query_context, "isNull", {as_alternative->clone()});
            QueryTreeNodePtr strict = as_variant
                ? as_variant->clone()
                : make_variant_node(createResolvedFunction(
                    query_context, "accurateCast",
                    {node->clone(), std::make_shared<ConstantNode>(alternative->getName(), std::make_shared<DataTypeString>())}));
            values.push_back(createResolvedFunction(query_context, "if", {std::move(is_null), std::move(strict), std::move(as_alternative)}));
        }
        if (as_variant)
            values.push_back(std::move(as_variant));
        return join_values(std::move(values));
    }

    /// An `Array` or a `Map` whose elements are a `Variant`, stored as a `String`s container: the elements are read as one alternative, like
    /// the `Variant` above, so the set holds the container read with each alternative for which every element is valid, and as the whole.
    const DataTypePtr stored_container = removeLowCardinality(stored_type);
    const auto * target_array = typeid_cast<const DataTypeArray *>(target.get());
    const auto * stored_array = typeid_cast<const DataTypeArray *>(stored_container.get());
    const auto * target_map = typeid_cast<const DataTypeMap *>(target.get());
    const auto * stored_map = typeid_cast<const DataTypeMap *>(stored_container.get());
    const auto * element_variant = target_array && stored_array ? typeid_cast<const DataTypeVariant *>(target_array->getNestedType().get())
        : target_map && stored_map                              ? typeid_cast<const DataTypeVariant *>(target_map->getValueType().get())
                                                                : nullptr;
    if (element_variant)
    {
        const auto strict_value = [&]
        {
            auto type_name_node = std::make_shared<ConstantNode>(target->getName(), std::make_shared<DataTypeString>());
            return createResolvedFunction(query_context, "accurateCast", {node->clone(), std::move(type_name_node)});
        };
        const DataTypePtr stored_element = target_array ? stored_array->getNestedType() : stored_map->getValueType();
        /// Only a `String` element is read as a text. The others are read by the whole cast.
        const bool is_text_element = isString(removeNullable(removeLowCardinality(stored_element)));
        QueryTreeNodes values;
        for (const auto & alternative : element_variant->getVariants())
        {
            if (!is_text_element || !alternative->canBeInsideNullable() || !storedStringFacesRepresentedFixedString(alternative, stored_element))
                continue;

            /// The elements read as the alternative, or as NULL when their text is not valid for it: the container itself cannot be a NULL.
            auto lambda_arguments = std::make_shared<LambdaArgumentsNode>(Names{"x"});
            lambda_arguments->resolve(DataTypes{stored_element});
            auto lambda_element = std::make_shared<ColumnNode>(NameAndTypePair{"x", stored_element}, lambda_arguments);
            QueryTreeNodePtr element_or_null = createResolvedFunction(
                query_context, "accurateCastOrNull",
                {std::move(lambda_element), std::make_shared<ConstantNode>(makeNullable(alternative)->getName(), std::make_shared<DataTypeString>())});
            auto lambda_type = std::make_shared<DataTypeFunction>(DataTypes{stored_element}, element_or_null->getResultType());
            auto lambda = std::make_shared<LambdaNode>(std::move(lambda_arguments), std::move(element_or_null), false, std::move(lambda_type));
            QueryTreeNodePtr stored_elements = target_array ? node->clone() : createResolvedFunction(query_context, "mapValues", {node->clone()});
            QueryTreeNodePtr or_null = createResolvedFunction(query_context, "arrayMap", {std::move(lambda), std::move(stored_elements)});

            auto null_node = std::make_shared<ConstantNode>(Field(), std::make_shared<DataTypeNullable>(std::make_shared<DataTypeNothing>()));
            QueryTreeNodePtr has_invalid = createResolvedFunction(query_context, "has", {or_null->clone(), std::move(null_node)});
            QueryTreeNodePtr as_container = std::move(or_null);
            if (target_map)
            {
                auto key_type_node = std::make_shared<ConstantNode>(DataTypeArray(target_map->getKeyType()).getName(), std::make_shared<DataTypeString>());
                QueryTreeNodePtr keys = createResolvedFunction(
                    query_context, "accurateCast", {createResolvedFunction(query_context, "mapKeys", {node->clone()}), std::move(key_type_node)});
                as_container = createResolvedFunction(query_context, "mapFromArrays", {std::move(keys), std::move(as_container)});
            }
            QueryTreeNodePtr as_target = createResolvedFunction(
                query_context, "accurateCast", {std::move(as_container), std::make_shared<ConstantNode>(target->getName(), std::make_shared<DataTypeString>())});
            values.push_back(createResolvedFunction(query_context, "if", {std::move(has_invalid), strict_value(), std::move(as_target)}));
        }
        values.push_back(strict_value());
        return join_values(std::move(values));
    }

    /// An `Array` of elements that hold a `Variant` deeper, such as a `Tuple`: each element is read like a literal, with one value.
    if (target_array && stored_array && !element_variant && hasDynamicOrVariant(*target_array->getNestedType()))
    {
        auto lambda_arguments = std::make_shared<LambdaArgumentsNode>(Names{"x"});
        lambda_arguments->resolve(DataTypes{stored_array->getNestedType()});
        auto lambda_element = std::make_shared<ColumnNode>(NameAndTypePair{"x", stored_array->getNestedType()}, lambda_arguments);
        QueryTreeNodePtr body = convertSubqueryElementLikeLiteral(lambda_element, stored_array->getNestedType(), target_array->getNestedType(), query_context);
        auto lambda_type = std::make_shared<DataTypeFunction>(DataTypes{stored_array->getNestedType()}, body->getResultType());
        auto lambda = std::make_shared<LambdaNode>(std::move(lambda_arguments), std::move(body), false, std::move(lambda_type));
        return createResolvedFunction(query_context, "arrayMap", {std::move(lambda), node->clone()});
    }

    /// A `Tuple` with a `Variant` in an element: each element is read in its own way, and the tuple is rebuilt.
    const auto * target_tuple = typeid_cast<const DataTypeTuple *>(target.get());
    const DataTypePtr stored_nested = removeLowCardinality(stored_type);
    const auto * stored_tuple = typeid_cast<const DataTypeTuple *>(stored_nested.get());
    if (target_tuple && stored_tuple && hasDynamicOrVariant(*target) && target_tuple->getElements().size() == stored_tuple->getElements().size())
    {
        QueryTreeNodes elements;
        for (size_t j = 0; j < stored_tuple->getElements().size(); ++j)
        {
            auto index_node = std::make_shared<ConstantNode>(static_cast<UInt64>(j + 1), std::make_shared<DataTypeUInt64>());
            QueryTreeNodePtr element = createResolvedFunction(query_context, "tupleElement", {node->clone(), std::move(index_node)});
            elements.push_back(convertSubqueryValueToTarget(element, stored_tuple->getElements()[j], target_tuple->getElements()[j], query_context, expansion_count));
        }
        QueryTreeNodePtr rebuilt = createResolvedFunction(query_context, "tuple", std::move(elements));
        auto rebuilt_type_node = std::make_shared<ConstantNode>(target->getName(), std::make_shared<DataTypeString>());
        return createResolvedFunction(query_context, "accurateCast", {std::move(rebuilt), std::move(rebuilt_type_node)});
    }

    auto type_name_node = std::make_shared<ConstantNode>(target->getName(), std::make_shared<DataTypeString>());
    return createResolvedFunction(query_context, "accurateCast", {node, std::move(type_name_node)});
}

/// A `String` of a subquery that faces a `FixedString(N, 'representation')` on the left of `IN`, also nested in an `Array`, a `Tuple` or a
/// `Map`, is parsed as the text representation, like a literal is. Otherwise the set would hold the texts, and the left side would be
/// converted to its canonical text, which does not match the other spellings of the same bytes (`'ABCD'` and `'abcd'` in Hex).
/// So parse the column in the subquery: the set holds the bytes. The conversion throws on a text that is not valid, and keeps the NULLs
/// of the column: a plain `CAST` to `Nullable` would turn an invalid text into a NULL that the column does not hold.
QueryTreeNodePtr parseStringsOfSubqueryAsRepresentedFixedString(
    const DataTypePtr & lhs_type, const QueryTreeNodePtr & subquery, const ContextPtr & query_context)
{
    const auto table_expression = std::dynamic_pointer_cast<ITableExpressionNode>(subquery);
    if (!table_expression)
        return subquery;

    NamesAndTypes columns;
    if (const auto * query_node = subquery->as<QueryNode>())
        columns = query_node->getProjectionColumns();
    else if (const auto * union_node = subquery->as<UnionNode>())
        columns = union_node->computeProjectionColumns();
    else
        return subquery;

    /// `(x, 1) IN (SELECT 'a', 1)` has a column for each element of the tuple, and `(x, 1) IN (SELECT ('a', 1))` has one column of type tuple.
    DataTypes lhs_types = {lhs_type};
    if (const auto * lhs_tuple = typeid_cast<const DataTypeTuple *>(lhs_type.get());
        lhs_tuple && lhs_tuple->getElements().size() > 1 && lhs_tuple->getElements().size() == columns.size())
        lhs_types = lhs_tuple->getElements();
    if (columns.size() != lhs_types.size())
        return subquery;

    bool changed = false;
    size_t expansion_count = 0;
    QueryTreeNodes projection_nodes;
    NamesAndTypes projection_columns;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        QueryTreeNodePtr node = std::make_shared<ColumnNode>(columns[i], table_expression);
        NameAndTypePair projection_column = columns[i];

        DataTypePtr target = adaptStringToRepresentedFixedString(removeLowCardinality(columns[i].type), removeLowCardinality(lhs_types[i]));
        /// A `Variant` probe whose alternative holds the `String` of the subquery in a `Tuple`, an `Array` or a `Map`: the subquery is read as the `Variant` too.
        if (target->equals(*removeLowCardinality(columns[i].type)) && typeid_cast<const DataTypeVariant *>(removeLowCardinality(lhs_types[i]).get())
            && storedStringFacesRepresentedFixedString(lhs_types[i], columns[i].type))
            target = removeLowCardinality(lhs_types[i]);
        if (!target->equals(*removeLowCardinality(columns[i].type)))
        {
            node = convertSubqueryValueToTarget(node, columns[i].type, target, query_context, expansion_count);
            projection_column.type = target;
            changed = true;
        }
        projection_nodes.push_back(std::move(node));
        projection_columns.push_back(std::move(projection_column));
    }
    if (!changed)
        return subquery;

    auto context_copy = Context::createCopy(query_context);
    updateContextForSubqueryExecution(context_copy);
    auto wrapper = std::make_shared<QueryNode>(std::move(context_copy));
    wrapper->getProjection().getNodes() = std::move(projection_nodes);
    wrapper->resolveProjectionColumns(projection_columns);
    wrapper->getJoinTreeNode() = table_expression;
    wrapper->setIsSubquery(true);
    return wrapper;
}

class CollectSetsVisitor : public InDepthQueryTreeVisitorWithContext<CollectSetsVisitor>
{
public:
    CollectSetsVisitor(PlannerContext & planner_context_, std::vector<QueryTreeNodePtr> & pending_source_expressions_)
        : InDepthQueryTreeVisitorWithContext(planner_context_.getQueryContext())
        , planner_context(planner_context_)
        , pending_source_expressions(pending_source_expressions_)
    {}

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * constant_node = node->as<ConstantNode>())
            /// Collect sets from source expression as well.
            /// Most likely we will not build them, but those sets could be requested during analysis.
            /// A source expression is not a query tree child, and a chain of them can be arbitrarily
            /// long, so it is queued for a separate visit rather than descended into from here.
            if (constant_node->hasSourceExpression())
                pending_source_expressions.push_back(constant_node->getSourceExpression());

        auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return;

        const auto & function_name = function_node->getFunctionName();
        if (!isNameOfInFunction(function_name) || function_name.ends_with("IgnoreSet"))
            return;

        if (function_node->getArguments().getNodes().size() < 2)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function '{}' is expected to have at least 2 arguments, got {}",
                function_node->getFunctionName(),
                function_node->getArguments().getNodes().size());

        auto in_first_argument = function_node->getArguments().getNodes().at(0);
        auto in_second_argument = function_node->getArguments().getNodes().at(1);
        auto in_second_argument_node_type = in_second_argument->getNodeType();

        const auto & settings = planner_context.getQueryContext()->getSettingsRef();
        auto & sets = planner_context.getPreparedSets();

        /// Tables and table functions are replaced with subquery at Analysis stage, except special Set table.
        auto * second_argument_table = in_second_argument->as<TableNode>();
        StorageSet * storage_set = second_argument_table != nullptr ? castStorage<StorageSet>(second_argument_table->getStorage(), DeferredTable::Load).get() : nullptr;

        if (storage_set)
        {
            storage_set->checkNoRowPolicy(planner_context.getQueryContext());

            /// The `Set` table holds the `String` values as they are, not the bytes of a `FixedString(N, 'representation')`. The same bytes
            /// have several spellings, so the lookup by the canonical text would miss them: do not compare silently.
            {
                const auto lhs_type = getInProbeType(in_first_argument);
                const auto & set_types = storage_set->getSet()->getDataTypes();
                DataTypes lhs_types = {lhs_type};
                if (const auto * lhs_tuple = typeid_cast<const DataTypeTuple *>(lhs_type.get());
                    lhs_tuple && lhs_tuple->getElements().size() > 1 && lhs_tuple->getElements().size() == set_types.size())
                    lhs_types = lhs_tuple->getElements();
                for (size_t i = 0; i < lhs_types.size() && i < set_types.size(); ++i)
                    if (storedStringFacesRepresentedFixedString(lhs_types[i], set_types[i]))
                        throw Exception(
                            ErrorCodes::UNSUPPORTED_METHOD,
                            "Function '{}' cannot compare {} with the column of type {} of the Set table {}: create the table with the type {}",
                            function_node->getFunctionName(),
                            lhs_types[i]->getName(),
                            set_types[i]->getName(),
                            second_argument_table->getStorageID().getNameForLogs(),
                            lhs_types[i]->getName());
            }

            /// Handle storage_set as ready set.
            auto set_key = in_second_argument->getTreeHash({.ignore_cte = true});
            if (sets.findStorage(set_key))
                return;
            auto ast = in_second_argument->toAST();
            sets.addFromStorage(set_key, std::move(ast), storage_set->getSet(), second_argument_table->getStorageID());
        }
        else if (const auto * constant_node = in_second_argument->as<ConstantNode>())
        {
            const GetSetElementParams params{
                .transform_null_in = settings[Setting::transform_null_in],
                .forbid_unknown_enum_values = settings[Setting::validate_enum_literals_in_operators],
            };

            std::optional<ColumnsWithTypeAndName> set_from_values;
            if (const auto deferred_field = constant_node->tryGetDeferredField())
                set_from_values = tryGetSetElementsForTupleOfPlainValues(
                    in_first_argument->getResultType(), deferred_field->safeGet<Tuple>(), params);

            auto set = set_from_values
                ? std::move(*set_from_values)
                : getSetElementsForConstantValue(
                      in_first_argument->getResultType(), constant_node->getColumn(), constant_node->getResultType(), params);

            if (set.empty())
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Function '{}' second argument evaluated to Block with no columns",
                    function_node->getFunctionName());

            DataTypes set_element_types;
            set_element_types.reserve(set.size());
            /// Get the `set_element_types` from `set` instead of `in_first_argument` because
            /// inside `getSetElementsForConstantValue`, we already do necessary transformation including
            /// getting `dictionaryType` from `DataTypeLowCardinality`. Therefore, we can skip some steps here if
            /// we directly use `set` to get the `set_element_types`.
            for (const auto & elem : set)
                set_element_types.push_back(elem.type);

            set_element_types = Set::getElementTypes(std::move(set_element_types), settings[Setting::transform_null_in]);
            auto set_key = in_second_argument->getTreeHash({.ignore_cte = true});

            if (sets.findTuple(set_key, set_element_types))
                return;

            auto ast = in_second_argument->toAST();
#if CLICKHOUSE_CLOUD
            if (storage_set->getName() == "SharedSet")
                sets.addFromStorage(set_key, std::move(ast), static_cast<StorageSharedSet *>(storage_set)->getSet(planner_context.getQueryContext()), second_argument_table->getStorageID());
            else
#endif
            sets.addFromTuple(set_key, std::move(ast), std::move(set), settings);
        }
        else if (in_second_argument_node_type == QueryTreeNodeType::QUERY ||
            in_second_argument_node_type == QueryTreeNodeType::UNION ||
            in_second_argument_node_type == QueryTreeNodeType::TABLE)
        {
            /// The set holds the values converted to the type of the left side, so the key tells the conversion from the other uses of the subquery.
            auto source = prepareSubquerySetSource(in_first_argument, in_second_argument, planner_context.getQueryContext());
            auto set_key = source.key;
            const bool external_table_expected = isNameOfGlobalInFunction(function_node->getFunctionName());

            if (auto subquery_set = sets.findSubquery(set_key))
            {
                if (external_table_expected)
                    subquery_set->markExternalTableExpected();
                return;
            }

            auto ast = in_second_argument->toAST({ .set_subquery_cte_name = false });
            auto subquery_to_execute = std::move(source.query);
            auto subquery_set = sets.addFromSubquery(set_key, std::move(ast), std::move(subquery_to_execute), settings);
            if (external_table_expected)
                subquery_set->markExternalTableExpected();
        }
        else
        {
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Function '{}' is supported only if second argument is constant or table expression",
                function_node->getFunctionName());
        }
    }

    static bool needChildVisit(QueryTreeNodePtr &, QueryTreeNodePtr & child_node)
    {
        auto child_node_type = child_node->getNodeType();
        return !(child_node_type == QueryTreeNodeType::QUERY || child_node_type == QueryTreeNodeType::UNION);
    }

private:
    PlannerContext & planner_context;
    std::vector<QueryTreeNodePtr> & pending_source_expressions;
};

}

DataTypePtr getInProbeType(const QueryTreeNodePtr & in_first_argument)
{
    DataTypePtr type = in_first_argument->getResultType();
    if (const auto * constant = in_first_argument->as<ConstantNode>(); constant && hasDynamicOrVariant(*type))
        return getActiveValueType(*constant->getColumn(), 0, type);
    return type;
}

SubquerySetSource prepareSubquerySetSource(
    const QueryTreeNodePtr & in_first_argument, const QueryTreeNodePtr & in_second_argument, const ContextPtr & query_context)
{
    const DataTypePtr lhs_type = getInProbeType(in_first_argument);
    QueryTreeNodePtr query = in_second_argument;
    if (const auto table_node = std::dynamic_pointer_cast<TableNode>(in_second_argument))
        query = buildSubqueryToReadColumnsFromTableExpression(table_node, query_context);

    QueryTreeNodePtr converted = parseStringsOfSubqueryAsRepresentedFixedString(lhs_type, query, query_context);
    const bool is_converted = converted != query;
    /// Computed before the node is moved.
    const IQueryTreeNode::Hash key
        = is_converted ? converted->getTreeHash({.ignore_cte = true}) : in_second_argument->getTreeHash({.ignore_cte = true});
    return {std::move(converted), key};
}

void collectSets(const QueryTreeNodePtr & node, PlannerContext & planner_context)
{
    std::vector<QueryTreeNodePtr> pending_source_expressions{node};
    /// Every link of a `DEFAULT` chain is reachable from each link above it, so without this the
    /// worklist would visit link `i` once per link above it: `2 * N^2` root visits for a chain of N
    /// columns, against `4 * N` with it. Skipping a repeat visit changes nothing, because every set
    /// registration in `enterImpl` is already guarded by `findTuple`, `findStorage` or `findSubquery`.
    std::unordered_set<QueryTreeNodePtr> visited_source_expressions;

    while (!pending_source_expressions.empty())
    {
        auto node_to_visit = pending_source_expressions.back();
        pending_source_expressions.pop_back();

        if (!visited_source_expressions.insert(node_to_visit).second)
            continue;

        /// Each pending node is visited as a root: needChildVisit refuses QUERY and UNION
        /// children, so a source expression that is itself a query must start its own visit.
        CollectSetsVisitor visitor(planner_context, pending_source_expressions);
        visitor.visit(node_to_visit);
    }
}

}

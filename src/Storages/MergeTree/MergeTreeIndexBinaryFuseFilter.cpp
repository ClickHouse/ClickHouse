#include <Storages/MergeTree/MergeTreeIndexBinaryFuseFilter.h>

#include <cmath>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/FieldAccurateComparison.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/BloomFilter.h>
#include <Interpreters/Context.h>
#include <Interpreters/BloomFilterHash.h>
#include <Interpreters/BinaryFuseFilter.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/misc.h>
#include <Storages/IndicesDescription.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndexBloomFilter.h>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/RPNBuilder.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool validate_enum_literals_in_operators;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_QUERY;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
}

MergeTreeIndexGranuleBinaryFuseFilter::MergeTreeIndexGranuleBinaryFuseFilter(double /* false_positive_rate */, size_t f_bits_, size_t index_columns_)
    : f_bits(f_bits_), binary_fuse_filters(index_columns_)
{
    total_rows = 0;
    for (size_t column = 0; column < index_columns_; ++column)
        binary_fuse_filters[column] = std::make_shared<BinaryFuseFilter>(BinaryFuseFilter::empty(f_bits));
}

MergeTreeIndexGranuleBinaryFuseFilter::MergeTreeIndexGranuleBinaryFuseFilter(
    double false_positive_rate_, size_t f_bits_, const std::vector<HashSet<UInt64>> & column_hashes_)
    : f_bits(f_bits_), binary_fuse_filters(column_hashes_.size())
{
    if (column_hashes_.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Granule index hash sets are empty.");

    size_t max_distinct = 0;
    for (const auto & column_hash : column_hashes_)
        max_distinct = std::max(max_distinct, column_hash.size());

    total_rows = max_distinct;

    for (size_t column = 0; column < column_hashes_.size(); ++column)
        binary_fuse_filters[column] = std::make_shared<BinaryFuseFilter>(BinaryFuseFilter::buildFromHashes(column_hashes_[column], false_positive_rate_));
}

bool MergeTreeIndexGranuleBinaryFuseFilter::empty() const
{
    return !total_rows;
}

size_t MergeTreeIndexGranuleBinaryFuseFilter::memoryUsageBytes() const
{
    size_t sum = 0;
    for (const auto & filter : binary_fuse_filters)
        sum += filter->memoryUsageBytes();
    return sum;
}

void MergeTreeIndexGranuleBinaryFuseFilter::deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version)
{
    if (version != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);

    UInt64 total_rows_u64 = 0;
    readVarUInt(total_rows_u64, istr);
    total_rows = static_cast<size_t>(total_rows_u64);

    for (auto & filter : binary_fuse_filters)
    {
        filter = std::make_shared<BinaryFuseFilter>(BinaryFuseFilter::empty(f_bits));
        filter->deserializeBinary(istr, version);
    }
}

void MergeTreeIndexGranuleBinaryFuseFilter::serializeBinary(WriteBuffer & ostr) const
{
    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to write empty binary fuse filter index.");

    writeVarUInt(static_cast<UInt64>(total_rows), ostr);

    for (const auto & filter : binary_fuse_filters)
        filter->serializeBinary(ostr);
}

namespace
{

ColumnWithTypeAndName getPreparedSetInfo(const ConstSetPtr & prepared_set)
{
    if (prepared_set->getDataTypes().size() == 1)
        return {prepared_set->getSetElements()[0], prepared_set->getElementsTypes()[0], "dummy"};

    Columns set_elements;
    for (auto & set_element : prepared_set->getSetElements())

        set_elements.emplace_back(set_element->convertToFullColumnIfConst());

    return {ColumnTuple::create(set_elements), make_intrusive<DataTypeTuple>(prepared_set->getElementsTypes()), "dummy"};
}

/// The value that a missing map key or an absent JSON path produces. `arrayElement` and JSON subcolumns
/// fill it with `IColumn::insertDefault`, which is not always the same as `IDataType::getDefault`:
/// for `Date32` the former is `1970-01-01`, while the latter is `1900-01-01`.
ColumnPtr createMissingValueColumn(const DataTypePtr & type)
{
    auto column = type->createColumn();
    column->insertDefault();
    return column;
}

Field getMissingValueField(const DataTypePtr & type)
{
    return (*createMissingValueColumn(type))[0];
}

/// Whether the value of a missing map key or an absent JSON path of type `type` may be in the set.
/// A set over several key columns (`x IN ((1, 2))` where `x` is a tuple) is not probed with a single column,
/// so it is conservatively treated as containing the value.
bool setMayContainMissingValue(const ConstSetPtr & prepared_set, const ColumnPtr & missing_value, const DataTypePtr & type)
{
    if (prepared_set->getDataTypes().size() != 1)
        return true;

    auto result = prepared_set->execute({ColumnWithTypeAndName{missing_value, type, ""}}, false /*negative*/);
    return assert_cast<const ColumnUInt8 &>(*result).getData()[0];
}

bool setMayContainMissingValue(const ConstSetPtr & prepared_set, const DataTypePtr & type)
{
    return setMayContainMissingValue(prepared_set, createMissingValueColumn(type), type);
}

/// SQL equality treats `0.0` and `-0.0` as the same value, but `BloomFilterHash` hashes the bit pattern of
/// a float, so the two zeros hash apart. Probe the hash of the other zero as well, otherwise a granule that
/// holds one zero is pruned for a predicate on the other one. This covers the hashes of both the stored and
/// the queried values. A value of another type that hashes the same as a zero only loses pruning.
bool binaryFuseFilterMayContain(const BinaryFuseFilter & binary_fuse_filter, UInt64 hash)
{
    static const UInt64 positive_zero_hash = DefaultHash64<Float64>(0.0);
    static const UInt64 negative_zero_hash = DefaultHash64<Float64>(-0.0);

    if (binary_fuse_filter.contains(hash))
        return true;
    if (hash == positive_zero_hash)
        return binary_fuse_filter.contains(negative_zero_hash);
    if (hash == negative_zero_hash)
        return binary_fuse_filter.contains(positive_zero_hash);
    return false;
}

bool maybeTrueOnBinaryFuseFilter(const IColumn * hash_column, const BinaryFuseFilterPtr & binary_fuse_filter, bool match_all)
{
    const auto * const_column = typeid_cast<const ColumnConst *>(hash_column);
    const auto * non_const_column = typeid_cast<const ColumnUInt64 *>(hash_column);

    if (!const_column && !non_const_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Hash column must be Const or UInt64.");

    if (const_column)
        return binaryFuseFilterMayContain(*binary_fuse_filter, const_column->getValue<UInt64>());

    ColumnUInt64::ContainerView hashes = non_const_column->getData();

    if (match_all)
    {
        return std::all_of(hashes.begin(), hashes.end(), [&](UInt64 hash_row) { return binaryFuseFilterMayContain(*binary_fuse_filter, hash_row); });
    }

    return std::any_of(hashes.begin(), hashes.end(), [&](UInt64 hash_row) { return binaryFuseFilterMayContain(*binary_fuse_filter, hash_row); });
}

/// Information about a Map column's presence in the binary fuse filter index.
/// Used to unify handling of both `arrayElement(map, key)` function calls
/// and `map.key_<serialized_key>` subcolumn references produced by `FunctionToSubcolumnsPass`.
struct MapIndexInfo
{
    size_t keys_index_position = 0;
    size_t values_index_position = 0;
    bool has_keys_index = false;
    bool has_values_index = false;
    Field key_field;
};

/// Try to resolve a Map column against the binary fuse filter index header by the map column name
/// and the key as a Field. `map_key_type` is the key type of the map column, when it is known
/// independently of the index header. Returns std::nullopt if neither `mapKeys(<col>)` nor
/// `mapValues(<col>)` is present in the index, or if the key is not representable in the key type.
std::optional<MapIndexInfo> tryResolveMapIndexInfo(
    const String & map_column_name,
    const Field & key_field,
    const DataTypePtr & map_key_type,
    const Block & header,
    const ActionsDAG::NodeRawConstPtrs & index_nodes,
    const ActionsDAG::Node * map_node)
{
    auto keys_position = findMapIndexPosition(header, index_nodes, "mapKeys", map_column_name, map_node);
    auto values_position = findMapIndexPosition(header, index_nodes, "mapValues", map_column_name, map_node);

    if (!keys_position && !values_position)
        return std::nullopt;

    MapIndexInfo info;
    info.key_field = key_field;

    /// The key is hashed as a value of the key type of the map, while the constant in the query can have
    /// a different type: e.g. a map with `Enum` keys is indexed by the name of the enum value, which is a
    /// `String`. Convert the key to the key type; if it is not representable in that type, decline the
    /// whole predicate: the key cannot be present in the map, but the index cannot be used to prove it
    /// either, because `arrayElement` returns the default value for a missing key, and for an `Enum` key
    /// it throws `UNKNOWN_ELEMENT_OF_ENUM` instead. Probing the `mapValues` index alone would be unsound
    /// as well: it could prune the granules before `arrayElement` runs and silently replace that
    /// exception by an empty result. This is why the check is not done only when `mapKeys` is indexed.
    DataTypePtr key_type = map_key_type;
    if (keys_position)
    {
        const auto & index_type = header.getByPosition(*keys_position).type;
        key_type = assert_cast<const DataTypeArray &>(*index_type).getNestedType();
    }

    if (key_type)
    {
        Field converted_key_field = tryConvertFieldToType(key_field, *key_type, nullptr, {}, /* strict */ true);

        if (converted_key_field.isNull())
            return std::nullopt;

        info.key_field = converted_key_field;
    }

    if (keys_position)
    {
        info.has_keys_index = true;
        info.keys_index_position = *keys_position;
    }
    if (values_position)
    {
        info.has_values_index = true;
        info.values_index_position = *values_position;
    }

    return info;
}

/// Try to parse a Map subcolumn reference like `map.key_<serialized_key>` and resolve it
/// against the binary fuse filter index header. The subcolumn name format is produced by
/// `FunctionToSubcolumnsPass`.
std::optional<MapIndexInfo> tryParseMapSubcolumn(
    const String & column_name,
    const Block & header,
    const ActionsDAG::NodeRawConstPtrs & index_nodes,
    const IsShadowingColumn & is_shadowing_column)
{
    auto parsed = tryParseMapSubcolumnName(column_name, is_shadowing_column);
    if (!parsed)
        return std::nullopt;

    auto & [map_column_name, serialized_key] = *parsed;

    auto keys_position = findMapIndexPosition(header, index_nodes, "mapKeys", map_column_name, nullptr);
    if (!keys_position)
        return tryResolveMapIndexInfo(map_column_name, {}, nullptr, header, index_nodes, nullptr);

    /// Deserialize the key from its text representation using the key type from the index header.
    const DataTypePtr & index_type = header.getByPosition(*keys_position).type;
    const auto & array_type = assert_cast<const DataTypeArray &>(*index_type);
    const auto & key_type = array_type.getNestedType();

    auto key_column = key_type->createColumn();
    ReadBufferFromString buf(serialized_key);
    key_type->getDefaultSerialization()->deserializeWholeText(*key_column, buf, FormatSettings());

    Field key_field;
    key_column->get(0, key_field);

    return tryResolveMapIndexInfo(map_column_name, key_field, key_type, header, index_nodes, nullptr);
}

/// Try to resolve a `MapIndexInfo` from a key node that is either an `arrayElement(map, key)`
/// function call or a `map.key_<serialized_key>` subcolumn reference.
std::optional<MapIndexInfo> tryResolveMapInfoFromNode(
    const RPNBuilderTreeNode & key_node,
    const Block & header,
    const ActionsDAG::NodeRawConstPtrs & index_nodes,
    const IsShadowingColumn & is_shadowing_column)
{
    if (key_node.isFunction())
    {
        auto key_node_function = key_node.toFunctionNode();
        if (key_node_function.getFunctionName() == "arrayElement")
        {
            auto first_argument = key_node_function.getArgumentAt(0);
            auto second_argument = key_node_function.getArgumentAt(1);

            Field constant_value;
            DataTypePtr constant_type;
            if (!second_argument.tryGetConstant(constant_value, constant_type))
                return std::nullopt;

            /// The key type of the map is needed even when only `mapValues` is indexed, to tell a key that
            /// cannot be represented in it, see `tryResolveMapIndexInfo`.
            DataTypePtr map_key_type;
            if (const auto * dag_node = first_argument.getDAGNode())
                if (const auto * map_type = typeid_cast<const DataTypeMap *>(removeNullable(dag_node->result_type).get()))
                    map_key_type = map_type->getKeyType();

            return tryResolveMapIndexInfo(
                first_argument.getColumnName(), constant_value, map_key_type, header, index_nodes, first_argument.getDAGNode());
        }
    }

    return tryParseMapSubcolumn(key_node.getColumnName(), header, index_nodes, is_shadowing_column);
}

}

MergeTreeIndexConditionBinaryFuseFilter::MergeTreeIndexConditionBinaryFuseFilter(
    const ActionsDAG::Node * predicate,
    ContextPtr context_,
    const Block & header_,
    IsShadowingColumn is_column_shadowing_map_subcolumn_,
    JSONIndexArgumentTypes json_argument_types_,
    IsShadowingJSONSubcolumn is_shadowing_json_subcolumn_,
    ActionsDAG::NodeRawConstPtrs index_nodes_)
    : WithContext(context_)
    , header(header_)
    , is_column_shadowing_map_subcolumn(std::move(is_column_shadowing_map_subcolumn_))
    , json_argument_types(std::move(json_argument_types_))
    , is_shadowing_json_subcolumn(std::move(is_shadowing_json_subcolumn_))
    , index_nodes(std::move(index_nodes_))
    , json_index_columns(collectJSONIndexColumns(header, index_nodes))
    , validate_enum_literals_in_operators(context_->getSettingsRef()[Setting::validate_enum_literals_in_operators])
{
    if (!predicate)
    {
        rpn.push_back(RPNElement::FUNCTION_UNKNOWN);
        return;
    }

    RPNBuilder<RPNElement> builder(
        predicate,
        context_,
        [&](const RPNBuilderTreeNode & node, RPNElement & out) { return extractAtomFromTree(node, out); });
    rpn = std::move(builder).extractRPN();
}

bool MergeTreeIndexConditionBinaryFuseFilter::alwaysUnknownOrTrue() const
{
    return rpnEvaluatesAlwaysUnknownOrTrue(
        rpn,
        {RPNElement::FUNCTION_EQUALS,
         RPNElement::FUNCTION_HAS,
         RPNElement::FUNCTION_HAS_ANY,
         RPNElement::FUNCTION_HAS_ALL,
         RPNElement::FUNCTION_IN});
}

bool MergeTreeIndexConditionBinaryFuseFilter::mayBeTrueOnGranule(const MergeTreeIndexGranuleBinaryFuseFilter * granule, const UpdatePartialDisjunctionResultFn & update_partial_result_disjunction_fn) const
{
    std::vector<BoolMask> rpn_stack;
    const auto & filters = granule->getFilters();

    size_t element_idx = 0;
    for (const auto & element : rpn)
    {
        switch (element.function)
        {
            case RPNElement::FUNCTION_UNKNOWN:
                rpn_stack.emplace_back(true, true);
                break;
            case RPNElement::FUNCTION_IN:
            case RPNElement::FUNCTION_EQUALS:
            case RPNElement::FUNCTION_HAS:
            case RPNElement::FUNCTION_HAS_ANY:
            case RPNElement::FUNCTION_HAS_ALL:
            {
                bool match_rows = true;
                bool match_all = element.function == RPNElement::FUNCTION_HAS_ALL;
                const auto & predicate = element.predicate;
                for (size_t index = 0; match_rows && index < predicate.size(); ++index)
                {
                    const auto & query_index_hash = predicate[index];
                    const auto & filter = filters[query_index_hash.first];
                    const ColumnPtr & hash_column = query_index_hash.second;

                    match_rows = maybeTrueOnBinaryFuseFilter(&*hash_column, filter, match_all);
                }

                rpn_stack.emplace_back(match_rows, true);
                break;
            }
            case RPNElement::FUNCTION_NOT:
                rpn_stack.back() = !rpn_stack.back();
                break;
            case RPNElement::FUNCTION_OR:
            {
                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();
                rpn_stack.back() = arg1 | arg2;
                break;
            }
            case RPNElement::FUNCTION_AND:
            {
                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();
                rpn_stack.back() = arg1 & arg2;
                break;
            }
            case RPNElement::ALWAYS_TRUE:
                rpn_stack.emplace_back(true, false);
                break;
            case RPNElement::ALWAYS_FALSE:
                rpn_stack.emplace_back(false, true);
                break;
            /// No `default:` to make the compiler warn if not all enum values are handled.
        }

        if (update_partial_result_disjunction_fn)
        {
            update_partial_result_disjunction_fn(element_idx, rpn_stack.back().can_be_true, element.function == RPNElement::FUNCTION_UNKNOWN);
            ++element_idx;
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in MergeTreeIndexConditionBinaryFuseFilter::mayBeTrueOnGranule");

    return rpn_stack[0].can_be_true;
}

bool MergeTreeIndexConditionBinaryFuseFilter::extractAtomFromTree(const RPNBuilderTreeNode & node, RPNElement & out)
{
    {
        Field const_value;
        DataTypePtr const_type;

        if (node.tryGetConstant(const_value, const_type))
        {
            if (const_value.getType() == Field::Types::UInt64)
            {
                out.function = const_value.safeGet<UInt64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }

            if (const_value.getType() == Field::Types::Int64)
            {
                out.function = const_value.safeGet<Int64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }

            if (const_value.getType() == Field::Types::Float64)
            {
                out.function = const_value.safeGet<Float64>() != 0.0 ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }
        }
    }

    return traverseFunction(node, out, nullptr /*parent*/);
}

namespace
{

/// Hash the JSON path string and append a predicate entry for binary fuse filter index.
void fillJSONPathBinaryFusePredicate(
    const JSONSubcolumnIndexInfo & json_info,
    const Block & header,
    MergeTreeIndexConditionBinaryFuseFilter::RPNElement & out)
{
    const DataTypePtr & index_type = header.getByPosition(json_info.header_position).type;
    const auto actual_type = BloomFilter::getPrimitiveType(index_type);
    Field path_field(json_info.path);
    out.predicate.emplace_back(std::make_pair(
        json_info.header_position,
        BloomFilterHash::hashWithField(actual_type.get(), path_field)));
}

}

bool MergeTreeIndexConditionBinaryFuseFilter::traverseFunction(const RPNBuilderTreeNode & node, RPNElement & out, const RPNBuilderTreeNode * parent)
{
    if (!node.isFunction())
        return false;

    const auto function = node.toFunctionNode();
    auto arguments_size = function.getArgumentsSize();
    auto function_name = function.getFunctionName();

    if (parent == nullptr)
    {
        /// Recurse a little bit for indexOf().
        for (size_t i = 0; i < arguments_size; ++i)
        {
            auto argument = function.getArgumentAt(i);
            if (traverseFunction(argument, out, &node))
                return true;
        }
    }

    /// Handle isNotNull for JSON subcolumns: isNotNull(json.some.path)
    /// When a JSON path is absent, the value is NULL (for Dynamic/Nullable types),
    /// so isNotNull(NULL) = false — always safe to skip granules where path is absent.
    /// Only for a bare atom: nested forms like isNotNull(json.a) = 0 must not use this fast path.
    if (parent == nullptr && function_name == "isNotNull" && arguments_size == 1)
    {
        auto arg = function.getArgumentAt(0);
        if (auto json_info = tryMatchNodeToJSONIndex(arg, json_index_columns, "JSONAllPaths", json_argument_types, is_shadowing_json_subcolumn))
        {
            /// Granules where the path is absent can be skipped only if the argument is `NULL` there. It is not
            /// for a non-nullable type, where `isNotNull` is always true, nor for a `CAST` of a non-nullable
            /// subcolumn to a nullable type, e.g. `CAST(j.x.:Array(Int64), 'Nullable(String)')` gives `'[]'`.
            auto missing_value = tryGetJSONPathMissingValue(arg);
            if (!missing_value || !missing_value->isNullAt(0))
                return false;

            fillJSONPathBinaryFusePredicate(*json_info, header, out);
            out.function = RPNElement::FUNCTION_HAS;
            return true;
        }
    }

    if (arguments_size != 2)
        return false;

    /// indexOf() should be inside comparison function, e.g. greater(indexOf(key, 42), 0).
    /// Other conditions should be at top level, e.g. equals(key, 42), not equals(equals(key, 42), 1).
    if ((function_name == "indexOf") != (parent != nullptr))
        return false;

    auto lhs_argument = function.getArgumentAt(0);
    auto rhs_argument = function.getArgumentAt(1);

    if (functionIsInOrGlobalInOperator(function_name))
    {
        /// A binary fuse filter only answers "may be present", so a negated set atom holds for any granule
        /// that has one other value and can never skip one.
        if (function_name == "notIn" || function_name == "globalNotIn")
            return false;

        if (auto future_set = rhs_argument.tryGetPreparedSet(); future_set)
        {
            if (auto prepared_set = future_set->buildOrderedSetInplace(rhs_argument.getContext()); prepared_set)
            {
                if (prepared_set->hasExplicitSetElements())
                {
                    const auto prepared_info = getPreparedSetInfo(prepared_set);
                    if (traverseTreeIn(function_name, lhs_argument, prepared_set, prepared_info.type, prepared_info.column, out))
                        return true;
                }
            }
        }
        return false;
    }

    if (function_name == "equals" ||
        function_name == "has" ||
        function_name == "mapContains" ||
        function_name == "mapContainsKey" ||
        function_name == "mapContainsValue" ||
        function_name == "indexOf" ||
        function_name == "hasAny" ||
        function_name == "hasAll")
    {
        Field const_value;
        DataTypePtr const_type;

        if (rhs_argument.tryGetConstant(const_value, const_type))
        {
            if (traverseTreeEquals(function_name, lhs_argument, const_type, const_value, out, parent))
                return true;
        }
        else if (lhs_argument.tryGetConstant(const_value, const_type) &&
            (function_name == "equals" || function_name == "has" || function_name == "hasAny"))
        {
            if (traverseTreeEquals(function_name, rhs_argument, const_type, const_value, out, parent))
                return true;
        }

        return false;
    }

    return false;
}

/// `Set::execute` casts the key column to the type of the set before the lookup, while the index
/// casts the set to the key type and hashes the result. The two agree only when the conversion from
/// the key type to the set type is injective, so that every stored value matching a set element is
/// equal to that element converted to the key type. For a `String` key and a `UInt64` set it is not:
/// `'01'` and `'1'` both match `1`. Accept the set only when its type is the key type up to a
/// top-level `Nullable` or `LowCardinality`, or when both are integers (a value-preserving conversion).
/// The comparison is strict below the top level: a set of `Array(Nullable(UInt64))` holding `[NULL]`
/// cannot even be cast to an `Array(UInt64)` key.
/// `Bool` counts as an integer and even equals `UInt8`, but the conversion to it is not injective:
/// every nonzero `UInt8` key converts to `true` and matches a `Bool` set holding `true`.
static bool setTypeIsHashCompatibleWithIndexType(const DataTypePtr & set_type, const DataTypePtr & index_type)
{
    const auto set_nested_type = removeLowCardinalityAndNullable(set_type);
    const auto index_nested_type = removeLowCardinalityAndNullable(index_type);
    if (isBool(set_nested_type) != isBool(index_nested_type))
        return false;
    if (set_nested_type->equals(*index_nested_type))
        return true;
    return isInteger(set_nested_type) && isInteger(index_nested_type);
}

/// True when the index column is an `Array` and the set holds an empty array. A set column that is
/// not a `ColumnArray` cannot be inspected, so it counts as holding one.
static bool setHasEmptyArray(const DataTypePtr & index_type, const ColumnPtr & set_column, size_t row_size)
{
    if (!WhichDataType(index_type).isArray())
        return false;

    const auto * array_column = checkAndGetColumn<ColumnArray>(set_column.get());
    if (!array_column)
        return true;

    for (size_t row = 0; row < row_size; ++row)
        if (array_column->getSize(row) == 0)
            return true;

    return false;
}

bool MergeTreeIndexConditionBinaryFuseFilter::traverseTreeIn(
    const String & function_name,
    const RPNBuilderTreeNode & key_node,
    const ConstSetPtr & prepared_set,
    const DataTypePtr & type,
    const ColumnPtr & column,
    RPNElement & out)
{
    if (auto key_position = findIndexPosition(header, index_nodes, key_node))
    {
        size_t row_size = column->size();
        size_t position = *key_position;
        const DataTypePtr & index_type = header.getByPosition(position).type;

        /// A NULL of a set built for `toNullable(key)` does not cast to the key type and matches no stored value.
        const auto * nullable_column = typeid_cast<const ColumnNullable *>(column.get());
        const auto null_map = nullable_column ? nullable_column->tryGetNullMapData() : std::nullopt;
        if (null_map && !index_type->isNullable() && std::ranges::any_of(*null_map, [](UInt8 is_null) { return is_null != 0; }))
            return false;

        if (!setTypeIsHashCompatibleWithIndexType(type, index_type))
            return false;

        const auto & converted_column = castColumn(ColumnWithTypeAndName{column, type, ""}, index_type);

        /// An `Array` index holds one hash per element, so a set array is looked up by its elements
        /// and an empty one has no hash that can stand for it. Contribute no predicate at all: a
        /// tuple `IN` shares this element, and a sibling component would re-enable the lookup.
        if ((function_name == "in" || function_name == "globalIn")
            && setHasEmptyArray(index_type, converted_column, row_size))
            return false;

        out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithColumn(index_type, converted_column, 0, row_size)));

        if (function_name == "in"  || function_name == "globalIn")
            out.function = RPNElement::FUNCTION_IN;

        /// `nullIn` (transform_null_in=1) selects the same rows as `in` only for a NULL-free,
        /// single-column, non-Array set whose type matches the index; otherwise no pruning.
        if ((function_name == "nullIn" || function_name == "globalNullIn") && prepared_set
            && prepared_set->getDataTypes().size() == 1 && !prepared_set->hasNull()
            && prepared_set->areTypesEqual(0, index_type)
            && !typeid_cast<const DataTypeArray *>(index_type.get()))
            out.function = RPNElement::FUNCTION_IN;

        return true;
    }

    /// Try to match the column name to a JSONAllPaths index for JSON subcolumn IN filtering.
    /// tryMatchNodeToJSONIndex handles both plain subcolumns and CAST-wrapped expressions.
    /// NOT IN is not supported because after BoolMask inversion it never skips any granules.
    /// nullIn/globalNullIn are deliberately not wired here: JSON paths need per-path NULL checks.
    if (auto json_info = tryMatchNodeToJSONIndex(key_node, json_index_columns, "JSONAllPaths", json_argument_types, is_shadowing_json_subcolumn))
    {
        if (function_name != "in" && function_name != "globalIn")
            return false;

        if (!prepared_set)
            return false;

        auto key_type = key_node.getDAGNode()->result_type;

        /// Check safety: we cannot skip a granule where the path is absent when the set matches the
        /// value the key takes there. It is not always the default of the key type: a `CAST` around
        /// the subcolumn converts the missing value of the subcolumn.
        auto missing_value = tryGetJSONPathMissingValue(key_node);
        if (!missing_value)
            return false;

        if (missing_value->isNullAt(0))
        {
            /// `NULL IN (NULL, ...)` is false unless `transform_null_in` is enabled.
            /// `hasNull` accounts for that setting, returning false when it is disabled.
            if (prepared_set->hasNull())
                return false;
        }
        else
        {
            if (setMayContainMissingValue(prepared_set, missing_value, key_type))
                return false;
        }

        fillJSONPathBinaryFusePredicate(*json_info, header, out);
        out.function = RPNElement::FUNCTION_IN;

        return true;
    }

    if (key_node.isFunction())
    {
        auto key_node_function = key_node.toFunctionNode();
        auto key_node_function_name = key_node_function.getFunctionName();
        size_t key_node_function_arguments_size = key_node_function.getArgumentsSize();

        WhichDataType which(type);

        if (which.isTuple() && key_node_function_name == "tuple")
        {
            const auto & tuple_column = typeid_cast<const ColumnTuple *>(column.get());
            const auto & tuple_data_type = typeid_cast<const DataTypeTuple *>(type.get());

            if (tuple_data_type->getElements().size() != key_node_function_arguments_size || tuple_column->getColumns().size() != key_node_function_arguments_size)
                return false;

            bool match_with_subtype = false;
            const auto & sub_columns = tuple_column->getColumns();
            const auto & sub_data_types = tuple_data_type->getElements();

            for (size_t index = 0; index < key_node_function_arguments_size; ++index)
                match_with_subtype |= traverseTreeIn(function_name, key_node_function.getArgumentAt(index), nullptr, sub_data_types[index], sub_columns[index], out);

            return match_with_subtype;
        }
    }

    /// Handle both `arrayElement(map, 'key') IN (set)` and `map.key_<serialized_key> IN (set)`.
    if (auto map_info = tryResolveMapInfoFromNode(key_node, header, index_nodes, is_column_shadowing_map_subcolumn))
    {
        /** It is important to ignore keys like column_map['Key'] IN ('') because if the key does not exist in the map
          * we return the default value for arrayElement.
          *
          * We cannot skip keys that does not exist in map if comparison is with default type value because
          * that way we skip necessary granules where the map key does not exist.
          */
        if (!prepared_set)
            return false;

        /// The value of a missing key is the default of the result type of the lookup, which can differ
        /// from the type of the set: `m['missing'] IN (SELECT '0')` over `Map(String, UInt64)` gives
        /// `UInt64` 0, and `Set::execute` casts it to the `String` '0' of the set. So probe the set with
        /// the default of the lookup type and let the set convert it, instead of the default of the set type.
        const auto * lookup_node = key_node.getDAGNode();
        if (!lookup_node)
            return false;
        const DataTypePtr & lookup_type = lookup_node->result_type;

        if (setMayContainMissingValue(prepared_set, lookup_type))
            return false;

        /// Over `Enum` map values `arrayElement` returns the zero of the underlying integer for a missing key,
        /// which is not necessarily the default value of the `Enum` (its first value), so check it as well.
        /// Over `Nullable(Enum)` map values a missing key gives `NULL` rather than the zero, so this is not needed.
        if (const auto * dag_node = key_node.getDAGNode(); dag_node && isEnum(removeLowCardinality(dag_node->result_type)))
        {
            if (!isEnum(removeLowCardinalityAndNullable(type)))
                return false;

            auto zero_column = type->createColumn();
            zero_column->insert(Field(Int64(0)));
            auto set_contains_zero_column = prepared_set->execute({ColumnWithTypeAndName{std::move(zero_column), type, ""}}, false /*negative*/);
            if (assert_cast<const ColumnUInt8 &>(*set_contains_zero_column).getData()[0])
                return false;
        }

        if (map_info->has_keys_index)
        {
            /// For mapKeys we serialize key argument with binary fuse filter
            size_t position = map_info->keys_index_position;
            const DataTypePtr & index_type = header.getByPosition(position).type;
            const DataTypePtr actual_type = BloomFilter::getPrimitiveType(index_type);
            out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), map_info->key_field)));
        }
        else if (map_info->has_values_index)
        {
            /// For mapValues we serialize set with binary fuse filter
            size_t row_size = column->size();
            size_t position = map_info->values_index_position;
            const DataTypePtr & index_type = header.getByPosition(position).type;
            const auto & array_type = assert_cast<const DataTypeArray &>(*index_type);
            const auto & array_nested_type = array_type.getNestedType();
            if (!setTypeIsHashCompatibleWithIndexType(type, array_nested_type))
                return false;
            const auto & converted_column = castColumn(ColumnWithTypeAndName{column, type, ""}, array_nested_type);
            out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithColumn(array_nested_type, converted_column, 0, row_size)));
        }
        else
        {
            return false;
        }

        /// nullIn/globalNullIn are deliberately not wired here, as in the JSON branch above.
        if (function_name == "in" || function_name == "globalIn")
            out.function = RPNElement::FUNCTION_IN;

        return true;
    }

    return false;
}


/// The string-like search functions (`has`, `indexOf`, `hasAny`, `hasAll`, `mapContainsKey`,
/// `mapContainsValue`, `mapContains`) do not compare the raw constant bytes against a `FixedString`
/// or `LowCardinality` element: they first coerce the constant the way the runtime function does.
///
/// Replicate that coercion at the `Field` level: strip the padding of a `FixedString` constant, then
/// re-pad it to the width of the element type, which is the stored form of every element the function
/// can match. Returns a null `Field` (the `convertFieldToType` convention) when no stored element can
/// match, or when the runtime CAST would throw `TOO_LARGE_STRING_SIZE`; the caller must then decline
/// the index, so that the error stays reachable instead of turning into silently pruned granules.
static Field coerceStringFieldLikeSearchFunction(
    const Field & field, const DataTypePtr & value_type, const DataTypePtr & actual_type, bool cast_to_supertype)
{
    if (field.isNull())
        return {};

    String value = field.safeGet<String>();
    const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(actual_type.get());

    if (isFixedString(removeLowCardinalityAndNullable(value_type)))
    {
        /// The direct cast to a dictionary type rejects a `FixedString` constant wider than the
        /// element up front, by width alone, while the supertype cast strips the padding first.
        if (!cast_to_supertype && fixed_string_type && value.size() > fixed_string_type->getN())
            return {};

        value.resize(value.find_last_not_of('\0') + 1);
    }

    if (fixed_string_type)
    {
        if (value.size() > fixed_string_type->getN())
            return {};

        value.resize(fixed_string_type->getN(), '\0');
    }

    return Field(std::move(value));
}

/// True for the element/constant types whose comparison `coerceStringFieldLikeSearchFunction`
/// replicates. Numeric elements take `executeIntegral`, which compares without coercing.
static bool searchFunctionCoercesConstant(const DataTypePtr & value_type, const DataTypePtr & actual_type)
{
    return value_type
        && isStringOrFixedString(removeLowCardinalityAndNullable(value_type))
        && isStringOrFixedString(actual_type);
}

/// Convert a constant for hashing against the elements of an indexed array column, the way the
/// functions built on arrayIndex.h (`has`, `indexOf`, `mapContainsKey`, `mapContainsValue`,
/// `mapContains`, and `has` over a `Map`) compare it. Over a plain `String` element they compare
/// the constant's raw padded bytes (arrayIndex.h `executeString`), so the padded form is the value
/// to hash. The test must read the type before `getPrimitiveType` strips `LowCardinality`, whose
/// elements do coerce.
/// Over `Enum` values a `String` or `FixedString` constant is compared by the name of the enum value,
/// after the cast of both arguments to their common type `String`, which strips the padding of a
/// `FixedString` (arrayIndex.h `executeGeneric`, hasAllAny.h). Do the same, and return the value of the
/// enum to hash. A name that is not in the `Enum` does not throw there, it does not match, so return a
/// null `Field` for it: the caller declines the index instead of throwing `UNKNOWN_ELEMENT_OF_ENUM`
/// while it is prepared. Returns `std::nullopt` when the constant is not a name of an enum value.
static std::optional<Field> tryConvertEnumNameConstant(const Field & value_field, const DataTypePtr & value_type, const DataTypePtr & enum_type)
{
    if (!isEnum(enum_type) || value_field.getType() != Field::Types::String || !value_type
        || !isStringOrFixedString(removeLowCardinalityAndNullable(value_type)))
        return std::nullopt;

    String name = value_field.safeGet<String>();
    if (isFixedString(removeLowCardinalityAndNullable(value_type)))
        name.resize(name.find_last_not_of('\0') + 1);

    return tryConvertFieldToType(Field(std::move(name)), *enum_type, nullptr, {}, /* strict */ true);
}

static Field convertConstantForArrayIndexFunction(
    const Field & value_field, const DataTypePtr & value_type, const DataTypePtr & nested_type, const DataTypePtr & actual_type)
{
    if (auto enum_value = tryConvertEnumNameConstant(value_field, value_type, actual_type))
        return std::move(*enum_value);

    if (WhichDataType(removeNullable(nested_type)).isString() || !searchFunctionCoercesConstant(value_type, actual_type))
        return convertFieldToType(value_field, *actual_type, value_type.get());

    return coerceStringFieldLikeSearchFunction(value_field, value_type, actual_type, /*cast_to_supertype=*/ !nested_type->lowCardinality());
}

static ColumnPtr createColumnFromConstantArray(
    const Field & value_field, const DataTypePtr & value_type, const DataTypePtr & actual_type, bool coerce_like_search_function)
{
    if (value_field.getType() != Field::Types::Array)
        return nullptr;

    /// The elements' own type. `convertFieldToType` needs it to convert a value that carries a unit -
    /// a `Date` day number probed against an `Array(DateTime)` column - instead of re-basing its raw
    /// number as seconds, which hashes something the column can never hold.
    DataTypePtr element_type;
    if (value_type)
        if (const auto * value_array_type = typeid_cast<const DataTypeArray *>(removeLowCardinalityAndNullable(value_type).get()))
            element_type = value_array_type->getNestedType();

    const bool coerce = coerce_like_search_function && element_type && searchFunctionCoercesConstant(element_type, actual_type);
    const bool is_nullable = actual_type->isNullable();
    const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(actual_type.get());
    auto mutable_column = actual_type->createColumn();

    for (const auto & f : value_field.safeGet<Array>())
    {
        if ((f.isNull() && !is_nullable) || f.isDecimal(f.getType())) /// NOLINT(readability-static-accessed-through-instance)
            return nullptr;

        /// `has`, `hasAny` and `hasAll` compare a `String` or `FixedString` constant with an `Enum` by the name
        /// of the enum value, see `tryConvertEnumNameConstant`.
        std::optional<Field> enum_value = tryConvertEnumNameConstant(f, element_type, actual_type);

        Field converted;
        if (enum_value)
            converted = std::move(*enum_value);
        else if (coerce)
            converted = coerceStringFieldLikeSearchFunction(f, element_type, actual_type, /*cast_to_supertype=*/ true);
        else
            converted = convertFieldToType(f, *actual_type, element_type.get());
        if (converted.isNull())
            return nullptr;

        /// `has(<constant array>, <indexed scalar>)` compares the `Field`s without a cast, and an
        /// `Enum` element is converted to its name, which can be wider than the indexed
        /// `FixedString(N)` - the name is not truncated to it. Such a value cannot match a narrower
        /// `FixedString` scalar, but `ColumnFixedString::insert` would throw `TOO_LARGE_STRING_SIZE`
        /// while preparing the index. Decline the index and let the function evaluate normally
        /// instead. The `coerce` branch rejects an over-wide value on its own.
        if (fixed_string_type && converted.getType() == Field::Types::String
            && converted.safeGet<String>().size() > fixed_string_type->getN())
        {
            return nullptr;
        }

        mutable_column->insert(converted);
    }

    return std::move(mutable_column);
}


static bool indexOfCanUseBloomFilter(const RPNBuilderTreeNode * parent)
{
    if (!parent)
        return true;

    if (!parent->isFunction())
        return false;

    auto function = parent->toFunctionNode();
    auto function_name = function.getFunctionName();

    /// `parent` is a function where `indexOf` is located.
    /// Example: `indexOf(arr, x) = 1`, parent is a function named `equals`.
    if (function_name == "and")
    {
        return true;
    }
    if (function_name == "equals" /// notEquals is not applicable
        || function_name == "greater" || function_name == "greaterOrEquals" || function_name == "less" || function_name == "lessOrEquals")
    {
        size_t function_arguments_size = function.getArgumentsSize();
        if (function_arguments_size != 2)
            return false;

        /// We don't allow constant expressions like `indexOf(arr, x) = 1 + 0` but it's negligible.

        /// We should return true when the corresponding expression implies that the array contains the element.
        /// Example: when `indexOf(arr, x)` > 10 is written, it means that arr definitely should contain the element
        /// (at least at 11th position but it does not matter).

        bool reversed = false;
        Field constant_value;
        DataTypePtr constant_type;

        if (function.getArgumentAt(0).tryGetConstant(constant_value, constant_type))
        {
            reversed = true;
        }
        else if (function.getArgumentAt(1).tryGetConstant(constant_value, constant_type))
        {
        }
        else
        {
            return false;
        }

        Field zero(0);
        bool constant_equal_zero = accurateEquals(constant_value, zero);

        if (function_name == "equals" && !constant_equal_zero)
        {
            /// indexOf(...) = c, c != 0
            return true;
        }
        if (function_name == "notEquals" && constant_equal_zero)
        {
            /// indexOf(...) != c, c = 0
            return true;
        }
        if (function_name == (reversed ? "less" : "greater") && !accurateLess(constant_value, zero))
        {
            /// indexOf(...) > c, c >= 0
            return true;
        }
        if (function_name == (reversed ? "lessOrEquals" : "greaterOrEquals")
            && accurateLess(zero, constant_value))
        {
            /// indexOf(...) >= c, c > 0
            return true;
        }

        return false;
    }

    return false;
}


bool MergeTreeIndexConditionBinaryFuseFilter::traverseTreeEquals(
    const String & function_name,
    const RPNBuilderTreeNode & key_node,
    const DataTypePtr & value_type,
    const Field & value_field,
    RPNElement & out,
    const RPNBuilderTreeNode * parent)
{
    auto key_column_name = key_node.getColumnName();

    if (auto key_position = findIndexPosition(header, index_nodes, key_node))
    {
        size_t position = *key_position;
        const DataTypePtr & index_type = header.getByPosition(position).type;
        const auto * array_type = typeid_cast<const DataTypeArray *>(index_type.get());

        if (function_name == "has" || function_name == "indexOf")
        {
            if (array_type)
            {
                /// We can treat `indexOf` function similar to `has`.
                /// But it is little more cumbersome, compare: `has(arr, elem)` and `indexOf(arr, elem) != 0`.
                /// The `parent` in this context is expected to be function `!=` (`notEquals`).
                if (function_name == "has" || indexOfCanUseBloomFilter(parent))
                {
                    out.function = RPNElement::FUNCTION_HAS;
                    const DataTypePtr & nested_type = array_type->getNestedType();
                    const DataTypePtr actual_type = BloomFilter::getPrimitiveType(nested_type);
                    Field converted_field = convertConstantForArrayIndexFunction(value_field, value_type, nested_type, actual_type);
                    if (converted_field.isNull())
                        return false;

                    out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), converted_field)));
                }
            }
            else if (function_name == "has")
            {
                /// `has(<constant array>, <indexed scalar>)` compares `Field`s directly
                /// (arrayIndex.h `executeConst`), so it needs the padded form and no coercion.
                const DataTypePtr actual_type = BloomFilter::getPrimitiveType(index_type);
                ColumnPtr column = createColumnFromConstantArray(value_field, value_type, actual_type, /*coerce_like_search_function=*/ false);

                if (!column)
                    return false;

                out.function = RPNElement::FUNCTION_HAS_ANY;
                out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithColumn(actual_type, column, 0, column->size())));
            }
        }
        else if (function_name == "hasAny" || function_name == "hasAll")
        {
            if (!array_type)
                return false;

            const DataTypePtr actual_type = BloomFilter::getPrimitiveType(array_type->getNestedType());
            ColumnPtr column = createColumnFromConstantArray(value_field, value_type, actual_type, /*coerce_like_search_function=*/ true);

            if (!column)
                return false;

            out.function = function_name == "hasAny" ?
                RPNElement::FUNCTION_HAS_ANY :
                RPNElement::FUNCTION_HAS_ALL;
            out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithColumn(actual_type, column, 0, column->size())));
        }
        else
        {
            if (array_type)
                return false;

            out.function = RPNElement::FUNCTION_EQUALS;
            const DataTypePtr actual_type = BloomFilter::getPrimitiveType(index_type);

            /// Where equality compares zero-padded, the constant can equal a stored value of a different byte
            /// length, while the index holds only the hash of each value's exact bytes. It is then usable only
            /// for a `FixedString(N)` index at least as wide, where padding gives the one value that can match.
            if (isStringOrFixedString(actual_type) && value_field.getType() == Field::Types::String)
            {
                /// A `Variant` or `Dynamic` constant carries the nested padded value under its
                /// declared type, so an active `FixedString` alternative cannot be told from a `String` one.
                const WhichDataType which_constant(removeLowCardinalityAndNullable(value_type));
                const bool constant_may_be_fixed_string
                    = which_constant.isFixedString() || which_constant.isVariant() || which_constant.isDynamic();
                const size_t constant_bytes = value_field.safeGet<String>().size();
                const auto * fixed_index_type = typeid_cast<const DataTypeFixedString *>(actual_type.get());

                if (constant_may_be_fixed_string && !fixed_index_type)
                    return false;

                if (fixed_index_type && fixed_index_type->getN() < constant_bytes)
                    return false;
            }

            /// With validation off, `equals` against a name the enum lacks is constant false for every row,
            /// so the conversion below must not throw; `KeyCondition` folds the same way.
            if (function_name == "equals" && !validate_enum_literals_in_operators && isUnknownEnumElement(*actual_type, value_field))
            {
                out.function = RPNElement::ALWAYS_FALSE;
                return true;
            }

            auto converted_field = convertFieldToType(value_field, *actual_type, value_type.get());
            if (converted_field.isNull())
                return false;

            out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), converted_field)));
        }

        return true;
    }

    /// Try to match the column name to a JSONAllPaths index for JSON subcolumn filtering.
    /// tryMatchNodeToJSONIndex handles both plain subcolumns and CAST-wrapped expressions
    /// like `json.some.path = value`, `json.some.path.:Type = value`, or `json.path::Type = value`.
    if (auto json_info = tryMatchNodeToJSONIndex(key_node, json_index_columns, "JSONAllPaths", json_argument_types, is_shadowing_json_subcolumn))
    {
        if (function_name != "equals")
            return false;

        auto key_type = key_node.getDAGNode()->result_type;
        auto missing_value = tryGetJSONPathMissingValue(key_node);
        if (!missing_value || !isJSONPathFilterSafe(missing_value, key_type, value_field, value_type))
            return false;

        out.function = RPNElement::FUNCTION_EQUALS;
        fillJSONPathBinaryFusePredicate(*json_info, header, out);

        return true;
    }

    if (function_name == "mapContainsValue" || function_name == "mapContainsKey" || function_name == "mapContains" || function_name == "has")
    {
        auto map_index_position = findMapIndexPosition(
            header, index_nodes, function_name == "mapContainsValue" ? "mapValues" : "mapKeys", key_column_name, key_node.getDAGNode());
        if (!map_index_position)
            return false;

        size_t position = *map_index_position;

        const DataTypePtr & index_type = header.getByPosition(position).type;
        const auto * array_type = typeid_cast<const DataTypeArray *>(index_type.get());

        if (!array_type)
            return false;

        /// `mapContainsKey`/`mapContainsValue`/`mapContains`, and `has` over a `Map`, are adapters
        /// of the same arrayIndex.h machinery, so the constant must be coerced the same way as for
        /// `has` over an array. The `mapKeys`/`mapValues` index expression strips the
        /// `LowCardinality` wrapper of the key/value type, so the coercion mode must be read from
        /// the `Map` type itself, not from the index header.
        DataTypePtr element_type;
        if (const auto * map_type = typeid_cast<const DataTypeMap *>(key_node.getDAGNode()->result_type.get()))
        {
            element_type = function_name == "mapContainsValue" ? map_type->getValueType() : map_type->getKeyType();

            /// The `mapContains*` adapters run over the keys/values subcolumn, which keeps the
            /// wrapper, so they compare against the dictionary. `has` over a `Map` instead goes
            /// through `executeMap`, which rewrites the map to an array of its keys and strips
            /// `LowCardinality` from both arguments before comparing (arrayIndex.h), so it compares
            /// the raw padded bytes exactly like `has` over an `Array(String)`.
            if (function_name == "has")
                element_type = recursiveRemoveLowCardinality(element_type);
        }

        out.function = RPNElement::FUNCTION_HAS;
        const DataTypePtr actual_type = BloomFilter::getPrimitiveType(array_type->getNestedType());

        /// Without the `Map` type the padded and the coerced form cannot be told apart.
        if (!element_type && searchFunctionCoercesConstant(value_type, actual_type))
            return false;

        Field converted_field = element_type
            ? convertConstantForArrayIndexFunction(value_field, value_type, element_type, actual_type)
            : convertFieldToType(value_field, *actual_type, value_type.get());
        if (converted_field.isNull())
            return false;

        out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), converted_field)));
        return true;
    }

    if (key_node.isFunction())
    {
        WhichDataType which(value_type);

        auto key_node_function = key_node.toFunctionNode();
        auto key_node_function_name = key_node_function.getFunctionName();
        size_t key_node_function_arguments_size = key_node_function.getArgumentsSize();

        if (which.isTuple() && key_node_function_name == "tuple")
        {
            const Tuple & tuple = value_field.safeGet<Tuple>();
            const auto * value_tuple_data_type = typeid_cast<const DataTypeTuple *>(value_type.get());

            if (tuple.size() != key_node_function_arguments_size)
                return false;

            bool match_with_subtype = false;
            const DataTypes & subtypes = value_tuple_data_type->getElements();

            for (size_t index = 0; index < tuple.size(); ++index)
                match_with_subtype |= traverseTreeEquals(function_name, key_node_function.getArgumentAt(index), subtypes[index], tuple[index], out, &key_node);

            return match_with_subtype;
        }
    }

    /// Handle both `arrayElement(map, 'key') = value` and `map.key_<serialized_key> = value`.
    if (function_name == "equals")
    {
        if (auto map_info = tryResolveMapInfoFromNode(key_node, header, index_nodes, is_column_shadowing_map_subcolumn))
        {
            /** It is important to ignore keys like column_map['Key'] = '' because if the key does not exist in the map
              * we return the default value for arrayElement.
              *
              * We cannot skip keys that does not exist in map if comparison is with default type value because
              * that way we skip necessary granules where the map key does not exist.
              */
            if (value_field == getMissingValueField(value_type))
                return false;

            /// The comparison is between the result of the map lookup and the constant, so the constant has
            /// to be converted the way `equals` converts it to the type of the map values, both to decide
            /// whether a missing key (for which the lookup returns the default value) can satisfy the
            /// predicate, and to hash the value that is actually stored in a `mapValues` index. For example,
            /// over `Map(String, UInt64)` the predicate `m['missing'] = '0'` is true, and over
            /// `Map(String, FixedString(2))` the predicate `m['k'] = 'a'` matches the stored value `a\0`.
            const auto * dag_node = key_node.getDAGNode();
            if (!dag_node)
                return false;

            const DataTypePtr & lookup_type = dag_node->result_type;
            const DataTypePtr map_value_type = removeLowCardinalityAndNullable(lookup_type);

            Field map_value_field;
            if (isEnum(map_value_type))
            {
                /// The constant can be the name of the enum value, a `String`. For a missing key `arrayElement`
                /// returns the zero of the underlying integer, which is not necessarily the default value of
                /// the `Enum` (its first value), so decline the index for both below.
                if (auto enum_value = tryConvertEnumNameConstant(value_field, value_type, map_value_type))
                    map_value_field = std::move(*enum_value);
                else
                    map_value_field = tryConvertFieldToType(value_field, *map_value_type, value_type.get(), {}, /* strict */ true);

                if (map_value_field.isNull() || map_value_field == Field(Int64(0)))
                    return false;
            }
            else if (isStringOrFixedString(map_value_type) && value_field.getType() == Field::Types::String)
            {
                /// The same guards as for the scalar equality above: equality compares zero-padded, while the
                /// index holds only the hash of each value's exact bytes.
                const WhichDataType which_constant(removeLowCardinalityAndNullable(value_type));
                const bool constant_may_be_fixed_string
                    = which_constant.isFixedString() || which_constant.isVariant() || which_constant.isDynamic();
                const size_t constant_bytes = value_field.safeGet<String>().size();
                const auto * fixed_value_type = typeid_cast<const DataTypeFixedString *>(map_value_type.get());

                if (constant_may_be_fixed_string && !fixed_value_type)
                    return false;

                if (fixed_value_type && fixed_value_type->getN() < constant_bytes)
                    return false;

                map_value_field = convertFieldToType(value_field, *map_value_type, value_type.get());
            }
            else if (isStringOrFixedString(map_value_type))
            {
                /// A non-string constant compared with a string value: the conversion is not obvious.
                return false;
            }
            else
            {
                map_value_field = tryConvertFieldToTypeExact(value_field, *map_value_type, value_type.get());
            }

            if (map_value_field.isNull())
                return false;

            /// For a missing key the lookup returns `NULL` over `Nullable` map values, which never satisfies
            /// `equals`, and the default value of the map value type otherwise.
            if (!lookup_type->isNullable() && map_value_field == getMissingValueField(map_value_type))
                return false;

            size_t position = 0;
            Field const_value;

            if (map_info->has_keys_index)
            {
                position = map_info->keys_index_position;
                const_value = map_info->key_field;
            }
            else if (map_info->has_values_index)
            {
                position = map_info->values_index_position;
                const_value = map_value_field;
            }
            else
            {
                return false;
            }

            out.function = RPNElement::FUNCTION_EQUALS;

            const auto & index_type = header.getByPosition(position).type;
            const auto actual_type = BloomFilter::getPrimitiveType(index_type);
            out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), const_value)));

            return true;
        }
    }

    return false;
}

MergeTreeIndexAggregatorBinaryFuseFilter::MergeTreeIndexAggregatorBinaryFuseFilter(
    double false_positive_rate_, size_t f_bits_, const Names & columns_name_)
    : false_positive_rate(false_positive_rate_), f_bits(f_bits_), index_columns_name(columns_name_), column_hashes(columns_name_.size())
{
}

bool MergeTreeIndexAggregatorBinaryFuseFilter::empty() const
{
    return !total_rows;
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorBinaryFuseFilter::getGranuleAndReset()
{
    const auto granule = std::make_shared<MergeTreeIndexGranuleBinaryFuseFilter>(false_positive_rate, f_bits, column_hashes);
    total_rows = 0;
    for (auto & hashes : column_hashes)
        hashes.clear();
    return granule;
}

void MergeTreeIndexAggregatorBinaryFuseFilter::update(const Block & block, size_t * pos, size_t limit)
{
    if (*pos >= block.rows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The provided position is not less than the number of block rows. "
                        "Position: {}, Block rows: {}.", *pos, block.rows());

    Block granule_index_block;
    size_t max_read_rows = std::min(block.rows() - *pos, limit);

    for (size_t column = 0; column < index_columns_name.size(); ++column)
    {
        const auto & column_and_type = block.getByName(index_columns_name[column]);
        /// Hash only distinct dictionary values for LowCardinality columns, matching bloom_filter.
        auto index_column = BloomFilterHash::hashWithColumnDistinct(column_and_type.type, column_and_type.column, *pos, max_read_rows);

        const auto & index_col = checkAndGetColumn<ColumnUInt64>(*index_column);
        const auto & index_data = index_col.getData();
        for (const auto & hash: index_data)
            column_hashes[column].insert(hash);
    }

    *pos += max_read_rows;
    total_rows += max_read_rows;
}

MergeTreeIndexBinaryFuseFilter::MergeTreeIndexBinaryFuseFilter(
    StorageMetadataPtr metadata_snapshot_,
    const IndexDescription & index_,
    double false_positive_rate_,
    size_t f_bits_)
    : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
    , false_positive_rate(false_positive_rate_)
    , f_bits(f_bits_)
{
}

MergeTreeIndexGranulePtr MergeTreeIndexBinaryFuseFilter::createIndexGranule() const
{
    return std::make_shared<MergeTreeIndexGranuleBinaryFuseFilter>(false_positive_rate, f_bits, index.column_names.size());
}

MergeTreeIndexAggregatorPtr MergeTreeIndexBinaryFuseFilter::createIndexAggregator() const
{
    return std::make_shared<MergeTreeIndexAggregatorBinaryFuseFilter>(false_positive_rate, f_bits, index.column_names);
}

MergeTreeIndexConditionPtr MergeTreeIndexBinaryFuseFilter::createIndexCondition(const ActionsDAG::Node * predicate, ContextPtr context) const
{
    return std::make_shared<MergeTreeIndexConditionBinaryFuseFilter>(
        predicate, context, index.sample_block, getMapSubcolumnShadowingCheck(), collectJSONIndexArgumentTypes(*index.expression),
        getJSONSubcolumnShadowingCheck(),
        index.expression->getActionsDAG().getOutputs());
}

static void assertIndexColumnsType(const Block & header)
{
    if (header.empty() || !header.columns())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Index must have columns.");

    const DataTypes & columns_data_types = header.getDataTypes();

    for (const auto & type : columns_data_types)
    {
        const IDataType * actual_type = BloomFilter::getPrimitiveType(type).get();
        WhichDataType which(actual_type);

        if (!which.isUInt() && !which.isInt() && !which.isString() && !which.isFixedString() && !which.isFloat() &&
            !which.isDate() && !which.isDateTime() && !which.isDateTime64() && !which.isEnum() && !which.isUUID() &&
            !which.isIPv4() && !which.isIPv6())
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected type {} of binary fuse filter index.", type->getName());
    }
}

MergeTreeIndexPtr binaryFuseFilterIndexCreator(
    StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & /*settings*/)
{
    double false_positive_rate = 0.025;

    if (index.arguments && !index.arguments->children.empty())
    {
        auto argument = getFieldFromIndexArgumentAST(index.arguments->children[0]);
        false_positive_rate = argument.safeGet<Float64>();
    }

    /// Same open interval as `BinaryFuseFilter::fingerprintBitsFromFalsePositiveRate`; clamp for attach / edge metadata.
    false_positive_rate = std::max(false_positive_rate, 1e-15);
    false_positive_rate = std::min(false_positive_rate, 1.0 - 1e-15);
    const size_t f_bits = BinaryFuseFilter::fingerprintBitsFromFalsePositiveRate(false_positive_rate);

    return std::make_shared<MergeTreeIndexBinaryFuseFilter>(std::move(metadata_snapshot), index, false_positive_rate, f_bits);
}

void binaryFuseFilterIndexValidator(const IndexDescription & index, bool attach, const MergeTreeSettings & /*settings*/)
{
    assertIndexColumnsType(index.sample_block);

    /// The index hashing rejects an array of nullable elements (see `unwrapArraySlice` in
    /// `BloomFilterHash.h`), which `assertIndexColumnsType` does not notice because it looks at the
    /// primitive type only. Such an index would be accepted at DDL and then fail every insert, merge
    /// and mutation of the table. Reject it here, like a nested array already is. Not on `ATTACH`:
    /// a table created before this check must still load, so that its index can be dropped.
    if (!attach)
    {
        for (const auto & type : index.sample_block.getDataTypes())
        {
            const auto * array_type = typeid_cast<const DataTypeArray *>(type.get());
            if (array_type && array_type->getNestedType()->isNullable())
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected type {} of binary fuse filter index.", type->getName());
        }
    }

    if (index.arguments && index.arguments->children.size() > 1)
    {
        if (!attach) /// This is for backward compatibility.
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Binary fuse filter index cannot have more than one parameter.");
    }

    if (index.arguments && !index.arguments->children.empty())
    {
        auto argument = getFieldFromIndexArgumentAST(index.arguments->children[0]);

        if (!attach)
        {
            if (argument.getType() != Field::Types::Float64)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The binary fuse filter false positive rate must be a double strictly between 0 and 1 (exclusive).");

            const Float64 fpr = argument.safeGet<Float64>();
            if (!std::isfinite(fpr) || fpr <= 0 || fpr >= 1)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The binary fuse filter false positive rate must be a double strictly between 0 and 1 (exclusive).");
        }
    }
}

}

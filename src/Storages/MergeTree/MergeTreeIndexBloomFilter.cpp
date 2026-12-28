#include <Storages/MergeTree/MergeTreeIndexBloomFilter.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/formatIPv6.h>
#include <Core/AccurateComparison.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TypeTree.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/BloomFilterHash.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Common/StringUtils.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool validate_enum_literals_in_operators;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_QUERY;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
}

MergeTreeIndexGranuleBloomFilter::MergeTreeIndexGranuleBloomFilter(size_t bits_per_row_, size_t hash_functions_, size_t index_columns_)
    : bits_per_row(bits_per_row_), hash_functions(hash_functions_), bloom_filters(index_columns_)
{
    total_rows = 0;
    for (size_t column = 0; column < index_columns_; ++column)
        bloom_filters[column] = std::make_shared<BloomFilter>(bits_per_row, hash_functions, 0);
}

MergeTreeIndexGranuleBloomFilter::MergeTreeIndexGranuleBloomFilter(
    size_t bits_per_row_, size_t hash_functions_, const std::vector<HashSet<UInt64>>& column_hashes_)
        : bits_per_row(bits_per_row_), hash_functions(hash_functions_), bloom_filters(column_hashes_.size())
{
    if (column_hashes_.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Granule_index_blocks empty or total_rows is zero.");

    size_t bloom_filter_max_size = 0;
    for (const auto & column_hash : column_hashes_)
        bloom_filter_max_size = std::max(bloom_filter_max_size, column_hash.size());

    static size_t atom_size = 8;

    // If multiple columns are given, we will initialize all the bloom filters
    // with the size of the highest-cardinality one. This is done for compatibility with
    // existing binary serialization format
    total_rows = bloom_filter_max_size;
    size_t bytes_size = (bits_per_row * total_rows + atom_size - 1) / atom_size;

    for (size_t column = 0, columns = column_hashes_.size(); column < columns; ++column)
    {
        bloom_filters[column] = std::make_shared<BloomFilter>(bytes_size, hash_functions, 0);
        fillingBloomFilter(bloom_filters[column], column_hashes_[column]);
    }
}

bool MergeTreeIndexGranuleBloomFilter::empty() const
{
    return !total_rows;
}

size_t MergeTreeIndexGranuleBloomFilter::memoryUsageBytes() const
{
    size_t sum = 0;
    for (const auto & bloom_filter : bloom_filters)
        sum += bloom_filter->memoryUsageBytes();
    return sum;
}

void MergeTreeIndexGranuleBloomFilter::deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version)
{
    if (version != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);

    readVarUInt(total_rows, istr);
    if (total_rows == 0)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Bloom filter index granule has zero rows");

    static constexpr size_t atom_size = 8;
    size_t bits_size = 0;
    if (common::mulOverflow(bits_per_row, total_rows, bits_size)
        || common::addOverflow(bits_size, atom_size - 1, bits_size))
    {
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Bloom filter index granule size overflows for {} rows and {} bits per row",
            total_rows,
            bits_per_row);
    }

    size_t bytes_size = bits_size / atom_size;
    size_t read_size = bytes_size;
    for (auto & filter : bloom_filters)
    {
        filter->resize(bytes_size);
        /// Big-endian granules hold whole `BloomFilter::UnderType` words, so only the payload size
        /// differs there. The read itself is unconditional: guarding it too leaves the filter zeroed.
        if constexpr (std::endian::native == std::endian::big)
            read_size = filter->getFilter().size() * sizeof(BloomFilter::UnderType);
        istr.readStrict(reinterpret_cast<char *>(filter->getFilter().data()), read_size);
    }
}

void MergeTreeIndexGranuleBloomFilter::serializeBinary(WriteBuffer & ostr) const
{
    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to write empty bloom filter index.");

    writeVarUInt(total_rows, ostr);

    static size_t atom_size = 8;
    size_t write_size = (bits_per_row * total_rows + atom_size - 1) / atom_size;
    for (const auto & bloom_filter : bloom_filters)
    {
        /// Mirrors `deserializeBinary`: the size is byte-order dependent, the write is not.
        if constexpr (std::endian::native == std::endian::big)
            write_size = bloom_filter->getFilter().size() * sizeof(BloomFilter::UnderType);
        ostr.write(reinterpret_cast<const char *>(bloom_filter->getFilter().data()), write_size);
    }
}

void MergeTreeIndexGranuleBloomFilter::fillingBloomFilter(BloomFilterPtr & bf, const HashSet<UInt64> &hashes) const
{
    for (const auto & bf_base_hash : hashes)
        for (size_t i = 0; i < hash_functions; ++i)
            bf->addHashWithSeed(bf_base_hash.getKey(), BloomFilterHash::bf_hash_seed[i]);
}

namespace
{

/// True when the index column is an `Array` and the set holds an empty array. A set column that is
/// not a `ColumnArray` cannot be inspected, so it counts as holding one.
bool setHasEmptyArray(const DataTypePtr & index_type, const ColumnPtr & set_column, size_t row_size)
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

ColumnWithTypeAndName getPreparedSetInfo(const ConstSetPtr & prepared_set)
{
    if (prepared_set->getDataTypes().size() == 1)
        return {prepared_set->getSetElements()[0], prepared_set->getElementsTypes()[0], "dummy"};

    Columns set_elements;
    for (auto & set_element : prepared_set->getSetElements())

        set_elements.emplace_back(set_element->convertToFullColumnIfConst());

    return {ColumnTuple::create(set_elements), make_intrusive<DataTypeTuple>(prepared_set->getElementsTypes()), "dummy"};
}

bool hashMatchesFilter(const BloomFilterPtr& bloom_filter, UInt64 hash, size_t hash_functions)
{
    return std::all_of(BloomFilterHash::bf_hash_seed,
                       BloomFilterHash::bf_hash_seed + hash_functions,
                       [&](const auto &hash_seed)
                       {
                           return bloom_filter->findHashWithSeed(hash,
                                                                 hash_seed);
                       });
}

bool maybeTrueOnBloomFilter(const IColumn * hash_column, const BloomFilterPtr & bloom_filter, size_t hash_functions, bool match_all)
{
    const auto * const_column = typeid_cast<const ColumnConst *>(hash_column);
    const auto * non_const_column = typeid_cast<const ColumnUInt64 *>(hash_column);

    if (!const_column && !non_const_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Hash column must be Const or UInt64.");

    if (const_column)
    {
        return hashMatchesFilter(bloom_filter,
                                 const_column->getValue<UInt64>(),
                                 hash_functions);
    }

    ColumnUInt64::ContainerView hashes = non_const_column->getData();

    if (match_all)
    {
        return std::all_of(hashes.begin(),
                           hashes.end(),
                           [&](const auto& hash_row)
                           {
                               return hashMatchesFilter(bloom_filter,
                                                        hash_row,
                                                        hash_functions);
                           });
    }

    return std::any_of(
        hashes.begin(), hashes.end(), [&](const auto & hash_row) { return hashMatchesFilter(bloom_filter, hash_row, hash_functions); });
}

/// Information about a Map column's presence in the bloom filter index.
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

/// Compares expressions by structure: index expressions come from the old analyzer, so names differ and lambdas may be folded.
class ExpressionMatcher
{
public:
    static bool isSame(const ActionsDAG::Node * query_node, const ActionsDAG::Node * index_node)
    {
        return match({.node = query_node}, {.node = index_node});
    }

private:
    struct Scope;

    /// Either a node of the DAG of `scope`, or a column captured by a folded lambda.
    struct Operand
    {
        const ActionsDAG::Node * node = nullptr;
        const ColumnWithTypeAndName * captured_column = nullptr;
        const Scope * scope = nullptr;
    };

    /// The body of a lambda: its inputs are captured operands or lambda arguments.
    struct Scope
    {
        const LambdaCapture * capture = nullptr;
        std::vector<Operand> captured = {};
        size_t depth = 0;
    };

    struct Lambda
    {
        const LambdaCapture * capture = nullptr;
        const ActionsDAG * body = nullptr;
        std::vector<Operand> captured = {};
    };

    static Operand resolve(Operand operand)
    {
        while (operand.node)
        {
            operand.node = operand.node->getWithoutAlias();
            if (operand.node->type != ActionsDAG::ActionType::INPUT || !operand.scope)
                break;

            const auto & captured_names = operand.scope->capture->captured_names;
            auto it = std::ranges::find(captured_names, operand.node->result_name);
            if (it == captured_names.end())
                break;
            operand = operand.scope->captured[static_cast<size_t>(it - captured_names.begin())];
        }
        return operand;
    }

    static std::optional<ColumnWithTypeAndName> getConstant(const Operand & operand)
    {
        ColumnWithTypeAndName constant;
        if (operand.captured_column)
            constant = *operand.captured_column;
        else if (operand.node->column && isColumnConst(*operand.node->column))
            constant = {operand.node->column, operand.node->result_type, ""};
        else
            return std::nullopt;

        WhichDataType which(constant.type);
        if (which.isFunction() || which.isSet())
            return std::nullopt;

        /// Constants of the index expression have no rows.
        if (const auto * column_const = typeid_cast<const ColumnConst *>(constant.column.get()))
            constant.column = column_const->getDataColumnPtr();
        if (constant.column->empty())
            return std::nullopt;
        return constant;
    }

    static std::optional<Lambda> getLambda(const Operand & operand)
    {
        if (operand.node && operand.node->type == ActionsDAG::ActionType::FUNCTION)
        {
            const auto * function = typeid_cast<const FunctionCapture *>(operand.node->function_base.get());
            if (!function)
                return std::nullopt;

            Lambda lambda{.capture = &function->getCapture(), .body = &function->getAcionsDAG()};
            for (const auto * child : operand.node->children)
                lambda.captured.push_back({.node = child, .scope = operand.scope});
            return lambda;
        }

        ColumnPtr column = operand.captured_column ? operand.captured_column->column : ColumnPtr(operand.node->column);
        if (!column)
            return std::nullopt;
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
            column = column_const->getDataColumnPtr();

        const auto * column_function = typeid_cast<const ColumnFunction *>(column.get());
        if (!column_function)
            return std::nullopt;
        const auto * function = typeid_cast<const FunctionExpression *>(column_function->getFunction().get());
        if (!function)
            return std::nullopt;

        Lambda lambda{.capture = &function->getCapture(), .body = &function->getAcionsDAG()};
        for (const auto & captured_column : column_function->getCapturedColumns())
            lambda.captured.push_back({.captured_column = &captured_column});
        return lambda;
    }

    static const ActionsDAG::Node * getLambdaResult(const Lambda & lambda)
    {
        for (const auto * output : lambda.body->getOutputs())
            if (output->result_name == lambda.capture->return_name)
                return output;
        return nullptr;
    }

    static std::optional<size_t> getLambdaArgumentIndex(const Operand & operand)
    {
        size_t index = 0;
        for (const auto & argument : operand.scope->capture->lambda_arguments)
        {
            if (argument.name == operand.node->result_name)
                return index;
            ++index;
        }
        return std::nullopt;
    }

    static bool matchLambdas(const Lambda & query, const Operand & query_operand, const Lambda & index, const Operand & index_operand)
    {
        auto same_type = [](const auto & lhs, const auto & rhs) { return lhs.type->equals(*rhs.type); };
        if (!std::ranges::equal(query.capture->lambda_arguments, index.capture->lambda_arguments, same_type)
            || !query.capture->return_type->equals(*index.capture->return_type))
            return false;

        const auto * query_result = getLambdaResult(query);
        const auto * index_result = getLambdaResult(index);
        if (!query_result || !index_result)
            return false;

        size_t depth = (query_operand.scope ? query_operand.scope->depth : 0) + 1;
        if (depth != (index_operand.scope ? index_operand.scope->depth : 0) + 1)
            return false;

        Scope query_scope{.capture = query.capture, .captured = query.captured, .depth = depth};
        Scope index_scope{.capture = index.capture, .captured = index.captured, .depth = depth};
        return match({.node = query_result, .scope = &query_scope}, {.node = index_result, .scope = &index_scope});
    }

    static bool match(Operand query, Operand index)
    {
        query = resolve(query);
        index = resolve(index);

        auto query_constant = getConstant(query);
        auto index_constant = getConstant(index);
        if (query_constant || index_constant)
            return query_constant && index_constant && query_constant->type->equals(*index_constant->type)
                && (*query_constant->column)[0] == (*index_constant->column)[0];

        auto query_lambda = getLambda(query);
        auto index_lambda = getLambda(index);
        if (query_lambda || index_lambda)
            return query_lambda && index_lambda && matchLambdas(*query_lambda, query, *index_lambda, index);

        if (!query.node || !index.node || query.node->type != index.node->type)
            return false;

        switch (query.node->type)
        {
            case ActionsDAG::ActionType::INPUT:
            {
                if (!query.scope || !index.scope)
                    return !query.scope && !index.scope && query.node->result_name == index.node->result_name;

                auto query_argument = getLambdaArgumentIndex(query);
                return query_argument && query.scope->depth == index.scope->depth && query_argument == getLambdaArgumentIndex(index);
            }
            case ActionsDAG::ActionType::FUNCTION:
                /// The same structure does not give the same value with other names of the arguments, e.g. for
                /// `formatRow('JSONEachRow', x, toUInt8(1))` and `formatRow('JSONEachRow', x, 1)`.
                if (query.node->function_base->getName() != index.node->function_base->getName()
                    || !haveSameUsedArgumentNames(*query.node->function_base, *index.node->function_base))
                    return false;
                [[fallthrough]];
            case ActionsDAG::ActionType::ARRAY_JOIN:
            {
                if (query.node->children.size() != index.node->children.size())
                    return false;
                for (size_t i = 0; i < query.node->children.size(); ++i)
                {
                    Operand query_child{.node = query.node->children[i], .scope = query.scope};
                    Operand index_child{.node = index.node->children[i], .scope = index.scope};
                    if (!match(query_child, index_child))
                        return false;
                }
                return true;
            }
            default:
                return false;
        }
    }
};

std::optional<size_t> findIndexPosition(
    const Block & header, const ActionsDAG::NodeRawConstPtrs & index_nodes, const RPNBuilderTreeNode & node)
{
    auto position = header.findPositionByName(node.getColumnName());
    if (position && ExpressionMatcher::isSame(node.getDAGNode(), index_nodes[*position]))
        return position;
    return std::nullopt;
}

Names collectJSONIndexColumns(const Block & header, const ActionsDAG::NodeRawConstPtrs & index_nodes)
{
    Names names(header.columns());
    for (size_t position = 0; position < names.size(); ++position)
    {
        const auto * index_node = index_nodes[position]->getWithoutAlias();
        if (index_node->type != ActionsDAG::ActionType::FUNCTION || index_node->function_base->getName() != "JSONAllPaths"
            || index_node->children.size() != 1)
            continue;

        const auto * argument = index_node->children.front()->getWithoutAlias();
        const auto & name = header.getByPosition(position).name;
        if (argument->type == ActionsDAG::ActionType::INPUT && name == fmt::format("JSONAllPaths({})", argument->result_name))
            names[position] = name;
    }
    return names;
}

/// `map_node` is nullptr for the table column `map_column_name` itself.
std::optional<size_t> findMapIndexPosition(
    const Block & header,
    const ActionsDAG::NodeRawConstPtrs & index_nodes,
    const String & function_name,
    const String & map_column_name,
    const ActionsDAG::Node * map_node)
{
    auto position = header.findPositionByName(fmt::format("{}({})", function_name, map_column_name));
    if (!position)
        return std::nullopt;

    const auto * index_node = index_nodes[*position]->getWithoutAlias();
    if (index_node->type != ActionsDAG::ActionType::FUNCTION || !index_node->function_base
        || index_node->function_base->getName() != function_name || index_node->children.size() != 1)
        return std::nullopt;

    const auto * argument = index_node->children.front()->getWithoutAlias();
    if (!isMap(argument->result_type))
        return std::nullopt;

    bool same_map = map_node
        ? ExpressionMatcher::isSame(map_node, argument)
        : argument->type == ActionsDAG::ActionType::INPUT && argument->result_name == map_column_name;
    if (!same_map)
        return std::nullopt;

    return position;
}

/// Try to resolve a Map column against the bloom filter index header by the map column name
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
/// against the bloom filter index header. The subcolumn name format is produced by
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
    key_type->getDefaultSerialization()->deserializeWholeText(*key_column, buf, getDefaultFormatSettings());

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

MergeTreeIndexConditionBloomFilter::MergeTreeIndexConditionBloomFilter(
    const ActionsDAG::Node * predicate,
    ContextPtr context_,
    const Block & header_,
    size_t hash_functions_,
    IsShadowingColumn is_column_shadowing_map_subcolumn_,
    JSONIndexArgumentTypes json_argument_types_,
    IsShadowingJSONSubcolumn is_shadowing_json_subcolumn_,
    ActionsDAG::NodeRawConstPtrs index_nodes_)
    : WithContext(context_)
    , header(header_)
    , hash_functions(hash_functions_)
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

bool MergeTreeIndexConditionBloomFilter::alwaysUnknownOrTrue() const
{
    return rpnEvaluatesAlwaysUnknownOrTrue(
        rpn,
        {RPNElement::FUNCTION_EQUALS,
         RPNElement::FUNCTION_HAS,
         RPNElement::FUNCTION_HAS_ANY,
         RPNElement::FUNCTION_HAS_ALL,
         RPNElement::FUNCTION_IN});
}

bool MergeTreeIndexConditionBloomFilter::mayBeTrueOnGranule(const MergeTreeIndexGranuleBloomFilter * granule, const UpdatePartialDisjunctionResultFn & update_partial_result_disjuntion_fn) const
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

                    match_rows = maybeTrueOnBloomFilter(&*hash_column,
                                                        filter,
                                                        hash_functions,
                                                        match_all);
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

        if (update_partial_result_disjuntion_fn)
        {
            update_partial_result_disjuntion_fn(element_idx, rpn_stack.back().can_be_true, element.function == RPNElement::FUNCTION_UNKNOWN);
            ++element_idx;
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in MergeTreeIndexConditionBloomFilter::mayBeTrueOnGranule");

    return rpn_stack[0].can_be_true;
}

bool MergeTreeIndexConditionBloomFilter::extractAtomFromTree(const RPNBuilderTreeNode & node, RPNElement & out)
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

    if (traverseFunction(node, out, nullptr /*parent*/))
        return true;

    /// A 0/1 function used as the predicate selects the same rows as `f = 1`, e.g. `has(arr, 'x')` with `INDEX i has(arr, 'x')`.
    if (node.isFunction() && node.toFunctionNode().getFunctionBase()->isBooleanValued())
    {
        out = RPNElement();
        return traverseTreeEquals("equals", node, make_intrusive<DataTypeUInt8>(), Field(UInt64(1)), out, nullptr);
    }

    return false;
}

namespace
{

/// Hash the JSON path string and append a predicate entry for bloom filter index.
void fillJSONPathBloomPredicate(
    const JSONSubcolumnIndexInfo & json_info,
    const Block & header,
    MergeTreeIndexConditionBloomFilter::RPNElement & out)
{
    const DataTypePtr & index_type = header.getByPosition(json_info.header_position).type;
    const auto actual_type = BloomFilter::getPrimitiveType(index_type);
    Field path_field(json_info.path);
    out.predicate.emplace_back(std::make_pair(
        json_info.header_position,
        BloomFilterHash::hashWithField(actual_type.get(), path_field)));
}

}

bool MergeTreeIndexConditionBloomFilter::traverseFunction(const RPNBuilderTreeNode & node, RPNElement & out, const RPNBuilderTreeNode * parent)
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
    if (function_name == "isNotNull" && arguments_size == 1)
    {
        auto arg = function.getArgumentAt(0);
        if (auto json_info = tryMatchNodeToJSONIndex(arg, json_index_columns, "JSONAllPaths", json_argument_types, is_shadowing_json_subcolumn))
        {
            /// Where a missing path does not read NULL, e.g. for a non-Nullable type, isNotNull holds there.
            auto missing_path_column = createMissingJSONPathColumn(arg);
            if (!missing_path_column || !missing_path_column->isNullAt(0))
                return false;

            fillJSONPathBloomPredicate(*json_info, header, out);
            out.function = RPNElement::FUNCTION_HAS;
            return true;
        }
    }

    /// `empty(s)` of a string is the same as `s = ''`: `ConvertEmptyStringComparisonToFunctionPass` rewrites the latter to the former.
    if (function_name == "empty" && arguments_size == 1 && parent == nullptr)
    {
        auto arg = function.getArgumentAt(0);
        if (isString(removeNullable(removeLowCardinality(arg.getDAGNode()->result_type))))
            return traverseTreeEquals("equals", arg, make_intrusive<DataTypeString>(), Field(String()), out, nullptr);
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
        /// A bloom filter only answers "may be present", so a negated set atom holds for any granule
        /// that has one other value and can never skip one.
        if (function_name == "notIn" || function_name == "globalNotIn" || function_name == "notNullIn"
            || function_name == "globalNotNullIn")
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
        function_name == "hasAll" ||
        function_name == "hasSubstr" ||
        function_name == "startsWith" ||
        function_name == "endsWith")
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

/// True when converting the constant to the element type yields the exact bytes the index holds, so
/// hashing it is equivalent to the comparison. Floats are excluded: `-0.0` equals but hashes apart.
/// A caller that declines every floating-point zero itself passes `float_zeros_checked`, and then a
/// float of the same type as the element is exact.
static bool bloomFilterHashDomainMatches(
    const DataTypePtr & value_type, const DataTypePtr & nested_type, bool float_zeros_checked = false)
{
    if (!value_type)
        return false;

    auto value = removeLowCardinalityAndNullable(value_type);
    auto element = removeLowCardinalityAndNullable(nested_type);

    if (isFloat(value) || isFloat(element))
        return float_zeros_checked && value->equals(*element);

    return (isInteger(value) && isInteger(element)) || value->equals(*element);
}

/// `Bool`, or a customization of `UInt8` that converts like it: `SimpleAggregateFunction(any, Bool)` is
/// a `UInt8` with a custom name and no child types, and a conversion to it collapses every non-zero
/// number to `true` as well. This is the predicate the conversion code uses.
static bool isBoolOrBoolCustomization(const IDataType & type)
{
    return isBool(type.getPtr()) || isSimpleAggregateFunctionOfBool(type);
}

/// The same for the elements of a set of `IN`. Set membership is not the numeric comparison `equals`
/// does: `Set::castToKeyType` converts the left-hand side to the type of the set, and a conversion to
/// `Bool` collapses every non-zero number to `true`, so `2 IN (SELECT true)` holds while casting the
/// set back to the index type hashes only `1`. In the other direction casting an integer set to a
/// `Bool` index collapses the element `2` to `1`, while the stored byte `2` matches it at runtime.
/// Even a `Bool` set over a `Bool` index is not exact, because a `Bool` column can hold a byte other
/// than 0 and 1 (e.g. through `reinterpret`). The index declines whenever a `Bool` is involved.
static bool bloomFilterSetHashDomainMatches(
    const DataTypePtr & set_type, const DataTypePtr & nested_type, bool float_zeros_checked = false)
{
    if (!set_type)
        return false;

    if (anyInTypeTree(*set_type, isBoolOrBoolCustomization) || anyInTypeTree(*nested_type, isBoolOrBoolCustomization))
        return false;

    return bloomFilterHashDomainMatches(set_type, nested_type, float_zeros_checked);
}

/// `equals`, `has` and `mapContainsValue` compare an `Enum` with a number numerically, including a
/// floating-point, a wide integer or a `Decimal` constant, while `convertFieldToType` brings to an
/// `Enum` only an `Int64`, a `UInt64` and the name of an enum value, and throws `TYPE_MISMATCH` for the
/// rest. The index declines for those instead of making a query fail that succeeds without it.
static bool isConstantUnconvertibleToEnum(const Field & value_field, const IDataType & actual_type)
{
    if (!isEnum(actual_type))
        return false;

    switch (value_field.getType())
    {
        case Field::Types::Null:
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::String:
            return false;
        default:
            return true;
    }
}

/// The recipe `equals` uses to hash a constant against an index element: the comparison is
/// padding-aware for the string family while the hash is over the exact bytes, so a constant that
/// cannot be brought to the element's exact byte form has to make the index decline instead of
/// hashing a value no granule can hold. Returns a null `Field` (the `convertFieldToType` convention)
/// in that case.
static Field coerceConstantForBloomFilterHash(
    const Field & value_field, const DataTypePtr & value_type, const DataTypePtr & actual_type)
{
    if (isConstantUnconvertibleToEnum(value_field, *actual_type))
        return {};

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
            return {};

        if (fixed_index_type && fixed_index_type->getN() < constant_bytes)
            return {};
    }

    /// `equals` compares a `FixedString(16)` with an `IPv6` as its binary representation, while
    /// `convertFieldToType` would give the text form, which no granule holds.
    if (value_field.getType() == Field::Types::IPv6 && isFixedString(actual_type))
    {
        if (assert_cast<const DataTypeFixedString &>(*actual_type).getN() != IPV6_BINARY_LENGTH)
            return {};

        WriteBufferFromOwnString buf;
        DataTypeIPv6().getDefaultSerialization()->serializeBinary(value_field, buf, {});
        return buf.str();
    }

    /// `equals` compares a `DateTime64` with a floating-point constant by converting both sides to
    /// `Float64`, so several stored ticks can compare equal to one constant: a `DateTime64` is stored
    /// in up to 18 digits, more than a `Float64` keeps, and both `1767225600.000000000` and
    /// `1767225600.000000001` of a `DateTime64(9)` equal `toFloat64(1767225600)`. Converting the
    /// constant yields only one of them, and the granules holding the others would be pruned.
    if (value_field.getType() == Field::Types::Float64 && WhichDataType(actual_type).isDateTime64())
        return {};

    /// `equals` compares an `IPv4` constant with an integer numerically, while `convertFieldToType`
    /// throws `TYPE_MISMATCH` for an `IPv4` `Field` and a numeric type. Hash the number that is
    /// compared; for any other type that is not an `IPv4` itself the index declines.
    if (value_field.getType() == Field::Types::IPv4 && !WhichDataType(actual_type).isIPv4())
    {
        if (!isNativeInteger(actual_type) || isBoolOrBoolCustomization(*actual_type))
            return {};
        return convertFieldToType(Field(static_cast<UInt64>(value_field.safeGet<IPv4>().toUnderType())), *actual_type);
    }

    /// `equals` compares a `DateTime` with a signed integer numerically, while `convertFieldToType`
    /// accepts only a `UInt64` `Field` for a `DateTime` and throws `TYPE_MISMATCH` for an `Int64`.
    /// A non-negative value is the same number as a `UInt64`; a negative one equals no stored value,
    /// and the index declines instead of hashing it.
    if (value_field.getType() == Field::Types::Int64 && WhichDataType(actual_type).isDateTime())
    {
        const Int64 signed_value = value_field.safeGet<Int64>();
        if (signed_value < 0)
            return {};
        return convertFieldToType(Field(static_cast<UInt64>(signed_value)), *actual_type, value_type.get());
    }

    /// Likewise for a `Float64` constant: `equals` compares it with the seconds of a `DateTime`
    /// numerically, and `convertFieldToType` throws `TYPE_MISMATCH`. Only a whole number of seconds
    /// that fits `UInt32` can equal a stored value; the index declines for everything else, and for
    /// the wide integers, which `convertFieldToType` does not accept for a `DateTime` either.
    if (WhichDataType(actual_type).isDateTime())
    {
        switch (value_field.getType())
        {
            case Field::Types::Float64:
            {
                /// A non-finite value equals no stored value, and converting a `NaN` to an integer is
                /// undefined behavior, which `accurate::convertNumeric` does not guard against.
                const Float64 float_value = value_field.safeGet<Float64>();
                if (!std::isfinite(float_value))
                    return {};

                UInt32 seconds = 0;
                if (!accurate::convertNumeric<Float64, UInt32, true>(float_value, seconds))
                    return {};
                return convertFieldToType(Field(static_cast<UInt64>(seconds)), *actual_type, value_type.get());
            }
            case Field::Types::UInt128:
            case Field::Types::Int128:
            case Field::Types::UInt256:
            case Field::Types::Int256:
                return {};
            default:
                break;
        }
    }

    /// `equals` compares an `IPv4` with an `IPv6` as the IPv4-mapped `IPv6` address, and an `IPv4`
    /// with an integer numerically, while `convertFieldToType` brings to `IPv4` only an `IPv4`, a
    /// `UInt64` and a string, and to `IPv6` only an `IPv6`, a string and a `FixedString(16)` (handled
    /// above for the reverse direction), and throws `TYPE_MISMATCH` for the rest. The index declines
    /// for those instead of making a query fail that succeeds without it.
    if (WhichDataType(actual_type).isIPv4()
        && value_field.getType() != Field::Types::IPv4
        && value_field.getType() != Field::Types::UInt64
        && value_field.getType() != Field::Types::String)
        return {};

    if (WhichDataType(actual_type).isIPv6()
        && value_field.getType() != Field::Types::IPv6
        && value_field.getType() != Field::Types::String)
        return {};

    /// `Bool` (and `SimpleAggregateFunction(any, Bool)`) is stored as `UInt8`, and a column can hold a byte other than 0 and 1 (e.g. through
    /// `reinterpret`). `equals` compares that byte with an integer constant numerically, while the
    /// non-strict `convertFieldToType` clamps any non-zero integer to `true`, so `2` would be hashed
    /// as `1` and the granule holding the byte `2` pruned. Hash the number that is compared; one
    /// outside of `UInt8` equals no stored value, and the index declines.
    if (isBoolOrBoolCustomization(*actual_type)
        && !(value_type && isBoolOrBoolCustomization(*removeLowCardinalityAndNullable(value_type))))
    {
        if (value_field.getType() == Field::Types::UInt64)
        {
            const UInt64 unsigned_value = value_field.safeGet<UInt64>();
            if (unsigned_value > std::numeric_limits<UInt8>::max())
                return {};
            return Field(unsigned_value);
        }

        if (value_field.getType() == Field::Types::Int64)
        {
            const Int64 signed_value = value_field.safeGet<Int64>();
            if (signed_value < 0 || signed_value > std::numeric_limits<UInt8>::max())
                return {};
            return Field(static_cast<UInt64>(signed_value));
        }
    }

    return convertFieldToType(value_field, *actual_type, value_type.get());
}

/// The value type of the map a lookup resolved by `tryResolveMapInfoFromNode` reads from. A missing key
/// yields the default of this type. The result type of `arrayElement(m, key)` is not it: `arrayElement`
/// also makes the result `Nullable` when the key argument is nullable, while for a non-NULL key that is
/// absent it still returns the default of the map's own value type, not `NULL`. A `map.key_<serialized_key>`
/// subcolumn has exactly the value type of the map.
static DataTypePtr getLookedUpMapValueType(const RPNBuilderTreeNode & key_node)
{
    if (key_node.isFunction())
    {
        auto key_node_function = key_node.toFunctionNode();
        if (key_node_function.getFunctionName() == "arrayElement")
        {
            const auto * map_node = key_node_function.getArgumentAt(0).getDAGNode();
            const auto * map_type = map_node ? typeid_cast<const DataTypeMap *>(map_node->result_type.get()) : nullptr;
            if (!map_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a `Map` as the first argument of `arrayElement` resolved to a map index");
            return map_type->getValueType();
        }
    }

    return key_node.getDAGNode()->result_type;
}

/// The value `arrayElement` yields for a missing map key: the column default (`insertDefault`), which is
/// not always `getDefault` of the type (`Date32` has `1900-01-01` as the latter but zero, `1970-01-01`,
/// as the former). `Enum` keeps `getDefault`, because its zero need not be a valid enum value; the
/// callers check the zero of an `Enum` separately.
static ColumnPtr createMissingMapValueColumn(const DataTypePtr & map_value_type)
{
    if (isEnum(removeLowCardinalityAndNullable(map_value_type)))
        return map_value_type->createColumnConstWithDefaultValue(1);

    auto column = map_value_type->createColumn();
    column->insertDefault();
    return ColumnConst::create(std::move(column), 1);
}

/// Whether an `Enum` is nested in a composite map value type, e.g. `Tuple(Enum8('a' = 1))`. Its column
/// default holds the zero of that `Enum`, which need not be a valid value, so converting the default
/// to the type of a constant or a set (`'a'`) throws `UNKNOWN_ELEMENT_OF_ENUM`. Nothing can be
/// concluded about a missing key then, and the callers decline the index.
static bool hasNestedEnum(const DataTypePtr & map_value_type)
{
    const auto nested_type = removeLowCardinalityAndNullable(map_value_type);
    return !isEnum(nested_type) && anyInTypeTree(*nested_type, [](const IDataType & type) { return isEnum(type); });
}

/// Whether `equals(<default of the map's value type>, constant)` holds, i.e. whether a row without
/// the key can satisfy `m['k'] = constant`: `arrayElement` yields the value type's default for a
/// missing key. The comparison is padding-aware for the string family (`'\0'` equals the
/// `FixedString(3)` default, and so does any all-zero string of any length) and type-converting
/// elsewhere, so the question is asked of `equals` itself, with the same argument types the query
/// has, instead of re-deriving the rules from the constant's own type.
static bool missingMapKeyMayCompareEqual(
    const DataTypePtr & map_value_type, const DataTypePtr & value_type, const Field & value_field, const ContextPtr & context)
{
    /// A `Variant`, `Dynamic` or `JSON` constant is rebuilt below from its `Field`, which loses its active
    /// type: a `FixedString` becomes a `String` (`''` equals `toFixedString('', 1)` but not `'\0'`), and a
    /// `Date32` becomes an `Int16`, which `equals` may even reject. The same holds for such a type nested
    /// anywhere in the constant, e.g. `Tuple(Dynamic)`. So `equals` would answer for the wrong types;
    /// assume the worst for every such constant.
    const bool constant_has_erased_type = anyInTypeTree(*value_type, [](const IDataType & type)
    {
        const WhichDataType which(type);
        return which.isVariant() || which.isDynamic() || which.isObject();
    });
    if (constant_has_erased_type || hasNestedEnum(map_value_type))
        return true;

    ColumnsWithTypeAndName arguments
    {
        /// Materialized, so that the comparison is of a column with a constant, as for the map expression at
        /// runtime: `equals` of two constants parses a `String` default as a literal of the other side's
        /// type (e.g. `''` as an `Enum` name), unlike a `String` column.
        {createMissingMapValueColumn(map_value_type)->convertToFullColumnIfConst(), map_value_type, "default"},
        {value_type->createColumnConst(1, value_field), value_type, "constant"},
    };

    auto equals = FunctionFactory::instance().get("equals", context)->build(arguments);
    auto result = equals->execute(arguments, equals->getResultType(), 1, /*dry_run=*/ false)->convertToFullColumnIfConst();

    /// A `Nullable` value type compares as NULL for a missing key, which never selects the row.
    Field result_field;
    result->get(0, result_field);
    return !result_field.isNull() && result_field.safeGet<UInt64>() != 0;
}

/// LEFT ARRAY JOIN is arrayJoin(emptyArrayToSingle(col)), the default element it adds is not in an index on col.
/// The index may be on the array itself or on its lossless conversion.
static std::optional<size_t> findArrayJoinIndexPosition(
    const RPNBuilderTreeNode & wrapped_node, const Block & header, const ActionsDAG::NodeRawConstPtrs & index_nodes, bool & padded)
{
    auto find = [&](const RPNBuilderTreeNode & array)
    {
        if (auto position = findIndexPosition(header, index_nodes, array))
            return position;
        return findIndexPosition(header, index_nodes, unwrapLosslessConversion(array));
    };

    if (auto position = find(wrapped_node))
        return position;

    const auto node = unwrapLosslessConversion(wrapped_node);
    if (!node.isFunction() || node.toFunctionNode().getFunctionName() != "emptyArrayToSingle")
        return std::nullopt;
    padded = true;
    auto position = find(node.toFunctionNode().getArgumentAt(0));
    if (!position)
        return std::nullopt;

    /// The padded element must be the default of the index element type, which a conversion
    /// that adds or drops `Nullable` changes.
    const auto * padded_array_type = typeid_cast<const DataTypeArray *>(node.getDAGNode()->result_type.get());
    const auto * index_array_type = typeid_cast<const DataTypeArray *>(header.getByPosition(*position).type.get());
    if (!padded_array_type || !index_array_type
        || padded_array_type->getNestedType()->getDefault() != index_array_type->getNestedType()->getDefault())
        return std::nullopt;
    return position;
}

/// True if `column` holds the element LEFT ARRAY JOIN pads an empty array with: the default of `element_type`.
static bool containsPaddedElement(const IColumn & column, const IDataType & element_type)
{
    if (element_type.isDefaultInsertTrivial())
        return column.getNumberOfDefaultRows() != 0;

    auto padded_column = element_type.createColumn();
    element_type.insertDefaultInto(*padded_column);
    const Field padded_element = (*padded_column)[0];
    for (size_t row = 0; row < column.size(); ++row)
        if (column[row] == padded_element)
            return true;
    return false;
}

bool MergeTreeIndexConditionBloomFilter::traverseTreeIn(
    const String & function_name,
    const RPNBuilderTreeNode & wrapped_key_node,
    const ConstSetPtr & prepared_set,
    const DataTypePtr & type,
    const ColumnPtr & column,
    RPNElement & out)
{
    const auto key_node = unwrapLosslessConversion(wrapped_key_node);

    if (auto key_position = findIndexPosition(header, index_nodes, key_node))
    {
        size_t row_size = column->size();
        size_t position = *key_position;
        const DataTypePtr & index_type = header.getByPosition(position).type;

        /// A set coming from a subquery or a table keeps its own element type, and `castColumn` of a
        /// `FixedString` element to a `String` index strips the trailing zeros the comparison honours,
        /// so the hash would match no granule and every granule would be pruned. `traverseTreeEquals`
        /// guards the same way. A literal `IN` list is coerced to the left-hand-side type at set build
        /// and is byte-exact already. A floating-point set of the index type is exact too, because
        /// a set with a zero, the only value that compares equal to another representation, is
        /// declined below.
        if (!bloomFilterSetHashDomainMatches(type, index_type, /* float_zeros_checked = */ true))
            return false;

        /// A NULL of a set built for `toNullable(key)` does not cast to the key type and matches no stored value.
        const auto * nullable_column = typeid_cast<const ColumnNullable *>(column.get());
        if (nullable_column && !index_type->isNullable())
        {
            auto null_map = nullable_column->tryGetNullMapData();
            if (null_map && std::ranges::any_of(*null_map, [](UInt8 is_null) { return is_null != 0; }))
                return false;
        }

        const auto & converted_column = castColumn(ColumnWithTypeAndName{column, type, ""}, index_type);

        /// An `Array` index holds one hash per element, so a set array is looked up by its elements
        /// and an empty one has no hash that can stand for it. Contribute no predicate at all: a
        /// tuple `IN` shares this element, and a sibling component would re-enable the lookup.
        if ((function_name == "in" || function_name == "globalIn")
            && setHasEmptyArray(index_type, converted_column, row_size))
            return false;

        /// `IN` matches `-0.` and `0.` as equal (the set holds only `0.`), but the index stores the hash of
        /// the original representation, so a granule with only `-0.` would be skipped. Do not use the index then.
        /// Check the set elements before the conversion as well: a zero converted to a `String` index type is `'0'`,
        /// while `IN` compares in the type of the set, where the stored `'-0'` is equal to it.
        for (size_t i = 0; i < row_size; ++i)
            if (anyFieldSatisfies((*column)[i], isFloatZeroField) || anyFieldSatisfies((*converted_column)[i], isFloatZeroField))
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

        /// Check safety: if a missing path does not read NULL and the set contains what it reads,
        /// we cannot skip granules where the path is absent.
        auto default_column_to_check = createMissingJSONPathColumn(key_node);
        if (!default_column_to_check)
            return false;

        if (!default_column_to_check->isNullAt(0))
        {
            ColumnWithTypeAndName default_column_with_type_to_check{default_column_to_check, key_type, ""};
            ColumnsWithTypeAndName default_columns_with_type_to_check = {default_column_with_type_to_check};
            auto result = prepared_set->execute(default_columns_with_type_to_check, false);
            const auto & result_data = assert_cast<const ColumnUInt8 &>(*result).getData();
            if (result_data[0])
                return false;
        }

        fillJSONPathBloomPredicate(*json_info, header, out);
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

        /// A missing key yields the default of the map value type, and `Set::execute` casts it to the
        /// set's element type before the membership check, exactly as at runtime. So probe the set
        /// with that default (e.g. `0` of `UInt8` matches the `String` set element `'0'`), and keep
        /// the probe with the set's own default so nothing that declined before starts using the index.
        auto set_contains_default_of = [&](const ColumnPtr & default_column, const DataTypePtr & default_type)
        {
            ColumnsWithTypeAndName default_columns_with_type_to_check = {{default_column->convertToFullColumnIfConst(), default_type, ""}};
            auto set_contains_default_value_predicate_column = prepared_set->execute(default_columns_with_type_to_check, false /*negative*/);
            return assert_cast<const ColumnUInt8 &>(*set_contains_default_value_predicate_column).getData()[0] != 0;
        };

        const auto map_value_type = getLookedUpMapValueType(key_node);
        if (hasNestedEnum(map_value_type))
            return false;

        /// `Set::execute` converts a probe of another type leniently only to a set element type that
        /// can be inside `Nullable` and is not a `Tuple`; otherwise the cast is strict, so the default
        /// of `Tuple(String)` (`('')`) throws `CANNOT_PARSE_TEXT` against a `Tuple(UInt8)` set, although
        /// the stored values are valid. Nothing can be concluded about a missing key then: decline.
        /// Nullability is kept in the comparison: the default of `Nullable(Tuple(UInt8))` is `NULL`,
        /// which throws `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN` against a `Tuple(UInt8)` set.
        const auto set_element_type = removeLowCardinalityAndNullable(type);
        if ((!set_element_type->canBeInsideNullable() || isTuple(set_element_type))
            && !removeLowCardinality(map_value_type)->equals(*removeLowCardinality(type)))
            return false;

        /// Even the lenient conversion throws `UNKNOWN_ELEMENT_OF_ENUM` instead of returning NULL when the
        /// probe is not a valid value of an `Enum` set element type: the default `''` of a `String` map
        /// value against an `Enum8('a' = 1, 'b' = 2)` set, although the stored values are valid. Probe an
        /// `Enum` set only with the default of the same `Enum`, which is a valid value; otherwise decline.
        if (anyInTypeTree(*set_element_type, [](const IDataType & element_type) { return isEnum(element_type); })
            && !removeLowCardinalityAndNullable(map_value_type)->equals(*set_element_type))
            return false;

        if (set_contains_default_of(type->createColumnConstWithDefaultValue(1), type)
            || set_contains_default_of(createMissingMapValueColumn(map_value_type), map_value_type))
            return false;

        /// Over `Enum` map values `arrayElement` returns the zero of the underlying integer for a missing key,
        /// which is not necessarily the default value of the `Enum` (its first value), so check it as well.
        /// Over `Nullable(Enum)` map values a missing key gives `NULL` rather than the zero, so this is not needed.
        if (isEnum(removeLowCardinality(map_value_type)))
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
            /// For mapKeys we serialize key argument with bloom filter
            size_t position = map_info->keys_index_position;
            const DataTypePtr & index_type = header.getByPosition(position).type;
            const DataTypePtr actual_type = BloomFilter::getPrimitiveType(index_type);
            out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), map_info->key_field)));
        }
        else if (map_info->has_values_index)
        {
            /// For mapValues we serialize set with bloom filter
            size_t row_size = column->size();
            size_t position = map_info->values_index_position;
            const DataTypePtr & index_type = header.getByPosition(position).type;
            const auto & array_type = assert_cast<const DataTypeArray &>(*index_type);
            const auto & array_nested_type = array_type.getNestedType();

            /// Same as for a set over a plain column above: the set keeps its own element type, and
            /// `castColumn` of a `FixedString` element to the map's `String` value type strips the
            /// trailing zeros the comparison honours, so the hash would match no granule.
            if (!bloomFilterSetHashDomainMatches(type, array_nested_type))
                return false;

            /// Same as for a set over a plain column above: a NULL of a subquery or table set does not
            /// cast to a non-`Nullable` value type and matches no stored value.
            const auto * nullable_column = typeid_cast<const ColumnNullable *>(column.get());
            if (nullable_column && !array_nested_type->isNullable())
            {
                auto null_map = nullable_column->tryGetNullMapData();
                if (null_map && std::ranges::any_of(*null_map, [](UInt8 is_null) { return is_null != 0; }))
                    return false;
            }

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

    /// `arrayJoin(col) IN (set)` needs a set element in the granule, same as `hasAny(col, set)`.
    /// `notIn` is not derivable: a granule holding a set element still yields rows outside the set.
    /// `nullIn` over a NULL-free set selects the same rows as `in`.
    const bool is_in = function_name == "in" || function_name == "globalIn";
    const bool is_null_in = (function_name == "nullIn" || function_name == "globalNullIn")
        && prepared_set && prepared_set->getDataTypes().size() == 1 && !prepared_set->hasNull();
    if (!is_in && !is_null_in)
        return false;
    if (!column)
        return false;

    auto array_join_argument = key_node.getArrayJoinArgument();
    if (!array_join_argument)
        return false;

    bool padded = false;
    auto array_position = findArrayJoinIndexPosition(*array_join_argument, header, index_nodes, padded);
    if (!array_position)
        return false;

    size_t position = *array_position;
    const auto * array_type = typeid_cast<const DataTypeArray *>(header.getByPosition(position).type.get());
    if (!array_type)
        return false;

    const auto & array_nested_type = array_type->getNestedType();
    if (!bloomFilterSetHashDomainMatches(type, array_nested_type))
        return false;

    /// A NULL of a set, e.g. inside a tuple element, does not cast to a non-`Nullable` element type and matches no element.
    const auto * nullable_column = typeid_cast<const ColumnNullable *>(column.get());
    auto null_map = nullable_column ? nullable_column->tryGetNullMapData() : std::nullopt;
    if (null_map && !canContainNull(*array_nested_type)
        && std::ranges::any_of(*null_map, [](UInt8 is_null) { return is_null != 0; }))
        return false;

    const auto & converted_column = castColumn(ColumnWithTypeAndName{column, type, ""}, array_nested_type);
    if (padded && containsPaddedElement(*converted_column, *array_nested_type))
        return false;

    out.predicate.emplace_back(
        std::make_pair(position, BloomFilterHash::hashWithColumn(array_nested_type, converted_column, 0, column->size())));
    out.function = RPNElement::FUNCTION_HAS_ANY;
    return true;
}


/// The array-search functions coerce the constant with CAST before comparing it to the elements:
/// `hasAny`/`hasAll`/`hasSubstr`, `startsWith`/`endsWith` over arrays, and `has`/`indexOf` over a `FixedString` element,
/// cast both sides to the least supertype (hasAllAny.h, FunctionStartsEndsWith.h, arrayIndex.h `executeGeneric`), and `has`/`indexOf` over a `LowCardinality`
/// element cast the constant straight to the dictionary type (LowCardinalityExecutionHelpers.h
/// `dictionaryIndexForConstant`). A CAST of `FixedString` to `String` strips the trailing zero
/// padding, while `convertFieldToType` keeps it, so the index hashed a value the function never
/// compares and wrongly pruned granules.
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

        trimRight(value, '\0');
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
/// `FixedString` (arrayIndex.h `executeGeneric`, hasAllAny.h, FunctionStartsEndsWith.h). Do the same, and return the value of the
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
        trimRight(name, '\0');

    return tryConvertFieldToType(Field(std::move(name)), *enum_type, nullptr, {}, /* strict */ true);
}

static Field convertConstantForArrayIndexFunction(
    const Field & value_field, const DataTypePtr & value_type, const DataTypePtr & nested_type, const DataTypePtr & actual_type)
{
    if (auto enum_value = tryConvertEnumNameConstant(value_field, value_type, actual_type))
        return std::move(*enum_value);

    if (isConstantUnconvertibleToEnum(value_field, *actual_type))
        return {};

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
    /// number as seconds, which hashes something the column can never hold. Every other call in this
    /// file passes the same hint.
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

        if (isConstantUnconvertibleToEnum(f, *actual_type))
            return nullptr;

        /// `has`, `hasAny`, `hasAll`, `hasSubstr`, `startsWith` and `endsWith` compare a `String` or `FixedString` constant with an `Enum` by the name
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

        /// `-0.` and `0.` compare equal, while the index stores the hash of each value's bits,
        /// so a granule holding only the other zero would be skipped.
        if (isFloatZeroField(converted))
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


bool MergeTreeIndexConditionBloomFilter::traverseTreeEquals(
    const String & function_name,
    const RPNBuilderTreeNode & wrapped_key_node,
    const DataTypePtr & value_type,
    const Field & value_field,
    RPNElement & out,
    const RPNBuilderTreeNode * parent)
{
    const auto key_node = unwrapLosslessConversion(wrapped_key_node);
    auto key_column_name = key_node.getColumnName();

    /// `arrayJoin(col) = const` needs an element equal to the constant, same as `has(col, const)`.
    /// `notEquals` is not derivable: a granule holding the constant still yields differing rows.
    if (function_name == "equals")
    {
        if (auto array_join_argument = key_node.getArrayJoinArgument())
        {
            bool padded = false;
            if (auto array_position = findArrayJoinIndexPosition(*array_join_argument, header, index_nodes, padded))
            {
                size_t position = *array_position;
                const auto * array_type = typeid_cast<const DataTypeArray *>(header.getByPosition(position).type.get());
                if (array_type && bloomFilterHashDomainMatches(value_type, array_type->getNestedType()))
                {
                    const DataTypePtr actual_type = BloomFilter::getPrimitiveType(array_type->getNestedType());
                    if (!validate_enum_literals_in_operators && isUnknownEnumElement(*actual_type, value_field))
                    {
                        out.function = RPNElement::ALWAYS_FALSE;
                        return true;
                    }

                    /// The same recipe as `equals` on a column: the domain check above admits any pair of
                    /// integers, and a plain `convertFieldToType` would clamp an integer to `true` for a `Bool`.
                    auto converted_field = coerceConstantForBloomFilterHash(value_field, value_type, actual_type);
                    if (converted_field.isNull())
                        return false;

                    if (padded && containsPaddedElement(*array_type->getNestedType()->createColumnConst(1, converted_field), *array_type->getNestedType()))
                        return false;

                    out.function = RPNElement::FUNCTION_HAS;
                    out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), converted_field)));
                    return true;
                }
            }
        }
    }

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
                    /// The function coerces the constant by the element type it sees, which may differ in `LowCardinality`.
                    DataTypePtr nested_type = array_type->getNestedType();
                    if (const auto * wrapped_array_type = typeid_cast<const DataTypeArray *>(wrapped_key_node.getDAGNode()->result_type.get()))
                        nested_type = wrapped_array_type->getNestedType();

                    const DataTypePtr actual_type = BloomFilter::getPrimitiveType(array_type->getNestedType());
                    Field converted_field = convertConstantForArrayIndexFunction(value_field, value_type, nested_type, actual_type);
                    if (converted_field.isNull())
                        return false;

                    out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), converted_field)));
                }
            }
            else if (function_name == "has")
            {
                /// `has(<constant array>, <indexed scalar>)` compares `Field`s directly
                /// (arrayIndex.h `executeConst`), so it needs the padded form and no coercion;
                /// a string searched for an `Enum` is compared by its name.
                const DataTypePtr actual_type = BloomFilter::getPrimitiveType(index_type);
                ColumnPtr column = createColumnFromConstantArray(value_field, value_type, actual_type, /*coerce_like_search_function=*/ false);

                if (!column)
                    return false;

                out.function = RPNElement::FUNCTION_HAS_ANY;
                out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithColumn(actual_type, column, 0, column->size())));
            }
        }
        else if (function_name == "hasAny" || function_name == "hasAll" || function_name == "hasSubstr" || function_name == "startsWith" || function_name == "endsWith")
        {
            if (!array_type)
                return false;

            const DataTypePtr actual_type = BloomFilter::getPrimitiveType(array_type->getNestedType());

            /// `hasSubstr`, `startsWith` and `endsWith` compare the needle with the elements in their least
            /// supertype, while `createColumnFromConstantArray` converts the needle straight to the element type.
            /// For other type pairs that conversion can throw where the comparison does not (a `Float64` or
            /// undeclared integer needle against `Enum` elements, an `IPv4` needle against `UInt32` elements),
            /// or hash another value than the compared one (a date or time needle, whose common type can be
            /// interpreted in the session time zone), so use the index only for the pairs where both agree:
            /// an empty needle, the same type (a float zero is declined per value), integers (see
            /// `bloomFilterHashDomainMatches`), and strings against strings or `Enum` names, which
            /// `createColumnFromConstantArray` coerces like the cast.
            if (function_name != "hasAny" && function_name != "hasAll")
            {
                const auto * value_array_type = value_type
                    ? typeid_cast<const DataTypeArray *>(removeLowCardinalityAndNullable(value_type).get())
                    : nullptr;
                if (!value_array_type)
                    return false;

                const DataTypePtr value_element_type = removeLowCardinalityAndNullable(value_array_type->getNestedType());
                const bool converts_like_supertype = isNothing(value_element_type)
                    || value_element_type->equals(*actual_type)
                    || bloomFilterHashDomainMatches(value_element_type, actual_type)
                    || (isStringOrFixedString(value_element_type) && (isStringOrFixedString(actual_type) || isEnum(actual_type)));
                if (!converts_like_supertype)
                    return false;
            }

            ColumnPtr column = createColumnFromConstantArray(value_field, value_type, actual_type, /*coerce_like_search_function=*/ true);

            if (!column)
                return false;

            /// Matching a constant subarray, prefix or suffix implies `hasAll` over its elements.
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

            /// With validation off, `equals` against a name the enum lacks is constant false for every row,
            /// so the conversion below must not throw; `KeyCondition` folds the same way.
            if (function_name == "equals" && !validate_enum_literals_in_operators && isUnknownEnumElement(*actual_type, value_field))
            {
                out.function = RPNElement::ALWAYS_FALSE;
                return true;
            }

            /// Where equality compares zero-padded, the constant can equal a stored value of a different byte
            /// length, while the index holds only the hash of each value's exact bytes. It is then usable only
            /// for a `FixedString(N)` index at least as wide, where padding gives the one value that can match.
            auto converted_field = coerceConstantForBloomFilterHash(value_field, value_type, actual_type);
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

        if (!isJSONPathFilterSafe(key_node, value_field, value_type))
            return false;

        out.function = RPNElement::FUNCTION_EQUALS;
        fillJSONPathBloomPredicate(*json_info, header, out);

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

        if (isConstantUnconvertibleToEnum(value_field, *actual_type))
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
              *
              * `getDefault` returns the empty `Field` for `FixedString`, while a missing key
              * materializes as `N` zero bytes, so the raw default is not the value the comparison
              * sees. Test the constant against the materialized default the way the `IN` path
              * above does, and keep the raw default for the types whose two forms coincide.
              *
              * Both of those are defaults of the constant's own type, and the comparison happens in
              * the map's value type instead: `m['absent'] = '\0'` is true over
              * `Map(String, FixedString(3))` because `equals` zero-pads the shorter `String` side,
              * although `'\0'` is no default of `String`. So also ask `equals` itself whether the
              * value type's default can match the constant, and decline the index if it can.
              */
            auto default_column = value_type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst();
            Field materialized_default;
            default_column->get(0, materialized_default);

            if (value_field == materialized_default || value_field == value_type->getDefault())
                return false;

            const auto map_value_type = getLookedUpMapValueType(key_node);
            if (missingMapKeyMayCompareEqual(map_value_type, value_type, value_field, getContext()))
                return false;

            /// With validation off, `equals` against a name the enum lacks is constant false for every row,
            /// so the coercion of the constant to the `mapValues` index type below must not throw.
            /// Only `mapKeys` may be the indexed expression, so the map values need not be a type the index
            /// supports (e.g. `Array(Array(UInt8))`): strip only the wrappers instead of `getPrimitiveType`.
            if (!validate_enum_literals_in_operators && isUnknownEnumElement(*removeLowCardinalityAndNullable(map_value_type), value_field))
            {
                out.function = RPNElement::ALWAYS_FALSE;
                return true;
            }

            /// Over `Enum` map values the constant can be the name of the enum value, a `String`, which has
            /// to be converted to the value of the enum before it is hashed and compared with the default.
            /// The default value of an `Enum` is not the default value of the type of the constant. For a
            /// missing key `arrayElement` returns the zero of the underlying integer, which is not necessarily
            /// the default value of the `Enum` (its first value), so decline the index for both.
            Field map_value_field = value_field;
            bool map_value_field_is_converted = false;
            {
                const DataTypePtr nested_map_value_type = removeLowCardinalityAndNullable(map_value_type);
                if (isEnum(nested_map_value_type))
                {
                    if (auto enum_value = tryConvertEnumNameConstant(value_field, value_type, nested_map_value_type))
                        map_value_field = std::move(*enum_value);
                    else
                        map_value_field = tryConvertFieldToType(value_field, *nested_map_value_type, value_type.get(), {}, /* strict */ true);

                    if (map_value_field.isNull() || map_value_field == Field(Int64(0)) || map_value_field == nested_map_value_type->getDefault())
                        return false;

                    map_value_field_is_converted = true;
                }
            }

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

            /// The `mapValues` index holds the map's value type, so the constant needs the same
            /// coercion the `equals`-on-a-column path applies: hashing a 2-byte `String` constant
            /// against granules that hashed 3-byte `FixedString` values matches nothing and prunes
            /// every granule. The key of a `mapKeys` index comes from the map type itself and is
            /// already in its stored form.
            /// A constant already converted to the `Enum` value type above is in its stored form.
            if (map_info->has_values_index && !map_info->has_keys_index && !map_value_field_is_converted)
            {
                const_value = coerceConstantForBloomFilterHash(const_value, value_type, actual_type);
                if (const_value.isNull())
                    return false;
            }

            out.predicate.emplace_back(std::make_pair(position, BloomFilterHash::hashWithField(actual_type.get(), const_value)));

            return true;
        }
    }

    return false;
}

MergeTreeIndexAggregatorBloomFilter::MergeTreeIndexAggregatorBloomFilter(
    size_t bits_per_row_, size_t hash_functions_, const Names & columns_name_)
    : bits_per_row(bits_per_row_), hash_functions(hash_functions_), index_columns_name(columns_name_), column_hashes(columns_name_.size())
{
    chassert(bits_per_row != 0);
    chassert(hash_functions != 0);
}

bool MergeTreeIndexAggregatorBloomFilter::empty() const
{
    return !total_rows;
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorBloomFilter::getGranuleAndReset()
{
    const auto granule = std::make_shared<MergeTreeIndexGranuleBloomFilter>(bits_per_row, hash_functions, column_hashes);
    total_rows = 0;
    column_hashes.clear();
    return granule;
}

void MergeTreeIndexAggregatorBloomFilter::update(const Block & block, size_t * pos, size_t limit)
{
    if (*pos >= block.rows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The provided position is not less than the number of block rows. "
                        "Position: {}, Block rows: {}.", *pos, block.rows());

    Block granule_index_block;
    size_t max_read_rows = std::min(block.rows() - *pos, limit);

    for (size_t column = 0; column < index_columns_name.size(); ++column)
    {
        const auto & column_and_type = block.getByName(index_columns_name[column]);
        /// A bloom filter only needs the set of distinct hashes, so for LowCardinality
        /// columns this returns one hash per distinct dictionary value present in the
        /// granule instead of one per row -- turning O(rows) hash-set inserts into
        /// O(distinct). For other columns it is one hash per row, as before.
        auto index_column = BloomFilterHash::hashWithColumnDistinct(column_and_type.type, column_and_type.column, *pos, max_read_rows);

        const auto & index_col = checkAndGetColumn<ColumnUInt64>(*index_column);
        const auto & index_data = index_col.getData();
        for (const auto & hash: index_data)
            column_hashes[column].insert(hash);
    }

    *pos += max_read_rows;
    total_rows += max_read_rows;
}

MergeTreeIndexBloomFilter::MergeTreeIndexBloomFilter(
    StorageMetadataPtr metadata_snapshot_,
    const IndexDescription & index_,
    size_t bits_per_row_,
    size_t hash_functions_)
    : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
    , bits_per_row(bits_per_row_)
    , hash_functions(hash_functions_)
{
    chassert(bits_per_row != 0);
    chassert(hash_functions != 0);
}

MergeTreeIndexGranulePtr MergeTreeIndexBloomFilter::createIndexGranule() const
{
    return std::make_shared<MergeTreeIndexGranuleBloomFilter>(bits_per_row, hash_functions, index.column_names.size());
}

MergeTreeIndexAggregatorPtr MergeTreeIndexBloomFilter::createIndexAggregator() const
{
    return std::make_shared<MergeTreeIndexAggregatorBloomFilter>(bits_per_row, hash_functions, index.column_names);
}

MergeTreeIndexConditionPtr MergeTreeIndexBloomFilter::createIndexCondition(const ActionsDAG::Node * predicate, ContextPtr context) const
{
    return std::make_shared<MergeTreeIndexConditionBloomFilter>(
        predicate, context, index.sample_block, hash_functions, getMapSubcolumnShadowingCheck(), collectJSONIndexArgumentTypes(*index.expression),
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
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected type {} of bloom filter index.", type->getName());
    }
}

MergeTreeIndexPtr bloomFilterIndexCreator(
    StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & /*settings*/)
{
    double false_positive_rate = 0.025;

    if (index.arguments && !index.arguments->children.empty())
    {
        auto argument = getFieldFromIndexArgumentAST(index.arguments->children[0]);
        false_positive_rate = std::min<Float64>(1.0, std::max<Float64>(argument.safeGet<Float64>(), 0.0));
    }

    const auto & bits_per_row_and_size_of_hash_functions = BloomFilterHash::calculationBestPractices(false_positive_rate);

    return std::make_shared<MergeTreeIndexBloomFilter>(
        std::move(metadata_snapshot), index, bits_per_row_and_size_of_hash_functions.first, bits_per_row_and_size_of_hash_functions.second);
}

void bloomFilterIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & /*settings*/)
{
    assertIndexColumnsType(index.sample_block);

    /// The index hashing rejects an array of nullable elements (see `unwrapArraySlice` in
    /// `BloomFilterHash.h`), which `assertIndexColumnsType` does not notice because it looks at the
    /// primitive type only. Such an index is accepted at DDL and then fails every insert, merge and
    /// mutation of the table, and the natural recovery - `DROP INDEX` - is refused while one of those
    /// failed mutations is pending. Reject it here, like a nested array already is. Not on `ATTACH`:
    /// a table created before this check must still load, so that its index can be dropped.
    if (!is_stored_definition)
    {
        for (const auto & type : index.sample_block.getDataTypes())
        {
            const auto * array_type = typeid_cast<const DataTypeArray *>(type.get());
            if (array_type && array_type->getNestedType()->isNullable())
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected type {} of bloom filter index.", type->getName());
        }
    }

    if (index.arguments && index.arguments->children.size() > 1)
    {
        if (!is_stored_definition) /// This is for backward compatibility.
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "BloomFilter index cannot have more than one parameter.");
    }

    if (index.arguments && !index.arguments->children.empty())
    {
        auto argument = getFieldFromIndexArgumentAST(index.arguments->children[0]);

        if (!is_stored_definition && (argument.getType() != Field::Types::Float64 || argument.safeGet<Float64>() < 0 || argument.safeGet<Float64>() > 1))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The BloomFilter false positive must be a double number between 0 and 1.");
    }
}

}

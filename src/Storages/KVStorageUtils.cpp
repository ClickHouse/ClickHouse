#include <Storages/KVStorageUtils.h>

#include <unordered_map>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Utils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>

#include <Interpreters/Set.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/evaluateConstantExpression.h>

#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>

#include <Storages/MergeTree/KeyCondition.h>
#include <IO/WriteBufferFromString.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{

/// Helper function to create a Tuple field from multiple field values
Field createTupleField(const std::vector<Field> & fields)
{
    Tuple tuple;
    tuple.reserve(fields.size());
    for (const auto & field : fields)
        tuple.push_back(field);
    return Field(std::move(tuple));
}

/// Helper function to compute Cartesian product of field vectors
/// Each result element is a Tuple field combining one element from each input vector
std::vector<Field> cartesianProduct(const std::vector<FieldVector> & column_values)
{
    if (column_values.empty())
        return {};

    if (column_values.size() == 1)
    {
        // Single column - wrap each value in a tuple for consistency
        std::vector<Field> result;
        for (const auto & val : column_values[0])
            result.push_back(createTupleField({val}));
        return result;
    }

    // Multi-column Cartesian product
    std::vector<Field> result;
    std::vector<size_t> indices(column_values.size(), 0);

    while (true)
    {
        // Create tuple from current indices
        std::vector<Field> tuple_values;
        tuple_values.reserve(column_values.size());
        for (size_t i = 0; i < column_values.size(); ++i)
            tuple_values.push_back(column_values[i][indices[i]]);

        result.push_back(createTupleField(tuple_values));

        // Increment indices (like odometer)
        size_t pos = column_values.size() - 1;
        while (true)
        {
            ++indices[pos];
            if (indices[pos] < column_values[pos].size())
                break;

            indices[pos] = 0;
            if (pos == 0)
                return result; // All combinations generated
            --pos;
        }
    }
}

/// Single-column version of traverseDAGFilter (legacy)
bool traverseDAGFilterSingleColumn(
    const std::string & primary_key,
    const DataTypePtr & primary_key_type,
    const ActionsDAG::Node * elem,
    const ContextPtr & context,
    FieldVectorPtr & res)
{
    if (elem->type == ActionsDAG::ActionType::ALIAS)
        return traverseDAGFilterSingleColumn(primary_key, primary_key_type, elem->children.at(0), context, res);

    if (elem->type != ActionsDAG::ActionType::FUNCTION)
        return false;

    auto func_name = elem->function_base->getName();

    if (func_name == "and")
    {
        // one child has the key filter condition is ok
        for (const auto * child : elem->children)
            if (traverseDAGFilterSingleColumn(primary_key, primary_key_type, child, context, res))
                return true;
        return false;
    }
    if (func_name == "or")
    {
        // make sure every child has the key filter condition
        for (const auto * child : elem->children)
            if (!traverseDAGFilterSingleColumn(primary_key, primary_key_type, child, context, res))
                return false;
        return true;
    }
    if (func_name == "equals")
    {
        if (elem->children.size() != 2)
            return false;

        const auto * key = elem->children.at(0);
        while (key->type == ActionsDAG::ActionType::ALIAS)
            key = key->children.at(0);

        if (key->type != ActionsDAG::ActionType::INPUT)
            return false;

        if (key->result_name != primary_key)
            return false;

        const auto * value = elem->children.at(1);
        if (value->type != ActionsDAG::ActionType::COLUMN)
            return false;

        /// `=` compares a float with a `Decimal`, `DateTime64` or `Time64` key as `Float64`, so the float can equal keys other than its cast.
        /// A constant of the DAG is a `ColumnConst` of 0 rows.
        if (floatValuesMissKeyValues(value->column->cloneResized(1), value->result_type, primary_key_type, make_intrusive<DataTypeFloat64>()))
            return false;

        /// The type of the literal decides how it converts: a `DateTime` literal compared with a `Date`
        /// key is a number of seconds, not a day number, so without the source type its raw value is
        /// reinterpreted in the key's unit space and the lookup probes a key that does not exist.
        /// The wrappers are stripped from the source type: the conversion branches are chosen by that
        /// type, and a `Nullable(Date)` or `LowCardinality(Date)` literal would otherwise miss them and
        /// have its day number reinterpreted as a number of seconds.
        const auto value_type = removeNullable(recursiveRemoveLowCardinality(value->result_type));
        auto converted_field = tryConvertFieldToType(value->column->getField(), *primary_key_type, value_type.get());

        /// A literal the key type cannot represent - `Date = <a DateTime with a time of day>`, or a
        /// value out of the key type's range - is not a key filter: the condition is left to be
        /// evaluated over a full scan, instead of looking up an empty set of keys and answering no rows.
        if (converted_field.isNull())
            return false;

        res->push_back(converted_field);
        return true;
    }
    if (func_name == "in" || func_name == "globalIn")
    {
        if (elem->children.size() != 2)
            return false;

        const auto * key = elem->children.at(0);
        while (key->type == ActionsDAG::ActionType::ALIAS)
            key = key->children.at(0);

        if (key->type != ActionsDAG::ActionType::INPUT)
            return false;

        if (key->result_name != primary_key)
            return false;

        const auto * value = elem->children.at(1);
        if (value->type != ActionsDAG::ActionType::COLUMN)
            return false;

        const IColumn * value_col = value->column.get();
        if (const auto * col_const = typeid_cast<const ColumnConst *>(value_col))
            value_col = &col_const->getDataColumn();

        const auto * col_set = typeid_cast<const ColumnSet *>(value_col);
        if (!col_set)
            return false;

        auto future_set = col_set->getData();
        future_set->buildOrderedSetInplace(context);

        auto set = future_set->get();
        if (!set)
            return false;

        if (!set->hasExplicitSetElements())
            return false;

        set->checkColumnsNumber(1);
        const auto set_column_ptr = set->getSetElements()[0];
        const auto set_data_type_ptr = set->getElementsTypes()[0];
        const ColumnWithTypeAndName set_column = {set_column_ptr, set_data_type_ptr, ""};

        /// `IN` compares the key with the set elements in their own type (see `Set::execute`).
        if (floatValuesMissKeyValues(set_column_ptr, set_data_type_ptr, primary_key_type, removeLowCardinalityAndNullable(set_data_type_ptr)))
            return false;

        /// `IN` matches a floating-point zero of the set with the key value that converts to the zero of either
        /// sign (`'-0'` for a `String` key), but the cast below yields only one serialized key (`'0'`).
        /// Check before the cast, which loses the information that the element is a floating-point zero.
        for (size_t row = 0; row < set_column_ptr->size(); ++row)
            if (anyFieldSatisfies((*set_column_ptr)[row], isFloatZeroField))
                return false;

        // In case set values can be safely casted to PK data type, simply convert them,
        // and return as filter.
        //
        // When safe cast is not guaranteed, we still can try to convert set values, and
        // push them to set filter if the whole set has been casted successfully. If some
        // of the set values haven't been casted, the set is considered as non-containing
        // keys.
        //
        // NOTE: this behavior may affect a queries like `key in (NULL)`, but right now it
        // already triggers full scan.
        if (canBeSafelyCast(set_data_type_ptr, primary_key_type))
        {
            const auto casted_set_ptr = castColumnAccurate(set_column, primary_key_type);
            const auto & casted_set = *casted_set_ptr;
            for (size_t row = 0; row < set_column_ptr->size(); ++row)
                res->push_back(casted_set[row]);
            return true;
        }
        else
        {
            // The rows below become Fields and the caller re-derives the serialization from the
            // declared key type, so the cast may run against the stripped type. It has to:
            // castColumnAccurateOrNull refuses a target it cannot wrap in Nullable.
            const auto cast_target_type = removeLowCardinality(primary_key_type);

            if (!canBeAccurateCastOrNullTarget(cast_target_type))
                return false;

            const auto casted_set_ptr = castColumnAccurateOrNull(set_column, cast_target_type);
            const auto & casted_set_nullable = assert_cast<const ColumnNullable &>(*casted_set_ptr);
            if (auto casted_set_null_map = casted_set_nullable.tryGetNullMapData())
            {
                for (char8_t i : *casted_set_null_map)
                {
                    if (i != 0)
                        return false;
                }
            }

            const auto & casted_set_inner = casted_set_nullable.getNestedColumn();
            for (size_t row = 0; row < casted_set_inner.size(); row++)
            {
                res->push_back(casted_set_inner[row]);
            }
            return true;
        }
    }
    return false;
}

/// Multi-column version of traverseDAGFilter
/// For multi-column keys, this function extracts composite key values as Tuple fields
/// Supports: tuple equality, tuple IN, and AND of individual column filters
bool traverseDAGFilter(
    const Names & primary_keys,
    const DataTypes & primary_key_types,
    const ActionsDAG::Node * elem,
    const ContextPtr & context,
    FieldVectorPtr & res)
{
    if (elem->type == ActionsDAG::ActionType::ALIAS)
        return traverseDAGFilter(primary_keys, primary_key_types, elem->children.at(0), context, res);

    if (elem->type != ActionsDAG::ActionType::FUNCTION)
        return false;

    auto func_name = elem->function_base->getName();

    // Handle tuple equality: (key1, key2) = (val1, val2)
    if (func_name == "equals")
    {
        if (elem->children.size() != 2)
            return false;

        const auto * left = elem->children.at(0);
        const auto * right = elem->children.at(1);

        // Skip aliases
        while (left->type == ActionsDAG::ActionType::ALIAS)
            left = left->children.at(0);

        // Check if left side is tuple function with our key columns
        if (left->type == ActionsDAG::ActionType::FUNCTION && left->function_base->getName() == "tuple")
        {
            // Verify all tuple elements are our primary key columns in order
            if (left->children.size() != primary_keys.size())
                return false;

            for (size_t i = 0; i < primary_keys.size(); ++i)
            {
                const auto * key_node = left->children.at(i);
                while (key_node->type == ActionsDAG::ActionType::ALIAS)
                    key_node = key_node->children.at(0);

                if (key_node->type != ActionsDAG::ActionType::INPUT || key_node->result_name != primary_keys[i])
                    return false;
            }

            // Extract tuple value from right side
            if (right->type != ActionsDAG::ActionType::COLUMN)
                return false;

            auto value_field = right->column->getField();
            if (value_field.getType() != Field::Types::Tuple)
                return false;

            const auto & tuple_value = value_field.safeGet<Tuple>();
            if (tuple_value.size() != primary_keys.size())
                return false;

            // Convert each tuple element to the correct type, with the type of the element it comes
            // from: without it a date-family literal is reinterpreted in the key's unit space.
            const auto value_type = removeNullable(recursiveRemoveLowCardinality(right->result_type));
            const auto * value_tuple_type = typeid_cast<const DataTypeTuple *>(value_type.get());

            const IColumn * value_column = right->column.get();
            if (const auto * column_const = typeid_cast<const ColumnConst *>(value_column))
                value_column = &column_const->getDataColumn();
            if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(value_column))
                value_column = &column_nullable->getNestedColumn();
            const auto * value_tuple_column = typeid_cast<const ColumnTuple *>(value_column);
            const DataTypePtr value_unwrapped_type = removeNullable(right->result_type);
            const auto * value_full_tuple_type = typeid_cast<const DataTypeTuple *>(value_unwrapped_type.get());
            const bool per_element = value_tuple_column && value_full_tuple_type && value_tuple_column->tupleSize() == tuple_value.size()
                && value_full_tuple_type->getElements().size() == tuple_value.size();

            std::vector<Field> converted_values;
            converted_values.reserve(tuple_value.size());
            for (size_t i = 0; i < tuple_value.size(); ++i)
            {
                /// `=` compares the elements one by one.
                if (per_element ? floatValuesMissKeyValues(
                                      value_tuple_column->getColumnPtr(i),
                                      value_full_tuple_type->getElement(i),
                                      primary_key_types[i],
                                      make_intrusive<DataTypeFloat64>())
                                : floatValuesMissKeyValues(
                                      right->column->cloneResized(1), right->result_type, primary_key_types[i], make_intrusive<DataTypeFloat64>()))
                    return false;

                DataTypePtr element_type;
                if (value_tuple_type && i < value_tuple_type->getElements().size())
                    element_type = removeNullable(recursiveRemoveLowCardinality(value_tuple_type->getElements()[i]));

                auto converted = tryConvertFieldToType(tuple_value[i], *primary_key_types[i], element_type.get());
                if (converted.isNull())
                    return false;
                converted_values.push_back(converted);
            }

            res->push_back(createTupleField(converted_values));
            return true;
        }

        // Fall back to single-column handling for individual column equality
        // This will be caught by AND handler below
        return false;
    }

    // Handle tuple IN: (key1, key2) IN ((v1, v2), (v3, v4))
    if (func_name == "in" || func_name == "globalIn")
    {
        if (elem->children.size() != 2)
            return false;

        const auto * left = elem->children.at(0);
        const auto * right = elem->children.at(1);

        while (left->type == ActionsDAG::ActionType::ALIAS)
            left = left->children.at(0);

        // Check if left side is tuple function with our key columns
        if (left->type == ActionsDAG::ActionType::FUNCTION && left->function_base->getName() == "tuple")
        {
            // Verify all tuple elements are our primary key columns in order
            if (left->children.size() != primary_keys.size())
                return false;

            for (size_t i = 0; i < primary_keys.size(); ++i)
            {
                const auto * key_node = left->children.at(i);
                while (key_node->type == ActionsDAG::ActionType::ALIAS)
                    key_node = key_node->children.at(0);

                if (key_node->type != ActionsDAG::ActionType::INPUT || key_node->result_name != primary_keys[i])
                    return false;
            }

            // Extract set values from right side
            if (right->type != ActionsDAG::ActionType::COLUMN)
                return false;

            const IColumn * value_col = right->column.get();
            if (const auto * col_const = typeid_cast<const ColumnConst *>(value_col))
                value_col = &col_const->getDataColumn();

            const auto * col_set = typeid_cast<const ColumnSet *>(value_col);
            if (!col_set)
                return false;

            auto future_set = col_set->getData();
            future_set->buildOrderedSetInplace(context);

            auto set = future_set->get();
            if (!set || !set->hasExplicitSetElements())
                return false;

            // Set should have same number of columns as primary keys
            set->checkColumnsNumber(primary_keys.size());

            // Extract all tuple values from the set
            const auto & set_elements = set->getSetElements();
            const auto & set_element_types = set->getElementsTypes();

            if (set_elements.empty())
                return false;

            /// `IN` compares each key column with its set column in the type of that column.
            for (size_t col = 0; col < primary_keys.size() && col < set_element_types.size(); ++col)
            {
                ColumnPtr elements = set_elements[col];
                DataTypePtr elements_type = set_element_types[col];
                /// The keys below are converted from a `Field`, which holds a `Float32` as `Float64`.
                if (WhichDataType(removeLowCardinalityAndNullable(elements_type)).isFloat32())
                {
                    DataTypePtr float64_type = make_intrusive<DataTypeFloat64>();
                    if (isNullableOrLowCardinalityNullable(elements_type))
                        float64_type = makeNullable(float64_type);
                    elements = castColumn({elements, elements_type, ""}, float64_type);
                    elements_type = float64_type;
                }
                if (floatValuesMissKeyValues(
                        elements, elements_type, primary_key_types[col], removeLowCardinalityAndNullable(set_element_types[col])))
                    return false;
            }

            size_t num_rows = set_elements[0]->size();

            for (size_t row = 0; row < num_rows; ++row)
            {
                std::vector<Field> tuple_values;
                tuple_values.reserve(primary_keys.size());

                for (size_t col = 0; col < primary_keys.size(); ++col)
                {
                    Field field;
                    set_elements[col]->get(row, field);

                    /// A floating-point zero matches the key value that converts to the zero of either sign
                    /// (`'-0'` for a `String` key), but the conversion below yields only one key (`'0'`).
                    if (anyFieldSatisfies(field, isFloatZeroField))
                        return false;

                    /// Converted with the type of the element it comes from, and with the wrappers
                    /// stripped: without it a date-family element is reinterpreted in the key's unit space.
                    DataTypePtr element_type;
                    if (col < set_element_types.size())
                        element_type = removeNullable(recursiveRemoveLowCardinality(set_element_types[col]));

                    /// An element that does not convert into the key type can still equal a stored key:
                    /// the runtime comparison converts in the other direction, so this set is not a key filter.
                    auto converted = tryConvertFieldToType(field, *primary_key_types[col], element_type.get());
                    if (converted.isNull())
                        return false;
                    tuple_values.push_back(converted);
                }

                res->push_back(createTupleField(tuple_values));
            }

            return !res->empty();
        }

        return false;
    }

    // Handle AND: key1 = v1 AND key2 = v2
    if (func_name == "and")
    {
        // Collect filters for each key column separately
        std::unordered_map<String, FieldVector> column_filters;

        for (const auto * child : elem->children)
        {
            // Try to extract filter for each individual key column
            for (size_t i = 0; i < primary_keys.size(); ++i)
            {
                FieldVectorPtr child_res = std::make_shared<FieldVector>();
                if (traverseDAGFilterSingleColumn(primary_keys[i], primary_key_types[i], child, context, child_res))
                {
                    if (!child_res->empty())
                    {
                        for (const auto & val : *child_res)
                            column_filters[primary_keys[i]].push_back(val);
                    }
                }
            }
        }

        // Check if we have filters for ALL key columns
        if (column_filters.size() != primary_keys.size())
            return false;

        // Ensure columns are in correct order
        std::vector<FieldVector> ordered_filters;
        ordered_filters.reserve(primary_keys.size());
        for (const auto & key_name : primary_keys)
        {
            auto it = column_filters.find(key_name);
            if (it == column_filters.end() || it->second.empty())
                return false;
            ordered_filters.push_back(it->second);
        }

        // Compute Cartesian product
        auto product = cartesianProduct(ordered_filters);
        for (const auto & tuple_field : product)
            res->push_back(tuple_field);

        return !res->empty();
    }

    // Handle OR: all branches must provide complete keys
    if (func_name == "or")
    {
        for (const auto * child : elem->children)
        {
            if (!traverseDAGFilter(primary_keys, primary_key_types, child, context, res))
                return false;
        }
        return true;
    }

    return false;
}

/// `-0.` and `0.` are equal but serialize to different keys, and the readers merge equal keys before the lookup,
/// so a key set holding a floating-point zero cannot find both.
bool hasFloatZeroKey(const FieldVector & keys)
{
    return std::ranges::any_of(keys, [](const Field & key) { return anyFieldSatisfies(key, isFloatZeroField); });
}

}

std::pair<FieldVectorPtr, bool> getFilterKeys(
    const String & primary_key, const DataTypePtr & primary_key_type, const ActionsDAG * filter_actions_dag, const ContextPtr & context)
{
    if (!filter_actions_dag)
        return {{}, true};

    const auto * predicate = filter_actions_dag->getOutputs().at(0);

    FieldVectorPtr res = std::make_shared<FieldVector>();
    auto matched_keys = traverseDAGFilterSingleColumn(primary_key, primary_key_type, predicate, context, res);

    return std::make_pair(res, !matched_keys || hasFloatZeroKey(*res));
}

std::pair<FieldVectorPtr, bool> getFilterKeys(
    const Names & primary_keys, const DataTypes & primary_key_types, const ActionsDAG * filter_actions_dag, const ContextPtr & context)
{
    if (primary_keys.size() == 1)
        return getFilterKeys(primary_keys.front(), primary_key_types.front(), filter_actions_dag, context);

    if (!filter_actions_dag)
        return {{}, true};

    const auto * predicate = filter_actions_dag->getOutputs().at(0);

    FieldVectorPtr res = std::make_shared<FieldVector>();
    auto matched_keys = traverseDAGFilter(primary_keys, primary_key_types, predicate, context, res);

    return std::make_pair(res, !matched_keys || hasFloatZeroKey(*res));
}

std::vector<std::string> serializeKeysToRawString(
    FieldVector::const_iterator & it, FieldVector::const_iterator end, DataTypePtr key_column_type, size_t max_block_size)
{
    size_t num_keys = end - it;

    std::vector<std::string> result;
    result.reserve(num_keys);

    size_t rows_processed = 0;
    while (it < end && (max_block_size == 0 || rows_processed < max_block_size))
    {
        std::string & serialized_key = result.emplace_back();
        WriteBufferFromString wb(serialized_key);
        key_column_type->getDefaultSerialization()->serializeBinary(*it, wb, getDefaultFormatSettings());

        ++it;
        ++rows_processed;
    }
    return result;
}

std::vector<std::string> serializeKeysToRawString(
    FieldVector::const_iterator & it, FieldVector::const_iterator end, const DataTypes & key_column_types, size_t max_block_size)
{
    if (key_column_types.empty())
        return {};

    size_t num_keys = end - it;
    std::vector<std::string> result;
    result.reserve(num_keys);

    size_t rows_processed = 0;
    while (it < end && (max_block_size == 0 || rows_processed < max_block_size))
    {
        std::string & serialized_key = result.emplace_back();
        WriteBufferFromString wb(serialized_key);

        if (key_column_types.size() == 1)
        {
            // Single column: field is a plain value
            key_column_types[0]->getDefaultSerialization()->serializeBinary(*it, wb, getDefaultFormatSettings());
        }
        else
        {
            // Multi-column: field should be a Tuple
            if (it->getType() == Field::Types::Tuple)
            {
                const auto & tuple = it->safeGet<Tuple>();

                // Serialize each tuple element with its corresponding type
                size_t num_elements = std::min(tuple.size(), key_column_types.size());
                for (size_t i = 0; i < num_elements; ++i)
                {
                    key_column_types[i]->getDefaultSerialization()->serializeBinary(tuple[i], wb, getDefaultFormatSettings());
                }
            }
            else
            {
                // Unexpected format - this shouldn't happen with correct getFilterKeys usage
                // Skip this key by removing the empty string we just added
                result.pop_back();
            }
        }

        ++it;
        ++rows_processed;
    }
    return result;
}

std::vector<std::string> serializeKeysToRawString(const ColumnWithTypeAndName & keys)
{
    if (!keys.column)
        return {};

    size_t num_keys = keys.column->size();
    std::vector<std::string> result;
    result.reserve(num_keys);

    for (size_t i = 0; i < num_keys; ++i)
    {
        std::string & serialized_key = result.emplace_back();
        WriteBufferFromString wb(serialized_key);
        Field field;
        keys.column->get(i, field);
        /// TODO(@vdimir): use serializeBinaryBulk
        keys.type->getDefaultSerialization()->serializeBinary(field, wb, getDefaultFormatSettings());
    }
    return result;
}

std::vector<std::string> serializeKeysToRawString(
    const ColumnWithTypeAndName & keys, const DataTypePtr & serialization_type, PaddedPODArray<UInt8> * null_map)
{
    if (!keys.column)
        return {};

    size_t num_keys = keys.column->size();

    if (null_map && null_map->size() != num_keys)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "serializeKeysToRawString: null_map size {} does not match column size {}",
            null_map->size(), num_keys);

    std::vector<std::string> result;
    result.reserve(num_keys);

    auto serialization = serialization_type->getDefaultSerialization();
    for (size_t i = 0; i < num_keys; ++i)
    {
        std::string & serialized_key = result.emplace_back();
        WriteBufferFromString wb(serialized_key);
        Field field;
        keys.column->get(i, field);
        if (field.isNull())
        {
            if (null_map)
                (*null_map)[i] = 0;
            /// Leave `serialized_key` empty; the lookup will not match any stored key.
            continue;
        }
        serialization->serializeBinary(field, wb, getDefaultFormatSettings());
    }
    return result;
}

Chunk lookupKeysWithBothZeros(
    const ColumnWithTypeAndName & keys,
    const DataTypePtr & serialization_type,
    std::vector<std::string> raw_keys,
    PaddedPODArray<UInt8> & null_map,
    IColumn::Offsets & out_offsets,
    const std::function<Chunk(std::vector<std::string> &)> & lookup)
{
    const size_t num_keys = raw_keys.size();
    VectorWithMemoryTracking<size_t> zero_rows;
    if (isFloat(removeLowCardinalityAndNullable(serialization_type)))
    {
        const auto serialization = serialization_type->getDefaultSerialization();
        for (size_t row = 0; row < num_keys; ++row)
        {
            const Field key = (*keys.column)[row];
            if (!isFloatZeroField(key))
                continue;
            WriteBufferFromString wb(raw_keys.emplace_back());
            serialization->serializeBinary(Field(-key.safeGet<Float64>()), wb, getDefaultFormatSettings());
            zero_rows.push_back(row);
        }
    }

    if (zero_rows.empty())
        return lookup(raw_keys);

    null_map.resize_fill(raw_keys.size(), 1);
    Chunk chunk = lookup(raw_keys);
    if (chunk.getNumRows() != raw_keys.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A lookup of {} keys in a key-value storage returned {} rows", raw_keys.size(), chunk.getNumRows());

    auto selector = ColumnUInt64::create();
    auto & selected_rows = selector->getData();
    PaddedPODArray<UInt8> selected_null_map;
    out_offsets.clear();
    for (size_t row = 0, zero = 0; row < num_keys; ++row)
    {
        const bool is_zero = zero < zero_rows.size() && zero_rows[zero] == row;
        const bool other_zero_found = is_zero && null_map[num_keys + zero];
        if (null_map[row] || !other_zero_found)
        {
            selected_rows.push_back(row);
            selected_null_map.push_back(null_map[row]);
        }
        if (other_zero_found)
        {
            selected_rows.push_back(num_keys + zero);
            selected_null_map.push_back(UInt8{1});
        }
        if (is_zero)
            ++zero;
        out_offsets.push_back(selected_rows.size());
    }

    Columns columns = chunk.detachColumns();
    for (auto & column : columns)
        column = column->index(*selector, 0);
    null_map = std::move(selected_null_map);
    return Chunk(std::move(columns), selected_rows.size());
}

/// In current implementation redis / keeper can have key with only one column.
size_t getPrimaryKeyPos(const Block & header, const Names & primary_key)
{
    if (primary_key.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only one primary key is supported");
    return header.getPositionByName(primary_key[0]);
}
}

#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Processors/Merges/Algorithms/SummingSortedAlgorithm.h>

#include <memory>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/TypeTree.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Common/AlignedBuffer.h>
#include <Common/Arena.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorSum.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <base/unaligned.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int CORRUPTED_DATA;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

/// Stores numbers of key-columns and value-columns.
struct SummingSortedAlgorithm::MapDescription
{
    VectorWithMemoryTracking<size_t> key_col_nums;
    VectorWithMemoryTracking<size_t> val_col_nums;
};

/// Stores aggregation function, state, and columns to be used as function arguments.
struct SummingSortedAlgorithm::AggregateDescription
{
    /// An aggregate function 'sumWithOverflow' or 'sumMapWithOverflow' for summing.
    AggregateFunctionPtr function;
    IAggregateFunction::AddFunc add_function = nullptr;
    VectorWithMemoryTracking<size_t> column_numbers;
    IColumn * merged_column = nullptr;
    AlignedBuffer state;
    bool created = false;

    /// Those types are used only for simple aggregate functions.
    /// For LowCardinality, convert to nested type. nested_type is nullptr if no conversion needed.
    DataTypePtr nested_type; /// Nested type for LowCardinality, if it is.
    DataTypePtr real_type; /// Type in header.

    /// In case when column has type AggregateFunction:
    /// use the aggregate function from itself instead of 'function' above.
    bool is_agg_func_type = false;
    bool is_simple_agg_func_type = false;
    bool remove_default_values{};
    bool aggregate_all_columns = false;

    String sum_function_map_name;

    /// Set for a number summed by `sumWithOverflow` (see `can_copy_rows_of_own_groups`).
    size_t value_size = 0;
    bool is_float = false;

    void init(const char * function_name, const DataTypes & argument_types)
    {
        AggregateFunctionProperties properties;
        auto action = NullsAction::EMPTY;
        init(AggregateFunctionFactory::instance().get(function_name, action, argument_types, {}, properties));
    }

    void init(AggregateFunctionPtr function_, bool is_simple_agg_func_type_ = false)
    {
        function = std::move(function_);
        add_function = function->getAddressOfAddFunction();
        state.reset(function->sizeOfData(), function->alignOfData());
        is_simple_agg_func_type = is_simple_agg_func_type_;
    }

    void createState()
    {
        if (created)
            return;
        if (is_agg_func_type)
            merged_column->insertDefault();
        else
            function->create(state.data());
        created = true;
    }

    void destroyState()
    {
        if (!created)
            return;
        if (!is_agg_func_type)
            function->destroy(state.data());
        created = false;
    }

    /// Explicitly destroy aggregation state if the stream is terminated
    ~AggregateDescription()
    {
        destroyState();
    }

    AggregateDescription() = default;
    AggregateDescription(AggregateDescription &&) = default;
    AggregateDescription(const AggregateDescription &) = delete;
};


static bool isInNames(const std::string & column_name, const Names & names)
{
    auto is_in_partition_key = std::find(names.begin(), names.end(), column_name);
    return is_in_partition_key != names.end();
}

/// Like isInNames, but also matches a flattened tuple sub-column when one of its true tuple
/// ancestors is in `names`. `flatten_ancestors[flattened_index]` holds the ancestor paths of
/// the flattened column, as produced by `Nested::flattenTupleRecursive`.
static bool isColumnOrAncestorInNames(
    size_t flattened_index, const Block & header_flatten, const VectorWithMemoryTracking<Strings> & flatten_ancestors, const Names & names)
{
    if (isInNames(header_flatten.safeGetByPosition(flattened_index).name, names))
        return true;
    for (const auto & ancestor : flatten_ancestors[flattened_index])
        if (isInNames(ancestor, names))
            return true;
    return false;
}

/// Returns true if merge result is not empty
static bool mergeMap(const SummingSortedAlgorithm::MapDescription & desc, const Names & column_names,
                     Row & row, Columns & row_columns, VectorWithMemoryTracking<size_t> & row_column_rows,
                     const ColumnRawPtrs & raw_columns, size_t row_number)
{
    /// Strongly non-optimal.
    Row & left = row;
    Row right(left.size());

    for (size_t col_num : desc.key_col_nums)
    {
        if (row_columns[col_num])
            left[col_num] = (*row_columns[col_num])[row_column_rows[col_num]];
        right[col_num] = (*raw_columns[col_num])[row_number].template safeGet<Array>();
    }

    for (size_t col_num : desc.val_col_nums)
    {
        if (row_columns[col_num])
            left[col_num] = (*row_columns[col_num])[row_column_rows[col_num]];
        right[col_num] = (*raw_columns[col_num])[row_number].template safeGet<Array>();
    }

    auto at_ith_column_jth_row = [&](const Row & matrix, size_t i, size_t j) -> const Field &
    {
        return matrix[i].safeGet<Array>()[j];
    };

    auto tuple_of_nth_columns_at_jth_row = [&](const Row & matrix, const VectorWithMemoryTracking<size_t> & col_nums, size_t j) -> Array
    {
        size_t size = col_nums.size();
        Array res(size);
        for (size_t col_num_index = 0; col_num_index < size; ++col_num_index)
            res[col_num_index] = at_ith_column_jth_row(matrix, col_nums[col_num_index], j);
        return res;
    };

    MapWithMemoryTracking<Array, Array> merged;

    auto accumulate = [](Array & dst, const Array & src)
    {
        bool has_non_zero = false;
        size_t size = dst.size();
        for (size_t i = 0; i < size; ++i)
            if (applyVisitor(FieldVisitorSum(src[i]), dst[i]))
                has_non_zero = true;
        return has_non_zero;
    };

    auto merge = [&](const Row & matrix)
    {
        size_t rows = matrix[desc.key_col_nums[0]].safeGet<Array>().size();

        auto check_size = [&](size_t col_num)
        {
            size_t size = matrix[col_num].safeGet<Array>().size();
            if (size != rows)
                throw Exception(
                    ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                    "Arrays '{}' and '{}' of a nested map summed by SummingMergeTree have different sizes ({} and {}) in one row",
                    column_names[desc.key_col_nums[0]],
                    column_names[col_num],
                    rows,
                    size);
        };
        for (size_t col_num : desc.key_col_nums)
            check_size(col_num);
        for (size_t col_num : desc.val_col_nums)
            check_size(col_num);

        for (size_t j = 0; j < rows; ++j)
        {
            Array key = tuple_of_nth_columns_at_jth_row(matrix, desc.key_col_nums, j);
            Array value = tuple_of_nth_columns_at_jth_row(matrix, desc.val_col_nums, j);

            auto it = merged.find(key);
            if (merged.end() == it)
                merged.emplace(std::move(key), std::move(value));
            else
            {
                if (!accumulate(it->second, value))
                    merged.erase(it);
            }
        }
    };

    merge(left);
    merge(right);

    for (size_t col_num : desc.key_col_nums)
        row[col_num] = Array(merged.size());
    for (size_t col_num : desc.val_col_nums)
        row[col_num] = Array(merged.size());

    size_t row_num = 0;
    for (const auto & key_value : merged)
    {
        for (size_t col_num_index = 0, size = desc.key_col_nums.size(); col_num_index < size; ++col_num_index)
            row[desc.key_col_nums[col_num_index]].safeGet<Array>()[row_num] = key_value.first[col_num_index];

        for (size_t col_num_index = 0, size = desc.val_col_nums.size(); col_num_index < size; ++col_num_index)
            row[desc.val_col_nums[col_num_index]].safeGet<Array>()[row_num] = key_value.second[col_num_index];

        ++row_num;
    }

    /// Update values for key and value columns that should be stored as IColumn instead of Field.
    /// We are using IColumn instead of Field to keep values of non-aggregated columns correct
    /// for types that doesn't work well with getting/inserting Fields (like Variant/Dynamic/JSON).
    auto update_column_value_in_row = [&](size_t col_num, const Field & value)
    {
        if (row_columns[col_num])
        {
            auto new_column = row_columns[col_num]->cloneEmpty();
            new_column->reserve(1);
            new_column->insert(value);
            row_columns[col_num] = std::move(new_column);
            row_column_rows[col_num] = 0;
        }
    };

    for (size_t col_num : desc.key_col_nums)
        update_column_value_in_row(col_num, left[col_num]);
    for (size_t col_num : desc.val_col_nums)
        update_column_value_in_row(col_num, left[col_num]);

    return row_num != 0;
}

static SummingSortedAlgorithm::ColumnsDefinition defineColumns(
    const Block & header,
    const PositionalSortDescription & description,
    const Names & column_names_to_sum,
    const Names & partition_and_sorting_required_columns,
    const String & sum_function_name,
    const String & sum_function_map_name,
    bool remove_default_values,
    bool aggregate_all_columns,
    bool allow_tuple_element_aggregation)
{
    SummingSortedAlgorithm::ColumnsDefinition def;
    def.allow_tuple_element_aggregation = allow_tuple_element_aggregation;

    /// `flatten_ancestors[i]` holds, for flattened column `i`, the list of its true tuple
    /// ancestor paths (empty for columns that are not the result of tuple flattening).
    VectorWithMemoryTracking<Strings> flatten_ancestors;
    Block header_flatten;
    if (allow_tuple_element_aggregation)
        header_flatten = Nested::flattenTupleRecursive(header, &flatten_ancestors);
    else
    {
        header_flatten = header;
        flatten_ancestors.resize(header.columns());
    }

    def.column_names = header_flatten.getNames();
    size_t num_columns = header_flatten.columns();
    chassert(flatten_ancestors.size() == num_columns);

    NameSet original_column_names = header.getNameSet();
    const NameSet sorting_key = getSortColumnNames(description, header);

    /// name of nested structure -> the column numbers that refer to it.
    UnorderedMapWithMemoryTracking<std::string, VectorWithMemoryTracking<size_t>> discovered_maps;

    /** Fill in the column numbers, which must be summed.
        * This can only be numeric columns that are not part of the sort key.
        * If a non-empty column_names_to_sum is specified, then we only take these columns.
        * Some columns from column_names_to_sum may not be found. This is ignored.
        */
    for (size_t i = 0; i < num_columns; ++i)
    {
        const ColumnWithTypeAndName & column = header_flatten.safeGetByPosition(i);

        const auto * simple = dynamic_cast<const DataTypeCustomSimpleAggregateFunction *>(column.type->getCustomName());
        bool is_non_empty_tuple = typeid_cast<const DataTypeTuple *>(column.type.get()) && !typeid_cast<const DataTypeTuple *>(column.type.get())->getElements().empty();
        if (aggregate_all_columns && (is_non_empty_tuple || typeid_cast<const DataTypeArray *>(column.type.get())) && !simple)
        {
            /// A column that is in the sorting key, or required by the sorting/partition key, must
            /// not be aggregated.
            if (sorting_key.contains(column.name)
                || isColumnOrAncestorInNames(i, header_flatten, flatten_ancestors, partition_and_sorting_required_columns))
            {
                def.column_numbers_not_to_aggregate.push_back(i);
                continue;
            }

            /// In aggregate_all_columns (Coalescing) mode every column is aggregated as a whole,
            /// tuples and arrays included. The `xxxMap` name convention is a SummingMergeTree feature
            /// (sumMap merges values by key, see the Array branch below); Coalescing has no by-key
            /// merge, so a `…Map` column is coalesced like any other column (its last value wins).
            if (!column_names_to_sum.empty()
                && !isColumnOrAncestorInNames(i, header_flatten, flatten_ancestors, column_names_to_sum))
            {
                def.column_numbers_not_to_aggregate.push_back(i);
            }
            else
            {
                bool is_agg_func = WhichDataType(column.type).isAggregateFunction();

                SummingSortedAlgorithm::AggregateDescription desc;
                desc.remove_default_values = remove_default_values;
                desc.aggregate_all_columns = aggregate_all_columns;
                desc.sum_function_map_name = sum_function_map_name;
                desc.is_agg_func_type = is_agg_func;
                desc.column_numbers = {i};

                desc.real_type = column.type;
                desc.nested_type = recursiveRemoveLowCardinality(desc.real_type);
                if (desc.real_type.get() == desc.nested_type.get())
                    desc.nested_type = nullptr;

                if (simple)
                {
                    // simple aggregate function
                    desc.init(simple->getFunction(), true);
                    if (desc.function->allocatesMemoryInArena())
                        def.allocates_memory_in_arena = true;
                }
                else if (!is_agg_func)
                {
                    desc.init(sum_function_name.c_str(), {column.type});
                }

                def.columns_to_aggregate.emplace_back(std::move(desc));
            }

            continue;
        }

        if (column.name == BlockNumberColumn::name || column.name == BlockOffsetColumn::name)
        {
            def.column_numbers_not_to_aggregate.push_back(i);
            continue;
        }

        /// Discover nested Maps and find columns for summation
        if (typeid_cast<const DataTypeArray *>(column.type.get()) && !simple)
        {
            /// Under flattening, use splitName(reverse=true) to keep the full parent path.
            const auto map_name = allow_tuple_element_aggregation
                ? Nested::splitName(column.name, /*reverse=*/true).first
                : Nested::extractTableName(column.name);
            /// if nested table name ends with `Map` it is a possible candidate for special handling
            if (map_name == column.name || !endsWith(map_name, "Map"))
            {
                def.column_numbers_not_to_aggregate.push_back(i);
                continue;
            }

            /// The following map checks apply only to synthetic flattened leaves: the
            /// `!original_column_names.contains(...)` guard restricts them to flattened names,
            /// leaving real top-level Nested `xxxMap` columns aggregated as before.
            if (allow_tuple_element_aggregation && !original_column_names.contains(column.name))
            {
                /// `map_name` is only a real Nested `xxxMap` when it is one of the leaf's true tuple
                /// ancestors. A dotted element name such as `ratesMap.ID` inside tuple `metrics`
                /// flattens to `metrics.ratesMap.ID` and synthesizes the parent `metrics.ratesMap`,
                /// which is not a real tuple node (the only ancestor is `metrics`), so those arrays
                /// must be copied rather than map-merged.
                const bool is_real_map
                    = std::find(flatten_ancestors[i].begin(), flatten_ancestors[i].end(), map_name) != flatten_ancestors[i].end();

                /// Even a real map is summed only when an explicit `columns` list permits it. Suppose
                /// `SummingMergeTree(other)` over a tuple `ratesMap Tuple(ID Array, Value Array)` with
                /// allow_tuple_element_aggregation = 1. Only `other` is listed, so the expected result
                /// is that `ratesMap` is left untouched (copied), not aggregated.
                ///
                /// Without this check it would be aggregated anyway: flattening turns `ratesMap` into the
                /// sub-columns `ratesMap.ID` / `ratesMap.Value`, whose synthesized parent name ends in `Map`,
                /// so the discovery above would treat them as a summable map and ignore the `columns` list.
                /// So when a list is given, a flattened map sub-column is summed only if it (or a tuple
                /// ancestor) is in the list.
                const bool excluded_by_columns_list
                    = !column_names_to_sum.empty() && !isColumnOrAncestorInNames(i, header_flatten, flatten_ancestors, column_names_to_sum);

                if (!is_real_map || excluded_by_columns_list)
                {
                    def.column_numbers_not_to_aggregate.push_back(i);
                    continue;
                }
            }

            discovered_maps[map_name].emplace_back(i);
        }
        else
        {
            bool is_agg_func = WhichDataType(column.type).isAggregateFunction();

            /// There are special const columns for example after prewhere sections
            /// or when skip index expressions produce constants.
            if (isColumnConst(*column.column))
            {
                def.column_numbers_not_to_aggregate.push_back(i);
                continue;
            }

            if (!aggregate_all_columns)
            {
                if (!column.type->isSummable() && !is_agg_func && !simple)
                {
                    def.column_numbers_not_to_aggregate.push_back(i);
                    continue;
                }
            }
            else if (column.type->getTypeId() == TypeIndex::Tuple)
            {
                def.column_numbers_not_to_aggregate.push_back(i);
                continue;
            }

            /// Are they inside the sorting key or partition key? Check both to ignore columns with order expression.
            if (sorting_key.contains(column.name)
                || isColumnOrAncestorInNames(i, header_flatten, flatten_ancestors, partition_and_sorting_required_columns))
            {
                def.column_numbers_not_to_aggregate.push_back(i);
                continue;
            }

            if (column_names_to_sum.empty()
                || isColumnOrAncestorInNames(i, header_flatten, flatten_ancestors, column_names_to_sum))
            {
                // Create aggregator to sum this column
                SummingSortedAlgorithm::AggregateDescription desc;
                desc.remove_default_values = remove_default_values;
                desc.aggregate_all_columns = aggregate_all_columns;
                desc.sum_function_map_name = sum_function_map_name;
                desc.is_agg_func_type = is_agg_func;
                desc.column_numbers = {i};

                desc.real_type = column.type;
                desc.nested_type = recursiveRemoveLowCardinality(desc.real_type);
                if (desc.real_type.get() == desc.nested_type.get())
                    desc.nested_type = nullptr;

                if (simple)
                {
                    // simple aggregate function
                    desc.init(simple->getFunction(), true);
                    if (desc.function->allocatesMemoryInArena())
                        def.allocates_memory_in_arena = true;
                }
                else if (!is_agg_func)
                {
                    desc.init(sum_function_name.c_str(), {column.type});
                }

                def.columns_to_aggregate.emplace_back(std::move(desc));
            }
            else
            {
                // Column is not going to be summed, use last value
                def.column_numbers_not_to_aggregate.push_back(i);
            }
        }
    }

    /// select actual nested Maps from list of candidates
    for (const auto & map : discovered_maps)
    {
        /// map should contain at least two elements (key -> value)
        if (map.second.size() < 2)
        {
            for (auto col : map.second)
                def.column_numbers_not_to_aggregate.push_back(col);
            continue;
        }

        /// no elements of map could be in primary key
        auto column_num_it = map.second.begin();
        for (; column_num_it != map.second.end(); ++column_num_it)
            if (sorting_key.contains(header_flatten.safeGetByPosition(*column_num_it).name)
                || isColumnOrAncestorInNames(*column_num_it, header_flatten, flatten_ancestors, partition_and_sorting_required_columns))
                break;
        if (column_num_it != map.second.end())
        {
            for (auto col : map.second)
                def.column_numbers_not_to_aggregate.push_back(col);
            continue;
        }

        DataTypes argument_types;
        SummingSortedAlgorithm::AggregateDescription desc;
        desc.sum_function_map_name = sum_function_map_name;
        SummingSortedAlgorithm::MapDescription map_desc;

        column_num_it = map.second.begin();
        for (; column_num_it != map.second.end(); ++column_num_it)
        {
            const ColumnWithTypeAndName & key_col = header_flatten.safeGetByPosition(*column_num_it);
            const String & name = key_col.name;
            const DataTypePtr nested_type_holder = recursiveRemoveLowCardinality(assert_cast<const DataTypeArray &>(*key_col.type).getNestedType());
            const IDataType & nested_type = *nested_type_holder;

            if (column_num_it == map.second.begin()
                || endsWith(name, "ID")
                || endsWith(name, "Key")
                || endsWith(name, "Type"))
            {
                if (!nested_type.isValueRepresentedByInteger() &&
                    !isStringOrFixedString(nested_type) &&
                    !typeid_cast<const DataTypeIPv6 *>(&nested_type) &&
                    !typeid_cast<const DataTypeUUID *>(&nested_type))
                        break;

                map_desc.key_col_nums.push_back(*column_num_it);
            }
            else
            {
                if (!nested_type.isSummable())
                    break;

                map_desc.val_col_nums.push_back(*column_num_it);
            }

            // Add column to function arguments
            desc.column_numbers.push_back(*column_num_it);
            argument_types.push_back(key_col.type);
        }

        if (column_num_it != map.second.end())
        {
            for (auto col : map.second)
                def.column_numbers_not_to_aggregate.push_back(col);
            continue;
        }

        if (map_desc.key_col_nums.size() == 1)
        {
            // Create summation for all value columns in the map
            desc.init(desc.sum_function_map_name.c_str(), argument_types);
            def.columns_to_aggregate.emplace_back(std::move(desc));
        }
        else
        {
            // Fall back to legacy mergeMaps for composite keys
            for (auto col : map.second)
                def.column_numbers_not_to_aggregate.push_back(col);
            def.maps_to_sum.emplace_back(std::move(map_desc));
        }
    }

    /// Mark columns whose type contains `Float32`, `Float64` or `Variant` (at any nesting level)
    /// for bit-exact copy in `setRow`.
    ///
    /// The `Field` roundtrip for a `Float32` value goes through `Float64` storage. On x86 this
    /// silently converts a signaling NaN (SNaN) to a quiet NaN (QNaN), changing the bit pattern.
    /// When the sort key is a hash expression over such a column (e.g. `ORDER BY gccMurmurHash(c1)`),
    /// this changes the hash value and causes sort order violations during `SummingMergeTree` merges.
    ///
    /// Wrappers such as `Nullable(Float32)`, `LowCardinality(Nullable(Float32))`, `Array(Float32)`,
    /// `Tuple(..., Float32, ...)`, and `Map(K, Float32)` all route through the same `Field` layer,
    /// so they are affected too. We use `anyInTypeTree` to walk the whole type tree.
    /// A `Field` has no `Variant` alternative, so inserting it back picks the first alternative that accepts the value.
    def.columns_need_exact_copy.resize(num_columns, false);
    for (size_t i = 0; i < num_columns; ++i)
    {
        const auto & col = header_flatten.safeGetByPosition(i);
        if (!col.type)
            continue;

        if (anyInTypeTree(*col.type, [](const IDataType & type) { return isFloat(type) || isVariant(type); }))
            def.columns_need_exact_copy[i] = true;
    }

    /// A group of one row results in that row (up to `0 + x`) when every aggregated column is a number summed by `sumWithOverflow`.
    def.can_copy_rows_of_own_groups = true;
    for (auto & desc : def.columns_to_aggregate)
    {
        bool is_number = false;
        if (desc.real_type)
        {
            WhichDataType which(desc.real_type);
            is_number = which.isInt() || which.isUInt() || which.isFloat32() || which.isFloat64() || which.isDecimal();
            desc.is_float = which.isFloat32() || which.isFloat64();
            if (is_number)
                desc.value_size = desc.real_type->getSizeOfValueInMemory();
        }

        if (!is_number || desc.is_agg_func_type || desc.is_simple_agg_func_type || desc.aggregate_all_columns || desc.nested_type
            || desc.column_numbers.size() != 1 || !desc.function || desc.function->getName() != "sumWithOverflow"
            || !desc.function->getResultType()->equals(*desc.real_type))
        {
            def.can_copy_rows_of_own_groups = false;
            break;
        }
    }

    /// Not for columns that `setRow` copies one row at a time (JSON, Dynamic) or through a `Field`, which can change the
    /// alternative of a `Variant` value.
    const auto is_variant = [](const IDataType & type) { return WhichDataType(type).isVariant(); };
    for (const auto & column : header_flatten)
        if (column.type->hasDynamicStructure() || anyInTypeTree(*column.type, is_variant))
            def.can_copy_rows_of_own_groups = false;

    /// `finishGroup` removes a row only if every aggregated column has `remove_default_values` and all of them are zero.
    def.removes_zero_rows = def.can_copy_rows_of_own_groups && def.maps_to_sum.empty() && !def.columns_to_aggregate.empty()
        && std::all_of(def.columns_to_aggregate.begin(), def.columns_to_aggregate.end(), [](const auto & desc) { return desc.remove_default_values; });

    return def;
}

static void preprocessChunk(Chunk & chunk, const SummingSortedAlgorithm::ColumnsDefinition & def)
{
    auto num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    if (def.allow_tuple_element_aggregation)
        columns = Nested::flattenTupleColumnsRecursive(*def.origin_header, columns);

    for (const auto & desc : def.columns_to_aggregate)
    {
        if (desc.nested_type)
        {
            auto & col = columns[desc.column_numbers[0]];
            col = recursiveRemoveLowCardinality(col);
        }
    }

    chunk.setColumns(std::move(columns), num_rows);
}

static void postprocessChunk(
    Chunk & chunk, size_t num_result_columns,
    const SummingSortedAlgorithm::ColumnsDefinition & def)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();

    Columns res_columns(num_result_columns);
    size_t next_column = 0;

    for (const auto & desc : def.columns_to_aggregate)
    {
        auto column = std::move(columns[next_column]);
        ++next_column;

        if (!desc.aggregate_all_columns && !desc.is_agg_func_type && !desc.is_simple_agg_func_type && isTuple(desc.function->getResultType()))
        {
            /// Unpack tuple into block.
            const size_t tuple_size = desc.column_numbers.size();
            for (size_t i = 0; i < tuple_size; ++i)
               res_columns[desc.column_numbers[i]] = assert_cast<const ColumnTuple &>(*column).getColumnPtr(i);
        }
        else if (desc.nested_type)
        {
            const auto & from_type = desc.nested_type;
            const auto & to_type = desc.real_type;
            res_columns[desc.column_numbers[0]] = recursiveLowCardinalityTypeConversion(column, from_type, to_type);
        }
        else
            res_columns[desc.column_numbers[0]] = std::move(column);
    }

    for (auto column_number : def.column_numbers_not_to_aggregate)
    {
        auto column = std::move(columns[next_column]);
        ++next_column;

        res_columns[column_number] = std::move(column);
    }
    if (def.allow_tuple_element_aggregation)
        res_columns = Nested::reconstructTupleColumnsRecursive(*def.origin_header, res_columns);
    chunk.setColumns(std::move(res_columns), num_rows);
}

static void setRow(
    Row & row,
    Columns & row_columns,
    VectorWithMemoryTracking<size_t> & row_column_rows,
    const ColumnRawPtrs & raw_columns,
    size_t row_num,
    const Names & column_names,
    const VectorWithMemoryTracking<bool> & columns_need_exact_copy,
    const ColumnNumbers & column_numbers)
{
    const auto handle_exception = [&](const char * logger_name, const char * reason, const size_t column_index)
    {
        tryLogCurrentException(logger_name);

        String column_name;
        if (column_index < column_names.size())
            column_name = column_names[column_index];

        throw Exception(ErrorCodes::CORRUPTED_DATA, "SummingSortedAlgorithm failed to read row {} of column {}{}, reason: {}",
                        row_num, column_index, column_name.empty() ? "" : fmt::format(" ({})", column_name), reason);
    };

    for (size_t i : column_numbers)
    {
        try
        {
            if (raw_columns[i]->hasDynamicStructure() || columns_need_exact_copy[i])
            {
                /// Keep the value in a column, not in a `Field`, to preserve exact bit patterns.
                /// - For `Dynamic`/`JSON` types: `Field` roundtrip doesn't work correctly.
                /// - For any type that contains `Float32`/`Float64` (direct, or wrapped in
                ///   `Nullable`/`LowCardinality`/`Array`/`Tuple`/`Map`): the `Field` roundtrip
                ///   routes `Float32` values through `Float64` storage, which on x86 converts
                ///   a signaling NaN (SNaN) to a quiet NaN (QNaN), changing the bit pattern.
                ///   When the sort key is a hash of such a column (e.g. `ORDER BY gccMurmurHash(c1)`),
                ///   this silently changes the hash value and breaks sort order during merges.
                /// - For any type that contains `Variant`: a `Field` loses the alternative.
                if (raw_columns[i]->hasDynamicStructure())
                {
                    /// The structure `insertFrom` gives a `Dynamic`/`JSON` column depends on the whole source column, so copy the row.
                    auto column = raw_columns[i]->cloneEmpty();
                    column->reserve(1);
                    column->insertFrom(*raw_columns[i], row_num);
                    row_columns[i] = std::move(column);
                    row_column_rows[i] = 0;
                }
                else
                {
                    row_columns[i] = raw_columns[i]->getPtr();
                    row_column_rows[i] = row_num;

                    /// Also store the Field representation for mergeMap() backward compatibility.
                    raw_columns[i]->get(row_num, row[i]);
                }
            }
            else
            {
                raw_columns[i]->get(row_num, row[i]);
                row_columns[i] = nullptr;
            }
        }
        catch (const Exception & e)
        {
            /// Hitting a limit is not data corruption, so keep the original error.
            if (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED || e.code() == ErrorCodes::TOO_LARGE_ARRAY_SIZE)
                throw;

            handle_exception(__PRETTY_FUNCTION__, e.what(), i);
        }
        catch (std::exception & e)
        {
            handle_exception(__PRETTY_FUNCTION__, e.what(), i);
        }
        catch (...)
        {
            handle_exception(__PRETTY_FUNCTION__, "unknown exception", i);
        }
    }
}


SummingSortedAlgorithm::SummingMergedData::SummingMergedData(UInt64 max_block_size_rows_, UInt64 max_block_size_bytes_, std::optional<size_t> max_dynamic_subcolumns_, ColumnsDefinition & def_)
    : MergedData(false, max_block_size_rows_, max_block_size_bytes_, max_dynamic_subcolumns_)
    , def(def_), current_row(def.column_names.size()), current_row_columns(def.column_names.size())
    , current_row_column_rows(def.column_names.size())
{
}

void SummingSortedAlgorithm::SummingMergedData::initialize(const DB::Block & header, const IMergingAlgorithm::Inputs & inputs)
{
    MergedData::initialize(header, inputs);

    MutableColumns new_columns;
    size_t num_columns = def.column_numbers_not_to_aggregate.size() + def.columns_to_aggregate.size();
    new_columns.reserve(num_columns);

    for (const auto & desc : def.columns_to_aggregate)
    {
        // Wrap aggregated columns in a tuple to match function signature
        if (!desc.aggregate_all_columns && !desc.is_agg_func_type && !desc.is_simple_agg_func_type && isTuple(desc.function->getResultType()))
        {
            const size_t tuple_size = desc.column_numbers.size();
            MutableColumns tuple_columns(tuple_size);
            for (size_t i = 0; i < tuple_size; ++i)
                tuple_columns[i] = std::move(columns[desc.column_numbers[i]]);

            new_columns.emplace_back(ColumnTuple::create(std::move(tuple_columns)));
        }
        else
        {
            /// Remove LowCardinality from columns if needed. It's important to use columns initialized in
            /// MergedData::initialize to keep correct dynamic structure of some columns (like JSON/Dynamic).
            if (desc.nested_type)
            {
                /// Bind the result to a named local so the temporary `ColumnPtr` produced by the
                /// implicit `MutableColumnPtr -> ColumnPtr` conversion of the argument is destroyed
                /// before `assumeMutable` runs its `use_count() == 1` check. Otherwise, when
                /// `recursiveRemoveLowCardinality` returns the input unchanged (no LC present), the
                /// argument's temporary and the return value would both reference the same column.
                ColumnPtr column_without_lc = recursiveRemoveLowCardinality(std::move(columns[desc.column_numbers[0]]));
                new_columns.emplace_back(column_without_lc->assumeMutable());
            }
            else
            {
                new_columns.emplace_back(std::move(columns[desc.column_numbers[0]]));
            }
        }
    }

    for (const auto & column_number : def.column_numbers_not_to_aggregate)
        new_columns.emplace_back(std::move(columns[column_number]));

    columns = std::move(new_columns);

    initAggregateDescription();

    /// Just to make startGroup() simpler.
    if (def.allocates_memory_in_arena)
    {
        def.arena = std::make_unique<Arena>();
        def.arena_size = def.arena->allocatedBytes();
    }
}

void SummingSortedAlgorithm::SummingMergedData::startGroup(ColumnRawPtrs & raw_columns, size_t row)
{
    is_group_started = true;

    setRow(
        current_row,
        current_row_columns,
        current_row_column_rows,
        raw_columns,
        row,
        def.column_names,
        def.columns_need_exact_copy,
        def.column_numbers_not_to_aggregate);

    /// Reset aggregation states for next row
    for (auto & desc : def.columns_to_aggregate)
        desc.createState();

    if (def.allocates_memory_in_arena && def.arena->allocatedBytes() > def.arena_size)
    {
        def.arena = std::make_unique<Arena>();
        def.arena_size = def.arena->allocatedBytes();
    }

    if (def.maps_to_sum.empty())
    {
        /// We have only columns_to_aggregate. The status of current row will be determined
        /// in 'insertCurrentRowIfNeeded' method on the values of aggregate functions.
        current_row_is_zero = true; // NOLINT
    }
    else
    {
        /// We have complex maps that will be summed with 'mergeMap' method.
        /// The single row is considered non zero, and the status after merging with other rows
        /// will be determined in the branch below (when key_differs == false).
        current_row_is_zero = false; // NOLINT
    }

    addRowImpl(raw_columns, row);
}

void SummingSortedAlgorithm::SummingMergedData::finishGroup()
{
    is_group_started = false;

    /// We have nothing to aggregate. It means that it could be non-zero, because we have columns_not_to_aggregate.
    if (def.columns_to_aggregate.empty())
        current_row_is_zero = false;

    for (auto & desc : def.columns_to_aggregate)
    {
        // Do not insert if the aggregation state hasn't been created
        if (desc.created)
        {
            if (desc.is_agg_func_type)
            {
                current_row_is_zero = false;
            }
            else
            {
                try
                {
                    desc.function->insertResultInto(desc.state.data(), *desc.merged_column, def.arena.get());
                    /// Update zero status of current row
                    if (!desc.is_simple_agg_func_type && desc.column_numbers.size() == 1 && desc.remove_default_values)
                    {
                        // Flag row as non-empty if at least one column number if non-zero
                        current_row_is_zero = current_row_is_zero
                                            && desc.merged_column->isDefaultAt(desc.merged_column->size() - 1);
                    }
                    else
                    {
                        /// It is sumMapWithOverflow aggregate function.
                        /// Assume that the row isn't empty in this case
                        ///   (just because it is compatible with previous version)
                        current_row_is_zero = false;
                    }
                }
                catch (...)
                {
                    desc.destroyState();
                    throw;
                }
            }
            desc.destroyState();
        }
        else
            desc.merged_column->insertDefault();
    }

    /// If it is "zero" row, then rollback the insertion
    /// (at this moment we need rollback only cols from columns_to_aggregate)
    if (current_row_is_zero)
    {
        for (auto & desc : def.columns_to_aggregate)
            desc.merged_column->popBack(1);

        return;
    }

    size_t next_column = columns.size() - def.column_numbers_not_to_aggregate.size();
    for (auto column_number : def.column_numbers_not_to_aggregate)
    {
        if (current_row_columns[column_number])
            columns[next_column]->insertFrom(*current_row_columns[column_number], current_row_column_rows[column_number]);
        else
            columns[next_column]->insert(current_row[column_number]);
        ++next_column;
    }

    ++total_merged_rows;
    ++merged_rows;
    /// TODO: sum_blocks_granularity += block_size;
}

void SummingSortedAlgorithm::SummingMergedData::addRow(ColumnRawPtrs & raw_columns, size_t row)
{
    // Merge maps only for same rows
    for (const auto & desc : def.maps_to_sum)
        if (mergeMap(desc, def.column_names, current_row, current_row_columns, current_row_column_rows, raw_columns, row))
            current_row_is_zero = false;

    addRowImpl(raw_columns, row);
}

void SummingSortedAlgorithm::SummingMergedData::addRowImpl(ColumnRawPtrs & raw_columns, size_t row)
{
    for (auto & desc : def.columns_to_aggregate)
    {
        if (!desc.created)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Logical error in SummingSortedAlgorithm, there are no description");

        if (desc.is_agg_func_type)
        {
            // desc.state is not used for AggregateFunction types
            auto & col = raw_columns[desc.column_numbers[0]];
            assert_cast<ColumnAggregateFunction &>(*desc.merged_column).insertMergeFrom(*col, row);
        }
        else
        {
            if (!def.allocates_memory_in_arena)
            {
                def.arena = std::make_unique<Arena>();
                def.arena_size = def.arena->allocatedBytes();
                def.allocates_memory_in_arena = true;
            }

            // Specialized case for unary functions
            if (desc.column_numbers.size() == 1)
            {
                auto & col = raw_columns[desc.column_numbers[0]];
                desc.add_function(desc.function.get(), desc.state.data(), &col, row, def.arena.get());
            }
            else
            {
                // Gather all source columns into a vector
                ColumnRawPtrs column_ptrs(desc.column_numbers.size());
                for (size_t i = 0; i < desc.column_numbers.size(); ++i)
                    column_ptrs[i] = raw_columns[desc.column_numbers[i]];

                desc.add_function(desc.function.get(), desc.state.data(), column_ptrs.data(), row, def.arena.get());
            }
        }
    }
}

/// The sum of one value `x` by `sumWithOverflow` is `0 + x`: the same as `x`, except that -0.0 becomes +0.0
/// (and a signaling NaN a quiet one).
template <typename T>
static void addZeroToValuesFrom(IColumn & column, size_t from)
{
    auto & data = assert_cast<ColumnVector<T> &>(column).getData();
    for (size_t i = from; i < data.size(); ++i)
        data[i] = T(0) + data[i];
}

/// Whether the sum of the single value at `row` is zero, i.e. the default value with all bits zero (see `isDefaultAt` of
/// `ColumnVector` and `ColumnDecimal`): the sum `0 + x` is +0.0 for both zeros of a float, and `x` for other numbers.
static bool isZeroSum(const char * data, size_t value_size, bool is_float, size_t row)
{
    const char * value = data + row * value_size;
    if (is_float)
        return value_size == sizeof(Float64) ? unalignedLoad<Float64>(value) == 0 : unalignedLoad<Float32>(value) == 0;
    for (size_t i = 0; i < value_size; ++i)
        if (value[i] != 0)
            return false;
    return true;
}

static void insertRowsAtPositions(IColumn & dst, const IColumn & src, size_t begin, size_t end, const IColumn::Permutation * permutation)
{
    if (!permutation)
    {
        dst.insertRangeFrom(src, begin, end - begin);
        return;
    }

    for (size_t pos = begin; pos < end; ++pos)
        dst.insertFrom(src, (*permutation)[pos]);
}

static void insertRowsByNumbers(IColumn & dst, const IColumn & src, const VectorWithMemoryTracking<size_t> & rows)
{
    for (size_t row : rows)
        dst.insertFrom(src, row);
}

void SummingSortedAlgorithm::SummingMergedData::insertRowsOfOwnGroups(
    const ColumnRawPtrs & raw_columns, size_t begin, size_t end, const IColumn::Permutation * permutation)
{
    chassert(!is_group_started && def.can_copy_rows_of_own_groups);

    const auto insert_rows = [&](size_t num_rows, const auto & insert_column)
    {
        const size_t old_rows = columns.front()->size();
        for (auto & desc : def.columns_to_aggregate)
        {
            insert_column(*desc.merged_column, *raw_columns[desc.column_numbers[0]]);
            if (desc.is_float && desc.value_size == sizeof(Float64))
                addZeroToValuesFrom<Float64>(*desc.merged_column, old_rows);
            else if (desc.is_float)
                addZeroToValuesFrom<Float32>(*desc.merged_column, old_rows);
        }

        size_t next_column = columns.size() - def.column_numbers_not_to_aggregate.size();
        for (auto column_number : def.column_numbers_not_to_aggregate)
        {
            insert_column(*columns[next_column], *raw_columns[column_number]);
            ++next_column;
        }

        total_merged_rows += num_rows;
        merged_rows += num_rows;
    };

    const auto row_at = [permutation](size_t pos) { return permutation ? (*permutation)[pos] : pos; };

    size_t first_zero_row_pos = end;
    const size_t num_sums = def.columns_to_aggregate.size();
    const auto is_zero_row = [&](size_t row)
    {
        for (size_t i = 0; i < num_sums; ++i)
        {
            const auto & desc = def.columns_to_aggregate[i];
            if (!isZeroSum(sum_data[i], desc.value_size, desc.is_float, row))
                return false;
        }
        return true;
    };

    if (def.removes_zero_rows)
    {
        sum_data.resize(num_sums);
        for (size_t i = 0; i < num_sums; ++i)
            sum_data[i] = raw_columns[def.columns_to_aggregate[i].column_numbers[0]]->getRawData().data();

        for (size_t pos = begin; pos < end; ++pos)
        {
            if (is_zero_row(row_at(pos)))
            {
                first_zero_row_pos = pos;
                break;
            }
        }
    }

    insert_rows(first_zero_row_pos - begin, [&](IColumn & dst, const IColumn & src)
    {
        insertRowsAtPositions(dst, src, begin, first_zero_row_pos, permutation);
    });

    if (first_zero_row_pos == end)
        return;

    static constexpr size_t max_rows_in_portion = 65536;
    const auto insert_portion = [&]
    {
        insert_rows(rows_to_insert.size(), [&](IColumn & dst, const IColumn & src) { insertRowsByNumbers(dst, src, rows_to_insert); });
        rows_to_insert.clear();
    };

    rows_to_insert.clear();
    for (size_t pos = first_zero_row_pos + 1; pos < end; ++pos)
    {
        const size_t row = row_at(pos);
        if (is_zero_row(row))
            continue;

        rows_to_insert.push_back(row);
        if (rows_to_insert.size() == max_rows_in_portion)
            insert_portion();
    }

    if (!rows_to_insert.empty())
        insert_portion();
}

void SummingSortedAlgorithm::SummingMergedData::initAggregateDescription()
{
    size_t num_columns = def.columns_to_aggregate.size();
    for (size_t column_number = 0; column_number < num_columns; ++column_number)
        def.columns_to_aggregate[column_number].merged_column = columns[column_number].get();
}


Chunk SummingSortedAlgorithm::SummingMergedData::pull()
{
    auto chunk = MergedData::pull();
    postprocessChunk(chunk, def.column_names.size(), def);
    initAggregateDescription();

    return chunk;
}


SummingSortedAlgorithm::SummingSortedAlgorithm(
    SharedHeader header_,
    size_t num_inputs,
    PositionalSortDescription description_,
    const Names & column_names_to_sum,
    const Names & partition_and_sorting_required_columns,
    size_t max_block_size_rows,
    size_t max_block_size_bytes,
    std::optional<size_t> max_dynamic_subcolumns_,
    const String & sum_function_name,
    const String & sum_function_map_name,
    bool remove_default_values,
    bool aggregate_all_columns,
    bool allow_tuple_element_aggregation_)
    : IMergingAlgorithmWithDelayedChunk(header_, num_inputs, std::move(description_))
    , columns_definition(
          defineColumns(*header_, description, column_names_to_sum, partition_and_sorting_required_columns, sum_function_name, sum_function_map_name, remove_default_values, aggregate_all_columns, allow_tuple_element_aggregation_))
    , merged_data(max_block_size_rows, max_block_size_bytes, max_dynamic_subcolumns_, columns_definition)
{
    columns_definition.origin_header = header_;
    columns_definition.origin_description = description;

    uses_batches_of_unique_keys = columns_definition.can_copy_rows_of_own_groups;
}

void SummingSortedAlgorithm::initialize(Inputs inputs)
{
    /// Always use origin_description (the positions in the un-flattened header) for removeReplicatedFromSortingColumns,
    /// because `header` may be flattened below when allow_tuple_element_aggregation is enabled.
    removeReplicatedFromSortingColumns(inputs, columns_definition.origin_description);
    removeConstAndSparse(inputs);
    if (columns_definition.allow_tuple_element_aggregation)
    {
        header = std::make_shared<Block>(Nested::flattenTupleRecursive(*header));
        description = bindSortDescription(getNamedSortDescription(description, *columns_definition.origin_header), *header);
    }

    /// Preprocess chunks before initializing merged data to ensure
    /// that the flattened header and input columns have matching structure.
    for (auto & input : inputs)
        if (input.chunk)
            preprocessChunk(input.chunk, columns_definition);

    merged_data.initialize(*header, inputs);
    merged_data.setMayHaveReplicatedColumns(MergedData::hasReplicatedColumns(inputs));
    if (merged_data.mayHaveReplicatedColumns())
        uses_batches_of_unique_keys = false;

    const size_t num_inputs = inputs.size();
    initializeQueue(std::move(inputs));

    /// With a single source (e.g. the block of an INSERT) the whole rest of its chunk is one batch.
    take_runs_of_distinct_keys = uses_batches_of_unique_keys && num_inputs == 1 && singleSourceHasMostlyDistinctKeys();
}

void SummingSortedAlgorithm::consume(Input & input, size_t source_num)
{
    /// Always use origin_description (the positions in the un-flattened header),
    /// since `header` may have been flattened in initialize() and column positions would differ.
    removeReplicatedFromSortingColumns(input, columns_definition.origin_description);
    removeConstAndSparse(input);
    preprocessChunk(input.chunk, columns_definition);
    if (!merged_data.mayHaveReplicatedColumns() && MergedData::hasReplicatedColumns(input.chunk))
        merged_data.setMayHaveReplicatedColumns(true);
    updateCursor(input, source_num);
}

/// Out of line to keep the per-row loop of `mergeImpl` fast.
NO_INLINE bool SummingSortedAlgorithm::takeRowsOfOwnGroups(SortCursor current, size_t batch_size, bool compare_keys)
{
    const IColumn::Permutation * permutation = current->permutation;
    const auto row_at = [permutation](size_t pos) { return permutation ? (*permutation)[pos] : pos; };
    ColumnRawPtrs & sort_columns = current->sort_columns;
    const auto next_row_has_same_key = [&](size_t pos)
    {
        return detail::RowRef::checkEquals(sort_columns.size(), sort_columns.data(), row_at(pos), sort_columns.data(), row_at(pos + 1));
    };

    const size_t pos = current->getPosRef();
    if (compare_keys && next_row_has_same_key(pos))
        return false;

    if (permutation && merged_data.limitsBlockBytes())
        return false;

    const ColumnRawPtrs & columns = current->all_columns;

    merged_data.finishGroup();

    const size_t begin = pos + 1;
    size_t end = pos + batch_size - 1;

    /// Write only the rows that fit before a flush: the row `end` then starts its group as usual.
    if (merged_data.hasEnoughRows())
        end = begin;
    else
    {
        const size_t max_rows = std::min<size_t>(end - begin, merged_data.maxBlockSize() - merged_data.mergedRows());
        end = permutation ? begin + max_rows : begin + merged_data.rowsToInsertBeforeFlush(columns, begin, max_rows, current->getSize());
    }

    if (compare_keys)
    {
        size_t run_end = begin;
        while (run_end < end && !next_row_has_same_key(run_end))
            ++run_end;
        end = run_end;
    }

    if (begin < end)
        merged_data.insertRowsOfOwnGroups(columns, begin, end, permutation);

    if (compare_keys && begin < end)
    {
        /// The key of the row `end` is compared with `last_key`: let it refer to the row before.
        queue.next(end - 1 - pos);
        setRowRef(last_key, current);
        queue.next(1);
    }
    else
    {
        /// `last_key` refers to the current row, so the row `end` from the same source is compared as a different key.
        queue.next(end - pos);
    }
    return true;
}

IMergingAlgorithm::Status SummingSortedAlgorithm::merge()
{
    if ((has_long_batches_of_unique_keys || take_runs_of_distinct_keys) && !merged_data.mayHaveReplicatedColumns())
        return mergeImpl<true>();
    return mergeImpl<false>();
}

template <bool take_batches>
IMergingAlgorithm::Status SummingSortedAlgorithm::mergeImpl()
{
    /// Take the rows in needed order and put them in `merged_columns` until rows no more than `max_block_size`
    while (queue.isValid())
    {
        bool key_differs = false;

        const auto current_and_batch_size = queue.current();
        SortCursor current = *current_and_batch_size.first;

        if (current->isLast() && skipLastRowFor(current->order))
        {
            /// If we skip this row, it's not equals with any key we process.
            last_key.reset();
            /// Get the next block from the corresponding source, if there is one.
            queue.removeTop();
            return Status(current.impl->order);
        }

        {
            detail::RowRef current_key;
            setRowRef(current_key, current);

            key_differs = last_key.empty() || rowsHaveDifferentSortColumns(last_key, current_key);

            last_key = current_key;
            last_chunk_sort_columns.clear();
        }

        if (key_differs)
        {
            if (merged_data.isGroupStarted())
                /// Write the data for the previous group.
                merged_data.finishGroup();

            if (merged_data.hasEnoughRows())
            {
                /// The block is now full and the last row is calculated completely.
                last_key.reset();
                return Status(merged_data.pull());
            }

            if constexpr (take_batches)
            {
                /// With a single source the rows of a chunk come at consecutive positions.
                /// Before the first group `group_start_pos` is `max`, as if a group of one row ended just before position 0;
                /// compare without `group_start_pos + 1` to not overflow.
                if (group_start_pos == std::numeric_limits<size_t>::max())
                    previous_group_has_one_row = current->getPosRef() == 0;
                else
                    previous_group_has_one_row = current->getPosRef() == group_start_pos + 1;
                group_start_pos = current->getPosRef();
            }
            merged_data.startGroup(current->all_columns, current->getRow());
        }
        else
            merged_data.addRow(current->all_columns, current->getRow());

        /// A batch is consecutive rows of one cursor, less than the current rows of the other cursors except that the last
        /// one may equal the current row of a later source. So with unique keys the group of the first row ends with it, and
        /// each row between it and the last one is a group of its own. In a single source with duplicate keys (the block of
        /// an INSERT), so is each row that differs from both neighbours.
        if constexpr (take_batches)
        {
            if (unlikely(current_and_batch_size.second >= min_batch_size_to_take))
            {
                if (sourceHasUniqueKeys(current->order))
                {
                    if (!current->permutation && takeRowsOfOwnGroups(current, current_and_batch_size.second, /*compare_keys=*/ false))
                        continue;
                }
                else if (take_runs_of_distinct_keys && key_differs && previous_group_has_one_row
                    && takeRowsOfOwnGroups(current, current_and_batch_size.second, /*compare_keys=*/ true))
                    continue;
            }
        }

        if (!current->isLast())
        {
            queue.next(1);
        }
        else
        {
            /// We get the next block from the corresponding source, if there is one.
            queue.removeTop();
            return Status(current.impl->order);
        }
    }

    /// We will write the data for the last group, if it is non-zero.
    if (merged_data.isGroupStarted())
        merged_data.finishGroup();

    last_chunk_sort_columns.clear();
    return Status(merged_data.pull(), true);
}

SummingSortedAlgorithm::ColumnsDefinition::ColumnsDefinition() = default;
SummingSortedAlgorithm::ColumnsDefinition::ColumnsDefinition(ColumnsDefinition &&) noexcept = default;
SummingSortedAlgorithm::ColumnsDefinition::~ColumnsDefinition() = default;

}

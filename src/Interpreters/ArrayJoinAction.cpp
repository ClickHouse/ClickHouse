#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>
#include <algorithm>
#include <optional>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ExpressionActions.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/array/length.h>
#include <Functions/array/arrayResize.h>
#include <Functions/array/emptyArrayToSingle.h>
#include <Interpreters/Context.h>
#include <Interpreters/ArrayJoinAction.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int TYPE_MISMATCH;
}

boost::intrusive_ptr<const DataTypeArray> getArrayJoinDataType(DataTypePtr type)
{
    if (typeid_cast<const DataTypeArray *>(type.get()))
        return boost::static_pointer_cast<const DataTypeArray>(type);
    if (const auto * map_type = typeid_cast<const DataTypeMap *>(type.get()))
    {
        const auto & nested_type = map_type->getNestedType();
        return boost::static_pointer_cast<const DataTypeArray>(nested_type);
    }
    return nullptr;
}

static ColumnPtr getArrayJoinColumn(const ColumnPtr & column)
{
    if (typeid_cast<const ColumnArray *>(column.get()))
        return column;
    if (const auto * map = typeid_cast<const ColumnMap *>(column.get()))
        return map->getNestedColumnPtr();
    /// Keep replicated arrays lazy, only unwrap maps.
    if (const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get()))
    {
        const auto & nested = replicated->getNestedColumn();
        if (typeid_cast<const ColumnArray *>(nested.get()))
            return column;
        if (const auto * map = typeid_cast<const ColumnMap *>(nested.get()))
            return ColumnReplicated::create(map->getNestedColumnPtr(), replicated->getIndexesColumn());
    }
    return nullptr;
}

const ColumnArray * getArrayJoinColumnRawPtr(const ColumnPtr & column)
{
    if (const auto & col_arr = getArrayJoinColumn(column))
        return typeid_cast<const ColumnArray *>(col_arr.get());
    return nullptr;
}

ColumnWithTypeAndName convertArrayJoinColumn(const ColumnWithTypeAndName & src_col)
{
    ColumnWithTypeAndName array_col;
    array_col.name = src_col.name;
    array_col.type = getArrayJoinDataType(src_col.type);
    array_col.column = getArrayJoinColumn(src_col.column->convertToFullColumnIfConst()->convertToFullColumnIfReplicated());
    return array_col;
}

ArrayJoinAction::ArrayJoinAction(const Names & columns_, bool is_left_, bool is_unaligned_, size_t max_block_size_, bool enable_lazy_columns_replication_)
    : columns(columns_.begin(), columns_.end())
    , is_left(is_left_)
    , is_unaligned(is_unaligned_)
    , max_block_size(max_block_size_)
    , enable_lazy_columns_replication(enable_lazy_columns_replication_)
{
    if (columns.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No arrays to join");

    if (is_unaligned)
    {
        function_length = std::make_unique<FunctionToOverloadResolverAdaptor>(FunctionLength::createImpl());
        function_array_resize = std::make_unique<FunctionToOverloadResolverAdaptor>(FunctionArrayResize::createImpl());
    }
    else if (is_left)
        function_builder = std::make_unique<FunctionToOverloadResolverAdaptor>(FunctionEmptyArrayToSingle::createImpl());
}

void ArrayJoinAction::prepare(const Names & columns, ColumnsWithTypeAndName & sample)
{
    NameSet columns_set(columns.begin(), columns.end());
    prepare(columns_set, sample);
}

void ArrayJoinAction::prepare(const NameSet & columns, ColumnsWithTypeAndName & sample)
{
    for (auto & current : sample)
    {
        if (!columns.contains(current.name))
            continue;

        if (const auto & type = getArrayJoinDataType(current.type))
        {
            current.column = nullptr;
            current.type = type->getNestedType();
        }
        else
            throw Exception(ErrorCodes::TYPE_MISMATCH, "ARRAY JOIN requires array or map argument");
    }
}

/// Use `Array(Nothing)` to check offsets without materializing elements.
static ColumnWithTypeAndName getArrayOfSizes(const ColumnWithTypeAndName & column, bool is_left)
{
    auto full_column = column.column->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
    const auto * replicated = typeid_cast<const ColumnReplicated *>(full_column.get());
    const auto & values = replicated ? replicated->getNestedColumn() : full_column;

    const auto * sizes = typeid_cast<const ColumnUInt64 *>(values.get());
    const auto * array = sizes ? nullptr : getArrayJoinColumnRawPtr(values);
    if (!sizes && !array)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "ARRAY JOIN requires array or map argument, or the sizes of an array");

    auto offsets_column = ColumnArray::ColumnOffsets::create(full_column->size());
    auto & offsets = offsets_column->getData();
    UInt64 total = 0;
    for (size_t row = 0; row < offsets.size(); ++row)
    {
        const size_t index = replicated ? replicated->getIndexes().getIndexAt(row) : row;
        const UInt64 size = sizes ? sizes->getData()[index] : array->getSize(index);
        /// A serialized plan can supply arbitrary `UInt64` sizes.
        if (common::addOverflow(total, is_left ? std::max<UInt64>(size, 1) : size, total))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "The total size of the arrays in ARRAY JOIN is too large");
        offsets[row] = total;
    }

    return {
        ColumnArray::create(ColumnNothing::create(total), std::move(offsets_column)),
        make_intrusive<DataTypeArray>(make_intrusive<DataTypeNothing>()),
        column.name};
}

ArrayJoinResultIteratorPtr ArrayJoinAction::execute(Block block)
{
    if (columns.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No arrays to join");

    return std::make_unique<ArrayJoinResultIterator>(this, std::move(block), enable_lazy_columns_replication);
}

static void updateMaxLength(ColumnUInt64 & max_length, UInt64 length)
{
    for (auto & value : max_length.getData())
        value = std::max(value, length);
}

static void updateMaxLength(ColumnUInt64 & max_length, const IColumn & length)
{
    if (const auto * length_const = typeid_cast<const ColumnConst *>(&length))
    {
        updateMaxLength(max_length, length_const->getUInt(0));
        return;
    }

    const auto * length_uint64 = typeid_cast<const ColumnUInt64 *>(&length);
    if (!length_uint64)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected UInt64 for array length, got {}", length.getName());

    auto & max_length_data = max_length.getData();
    const auto & length_data = length_uint64->getData();
    size_t num_rows = max_length_data.size();
    if (num_rows != length_data.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Different columns sizes in ARRAY JOIN: {} and {}", num_rows, length_data.size());

    for (size_t row = 0; row < num_rows; ++row)
        max_length_data[row] = std::max(max_length_data[row], length_data[row]);
}

ArrayJoinResultIterator::ArrayJoinResultIterator(const ArrayJoinAction * array_join_, Block block_, bool enable_lazy_columns_replication_)
    : array_join(array_join_), block(std::move(block_)), enable_lazy_columns_replication(enable_lazy_columns_replication_), total_rows(block.rows()), current_row(0)
{
    const auto & columns = array_join->columns;
    bool is_unaligned = array_join->is_unaligned;
    bool is_left = array_join->is_left;
    const auto & function_length = array_join->function_length;
    const auto & function_array_resize = array_join->function_array_resize;
    const auto & function_builder = array_join->function_builder;

    for (const auto & name : array_join->only_sizes_columns)
    {
        auto & column = block.getByName(name);
        column = getArrayOfSizes(column, is_left);
    }

    any_array_map_ptr = block.getByName(*columns.begin()).column->convertToFullColumnIfConst();
    initAnyArray();

    if (is_unaligned)
    {
        /// Resize all array joined columns to the longest one, (at least 1 if LEFT ARRAY JOIN), padded with default values.
        auto rows = block.rows();
        auto uint64 = make_intrusive<DataTypeUInt64>();
        auto max_length = ColumnUInt64::create(rows, (is_left ? 1u : 0u));

        for (const auto & name : columns)
        {
            auto & src_col = block.getByName(name);

            ColumnWithTypeAndName array_col = convertArrayJoinColumn(src_col);
            ColumnsWithTypeAndName tmp_block{array_col}; //, {{}, uint64, {}}};
            auto len_col = function_length->build(tmp_block)->execute(tmp_block, uint64, rows, /* dry_run = */ false);
            updateMaxLength(*max_length, *len_col);
        }

        ColumnWithTypeAndName column_of_max_length{std::move(max_length), uint64, {}};
        for (const auto & name : columns)
        {
            auto & src_col = block.getByName(name);

            ColumnWithTypeAndName array_col = convertArrayJoinColumn(src_col);
            ColumnsWithTypeAndName tmp_block{array_col, column_of_max_length};
            array_col.column = function_array_resize->build(tmp_block)->execute(tmp_block, array_col.type, rows, /* dry_run = */ false);

            src_col = std::move(array_col);
        }

        any_array_map_ptr = block.getByName(*columns.begin()).column->convertToFullColumnIfConst();
        initAnyArray();
    }
    else if (is_left)
    {
        for (const auto & name : columns)
        {
            const auto & src_col = block.getByName(name);
            if (array_join->only_sizes_columns.contains(name))
            {
                non_empty_array_columns[name] = src_col.column;
                continue;
            }
            /// emptyArrayToSingle is fine with a replicated input, no need to materialize it.
            ColumnWithTypeAndName array_col{getArrayJoinColumn(src_col.column->convertToFullColumnIfConst()), getArrayJoinDataType(src_col.type), src_col.name};
            ColumnsWithTypeAndName tmp_block{array_col};
            non_empty_array_columns[name] = function_builder->build(tmp_block)->execute(tmp_block, array_col.type, array_col.column->size(), /* dry_run = */ false);
        }

        any_array_map_ptr = non_empty_array_columns.at(*columns.begin())->convertToFullColumnIfConst();
        initAnyArray();
    }
}

void ArrayJoinResultIterator::initAnyArray()
{
    any_array = getArrayJoinColumnRawPtr(any_array_map_ptr);
    if (any_array)
        return;

    /// Replicated arrays are materialized per window, here we only need the row sizes.
    const auto * replicated = typeid_cast<const ColumnReplicated *>(any_array_map_ptr.get());
    const auto * nested_array = replicated ? getArrayJoinColumnRawPtr(replicated->getNestedColumn()) : nullptr;
    if (!nested_array)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "ARRAY JOIN requires array or map argument");

    const auto & nested_offsets = nested_array->getOffsets();
    const auto & indexes = replicated->getIndexes();
    replicated_offsets.resize(replicated->size());
    size_t accumulated = 0;
    for (size_t row = 0; row < replicated_offsets.size(); ++row)
    {
        size_t index = indexes.getIndexAt(row);
        accumulated += nested_offsets[index] - nested_offsets[static_cast<ssize_t>(index) - 1];
        replicated_offsets[row] = accumulated;
    }
}

IColumn::OffsetsView ArrayJoinResultIterator::anyOffsets() const
{
    return any_array ? any_array->getOffsets() : replicated_offsets;
}

ColumnPtr ArrayJoinResultIterator::cutAnyArray(size_t start, size_t length) const
{
    if (any_array)
        return any_array->cut(start, length);
    return getArrayJoinColumn(any_array_map_ptr->cut(start, length)->convertToFullColumnIfReplicated());
}

ColumnPtr ArrayJoinResultIterator::cutArrayJoinColumn(const String & name, const ColumnPtr & column, const ColumnPtr & cut_any_col, size_t window_rows) const
{
    if (name == *array_join->columns.begin())
        return cut_any_col;

    ColumnPtr array_ptr = (array_join->is_left && !array_join->is_unaligned)
        ? non_empty_array_columns.at(name)->cut(current_row, window_rows)
        : getArrayJoinColumn(column->cut(current_row, window_rows)->convertToFullColumnIfConst()->convertToFullColumnIfReplicated());
    return array_ptr->convertToFullColumnIfConst()->convertToFullColumnIfReplicated();
}

bool ArrayJoinResultIterator::hasNext() const
{
    return total_rows != 0 && current_row < total_rows;
}


namespace
{
/// Downstream functions may materialize lazy arguments even when the element filter does
/// not read them, e.g. for a lambda capturing a full column or mixed replication indexes.
std::vector<const ColumnWithTypeAndName *> getWindowColumns(
    const Block & block, const NameSet & joined, std::vector<const ColumnWithTypeAndName *> columns = {})
{
    /// Even eagerly replicated scalars can be captured once per array element.
    const bool may_have_array = std::any_of(block.begin(), block.end(), [&](const auto & column)
    {
        if (joined.contains(column.name))
            return false;
        const WhichDataType type(removeNullable(*column.type));
        return type.isArray() || type.isMap() || type.isTuple();
    });
    for (const auto & column : block)
    {
        if (!joined.contains(column.name)
            && ((may_have_array && !column.column->isConst()) || column.column->isReplicated() || isLazyReplicationUseful(column.column))
            && std::ranges::find(columns, &column) == columns.end())
            columns.push_back(&column);
    }
    return columns;
}

/// Functions may evaluate every nested value of a replicated column. Exclude
/// rows with no output, sharing the filter and indexes across lazy columns.
struct LazyReplication
{
    IColumn::Filter keep;
    ColumnPtr indexes;
    size_t kept_rows = 0;

    ColumnPtr apply(ColumnPtr column, IColumn::OffsetsView offsets, bool enable_lazy)
    {
        /// A preceding ARRAY JOIN may have already replicated this column.
        /// Replicate only its indexes and remove nested values no longer referenced
        /// after cutting the window, dropping empty arrays or filtering elements.
        if (const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get()))
        {
            ColumnIndex expanded(replicated->getIndexesColumn()->replicate(offsets));
            auto compact = expanded.buildCompactIndexedColumns({replicated->getNestedColumn()});
            return ColumnReplicated::create(compact.compact_indexed_columns.front(), compact.compact_indexes);
        }
        if (!enable_lazy || !isLazyReplicationUseful(column))
            return column->replicate(offsets);

        if (!indexes)
        {
            IColumn::Offsets compact;
            if (!offsets.front() || std::adjacent_find(offsets.begin(), offsets.end()) != offsets.end())
            {
                keep.resize(offsets.size());
                for (size_t row = 0; row < offsets.size(); ++row)
                {
                    keep[row] = offsets[row] != offsets[static_cast<ssize_t>(row) - 1];
                    if (keep[row])
                        compact.push_back(offsets[row]);
                }
                kept_rows = compact.size();
            }
            /// All-zero offsets also produce empty indexes.
            indexes = compact.empty() ? convertOffsetsToIndexes(offsets) : convertOffsetsToIndexes(compact);
        }
        if (!keep.empty())
            column = column->filter(keep, kept_rows);
        return ColumnReplicated::create(column, indexes);
    }
};

struct ArrayJoinWindow
{
    size_t next_row;
    size_t slice_size;
    size_t next_offset;
};

struct ColumnRange
{
    const IColumn * values;
    size_t begin;
    size_t end;
};

/// FunctionArrayMapped replicates captures by the offsets at each lambda level.
/// Project the row's half-open range through successive offsets. An intermediate
/// level can be wider than its children when some of its arrays are empty.
/// Tuple fields share their parent's range. Keep pending siblings off the call
/// stack and allocate nothing for a direct chain of arrays. A missing result
/// distinguishes scalar tuples from containers with zero elements in this row.
std::optional<size_t> getMaxArrayElements(const IColumn & column, size_t row, std::vector<ColumnRange> & pending)
{
    ColumnRange current{&column, row, row + 1};
    std::optional<size_t> max_elements;
    while (true)
    {
        auto & [values, begin, end] = current;
        if (const auto * array = typeid_cast<const ColumnArray *>(values))
        {
            const auto & offsets = array->getOffsets();
            begin = offsets[static_cast<ssize_t>(begin) - 1];
            end = offsets[end - 1];
            max_elements = std::max(max_elements.value_or(0), end - begin);
            if (begin < end)
            {
                values = &array->getData();
                continue;
            }
        }
        else if (const auto * tuple = typeid_cast<const ColumnTuple *>(values))
        {
            for (const auto & field : tuple->getColumns())
                pending.push_back({field.get(), begin, end});
        }
        else if (const auto * map = typeid_cast<const ColumnMap *>(values))
        {
            values = &map->getNestedColumn();
            continue;
        }
        else if (const auto * nullable = typeid_cast<const ColumnNullable *>(values))
        {
            values = &nullable->getNestedColumn();
            continue;
        }

        if (pending.empty())
            return max_elements;
        current = pending.back();
        pending.pop_back();
    }
}

ArrayJoinWindow getArrayJoinWindow(
    IColumn::OffsetsView offsets,
    size_t current_row,
    size_t element_offset,
    size_t total_rows,
    size_t max_block_size,
    const std::vector<const ColumnWithTypeAndName *> & broadcast_columns)
{
    /// Limit eager broadcast even when one row alone exceeds the budget. Keep
    /// evaluation after `ARRAY JOIN` so empty rows and guarded branches stay safe.
    constexpr size_t broadcast_budget = 8 * 1024 * 1024;
    std::vector<ColumnRange> pending;
    size_t remaining = broadcast_budget;
    size_t next_row = current_row;
    size_t slice_size = 0;
    size_t next_offset = 0;
    for (; next_row < total_rows; ++next_row)
    {
        if (next_row != current_row && offsets[next_row] - offsets[static_cast<ssize_t>(current_row) - 1] >= max_block_size)
            break;

        const size_t count = offsets[next_row] - offsets[static_cast<ssize_t>(next_row) - 1];
        if (!count || broadcast_columns.empty())
            continue;

        size_t width = 0;
        size_t capture_bytes = 0;
        size_t max_length = 1;
        for (const auto * column : broadcast_columns)
        {
            const size_t bytes = column->column->byteSizeAt(next_row);
            const auto * replicated = typeid_cast<const ColumnReplicated *>(column->column.get());
            const auto & values = replicated ? replicated->getNestedColumn() : column->column;
            const size_t row = replicated ? replicated->getIndexes().getIndexAt(next_row) : next_row;
            const auto elements = getMaxArrayElements(*values, row, pending);
            auto & charge = elements ? width : capture_bytes;
            charge += std::min(bytes, broadcast_budget + 1 - charge);
            if (elements)
                max_length = std::max(max_length, *elements);
        }
        /// A downstream array lambda can replicate captured scalars once per
        /// element. Count the array itself only once per output row.
        if (capture_bytes && max_length > (broadcast_budget + 1 - width) / capture_bytes)
            width = broadcast_budget + 1;
        else
            width += capture_bytes * max_length;

        if (element_offset || (width && count > remaining / width))
        {
            /// Finish any preceding whole rows before splitting this one.
            if (next_row != current_row)
                break;

            const size_t capacity = std::max<size_t>(1, broadcast_budget / std::max<size_t>(1, width));
            slice_size = std::min(count - element_offset, capacity);
            if (element_offset + slice_size < count)
                next_offset = element_offset + slice_size;
            else
                ++next_row;
            break;
        }
        remaining -= count * width;
    }
    return {next_row, slice_size, next_offset};
}
}

Block ArrayJoinResultIterator::next()
{
    if (!hasNext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No more elements in ArrayJoinResultIterator.");

    if (array_join->element_filter)
        return nextWithElementFilter();

    size_t max_block_size = array_join->max_block_size;
    const auto & offsets = anyOffsets();

    /// Even a lone array can be materialized when a lambda captures a value
    /// computed from that array after the join (e.g. arrayMax).
    const auto window_columns = getWindowColumns(block, array_join->columns);
    const auto [next_row, slice_size, next_offset]
        = getArrayJoinWindow(offsets, current_row, element_offset, total_rows, max_block_size, window_columns);

    Block res;
    size_t num_columns = block.columns();
    const auto & columns = array_join->columns;
    bool is_unaligned = array_join->is_unaligned;
    const size_t window_rows = slice_size ? 1 : next_row - current_row;
    auto cut_any_col = cutAnyArray(current_row, window_rows);
    const auto * cut_any_array = typeid_cast<const ColumnArray *>(cut_any_col.get());
    IColumn::Offsets slice_offsets;
    IColumn::OffsetsView win_offsets = cut_any_array->getOffsets();
    if (slice_size)
    {
        slice_offsets.push_back(slice_size);
        win_offsets = slice_offsets;
    }
    LazyReplication lazy;

    for (size_t i = 0; i < num_columns; ++i)
    {
        ColumnWithTypeAndName current = block.safeGetByPosition(i);

        if (columns.contains(current.name))
        {
            const auto & type = getArrayJoinDataType(current.type);
            if (!type)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "ARRAY JOIN of not array nor map: {}", current.name);

            ColumnPtr array_ptr = cutArrayJoinColumn(current.name, current.column, cut_any_col, window_rows);
            const ColumnArray & array = typeid_cast<const ColumnArray &>(*array_ptr);
            if (!is_unaligned && !array.hasEqualOffsets(*cut_any_array))
                throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Sizes of ARRAY-JOIN-ed arrays do not match");

            if (array_join->only_sizes_columns.contains(current.name))
                continue;

            current.column = slice_size ? array.getDataPtr()->cut(element_offset, slice_size) : array.getDataPtr();
            current.type = type->getNestedType();
        }
        else
            current.column = lazy.apply(current.column->cut(current_row, window_rows), win_offsets, enable_lazy_columns_replication);

        res.insert(std::move(current));
    }

    current_row = next_row;
    element_offset = next_offset;
    if (!res.columns())
        res.setRowsWithoutColumns(win_offsets.back());
    return res;
}

Block ArrayJoinResultIterator::nextWithElementFilter()
{
    const size_t max_block_size = array_join->max_block_size;
    const auto & offsets = anyOffsets();
    const auto & columns = array_join->columns;
    const bool is_unaligned = array_join->is_unaligned;

    std::vector<const ColumnWithTypeAndName *> broadcast_columns;
    for (const auto & required : array_join->element_filter->getRequiredColumnsWithTypes())
        if (!columns.contains(required.name))
            broadcast_columns.push_back(&block.getByName(required.name));

    const auto window_columns = getWindowColumns(block, columns, broadcast_columns);

    /// Skip fully-dead windows here, the inflating transform would push each empty chunk otherwise
    while (current_row < total_rows)
    {
        const auto [next_row, slice_size, next_offset]
            = getArrayJoinWindow(offsets, current_row, element_offset, total_rows, max_block_size, window_columns);
        const size_t window_rows = slice_size ? 1 : next_row - current_row;
        auto cut_any_col = cutAnyArray(current_row, window_rows);
        const auto * cut_any_array = typeid_cast<const ColumnArray *>(cut_any_col.get());
        IColumn::Offsets slice_offsets;
        IColumn::OffsetsView win_offsets = cut_any_array->getOffsets();
        if (slice_size)
        {
            slice_offsets.push_back(slice_size);
            win_offsets = slice_offsets;
        }
        size_t num_elements = slice_size ? slice_size : cut_any_array->getData().size();

        /// Element block, the nested element column of each joined column, keyed by name
        Block element_block;
        for (const auto & name : columns)
        {
            const auto & src = block.getByName(name);
            const auto & type = getArrayJoinDataType(src.type);
            if (!type)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "ARRAY JOIN of not array nor map: {}", name);

            ColumnPtr array_ptr = cutArrayJoinColumn(name, src.column, cut_any_col, window_rows);
            const ColumnArray & array = typeid_cast<const ColumnArray &>(*array_ptr);
            if (!is_unaligned && !array.hasEqualOffsets(*cut_any_array))
                throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Sizes of ARRAY-JOIN-ed arrays do not match");

            auto data = array.getDataPtr();
            if (slice_size)
                data = data->cut(element_offset, slice_size);
            element_block.insert({data, type->getNestedType(), name});
        }

        /// Row columns the filter reads are broadcast to the row's elements.
        for (const auto * src : broadcast_columns)
        {
            auto cut_col = src->column->cut(current_row, window_rows)->convertToFullColumnIfReplicated();
            element_block.insert({cut_col->replicate(win_offsets), src->type, src->name});
        }
        array_join->element_filter->execute(element_block, num_elements);
        auto filter_column = element_block.getByName(array_join->element_filter_column_name).column;

        ConstantFilterDescription constant_filter(*filter_column);
        /// Reference the filter column's data directly; only the constant filters need a synthesized mask.
        /// Avoids copying the whole filter into a fresh vector on every window.
        IColumn::Filter constant_mask;
        std::optional<FilterDescription> filter_description;
        std::optional<IColumn::FilterView> mask_data;
        if (constant_filter.always_true)
        {
            constant_mask.assign(num_elements, static_cast<UInt8>(1));
            mask_data = constant_mask;
        }
        else if (constant_filter.always_false)
        {
            constant_mask.assign(num_elements, static_cast<UInt8>(0));
            mask_data = constant_mask;
        }
        else
        {
            filter_description.emplace(*filter_column);
            mask_data = filter_description->data;
        }
        IColumn::FilterView mask = *mask_data;

        element_offset = next_offset;
        size_t survivors = countBytesInFilter(mask);
        /// Skip dead windows, but still emit one structured empty block for the last one
        if (survivors == 0 && next_row < total_rows)
        {
            current_row = next_row;
            continue;
        }

        /// Fast path: the filter dropped nothing, so this window expands exactly like the unfiltered next()
        const bool all_survive = survivors == num_elements;

        /// Build cumulative survivor counts only if a non-joined column needs them.
        IColumn::Offsets new_offsets;
        bool new_offsets_built = false;
        auto get_result_offsets = [&]() -> IColumn::OffsetsView
        {
            if (all_survive)
                return win_offsets;
            if (!new_offsets_built)
            {
                new_offsets.resize(window_rows);
                size_t accumulated = 0;
                for (size_t row = 0; row != window_rows; ++row)
                {
                    for (size_t pos = win_offsets[static_cast<ssize_t>(row) - 1]; pos != win_offsets[row]; ++pos)
                        accumulated += (mask[pos] != 0);
                    new_offsets[row] = accumulated;
                }
                new_offsets_built = true;
            }
            return new_offsets;
        };

        Block res;
        LazyReplication lazy;
        size_t num_columns = block.columns();
        for (size_t i = 0; i != num_columns; ++i)
        {
            ColumnWithTypeAndName current = block.safeGetByPosition(i);
            if (columns.contains(current.name))
            {
                const auto & element = element_block.getByName(current.name);
                current.column = all_survive ? element.column : element.column->filter(mask, survivors);
                current.type = element.type;
            }
            else
                current.column = lazy.apply(current.column->cut(current_row, window_rows), get_result_offsets(), enable_lazy_columns_replication);
            res.insert(std::move(current));
        }

        current_row = next_row;
        return res;
    }

    return {};
}

}

#include <Storages/KDB/KDBRowSelector.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Common/Exception.h>
#include <Common/NaNUtils.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/logger_useful.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/KDB/KDBTable.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/VirtualColumnUtils.h>

#include <base/pathToString.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <filesystem>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace KDB
{

namespace
{

/// The rows between two rows that were looked at are not looked at if they are not more than this many: they are read.
/// A look at a row is a read of a small piece of a file, so the rows are not searched down to one.
constexpr UInt64 max_rows_without_search = 8192;

/// True if the row of a column that is read from a file is a null of kdb+.
bool isNull(const IColumn & column, size_t row)
{
    if (column.isNullAt(row))
        return true;
    if (const auto * reals = typeid_cast<const ColumnFloat32 *>(&column))
        return isNaN(reals->getData()[row]);
    if (const auto * floats = typeid_cast<const ColumnFloat64 *>(&column))
        return isNaN(floats->getData()[row]);
    if (const auto * symbols = typeid_cast<const ColumnLowCardinality *>(&column))
        return symbols->getDataAt(row).empty();
    return false;
}

void addRange(RowRanges & ranges, UInt64 begin, UInt64 end)
{
    if (!ranges.empty() && ranges.back().end == begin)
        ranges.back().end = end;
    else
        ranges.push_back({begin, end});
}

/// A column with the attribute `p#` can have as many groups as rows, so the conditions can leave a range for every few rows.
RowRanges joinCloseRanges(const RowRanges & ranges)
{
    RowRanges res;
    for (const auto & range : ranges)
    {
        if (!res.empty() && range.begin - res.back().end <= max_rows_between_ranges)
            res.back().end = range.end;
        else
            res.push_back(range);
    }
    return res;
}

/// A column that the rows of a table are in the order of, alone or after other such columns.
struct OrderedColumn
{
    String name;
    ColumnReader * reader = nullptr;
    /// The type of the column in the table of ClickHouse: the conditions are about the values of this type.
    DataTypePtr type;
    /// A null of kdb+ is the first in the order. What it is read as, tells if it is the first for the conditions as well:
    /// - NULL, if the column of the table can have it: it is before every value for the conditions too;
    /// - the least value of the type: the empty string of a symbol;
    /// - a value that is elsewhere in the order: a zero or a NaN.
    bool null_is_null = false;
    bool null_is_least = false;
    bool null_is_elsewhere = false;
    /// The column can be read with one value for several values of the file: its type in the table has fewer values
    /// (see `keepsDifferentValues`), or it is of a temporal type of kdb+ (see `isTemporalType`).
    /// The rows are in the order of the values that they are read with, but rows with one such value can have different
    /// values in the file, and then they are not in the order of the next columns.
    bool merges_values = false;
};

/** Finds the rows that a condition can hold for in a table whose rows are in the order of some columns.
  * The rows from the first to the last one are looked at as a whole: the values of the columns in these two rows tell
  * what the values in the rows between them can be. If the condition can both hold and not hold for such values,
  * the rows are split in two halves, and so on.
  */
class OrderSearch
{
public:
    /// `what` tells what the order is, for a message.
    OrderSearch(const KeyCondition & condition_, VectorWithMemoryTracking<OrderedColumn> columns_, const String & table_path_, String what_)
        : condition(condition_), columns(std::move(columns_)), table_path(table_path_), what(std::move(what_))
    {
        for (const auto & column : columns)
            types.push_back(column.type);
        left_bound.resize(columns.size());
        right_bound.resize(columns.size());
    }

    /// Appends the rows that are found among the rows from `begin` up to `end` to `res`.
    void run(UInt64 begin, UInt64 end, RowRanges & res)
    {
        if (begin >= end)
            return;

        VectorWithMemoryTracking<Segment> stack;
        stack.push_back({begin, end, readRows(begin, 1).front(), readRows(end - 1, 1).front()});
        while (!stack.empty())
        {
            Segment segment = std::move(stack.back());
            stack.pop_back();

            int order = compare(segment.first, segment.last, columns.size());
            if (order > 0)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The rows {} and {} of the kdb+ table {} are not in the order of {}. "
                    "To read the table without relying on the order of its rows, set `use_kdb_sort_order` to 0",
                    segment.begin, segment.end - 1, table_path, what);

            size_t exact_left = 0;
            size_t exact_right = 0;
            makeBounds(segment.first, segment.last, exact_left, exact_right);
            BoolMask mask = condition.checkInRange(columns.size(), left_bound.data(), right_bound.data(), types);
            if (!mask.can_be_true)
                continue;

            /// The rows are all the same in the columns that the first and the last row tell something about.
            bool same_rows = order == 0
                || (exact_left == exact_right && exact_left < columns.size() && compare(segment.first, segment.last, exact_left + 1) == 0);

            if (!mask.can_be_false || same_rows || segment.end - segment.begin <= max_rows_without_search)
            {
                addRange(res, segment.begin, segment.end);
                continue;
            }

            UInt64 middle = segment.begin + (segment.end - segment.begin) / 2;
            auto middle_rows = readRows(middle - 1, 2);
            /// The first half is looked at first, so the rows are found in their order.
            stack.push_back({middle, segment.end, std::move(middle_rows[1]), std::move(segment.last)});
            stack.push_back({segment.begin, middle, std::move(segment.first), std::move(middle_rows[0])});
        }
    }

private:
    /// A row of the columns of the order.
    struct Row
    {
        /// As it is read from the files: a column of one row for every column.
        Columns values;
        /// As the files have it: the bytes of the value of every column. Two rows with the same bytes have one value
        /// in the file, which two rows that are read with one value do not always have.
        VectorWithMemoryTracking<String> raw;
    };

    struct Segment
    {
        UInt64 begin = 0;
        UInt64 end = 0;
        Row first;
        Row last;
    };

    VectorWithMemoryTracking<Row> readRows(UInt64 offset, UInt64 count)
    {
        VectorWithMemoryTracking<Row> res(count);
        for (const auto & column : columns)
        {
            ColumnPtr values = column.reader->read(offset, count, 0);
            String raw = column.reader->readRaw(offset, count);
            size_t raw_size = raw.size() / count;
            for (UInt64 i = 0; i < count; ++i)
            {
                res[i].values.push_back(values->cut(i, 1));
                res[i].raw.emplace_back(raw, i * raw_size, raw_size);
            }
        }
        return res;
    }

    /// In the order of kdb+, by the values as the files have them: a null is before every value.
    /// Two rows that are read with one value of a column can have different values of it in the file, and then
    /// this column tells which of the rows is the first one, and not the columns after it.
    [[nodiscard]] int compare(const Row & left, const Row & right, size_t size) const
    {
        for (size_t i = 0; i < size; ++i)
        {
            if (left.raw[i] == right.raw[i])
                continue;

            /// The symbols are in the order of their names, which is how they are read. Two indices can be one name.
            UInt8 type = columns[i].reader->getKind().type;
            int res = type == TypeCode::Symbol
                ? left.values[i]->compareAt(0, 0, *right.values[i], -1)
                : compareValues(type, left.raw[i].data(), right.raw[i].data());
            if (res)
                return res;
        }
        return 0;
    }

    /// Puts the value of a row into a bound. Returns false if the row does not tell where the values of the column are:
    /// it is a null that is read as a value from elsewhere in the order.
    static bool setBound(FieldRef & bound, const OrderedColumn & column, const ColumnPtr & value, bool is_null)
    {
        if (is_null && column.null_is_null)
        {
            bound = NEGATIVE_INFINITY;
            return true;
        }
        if (is_null && !column.null_is_least)
            return false;

        Field field = (*convertColumn(value, column.reader->getKind(), column.type))[0];
        if (field.isNull())
            return false;
        bound = std::move(field);
        return true;
    }

    /// Makes what the condition is checked with out of the first and the last of the rows: the values of the columns
    /// that every row between them is inside of, as the query reads these rows.
    /// `exact_left` and `exact_right` are how many of the first columns have the values of the rows there.
    /// The other columns have what every value is inside of.
    void makeBounds(const Row & first, const Row & last, size_t & exact_left, size_t & exact_right)
    {
        size_t size = columns.size();
        exact_left = size;
        exact_right = size;

        /// The first and the last row have the same values in the columns before this one: the rows between them have these values too,
        /// and they are in the order of this column.
        bool same_before = true;
        for (size_t i = 0; i < size && (exact_left == size || exact_right == size); ++i)
        {
            const auto & column = columns[i];
            bool first_is_null = isNull(*first.values[i], 0);
            bool last_is_null = isNull(*last.values[i], 0);

            if (exact_left == size && !setBound(left_bound[i], column, first.values[i], first_is_null))
            {
                exact_left = i;
                for (size_t j = i; j < size; ++j)
                    left_bound[j] = NEGATIVE_INFINITY;
            }

            /// The nulls of the column are the first among the rows with the same values in the columns before it. If they are read
            /// as a value from elsewhere in the order, the last row tells where the values of the column end only if no row
            /// before it is such a null: the rows start where the last row has its values in the columns before, and not with a null.
            bool nulls_are_among_values = column.null_is_elsewhere && (!same_before || first_is_null);
            if (exact_right == size && (nulls_are_among_values || !setBound(right_bound[i], column, last.values[i], last_is_null)))
            {
                exact_right = i;
                for (size_t j = i; j < size; ++j)
                    right_bound[j] = POSITIVE_INFINITY;
            }

            /// One value in the file: the values that the rows are read with can be the same for different values of the file.
            bool same = first.raw[i] == last.raw[i];

            /// The rows between two rows with different values of this column in the file are in the order of this column.
            /// If the column can be read with one value for several values of the file, the rows that are read with the value
            /// of the first row, or of the last one, are not only the rows with its value of the file: among them the next
            /// columns are in no order. So the first and the last row tell nothing about the next columns.
            if (!same && column.merges_values)
            {
                if (exact_left > i + 1)
                {
                    exact_left = i + 1;
                    for (size_t j = i + 1; j < size; ++j)
                        left_bound[j] = NEGATIVE_INFINITY;
                }
                if (exact_right > i + 1)
                {
                    exact_right = i + 1;
                    for (size_t j = i + 1; j < size; ++j)
                        right_bound[j] = POSITIVE_INFINITY;
                }
            }

            same_before = same_before && same;
        }
    }

    const KeyCondition & condition;
    VectorWithMemoryTracking<OrderedColumn> columns;
    const String & table_path;
    String what;
    DataTypes types;
    VectorWithMemoryTracking<FieldRef> left_bound;
    VectorWithMemoryTracking<FieldRef> right_bound;
};

OrderedColumn makeOrderedColumn(const String & name, ColumnReader * reader, const DataTypePtr & type)
{
    OrderedColumn res;
    res.name = name;
    res.reader = reader;
    res.type = type;
    UInt8 kdb_type = reader->getKind().type;
    bool has_null = kdb_type != TypeCode::Boolean && kdb_type != TypeCode::Byte;
    res.null_is_null = has_null && (type->isNullable() || type->isLowCardinalityNullable());
    res.null_is_least = has_null && !res.null_is_null && kdb_type == TypeCode::Symbol;
    res.null_is_elsewhere = has_null && !res.null_is_null && !res.null_is_least;
    res.merges_values = isTemporalType(kdb_type) || !keepsDifferentValues(reader->getType(), type);
    return res;
}

/// The positions of the values that the condition can hold for. The values are what a query reads from the column
/// of the condition. The condition is not calculated for them: it tells the ranges of the values that it can hold for.
VectorWithMemoryTracking<size_t> selectValuesByAnalysis(const KeyCondition & condition, const DataTypePtr & type, const IColumn & values)
{
    DataTypes types{type};
    VectorWithMemoryTracking<size_t> res;
    size_t size = values.size();
    for (size_t i = 0; i < size; ++i)
    {
        /// A NULL is an infinity for the condition: that is how it tells a NULL from the values.
        Field field = values[i];
        FieldRef value;
        if (field.isNull())
            value = NEGATIVE_INFINITY;
        else
            value = std::move(field);

        if (condition.checkInRange(1, &value, &value, types).can_be_true)
            res.push_back(i);
    }
    return res;
}

/// The groups of a column with the attribute `p#` that the condition holds for.
VectorWithMemoryTracking<size_t> selectGroups(
    const ColumnReader::PartedIndex & index, const ColumnReader & reader, const String & name, const DataTypePtr & type, const ExpressionActions & condition)
{
    /// The values of the groups are what the query reads from the column: the condition is calculated for them.
    Block block;
    block.insert({convertColumn(index.values, reader.getKind(), type), type, name});
    condition.execute(block);
    String result_name = condition.getActionsDAG().getOutputs().at(0)->result_name;
    ColumnPtr result = block.getByName(result_name).column->convertToFullColumnIfConst();
    FilterDescription filter(*result);

    VectorWithMemoryTracking<size_t> res;
    size_t groups = index.values->size();
    for (size_t i = 0; i < groups; ++i)
        if ((*filter.data)[i])
            res.push_back(i);
    return res;
}

}


RowSelector::RowSelector(
    const ActionsDAG & filter,
    const ColumnsDescription & columns,
    const Names & sorting_key,
    const String & partition_column,
    const ContextPtr & context,
    bool calculate_conditions)
{
    const ActionsDAG::Node * predicate = filter.getOutputs().at(0);

    /// The columns of the files that the conditions are about.
    Names filter_columns;
    for (const auto * input : filter.getInputs())
    {
        const String & name = input->result_name;
        if (name != partition_column && columns.hasPhysical(name) && std::ranges::find(filter_columns, name) == filter_columns.end())
            filter_columns.push_back(name);
    }
    if (filter_columns.empty())
        return;

    ActionsDAGWithInversionPushDown inverted_filter(predicate, context, /* boolean_context = */ true);
    auto make_condition = [&](const NamesAndTypesList & key) -> std::shared_ptr<const KeyCondition>
    {
        auto key_expression = std::make_shared<ExpressionActions>(ActionsDAG(key), ExpressionActionsSettings(context));
        auto condition = std::make_shared<KeyCondition>(inverted_filter, context, key.getNames(), key_expression);
        if (condition->alwaysUnknownOrTrue())
            return nullptr;
        return condition;
    };

    /// The columns of the key after the last one that the conditions are about tell nothing.
    size_t key_size = 0;
    for (size_t i = 0; i < sorting_key.size(); ++i)
    {
        if (sorting_key[i] == partition_column || !columns.hasPhysical(sorting_key[i]))
            break;
        if (std::ranges::find(filter_columns, sorting_key[i]) != filter_columns.end())
            key_size = i + 1;
    }

    NamesAndTypesList key;
    for (size_t i = 0; i < key_size; ++i)
    {
        DataTypePtr type = columns.getPhysical(sorting_key[i]).type;
        key.emplace_back(sorting_key[i], type);
        key_columns.push_back(sorting_key[i]);
        key_types.push_back(type);
        key_conditions.push_back(make_condition(key));
    }

    NamesAndTypesList key_in_group;
    for (size_t i = 1; i < key_size; ++i)
    {
        key_in_group.emplace_back(key_columns[i], key_types[i]);
        key_conditions_in_group.push_back(make_condition(key_in_group));
    }

    for (const auto & name : filter_columns)
    {
        ColumnCondition condition;
        condition.name = name;
        condition.type = columns.getPhysical(name).type;
        condition.sorted = make_condition({{name, condition.type}});

        if (calculate_conditions)
        {
            Block block;
            block.insert({condition.type->createColumn(), condition.type, name});
            /// The sets of the conditions (`IN`) are built here, while the query is planned: they cannot be built later.
            auto column_filter = VirtualColumnUtils::splitFilterDagForAllowedInputs(predicate, &block, context);
            if (column_filter && VirtualColumnUtils::buildSetsForDAG(*column_filter, context))
                condition.parted = std::make_shared<ExpressionActions>(std::move(*column_filter), ExpressionActionsSettings(context));
        }

        if (condition.sorted || condition.parted)
            column_conditions.push_back(std::move(condition));
    }
}

RowSelector::~RowSelector() = default;

bool RowSelector::isUseful() const
{
    auto is_set = [](const auto & condition) { return condition != nullptr; };
    return !column_conditions.empty() || std::ranges::any_of(key_conditions, is_set) || std::ranges::any_of(key_conditions_in_group, is_set);
}

RowRanges RowSelector::select(
    const FilesPtr & files,
    const String & table_path,
    const String & column_of_partitions,
    const String & root,
    SymbolDomainCache & domains,
    UInt64 rows) const
{
    RowRanges ranges;
    if (!rows)
        return ranges;
    ranges.push_back({0, rows});

    /// A file that is not in the list of the columns of the table is not a column of it.
    SetWithMemoryTracking<String> table_columns;
    for (auto & name : readColumnNames(*files, table_path, column_of_partitions))
        table_columns.insert(std::move(name));

    /// The reader of a column whose rows are values or symbols. Nothing for another column: its rows have no order.
    /// Nothing for a column that the table does not have, or that has fewer rows than the table:
    /// the query tells what is wrong when it reads the column.
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<ColumnReader>> readers;
    auto get_reader = [&](const String & name, const DataTypePtr & type) -> ColumnReader *
    {
        auto [it, inserted] = readers.try_emplace(name);
        if (inserted && table_columns.contains(name))
        {
            String path = joinPath(table_path, name);
            bool has_plain_rows = false;
            {
                /// A column of lists is not opened as a column: that looks at its rows.
                FileReader file(*files, path);
                ColumnLayout layout = readColumnFileInfo(file).layout;
                has_plain_rows = layout == ColumnLayout::Values || layout == ColumnLayout::Enum;
            }
            if (has_plain_rows)
            {
                auto reader = std::make_unique<ColumnReader>(files, path, root, domains, tryGetKindForDataType(type));
                if (reader->rows() >= rows)
                    it->second = std::move(reader);
            }
        }
        return it->second.get();
    };

    auto can_be_ordered_by = [](ColumnReader * reader, const DataTypePtr & type)
    {
        return reader && canBeOrdered(reader->getKind()) && keepsOrder(reader->getType(), type);
    };

    auto find_column_condition = [&](const String & name) -> const ColumnCondition *
    {
        for (const auto & condition : column_conditions)
            if (condition.name == name)
                return &condition;
        return nullptr;
    };

    /// The groups of a column with the attribute `p#` that the conditions on it hold for: all of them, if there are no such conditions.
    auto select_groups = [&](const ColumnReader::PartedIndex & index, const ColumnReader & reader, const String & name, const DataTypePtr & type)
    {
        const ColumnCondition * condition = find_column_condition(name);
        if (condition && condition->parted)
            return selectGroups(index, reader, name, type, *condition->parted);
        /// The conditions are not calculated for the values of the groups, and they still tell what the values can be.
        if (condition && condition->sorted)
            return selectValuesByAnalysis(*condition->sorted, type, *convertColumn(index.values, reader.getKind(), type));

        VectorWithMemoryTracking<size_t> all(index.values->size());
        iota(all.data(), all.size(), size_t(0));
        return all;
    };

    /// The columns of the key from `begin` that have their order in the files of this table, up to the first one that does not.
    auto get_ordered_key_columns = [&](size_t begin)
    {
        VectorWithMemoryTracking<OrderedColumn> res;
        for (size_t i = begin; i < key_columns.size(); ++i)
        {
            ColumnReader * reader = get_reader(key_columns[i], key_types[i]);
            if (!can_be_ordered_by(reader, key_types[i]))
                break;
            res.push_back(makeOrderedColumn(key_columns[i], reader, key_types[i]));
        }
        return res;
    };

    /// The key of the table. The attribute of its first column tells what is in the order of the key.
    bool first_key_column_is_done = false;
    if (!key_columns.empty())
    {
        ColumnReader * reader = get_reader(key_columns[0], key_types[0]);
        UInt8 attribute = reader ? reader->getAttribute() : Attribute::None;
        String what = fmt::format("the key of the table ({})", fmt::join(key_columns, ", "));

        if (attribute == Attribute::Sorted)
        {
            auto key = get_ordered_key_columns(0);
            if (!key.empty() && key_conditions[key.size() - 1])
            {
                const KeyCondition & condition = *key_conditions[key.size() - 1];
                RowRanges selected;
                OrderSearch(condition, std::move(key), table_path, std::move(what)).run(0, rows, selected);
                ranges = intersectRowRanges(ranges, selected);
                first_key_column_is_done = true;
            }
        }
        else if (attribute == Attribute::Parted)
        {
            if (auto index = reader->readPartedIndex())
            {
                auto groups = select_groups(*index, *reader, key_columns[0], key_types[0]);
                auto key = get_ordered_key_columns(1);

                RowRanges selected;
                if (!key.empty() && key_conditions_in_group[key.size() - 1])
                {
                    /// The rows of a group have the same value of the first column, and they are in the order of the next ones.
                    const KeyCondition & condition = *key_conditions_in_group[key.size() - 1];
                    OrderSearch search(condition, std::move(key), table_path, std::move(what));
                    for (size_t group : groups)
                    {
                        UInt64 begin = std::min(index->starts[group], rows);
                        UInt64 end = std::min(index->starts[group + 1], rows);
                        if (begin == end)
                            continue;

                        /// A group of so few rows that a search reads all of them anyway is not looked at: a look at a row
                        /// takes as long as reading hundreds of rows, and a column can have as many groups as rows.
                        if (end - begin <= max_rows_without_search)
                            addRange(selected, begin, end);
                        else
                            search.run(begin, end, selected);
                    }
                }
                else
                {
                    for (size_t group : groups)
                        addRange(selected, index->starts[group], index->starts[group + 1]);
                }
                ranges = intersectRowRanges(ranges, selected);
                first_key_column_is_done = true;
            }
        }
    }

    for (const auto & condition : column_conditions)
    {
        if (ranges.empty())
            break;
        if (first_key_column_is_done && condition.name == key_columns[0])
            continue;

        ColumnReader * reader = get_reader(condition.name, condition.type);
        if (!reader)
            continue;

        UInt8 attribute = reader->getAttribute();
        if (attribute == Attribute::Sorted)
        {
            if (!condition.sorted || !can_be_ordered_by(reader, condition.type))
                continue;

            VectorWithMemoryTracking<OrderedColumn> column;
            column.push_back(makeOrderedColumn(condition.name, reader, condition.type));
            String what = fmt::format("the column {}, which has the attribute `s#`", condition.name);
            RowRanges selected;
            OrderSearch(*condition.sorted, std::move(column), table_path, std::move(what)).run(0, rows, selected);
            ranges = intersectRowRanges(ranges, selected);
        }
        else if (attribute == Attribute::Parted)
        {
            if (auto index = reader->readPartedIndex())
            {
                RowRanges selected;
                for (size_t group : select_groups(*index, *reader, condition.name, condition.type))
                    addRange(selected, index->starts[group], index->starts[group + 1]);
                ranges = intersectRowRanges(ranges, selected);
            }
        }
    }

    ranges = joinCloseRanges(ranges);

    UInt64 selected_rows = 0;
    for (const auto & range : ranges)
        selected_rows += range.end - range.begin;
    if (selected_rows < rows)
        LOG_TRACE(getLogger("KDB"), "Reading {} of {} rows of the table {}, in {} ranges: the order of the rows tells that the conditions do not hold for the others",
            selected_rows, rows, table_path, ranges.size());

    return ranges;
}

VectorWithMemoryTracking<size_t> selectValuesByAnalysis(
    const ActionsDAG & filter, const String & name, const DataTypePtr & type, const IColumn & values, const ContextPtr & context)
{
    ActionsDAGWithInversionPushDown inverted_filter(filter.getOutputs().at(0), context, /* boolean_context = */ true);
    NamesAndTypesList key{{name, type}};
    auto key_expression = std::make_shared<ExpressionActions>(ActionsDAG(key), ExpressionActionsSettings(context));
    KeyCondition condition(inverted_filter, context, key.getNames(), key_expression);
    if (condition.alwaysUnknownOrTrue())
    {
        VectorWithMemoryTracking<size_t> all(values.size());
        iota(all.data(), all.size(), size_t(0));
        return all;
    }
    return selectValuesByAnalysis(condition, type, values);
}

RowRanges intersectRowRanges(const RowRanges & left, const RowRanges & right)
{
    RowRanges res;
    size_t i = 0;
    size_t j = 0;
    while (i < left.size() && j < right.size())
    {
        UInt64 begin = std::max(left[i].begin, right[j].begin);
        UInt64 end = std::min(left[i].end, right[j].end);
        if (begin < end)
            res.push_back({begin, end});
        if (left[i].end < right[j].end)
            ++i;
        else
            ++j;
    }
    return res;
}

}

}

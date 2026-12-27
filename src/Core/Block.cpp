#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnBatch.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Core/Block.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <DataTypes/TypeTree.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <base/sort.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <iterator>
#include <ranges>

#include <boost/algorithm/string.hpp>
#include <fmt/ranges.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int POSITION_OUT_OF_BOUND;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int AMBIGUOUS_COLUMN_NAME;
}

template <typename ReturnType, typename... FmtArgs>
static ReturnType onError(int code [[maybe_unused]],
                          FormatStringHelper<FmtArgs...> fmt_string [[maybe_unused]],
                          FmtArgs && ...fmt_args [[maybe_unused]])
{
    if constexpr (std::is_same_v<ReturnType, void>)
        throw Exception(code, std::move(fmt_string), std::forward<FmtArgs>(fmt_args)...);
    else
        return false;
}

/// Omit Const, Sparse and Replicated and get actual column.
static const IColumn * getActualColumn(const IColumn * column)
{
    const IColumn * actual_column = column;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
        return getActualColumn(&column_const->getDataColumn());

    if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column))
        return getActualColumn(column_replicated->getNestedColumn().get());

    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(column))
        return getActualColumn(&column_sparse->getValuesColumn());

    return actual_column;
}

/// Compares the structure of two columns. Aggregate-state columns whose functions have the same
/// state representation (e.g. `quantileState` and `quantilesState(0.9)`) are compatible even
/// though their names differ, and this relaxation must apply at any nesting depth: an expression
/// over a `UNION` of such states can wrap them into another column (e.g. into a `Tuple`), and the
/// per-branch headers then differ only by the aggregate function nested inside. For all other
/// columns the comparison is as strict as comparing full column names.
static bool haveCompatibleColumnStructure(const IColumn & actual, const IColumn & expected)
{
    /// A `Sparse` column is structurally interchangeable with the full column of the same type it
    /// wraps, and this holds at any depth, not only at the top level: one branch can materialize a
    /// nested subcolumn (`recursiveRemoveSparse`) while another keeps it sparse. Unwrap `Sparse` on
    /// either side independently, mirroring the top-level unwrap in `checkColumnStructure`.
    if (const auto * actual_sparse = typeid_cast<const ColumnSparse *>(&actual))
        return haveCompatibleColumnStructure(actual_sparse->getValuesColumn(), expected);
    if (const auto * expected_sparse = typeid_cast<const ColumnSparse *>(&expected))
        return haveCompatibleColumnStructure(actual, expected_sparse->getValuesColumn());

    const auto * actual_agg = typeid_cast<const ColumnAggregateFunction *>(&actual);
    const auto * expected_agg = typeid_cast<const ColumnAggregateFunction *>(&expected);
    if (actual_agg && expected_agg)
        return actual_agg->getAggregateFunction()->haveSameStateRepresentation(*expected_agg->getAggregateFunction());

    if (!typeidEquals(typeid(actual), typeid(expected)))
        return false;

    /// `Variant` is compositional too: its type equality (checked before this point) already
    /// fixes the set and the global order of alternatives, so the only thing that can differ
    /// between two structurally-equal-typed `Variant` columns is an aggregate state nested
    /// inside an alternative, which is exactly what we want to relax. But the local order of
    /// the nested variant columns (the order `forEachSubcolumn` iterates them in) is a property
    /// of a particular column, not of the type, and `getName` lists the variants in the global
    /// order — so compare the alternatives pairwise by global discriminator, like `getName` does.
    if (const auto * actual_variant = typeid_cast<const ColumnVariant *>(&actual))
    {
        const auto & expected_variant = assert_cast<const ColumnVariant &>(expected);
        const size_t num_variants = actual_variant->getNumVariants();
        if (num_variants != expected_variant.getNumVariants())
            return false;

        for (size_t global_discr = 0; global_discr < num_variants; ++global_discr)
            if (!haveCompatibleColumnStructure(
                actual_variant->getVariantByGlobalDiscriminator(global_discr),
                expected_variant.getVariantByGlobalDiscriminator(global_discr)))
                return false;

        return true;
    }

    /// `Replicated` is compositional too, but only its nested column is structural: the internal
    /// indexes column is a variable-width encoding detail (`UInt8` .. `UInt64`, widened lazily)
    /// that `getName` does not include, yet `forEachSubcolumn` exposes — so descending into all
    /// subcolumns would make the check stricter than the name comparison and reject a valid
    /// runtime block against its header. Compare only the nested column, like
    /// `ColumnReplicated::structureEquals` does.
    if (const auto * actual_replicated = typeid_cast<const ColumnReplicated *>(&actual))
    {
        const auto & expected_replicated = assert_cast<const ColumnReplicated &>(expected);
        return haveCompatibleColumnStructure(*actual_replicated->getNestedColumn(), *expected_replicated.getNestedColumn());
    }

    /// `Nullable` may or may not have a null map, which is not a property of the type.
    /// Compare only the nested column.
    if (const auto * actual_nullable = typeid_cast<const ColumnNullable *>(&actual))
    {
        const auto & expected_nullable = assert_cast<const ColumnNullable &>(expected);
        return haveCompatibleColumnStructure(actual_nullable->getNestedColumn(), expected_nullable.getNestedColumn());
    }

    /// Descend only into the plain container columns whose name is a pure composition of the
    /// nested column names, so that for everything else the comparison stays exactly as strict
    /// as comparing full column names. `Dynamic`/`Object` are deliberately left strict because
    /// their nested structure is not fixed by the type.
    const bool is_compositional = typeid_cast<const ColumnTuple *>(&actual) || typeid_cast<const ColumnArray *>(&actual)
        || typeid_cast<const ColumnMap *>(&actual) || typeid_cast<const ColumnConst *>(&actual);

    if (!is_compositional)
        return actual.getName() == expected.getName();

    std::vector<const IColumn *> actual_children;
    std::vector<const IColumn *> expected_children;
    actual.forEachSubcolumn([&](const auto & subcolumn) { actual_children.push_back(subcolumn.get()); });
    expected.forEachSubcolumn([&](const auto & subcolumn) { expected_children.push_back(subcolumn.get()); });

    if (actual_children.size() != expected_children.size())
        return false;

    for (size_t i = 0; i < actual_children.size(); ++i)
        if (!haveCompatibleColumnStructure(*actual_children[i], *expected_children[i]))
            return false;

    return true;
}

static bool haveCompatibleConstantValues(const Field & actual, const Field & expected, bool strict_aggregate_states);

static bool haveCompatibleConstantValueVectors(const FieldVector & actual, const FieldVector & expected, bool strict_aggregate_states)
{
    if (actual.size() != expected.size())
        return false;

    for (size_t i = 0; i < actual.size(); ++i)
        if (!haveCompatibleConstantValues(actual[i], expected[i], strict_aggregate_states))
            return false;

    return true;
}

/// Compares two constant values, relaxing only the aggregate-state leaves: the `Field` comparison
/// of aggregate states throws when the aggregate function type names differ, even when the states
/// are compatible by `haveSameStateRepresentation` (which the type and column structure checks
/// have already established at this point). For such leaves compare only the serialized state, so
/// that genuinely different constants — including a differing non-aggregate element next to a
/// compatible aggregate state inside the same `Tuple` — are still reported as a mismatch.
///
/// The relaxation is only sound while the type of a value is fully determined by the column type,
/// which is not the case under `Variant`, `Dynamic` and `JSON` — see `typeCanHideTheValueType`.
/// For those, `strict_aggregate_states` also requires the aggregate function names to be equal
/// (compared field by field, because `Field::operator ==` throws for differing names).
static bool haveCompatibleConstantValues(const Field & actual, const Field & expected, bool strict_aggregate_states)
{
    if (actual.getType() != expected.getType())
        return false;

    switch (actual.getType())
    {
        case Field::Types::AggregateFunctionState:
        {
            const auto & actual_state = actual.safeGet<AggregateFunctionStateData>();
            const auto & expected_state = expected.safeGet<AggregateFunctionStateData>();
            if (strict_aggregate_states && actual_state.name != expected_state.name)
                return false;
            return actual_state.data == expected_state.data;
        }
        case Field::Types::Array:
            return haveCompatibleConstantValueVectors(actual.safeGet<Array>(), expected.safeGet<Array>(), strict_aggregate_states);
        case Field::Types::Tuple:
            return haveCompatibleConstantValueVectors(actual.safeGet<Tuple>(), expected.safeGet<Tuple>(), strict_aggregate_states);
        case Field::Types::Map:
            return haveCompatibleConstantValueVectors(actual.safeGet<Map>(), expected.safeGet<Map>(), strict_aggregate_states);
        default:
            return actual == expected;
    }
}

/// Whether a value of this type is converted to a `Field` that no longer tells which type the
/// value actually has. A `Variant` flattens a row to the `Field` of its active alternative
/// (`ColumnVariant::operator []`) and `DataTypeVariant::equals` allows several aggregate-state
/// alternatives that are compatible by state representation; `Dynamic` and `JSON` similarly store
/// values of types that are not fixed by the column type. Two values on different alternatives can
/// then produce equal `Field`s although the alternative itself is a part of the value and is
/// observable (e.g. by `variantType`), so the aggregate-state relaxation must not apply inside them.
///
/// Only these three types are checked, not `IDataType::hasDynamicSubcolumns`: the latter is also
/// true for a plain `Map`, which merely exposes the `m.keys` and `m.values` virtual subcolumns while
/// the type of every value it holds is still fixed by the declared `Map(K, V)`.
static bool typeCanHideTheValueType(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & node) { return isVariant(node) || isDynamic(node) || isObject(node); });
}

template <typename ReturnType>
static ReturnType checkColumnStructure(const ColumnWithTypeAndName & actual, const ColumnWithTypeAndName & expected,
    std::string_view context_description, bool allow_materialize, int code)
{
    if (actual.name != expected.name)
        return onError<ReturnType>(code, "Block structure mismatch in {} stream: different names of columns:\n{}\n{}",
                                   context_description, actual.dumpStructure(), expected.dumpStructure());

    if ((actual.type && !expected.type) || (!actual.type && expected.type)
        || (actual.type && expected.type && !actual.type->equals(*expected.type)))
        return onError<ReturnType>(code, "Block structure mismatch in {} stream: different types:\n{}\n{}",
                                   context_description, actual.dumpStructure(), expected.dumpStructure());

    if (!actual.column || !expected.column)
        return ReturnType(true);

    const IColumn * actual_column = actual.column.get();
    const IColumn * expected_column = expected.column.get();

    /// A Sparse column is structurally equal to the full column of the same type it wraps, and every
    /// consumer can process sparse, so it must compare equal to a non-sparse column even in the
    /// strict path. Unwrap Sparse on both sides here; Const and Replicated stay strict unless
    /// allow_materialize.
    if (const auto * actual_sparse = typeid_cast<const ColumnSparse *>(actual_column))
        actual_column = &actual_sparse->getValuesColumn();
    if (const auto * expected_sparse = typeid_cast<const ColumnSparse *>(expected_column))
        expected_column = &expected_sparse->getValuesColumn();

    /// If we allow to materialize columns, omit Const and Replicated columns too.
    if (allow_materialize)
    {
        actual_column = getActualColumn(actual_column);
        expected_column = getActualColumn(expected_column);
    }

    if (!haveCompatibleColumnStructure(*actual_column, *expected_column))
    {
        return onError<ReturnType>(code,
                "Block structure mismatch in {} stream: different columns:\n{}\n{}",
                context_description,
                actual.dumpStructure(),
                expected.dumpStructure());

    }

    if (isColumnConst(*actual.column) && isColumnConst(*expected.column)
        && !actual.column->empty() && !expected.column->empty()) /// don't check values in empty columns
    {
        Field actual_value = assert_cast<const ColumnConst &>(*actual.column).getField();
        Field expected_value = assert_cast<const ColumnConst &>(*expected.column).getField();

        /// The types are already checked to be equal at this point.
        const bool strict_aggregate_states = actual.type && typeCanHideTheValueType(*actual.type);

        if (!haveCompatibleConstantValues(actual_value, expected_value, strict_aggregate_states))
            return onError<ReturnType>(code,
                    "Block structure mismatch in {} stream: different values of constants in column '{}': actual: {}, expected: {}",
                    context_description,
                    actual.name,
                    applyVisitor(FieldVisitorToString(), actual_value),
                    applyVisitor(FieldVisitorToString(), expected_value));
    }

    return ReturnType(true);
}


template <typename ReturnType>
static ReturnType checkBlockStructure(const Block & lhs, const Block & rhs, std::string_view context_description, bool allow_materialize,
    int code = ErrorCodes::LOGICAL_ERROR)
{
    /// It's common to have common SharedHeaders in the pipeline
    if (&lhs == &rhs)
        return ReturnType(true);

    size_t columns = rhs.columns();
    if (lhs.columns() != columns)
        return onError<ReturnType>(code, "Block structure mismatch in {} stream: different number of columns:\n{}\n{}",
                                   context_description, lhs.dumpStructure(), rhs.dumpStructure());

    for (size_t i = 0; i < columns; ++i)
    {
        const auto & actual = lhs.getByPosition(i);
        const auto & expected = rhs.getByPosition(i);

        if constexpr (std::is_same_v<ReturnType, bool>)
        {
            if (!checkColumnStructure<ReturnType>(actual, expected, context_description, allow_materialize, code))
                return false;
        }
        else
            checkColumnStructure<ReturnType>(actual, expected, context_description, allow_materialize, code);
    }

    return ReturnType(true);
}


Block::Block(std::initializer_list<ColumnWithTypeAndName> il) : data{il}
{
    initializeIndexByName();
}


Block::Block(const ColumnsWithTypeAndName & data_) : data{data_}
{
    initializeIndexByName();
}

Block::Block(ColumnsWithTypeAndName && data_) : data{std::move(data_)}
{
    initializeIndexByName();
}


void Block::initializeIndexByName()
{
    for (size_t i = 0, size = data.size(); i < size; ++i)
        index_by_name.emplace(data[i].name, i);
}


void Block::reserve(size_t count)
{
    index_by_name.reserve(count);
    data.reserve(count);
}


void Block::insert(size_t position, ColumnWithTypeAndName elem)
{
    if (position > data.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Position out of bound in Block::insert(), max position = {}",
        data.size());

    if (elem.name.empty())
        throw Exception(ErrorCodes::AMBIGUOUS_COLUMN_NAME, "Column name in Block cannot be empty");

    auto [new_it, inserted] = index_by_name.emplace(elem.name, position);
    if (!inserted)
        checkColumnStructure<void>(data[new_it->second], elem,
            "(columns with identical name must have identical structure)", true, ErrorCodes::AMBIGUOUS_COLUMN_NAME);

    for (auto it = index_by_name.begin(); it != index_by_name.end(); ++it)
    {
        if (it->second >= position && (!inserted || it != new_it))
            ++it->second;
    }

    data.emplace(data.begin() + position, std::move(elem));

    /// The block takes its rows from its columns now.
    rows_without_columns = 0;
}


void Block::insert(ColumnWithTypeAndName elem)
{
    if (elem.name.empty())
        throw Exception(ErrorCodes::AMBIGUOUS_COLUMN_NAME, "Column name in Block cannot be empty");

    auto [it, inserted] = index_by_name.emplace(elem.name, data.size());
    if (!inserted)
        checkColumnStructure<void>(data[it->second], elem,
            "(columns with identical name must have identical structure)", true, ErrorCodes::AMBIGUOUS_COLUMN_NAME);

    data.emplace_back(std::move(elem));

    /// The block takes its rows from its columns now.
    rows_without_columns = 0;
}


void Block::insertUnique(ColumnWithTypeAndName elem)
{
    if (elem.name.empty())
        throw Exception(ErrorCodes::AMBIGUOUS_COLUMN_NAME, "Column name in Block cannot be empty");

    if (!index_by_name.contains(elem.name))
        insert(std::move(elem));
}


void Block::erase(const std::set<size_t> & positions)
{
    if (positions.empty())
        return;

    if (*positions.rbegin() >= data.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Position out of bound in Block::erase(), max position = {}",
            data.empty() ? 0 : data.size() - 1);

    /// Compact `data` in a single pass, dropping the erased positions, then rebuild the name index once.
    /// This is O(columns) instead of O(columns * erased) that repeated single-position erases would cost.
    size_t next = 0;
    auto pos_it = positions.begin();
    for (size_t i = 0; i < data.size(); ++i)
    {
        if (pos_it != positions.end() && *pos_it == i)
        {
            ++pos_it;
            continue;
        }
        if (next != i)
            data[next] = std::move(data[i]);
        ++next;
    }
    data.resize(next);

    index_by_name.clear();
    for (size_t i = 0; i < data.size(); ++i)
        index_by_name.emplace(data[i].name, i);
}


void Block::erase(size_t position)
{
    if (data.empty())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Block is empty");

    if (position >= data.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Position out of bound in Block::erase(), max position = {}",
            data.size() - 1);

    eraseImpl(position);
}


void Block::eraseImpl(size_t position)
{
    data.erase(data.begin() + position);

    for (auto it = index_by_name.begin(); it != index_by_name.end();)
    {
        if (it->second == position)
            it = index_by_name.erase(it);
        else
        {
            if (it->second > position)
                --it->second;
            ++it;
        }
    }
}


void Block::erase(const String & name)
{
    auto index_it = index_by_name.find(name);
    if (index_it == index_by_name.end())
        throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "No such name in Block::erase(): '{}'", name);

    eraseImpl(index_it->second);
}


ColumnWithTypeAndName & Block::safeGetByPosition(size_t position)
{
    if (data.empty())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Block is empty");

    if (position >= data.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Position {} is out of bound in Block::safeGetByPosition(), "
                        "max position = {}, there are columns: {}", toString(position), toString(data.size() - 1), dumpNames());

    return data[position];
}


const ColumnWithTypeAndName & Block::safeGetByPosition(size_t position) const
{
    if (data.empty())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Block is empty");

    if (position >= data.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Position {} is out of bound in Block::safeGetByPosition(), "
                        "max position = {}, there are columns: {}", toString(position), toString(data.size() - 1), dumpNames());

    return data[position];
}


const ColumnWithTypeAndName * Block::findByName(std::string_view name, bool case_insensitive) const
{
    const auto pos = findPositionByName(name, case_insensitive);
    return pos.has_value() ? &data[pos.value()] : nullptr;
}

const ColumnWithTypeAndName * Block::findByName(const std::string & name, bool case_insensitive) const
{
    return findByName(std::string_view{name}, case_insensitive);
}

std::optional<ColumnWithTypeAndName> Block::findSubcolumnByName(const std::string & name) const
{
    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        const auto * column = findByName(column_name, false);
        if (!column)
            continue;

        auto subcolumn_type = column->type->tryGetSubcolumnType(subcolumn_name);
        auto subcolumn = column->type->tryGetSubcolumn(subcolumn_name, column->column);
        if (subcolumn_type && subcolumn)
            return ColumnWithTypeAndName(subcolumn, subcolumn_type, name);
    }

    return std::nullopt;
}

std::optional<ColumnWithTypeAndName> Block::findColumnOrSubcolumnByName(const std::string & name) const
{
    if (const auto * column = findByName(name, false))
        return *column;

    return findSubcolumnByName(name);
}


const ColumnWithTypeAndName & Block::getByName(const std::string & name, bool case_insensitive) const
{
    size_t pos = getPositionByName(name, case_insensitive);
    return data[pos];
}

ColumnWithTypeAndName Block::getSubcolumnByName(const std::string & name) const
{
    auto result = findSubcolumnByName(name);
    if (!result)
        throw Exception(
            ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
            "Not found subcolumn {} in block. There are only columns: {}",
            name,
            dumpNames());

    return *result;
}

ColumnWithTypeAndName Block::getColumnOrSubcolumnByName(const std::string & name) const
{
    auto result = findColumnOrSubcolumnByName(name);
    if (!result)
        throw Exception(
            ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
            "Not found column or subcolumn {} in block. There are only columns: {}",
            name,
            dumpNames());

    return *result;
}


bool Block::has(const std::string & name, bool case_insensitive) const
{
    return findPositionByName(name, case_insensitive).has_value();
}


std::optional<size_t> Block::findPositionByName(std::string_view name, bool case_insensitive) const
{
    if (case_insensitive)
    {
        auto found = std::find_if(data.begin(), data.end(), [&](const auto & column) { return boost::iequals(column.name, name); });
        if (found == data.end())
        {
            return std::nullopt;
        }
        return found - data.begin();
    }

    auto it = index_by_name.find(name);
    if (index_by_name.end() == it)
    {
        return std::nullopt;
    }
    return it->second;
}

size_t Block::getPositionByName(const std::string & name, bool case_insensitive) const
{
    const auto pos = findPositionByName(name, case_insensitive);
    if (!pos.has_value())
        throw Exception(
            ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Not found column {} in block. There are only columns: {}", name, dumpNames());
    return pos.value();
}

void Block::checkNumberOfRows(bool allow_null_columns) const
{
    ssize_t rows = -1;
    for (const auto & elem : data)
    {
        if (!elem.column && allow_null_columns)
            continue;

        if (!elem.column)
            throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Column {} in block is nullptr, in method checkNumberOfRows." , elem.name);

        ssize_t size = elem.column->size();

        if (rows == -1)
            rows = size;
        else if (rows != size)
            throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Sizes of columns doesn't match: {}: {}, {}: {}",
                data.front().name, rows, elem.name, toString(size));
    }
}


size_t Block::rows() const
{
    for (const auto & elem : data)
        if (elem.column)
            return elem.column->size();

    /// The rows of a block with no columns carry no values, so their number is kept aside.
    /// It is zero for a block that has columns.
    return rows_without_columns;
}


void Block::setRowsWithoutColumns(size_t num_rows)
{
    if (!data.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot set the number of rows of a block that has columns: it takes its rows from them. Columns: {}",
            dumpStructure());

    rows_without_columns = num_rows;
}


size_t Block::bytes() const
{
    size_t res = 0;
    for (const auto & elem : data)
        if (elem.column)
            res += elem.column->byteSize();

    return res;
}

size_t Block::allocatedBytes() const
{
    size_t res = 0;
    for (const auto & elem : data)
        if (elem.column)
            res += elem.column->allocatedBytes();

    return res;
}

std::string Block::dumpNames() const
{
    WriteBufferFromOwnString out;
    for (auto it = data.begin(); it != data.end(); ++it)
    {
        if (it != data.begin())
            out << ", ";
        out << it->name;
    }
    return out.str();
}


std::string Block::dumpStructure() const
{
    WriteBufferFromOwnString out;
    for (auto it = data.begin(); it != data.end(); ++it)
    {
        if (it != data.begin())
            out << ", ";
        it->dumpStructure(out);
    }
    return out.str();
}

std::string Block::dumpIndex() const
{
    WriteBufferFromOwnString out;
    bool first = true;
    for (const auto & [name, pos] : index_by_name)
    {
        if (!first)
            out << ", ";
        first = false;

        out << name << ' ' << pos;
    }
    return out.str();
}

Block Block::cloneEmpty() const
{
    Block res;
    res.reserve(data.size());

    for (const auto & elem : data)
        res.insert(elem.cloneEmpty());

    return res;
}


MutableColumns Block::cloneEmptyColumns() const
{
    size_t num_columns = data.size();
    MutableColumns columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        columns[i] = data[i].column ? data[i].column->cloneEmpty() : data[i].type->createColumn();
    return columns;
}

MutableColumns Block::cloneEmptyColumns(const Serializations & serializations) const
{
    size_t num_columns = data.size();
    MutableColumns columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        columns[i] = data[i].type->createColumn(*serializations[i]);
    return columns;
}

Columns Block::getColumns() const
{
    size_t num_columns = data.size();
    Columns columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        columns[i] = data[i].column;
    return columns;
}


MutableColumns Block::mutateColumns()
{
    size_t num_columns = data.size();
    MutableColumns columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        columns[i] = data[i].column ? IColumn::mutate(std::move(data[i].column)) : data[i].type->createColumn();
    return columns;
}

Columns Block::detachColumns()
{
    size_t num_columns = data.size();
    Columns columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        columns[i] = data[i].column ? std::move(data[i].column) : data[i].type->createColumn();
    return columns;
}

void Block::setColumns(MutableColumns && columns)
{
    /// TODO: assert if |columns| doesn't match |data|!
    size_t num_columns = data.size();
    for (size_t i = 0; i < num_columns; ++i)
        data[i].column = std::move(columns[i]);
}


void Block::setColumns(const Columns & columns)
{
    /// TODO: assert if |columns| doesn't match |data|!
    size_t num_columns = data.size();
    for (size_t i = 0; i < num_columns; ++i)
        data[i].column = columns[i];
}


void Block::setColumn(size_t position, ColumnWithTypeAndName column)
{
    if (position >= data.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Position {} out of bound in Block::setColumn(), max position {}",
                        position, data.size());

    if (data[position].name != column.name)
    {
        index_by_name.erase(data[position].name);
        index_by_name.emplace(column.name, position);
    }

    data[position] = std::move(column);
}


Block Block::cloneWithColumns(MutableColumns && columns) const
{
    Block res;

    size_t num_columns = data.size();

    if (num_columns != columns.size())
    {
        auto dump_columns = std::views::transform([](const auto & col) { return col->dumpStructure(); });
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot clone block with columns because block [{}] has {} columns, but {} columns given [{}]",
            dumpStructure(), num_columns,
            columns.size(), fmt::join(columns | dump_columns, ", "));
    }

    res.reserve(num_columns);

    for (size_t i = 0; i < num_columns; ++i)
        res.insert({ std::move(columns[i]), data[i].type, data[i].name });

    return res;
}


Block Block::cloneWithColumns(const Columns & columns) const
{
    Block res;

    size_t num_columns = data.size();

    if (num_columns != columns.size())
    {
        auto dump_columns = std::views::transform([](const auto & col) { return col->dumpStructure(); });
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot clone block with columns because block [{}] has {} columns, but {} columns given [{}]",
            dumpStructure(), num_columns,
            columns.size(), fmt::join(columns | dump_columns, ", "));
    }

    res.reserve(num_columns);

    for (size_t i = 0; i < num_columns; ++i)
        res.insert({ columns[i], data[i].type, data[i].name });

    return res;
}


Block Block::cloneWithoutColumns() const
{
    Block res;

    size_t num_columns = data.size();
    res.reserve(num_columns);

    for (size_t i = 0; i < num_columns; ++i)
        res.insert({ nullptr, data[i].type, data[i].name });

    return res;
}

Block Block::cloneWithCutColumns(size_t start, size_t length) const
{
    Block copy = *this;

    ColumnBatch(copy.data).cut(start, length);
    if (data.empty())
        copy.rows_without_columns = start < rows_without_columns ? std::min(length, rows_without_columns - start) : 0;
    return copy;
}

void Block::compactReplicatedColumns()
{
    ColumnBatch(data).compactReplicatedColumns();
}

void Block::cut(size_t start, size_t length)
{
    if (data.empty())
    {
        rows_without_columns = start < rows_without_columns ? std::min(length, rows_without_columns - start) : 0;
        return;
    }

    auto result = getColumns();
    ColumnBatch(result).cut(start, length);
    setColumns(result);
}

void Block::permute(IColumn::PermutationView permutation, size_t limit)
{
    if (data.empty())
    {
        rows_without_columns = getLimitForPermutation(rows_without_columns, permutation.size(), limit);
        return;
    }

    auto result = getColumns();
    ColumnBatch(result).permute(permutation, limit);
    setColumns(result);
}

Block Block::sortColumns() const
{
    Block sorted_block;

    /// std::unordered_map (index_by_name) cannot be used to guarantee the sort order
    VectorWithMemoryTracking<IndexByName::const_iterator> sorted_index_by_name(index_by_name.size());
    {
        size_t i = 0;
        for (auto it = index_by_name.begin(); it != index_by_name.end(); ++it)
        {
            sorted_index_by_name[i] = it;
            ++i;
        }
    }
    ::sort(sorted_index_by_name.begin(), sorted_index_by_name.end(), [](const auto & lhs, const auto & rhs)
    {
        return lhs->first < rhs->first;
    });

    for (const auto & it : sorted_index_by_name)
        sorted_block.insert(data[it->second]);

    sorted_block.rows_without_columns = rows_without_columns;
    return sorted_block;
}

Block Block::shrinkToFit() const
{
    Columns new_columns(data.size(), nullptr);
    for (size_t i = 0; i < data.size(); ++i)
        new_columns[i] = data[i].column->cloneResized(data[i].column->size());
    Block res = cloneWithColumns(new_columns);
    res.rows_without_columns = rows_without_columns;
    return res;
}

Block Block::compress() const
{
    size_t num_columns = data.size();
    Columns new_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        new_columns[i] = data[i].column->compress(/*force_compression=*/false);
    Block res = cloneWithColumns(new_columns);
    res.rows_without_columns = rows_without_columns;
    return res;
}

Block Block::decompress() const
{
    size_t num_columns = data.size();
    Columns new_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        new_columns[i] = data[i].column->decompress();
    Block res = cloneWithColumns(new_columns);
    res.rows_without_columns = rows_without_columns;
    return res;
}


const ColumnsWithTypeAndName & Block::getColumnsWithTypeAndName() const
{
    return data;
}


NamesAndTypesList Block::getNamesAndTypesList() const
{
    NamesAndTypesList res;

    for (const auto & elem : data)
        res.emplace_back(elem.name, elem.type);

    return res;
}

NamesAndTypes Block::getNamesAndTypes() const
{
    NamesAndTypes res;
    res.reserve(columns());

    for (const auto & elem : data)
        res.emplace_back(elem.name, elem.type);

    return res;
}

Names Block::getNames() const
{
    Names res;
    res.reserve(columns());

    for (const auto & elem : data)
        res.push_back(elem.name);

    return res;
}

NameSet Block::getNameSet() const
{
    NameSet res;
    res.reserve(columns());

    for (const auto & elem : data)
        res.insert(elem.name);
    return res;
}


DataTypes Block::getDataTypes() const
{
    DataTypes res;
    res.reserve(columns());

    for (const auto & elem : data)
        res.push_back(elem.type);

    return res;
}


Names Block::getDataTypeNames() const
{
    Names res;
    res.reserve(columns());

    for (const auto & elem : data)
        res.push_back(elem.type->getName());

    return res;
}

bool blocksHaveEqualStructure(const Block & lhs, const Block & rhs)
{
    return checkBlockStructure<bool>(lhs, rhs, "", false);
}


bool blocksHaveIdenticalStructure(const Block & lhs, const Block & rhs)
{
    size_t columns = lhs.columns();
    if (rhs.columns() != columns)
        return false;

    for (size_t i = 0; i < columns; ++i)
    {
        const auto & left = lhs.getByPosition(i);
        const auto & right = rhs.getByPosition(i);

        if (left.name != right.name
            || !left.type || !right.type || !left.type->equals(*right.type)
            || !left.column || !right.column || !left.column->structureEquals(*right.column))
            return false;
    }

    return true;
}


void assertBlocksHaveEqualStructure(const Block & lhs, const Block & rhs, std::string_view context_description)
{
    checkBlockStructure<void>(lhs, rhs, context_description, false);
}

void assertBlocksHaveEqualStructure(const Block & lhs, const Block & rhs, std::string_view context_description, int error_code)
{
    checkBlockStructure<void>(lhs, rhs, context_description, false, error_code);
}

namespace
{

Block replaceReplicatedColumnsToNested(const Block & block)
{
    Block block_without_replicated;
    for (const auto & column : block.getColumnsWithTypeAndName())
    {
        if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column.column.get()))
            block_without_replicated.insert(ColumnWithTypeAndName(column_replicated->getNestedColumn(), column.type, column.name));
        else
            block_without_replicated.insert(column);
    }
    return block_without_replicated;
}

}

void assertBlocksHaveEqualStructureAllowReplicated(const Block & lhs, const Block & rhs, std::string_view context_description)
{
    checkBlockStructure<void>(replaceReplicatedColumnsToNested(lhs), replaceReplicatedColumnsToNested(rhs), context_description, false);
}


bool isCompatibleHeader(const Block & actual, const Block & desired)
{
    return checkBlockStructure<bool>(actual, desired, "", true);
}


void assertCompatibleHeader(const Block & actual, const Block & desired, std::string_view context_description)
{
    checkBlockStructure<void>(actual, desired, context_description, true);
}

void assertCompatibleHeader(const Block & actual, const Block & desired, std::string_view context_description, int error_code)
{
    checkBlockStructure<void>(actual, desired, context_description, true, error_code);
}


void getBlocksDifference(const Block & lhs, const Block & rhs, std::string & out_lhs_diff, std::string & out_rhs_diff)
{
    /// The traditional task: the largest common subsequence (LCS).
    /// Assume that order is important. If this becomes wrong once, let's simplify it: for example, make 2 sets.

    VectorWithMemoryTracking<VectorWithMemoryTracking<int>> lcs(lhs.columns() + 1);
    for (auto & v : lcs)
        v.resize(rhs.columns() + 1);

    for (size_t i = 1; i <= lhs.columns(); ++i)
    {
        for (size_t j = 1; j <= rhs.columns(); ++j)
        {
            if (lhs.safeGetByPosition(i - 1) == rhs.safeGetByPosition(j - 1))
                lcs[i][j] = lcs[i - 1][j - 1] + 1;
            else
                lcs[i][j] = std::max(lcs[i - 1][j], lcs[i][j - 1]);
        }
    }

    /// Now go back and collect the answer.
    ColumnsWithTypeAndName left_columns;
    ColumnsWithTypeAndName right_columns;
    size_t l = lhs.columns();
    size_t r = rhs.columns();
    while (l > 0 && r > 0)
    {
        if (lhs.safeGetByPosition(l - 1) == rhs.safeGetByPosition(r - 1))
        {
            /// This element is in both sequences, so it does not get into `diff`.
            --l;
            --r;
        }
        else
        {
            /// Small heuristics: most often used when getting a difference for (expected_block, actual_block).
            /// Therefore, the preference will be given to the field, which is in the left block (expected_block), therefore
            /// in `diff` the column from `actual_block` will get.
            if (lcs[l][r - 1] >= lcs[l - 1][r])
            {
                --r;
                right_columns.push_back(rhs.safeGetByPosition(r));
            }
            else
            {
                --l;
                left_columns.push_back(lhs.safeGetByPosition(l));
            }
        }
    }

    while (l > 0)
    {
        --l;
        left_columns.push_back(lhs.safeGetByPosition(l));
    }
    while (r > 0)
    {
        --r;
        right_columns.push_back(rhs.safeGetByPosition(r));
    }

    {
        WriteBufferFromString lhs_diff_writer(out_lhs_diff);
        for (auto it = left_columns.rbegin(); it != left_columns.rend(); ++it)
        {
            lhs_diff_writer << it->dumpStructure();
            lhs_diff_writer << ", position: " << lhs.getPositionByName(it->name) << '\n';
        }
    }

    {
        WriteBufferFromString rhs_diff_writer(out_rhs_diff);
        for (auto it = right_columns.rbegin(); it != right_columns.rend(); ++it)
        {
            rhs_diff_writer << it->dumpStructure();
            rhs_diff_writer << ", position: " << rhs.getPositionByName(it->name) << '\n';
        }
    }
}


void Block::clear()
{
    info = BlockInfo();
    data.clear();
    index_by_name.clear();
    rows_without_columns = 0;
}

void Block::swap(Block & other) noexcept
{
    std::swap(info, other.info);
    data.swap(other.data);
    index_by_name.swap(other.index_by_name);
    std::swap(rows_without_columns, other.rows_without_columns);
}


void Block::updateHash(SipHash & hash) const
{
    for (size_t row_no = 0, num_rows = rows(); row_no < num_rows; ++row_no)
        for (const auto & col : data)
            col.column->updateHashWithValue(row_no, hash);
}

Serializations Block::getSerializations() const
{
    Serializations res;
    res.reserve(data.size());

    for (const auto & column : data)
        res.push_back(column.type->getDefaultSerialization());

    return res;
}

Serializations Block::getSerializations(const SerializationInfoByName & hints) const
{
    Serializations res;
    res.reserve(data.size());

    for (const auto & column : data)
    {
        auto it = hints.find(column.name);
        if (it == hints.end())
            res.push_back(column.type->getSerialization(hints.getSettings()));
        else
            res.push_back(column.type->getSerialization(*it->second));
    }

    return res;
}

void removeSpecialColumnRepresentations(Block & block)
{
    for (auto & column : block)
        column.column = removeSpecialRepresentations(column.column);
}

Block materializeBlock(const Block & block, bool remove_special_column_representations)
{
    if (block.empty())
        return block;

    Block res = block;
    size_t columns = res.columns();
    for (size_t i = 0; i < columns; ++i)
    {
        auto & element = res.getByPosition(i);
        /// Plan-derived headers may declare a column by type only; instantiate it before use.
        if (!element.column)
            element.column = element.type->createColumn();
        element.column = element.column->convertToFullColumnIfConst();
        if (remove_special_column_representations)
            element.column = removeSpecialRepresentations(element.column);
    }

    return res;
}

void materializeBlockInplace(Block & block, bool remove_special_column_representations)
{
    for (size_t i = 0; i < block.columns(); ++i)
    {
        auto & element = block.getByPosition(i);
        /// Plan-derived headers may declare a column by type only; instantiate it before use.
        if (!element.column)
            element.column = element.type->createColumn();
        element.column = element.column->convertToFullColumnIfConst();
        if (remove_special_column_representations)
            element.column = removeSpecialRepresentations(element.column);
    }
}

void materializeBlockKeepingReplicatedInplace(Block & block)
{
    for (auto & element : block)
        element.column = recursiveRemoveSparse(element.column->convertToFullColumnIfConst());
}

Block concatenateBlocks(const Blocks & blocks)
{
    if (blocks.empty())
        return {};

    if (blocks.size() == 1)
        return blocks[0];

    size_t num_rows = 0;
    for (const auto & block : blocks)
        num_rows += block.rows();

    Block out = blocks[0].cloneEmpty();
    MutableColumns columns = out.mutateColumns();

    for (size_t i = 0; i < columns.size(); ++i)
    {
        columns[i]->reserve(num_rows);
        for (const auto & block : blocks)
        {
            const auto & tmp_column = *block.getByPosition(i).column;
            columns[i]->insertRangeFrom(tmp_column, 0, block.rows());
        }
    }

    out.setColumns(std::move(columns));

    /// The rows of blocks with no columns carry no values, so only their number is concatenated.
    if (out.columns() == 0)
        out.setRowsWithoutColumns(num_rows);

    return out;
}

String addDummyColumnWithRowCount(Block & block, size_t num_rows)
{
    bool has_columns = false;
    for (const auto & column : block)
    {
        if (column.column)
        {
            chassert(column.column->size() == num_rows);
            has_columns = true;
            break;
        }
    }

    if (has_columns)
        return {};

    ColumnWithTypeAndName dummy_column;
    dummy_column.column = DataTypeUInt8().createColumnConst(num_rows, Field(1));
    dummy_column.type = make_intrusive<DataTypeUInt8>();
    /// Generate a random name to avoid collisions with real columns.
    dummy_column.name = "....dummy...." + toString(UUIDHelpers::generateV4());
    block.insert(dummy_column);

    return dummy_column.name;
}

}

#include <Processors/Chunk.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <DataTypes/DataTypeLowCardinality.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int POSITION_OUT_OF_BOUND;
}

Chunk::Chunk(DB::Columns columns_, UInt64 num_rows_) : columns(std::move(columns_)), num_rows(num_rows_)
{
    checkNumRowsIsConsistent();
}

static Columns unmuteColumns(MutableColumns && mutable_columns)
{
    Columns columns;
    columns.reserve(mutable_columns.size());
    for (auto & col : mutable_columns)
        columns.emplace_back(std::move(col));

    return columns;
}

Chunk::Chunk(MutableColumns columns_, UInt64 num_rows_)
    : columns(unmuteColumns(std::move(columns_))), num_rows(num_rows_)
{
    checkNumRowsIsConsistent();
}

Chunk Chunk::clone() const
{
    auto tmp = Chunk(getColumns(), getNumRows());
    tmp.setChunkInfos(chunk_infos.clone());
    return tmp;
}

void Chunk::setColumns(Columns columns_, UInt64 num_rows_)
{
    columns = std::move(columns_);
    num_rows = num_rows_;
    checkNumRowsIsConsistent();
}

void Chunk::setColumns(MutableColumns columns_, UInt64 num_rows_)
{
    columns = unmuteColumns(std::move(columns_));
    num_rows = num_rows_;
    checkNumRowsIsConsistent();
}

void Chunk::checkNumRowsIsConsistent()
{
    for (size_t i = 0; i < columns.size(); ++i)
    {
        auto & column = columns[i];
        if (column->size() != num_rows)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid number of rows in Chunk {} column {} at position {}: expected {}, got {}",
                dumpStructure(), column->getName(), i, num_rows, column->size());
    }
}

MutableColumns Chunk::mutateColumns()
{
    MutableColumns mutable_columns(columns.size());
    /// Detach first: `IColumn::mutate` consumes the column even when it throws, and a chunk never holds a null column.
    Columns detached_columns = detachColumns();
    for (size_t i = 0; i < detached_columns.size(); ++i)
        mutable_columns[i] = IColumn::mutate(std::move(detached_columns[i]));

    return mutable_columns;
}

MutableColumns Chunk::cloneEmptyColumns() const
{
    size_t num_columns = columns.size();
    MutableColumns mutable_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        mutable_columns[i] = columns[i]->cloneEmpty();
    return mutable_columns;
}

Columns Chunk::detachColumns()
{
    num_rows = 0;
    return std::move(columns);
}

void Chunk::addColumn(ColumnPtr column)
{
    if (empty())
        num_rows = column->size();
    else if (column->size() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid number of rows in Chunk {} column {}: expected {}, got {}",
            dumpStructure(), column->getName(), num_rows, column->size());

    columns.emplace_back(std::move(column));
}

void Chunk::addColumn(size_t position, ColumnPtr column)
{
    if (position >= columns.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND,
                        "Position {} out of bound in Chunk::addColumn(), max position = {}",
                        position, !columns.empty() ? columns.size() - 1 : 0);
    if (empty())
        num_rows = column->size();
    else if (column->size() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Invalid number of rows in Chunk column {}: expected {}, got {}",
                        column->getName(), num_rows, column->size());

    columns.emplace(columns.begin() + position, std::move(column));
}

void Chunk::erase(size_t position)
{
    if (columns.empty())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Chunk is empty");

    if (position >= columns.size())
        throw Exception(ErrorCodes::POSITION_OUT_OF_BOUND, "Position {} out of bound in Chunk::erase(), max position = {}",
                        toString(position), toString(!columns.empty() ? columns.size() - 1 : 0));

    columns.erase(columns.begin() + position);
}

UInt64 Chunk::bytes() const
{
    UInt64 res = 0;
    for (const auto & column : columns)
        res += column->byteSize();

    return res;
}

UInt64 Chunk::allocatedBytes() const
{
    UInt64 res = 0;
    for (const auto & column : columns)
        res += column->allocatedBytes();

    return res;
}

std::string Chunk::dumpStructure() const
{
    WriteBufferFromOwnString out;
    bool first = true;
    for (const auto & column : columns)
    {
        if (!first)
            out << ", ";
        out << column->dumpStructure();
        first = false;
    }

    return out.str();
}

void Chunk::append(const Chunk & chunk)
{
    append(chunk, 0, chunk.getNumRows());
}

void Chunk::append(const Chunk & chunk, size_t from, size_t length)
{
    /// A chunk can have rows and no columns, so the number of rows is not taken from the first column.
    const size_t rows = num_rows + length;

    MutableColumns mutable_columns = mutateColumns();
    for (size_t position = 0; position < mutable_columns.size(); ++position)
    {
        /// Chunks from different parts can use different on-disk serializations.
        /// Keep the generic concatenation boundary representation-independent.
        /// Release the original reference before mutating: an unchanged destination must stay uniquely owned,
        /// otherwise `IColumn::mutate` would clone the whole accumulated column on every append.
        /// The check is cheap and does not allocate, unlike the conversion, which walks the column
        /// with reference counting: it matters for small chunks of deeply nested columns.
        if (hasNonNativeLowCardinality(*mutable_columns[position]))
        {
            ColumnPtr destination_column = std::move(mutable_columns[position]);
            destination_column = recursiveRemoveNonNativeLowCardinality(destination_column);
            mutable_columns[position] = IColumn::mutate(std::move(destination_column));
        }

        const auto & source_column = chunk.getColumns()[position];
        if (hasNonNativeLowCardinality(*source_column))
            mutable_columns[position]->insertRangeFrom(*recursiveRemoveNonNativeLowCardinality(source_column), from, length);
        else
            mutable_columns[position]->insertRangeFrom(*source_column, from, length);
    }
    setColumns(std::move(mutable_columns), rows);
}

void convertToFullIfConst(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (auto & column : columns)
        column = column->convertToFullColumnIfConst();
    chunk.setColumns(std::move(columns), num_rows);
}

void convertToFullIfSparse(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (auto & column : columns)
        column = recursiveRemoveSparse(column);
    chunk.setColumns(std::move(columns), num_rows);
}

void removeSpecialColumnRepresentations(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (auto & column : columns)
        column = removeSpecialRepresentations(column);
    chunk.setColumns(std::move(columns), num_rows);
}

void convertToFullIfNonNativeLowCardinality(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (auto & column : columns)
        if (hasNonNativeLowCardinality(*column))
            column = recursiveRemoveNonNativeLowCardinality(column);
    chunk.setColumns(std::move(columns), num_rows);
}

void materializeChunk(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (auto & column : columns)
        column = removeSpecialRepresentations(column->convertToFullColumnIfConst());
    chunk.setColumns(std::move(columns), num_rows);
}

void materializeChunk(Chunk & chunk, const ColumnNumbers & column_positions)
{
    const size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (const auto pos : column_positions)
        columns[pos] = removeSpecialRepresentations(columns[pos]->convertToFullColumnIfConst());
    chunk.setColumns(std::move(columns), num_rows);
}

void compactReplicatedColumns(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    compactReplicatedColumns(columns);
    chunk.setColumns(std::move(columns), num_rows);
}

Chunk cloneConstWithDefault(const Chunk & chunk, size_t num_rows)
{
    auto columns = chunk.cloneEmptyColumns();
    for (auto & column : columns)
    {
        column->insertDefault();
        column = ColumnConst::create(std::move(column), num_rows);
    }

    return Chunk(std::move(columns), num_rows);
}

}

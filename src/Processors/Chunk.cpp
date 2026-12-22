#include <Processors/Chunk.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnBatch.h>
#include <Columns/ColumnsCommon.h>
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

void Chunk::cut(size_t start, size_t length)
{
    chassert(start <= num_rows && length <= num_rows - start);
    if (length == num_rows)
        return;

    auto result = detachColumns();
    ColumnBatch(result).cut(start, length);
    setColumns(std::move(result), length);
}

void Chunk::filter(IColumn::FilterView filter, size_t result_size)
{
    chassert(filter.size() == num_rows && countBytesInFilter(filter) == result_size);
    if (result_size == num_rows)
        return;

    auto result = detachColumns();
    ColumnBatch(result).filter(filter, result_size);
    setColumns(std::move(result), result_size);
}

Chunks Chunk::scatter(size_t num_parts, IColumn::SelectorView selector) const
{
    chassert(selector.size() == num_rows);
    Chunks result;
    result.reserve(num_parts);
    if (columns.empty())
    {
        for (size_t count : countColumnsSizeInSelector(num_parts, selector))
            result.emplace_back(Columns{}, count);
    }
    else
    {
        for (auto & part : ColumnBatch::scatter(columns, num_parts, selector))
        {
            const size_t rows = part.front()->size();
            result.emplace_back(std::move(part), rows);
        }
    }
    return result;
}

void Chunk::compactReplicatedColumns()
{
    ColumnBatch(columns).compactReplicatedColumns();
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
        auto column = chunk.getColumns()[position];
        mutable_columns[position]->insertRangeFrom(*column, from, length);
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

void removeSpecialColumnRepresentationsKeepingBytes(Chunk & chunk)
{
    const size_t bytes = chunk.bytes();
    removeSpecialColumnRepresentations(chunk);
    if (chunk.bytes() != bytes)
        chunk.getChunkInfos().add(std::make_shared<ChunkBytesBeforeConversion>(bytes));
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

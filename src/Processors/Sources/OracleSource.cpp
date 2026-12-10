#include <Processors/Sources/OracleSource.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

/// Appends a copy of the last value of the column. The value is not referred to while the column grows.
void repeatLastValue(IColumn & column)
{
    const size_t size = column.size();

    if (auto * nullable_column = typeid_cast<ColumnNullable *>(&column))
    {
        const UInt8 is_null = nullable_column->getNullMapData()[size - 1];
        repeatLastValue(nullable_column->getNestedColumn());
        nullable_column->getNullMapData().push_back(is_null);
    }
    else if (auto * string_column = typeid_cast<ColumnString *>(&column))
    {
        const String value(string_column->getDataAt(size - 1));
        string_column->insertData(value.data(), value.size());
    }
    else
    {
        /// The columns of numbers do not reallocate after this.
        column.reserve(size + 1);
        column.insertFrom(column, size - 1);
    }
}

}

OracleSource::OracleSource(
    Oracle::ConnectionPool::EntryPtr connection_,
    const String & query_,
    SharedHeader sample_block,
    UInt64 max_block_size_,
    UInt64 fetch_size_)
    : ISource(std::move(sample_block))
    , connection(std::move(connection_))
    , query(query_)
    , max_block_size(std::max<UInt64>(1, max_block_size_))
    , fetch_size(std::clamp<UInt64>(fetch_size_, 1, std::numeric_limits<UInt32>::max()))
{
}

template <typename Call>
bool OracleSource::runCancellable(Call && call)
{
    {
        std::lock_guard lock(cancel_mutex);
        if (cancelled)
            return false;
        call_in_progress = true;
    }

    try
    {
        call();
    }
    catch (const Exception & e)
    {
        std::lock_guard lock(cancel_mutex);
        call_in_progress = false;
        /// The server has interrupted the call on our request.
        if (cancelled && e.code() == ErrorCodes::QUERY_WAS_CANCELLED)
            return false;
        throw;
    }
    catch (...)
    {
        std::lock_guard lock(cancel_mutex);
        call_in_progress = false;
        throw;
    }

    std::lock_guard lock(cancel_mutex);
    call_in_progress = false;
    return true;
}

void OracleSource::onCancel() noexcept
{
    std::lock_guard lock(cancel_mutex);
    cancelled = true;
    if (call_in_progress)
        (*connection)->cancel();
}

void OracleSource::start()
{
    const Block & header = getPort().getHeader();

    Oracle::ColumnInfos infos;
    if (!runCancellable([&] { infos = (*connection)->executeQuery(query); }))
    {
        all_rows_read = true;
        return;
    }

    if (infos.size() != header.columns())
        throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
            "The query to Oracle returned {} columns, expected {}: {}", infos.size(), header.columns(), query);

    readers.reserve(infos.size());
    nullable.reserve(infos.size());
    read_types.reserve(infos.size());
    for (size_t i = 0; i < infos.size(); ++i)
    {
        auto type = recursiveRemoveLowCardinality(header.getByPosition(i).type);
        nullable.push_back(type->isNullable());
        readers.push_back(Oracle::createValueReader(infos[i], removeNullable(type), (*connection)->getNationalCharset()));
        read_types.push_back(std::move(type));
    }
}

Chunk OracleSource::generate()
{
    if (all_rows_read)
        return {};

    if (!started)
    {
        started = true;
        start();
        if (all_rows_read)
            return {};
    }

    columns.clear();
    columns.reserve(read_types.size());
    for (const auto & type : read_types)
        columns.push_back(type->createColumn());
    num_rows = 0;

    while (num_rows < max_block_size)
    {
        const UInt32 rows_to_fetch = static_cast<UInt32>(std::min<UInt64>(fetch_size, max_block_size - num_rows));
        bool has_more = false;
        if (!runCancellable([&] { has_more = (*connection)->fetch(*this, rows_to_fetch); }))
        {
            all_rows_read = true;
            return {};
        }
        if (!has_more)
        {
            all_rows_read = true;
            break;
        }
    }

    if (all_rows_read)
    {
        /// The connection can be used by another query from now on.
        previous_row.clear();
        connection.reset();
    }
    else
    {
        previous_row.resize(columns.size());
        for (size_t i = 0; i < columns.size(); ++i)
        {
            previous_row[i] = columns[i]->cloneEmpty();
            previous_row[i]->insertFrom(*columns[i], num_rows - 1);
        }
    }

    if (num_rows == 0)
        return {};

    /// A column that is declared as `LowCardinality` is made of the full column of its values.
    const Block & header = getPort().getHeader();
    Columns result;
    result.reserve(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
        result.push_back(recursiveLowCardinalityTypeConversion(std::move(columns[i]), read_types[i], header.getByPosition(i).type));
    columns.clear();

    return Chunk(std::move(result), num_rows);
}

void OracleSource::onValue(size_t column, std::string_view value)
{
    if (nullable[column])
    {
        auto & nullable_column = assert_cast<ColumnNullable &>(*columns[column]);
        readers[column](nullable_column.getNestedColumn(), value);
        nullable_column.getNullMapData().push_back(static_cast<UInt8>(0));
    }
    else
    {
        readers[column](*columns[column], value);
    }
}

void OracleSource::onNull(size_t column)
{
    columns[column]->insertDefault();
}

void OracleSource::onRepeatedValue(size_t column)
{
    if (!columns[column]->empty())
        repeatLastValue(*columns[column]);
    else if (column < previous_row.size() && previous_row[column])
        columns[column]->insertFrom(*previous_row[column], 0);
    else
        throw Exception(ErrorCodes::INCORRECT_DATA, "The Oracle server refers to the previous row in the first row of a result");
}

void OracleSource::onRowEnd()
{
    ++num_rows;
}

}

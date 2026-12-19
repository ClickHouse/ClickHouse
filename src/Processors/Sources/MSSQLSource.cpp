#include <Processors/Sources/MSSQLSource.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Common/DateLUT.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/TimezoneMixin.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <IO/ReadBuffer.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int AMBIGUOUS_COLUMN_NAME;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int THERE_IS_NO_COLUMN;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
}

namespace
{

/// A block is cut when it has this much data from the server, whatever the number of rows is:
/// a value of a `max` type can be as large as 2 GiB.
constexpr size_t MAX_BLOCK_BYTES = 64 * 1024 * 1024;

/// Converts a column like `CAST` does. It is the function itself and not `castColumn`, which takes a column as it is
/// if its type equals the requested one apart from the name: a `UInt8` column for a `Bool` one, while `CAST` makes
/// 0 and 1 of the numbers.
ColumnPtr convertColumn(const ColumnWithTypeAndName & column, const DataTypePtr & type)
{
    ColumnsWithTypeAndName arguments
    {
        column,
        {DataTypeString().createColumnConst(column.column->size(), type->getName()), make_intrusive<DataTypeString>(), ""},
    };

    const auto cast = createInternalCast(column, type, CastType::nonAccurate, {}, nullptr);
    return cast->execute(arguments, type, column.column->size(), /* dry_run= */ false);
}

/// The time zone in which the local times of SQL Server are read into a column.
/// A column of a date and time type holds points in time: the local times are the ones of the time zone of its type,
/// or of the time zone of the session if the type has none.
/// A column of another type, such as `String` or `Date`, gets its value by a conversion from the type that the value
/// has by default (see `MSSQL::getNaturalDataType`), whose time zone is UTC: the local time is read in UTC,
/// so that the conversion gives the date and time as they are written in SQL Server, whatever the time zone of the session.
const DateLUTImpl & getTimeZone(const DataTypePtr & type)
{
    const auto nested = removeLowCardinalityAndNullable(type);
    const auto * with_time_zone = dynamic_cast<const TimezoneMixin *>(nested.get());
    if (!with_time_zone)
        return DateLUT::instance("UTC");
    return with_time_zone->hasExplicitTimeZone() ? with_time_zone->getTimeZone() : DateLUT::instance();
}

}

MSSQLSource::MSSQLSource(
    MSSQL::ConnectionPoolPtr pool_, const String & query_, SharedHeader header, UInt64 max_block_size_, ColumnMatching column_matching_)
    : ISource(std::move(header))
    , pool(std::move(pool_))
    , query(query_)
    , max_block_size(max_block_size_)
    , column_matching(column_matching_)
{
}

MSSQLSource::~MSSQLSource()
{
    /// If the result was not read to the end, SQL Server goes on with the query, and keeps its locks,
    /// until the connection is closed.
    std::lock_guard lock(connection_mutex);
    if (connection)
        (*connection)->disconnect();
}

void MSSQLSource::onCancel() noexcept
{
    std::lock_guard lock(connection_mutex);
    if (connection)
        (*connection)->cancel();
}

void MSSQLSource::releaseConnection()
{
    std::lock_guard lock(connection_mutex);
    connection.reset();
}

void MSSQLSource::start()
{
    started = true;

    /// Connecting may take time: the connection is made reachable for `onCancel` first, and it is connected without the mutex.
    auto entry = pool->getNotConnected();
    {
        std::lock_guard lock(connection_mutex);
        connection.emplace(std::move(entry));
        if (isCancelled())
            (*connection)->cancel();
    }

    auto & session = **connection;
    session.ensureConnected();
    session.sendQuery(query);

    if (session.readEvent() != MSSQL::Connection::Event::Metadata)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "The query to SQL Server returned no result set: {}", query);

    const auto & remote_columns = session.getColumns();
    const auto & header = getPort().getHeader();

    if (column_matching == ColumnMatching::ByPosition && remote_columns.size() != header.columns())
        throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
            "The query to SQL Server returned {} columns instead of {}: {}", remote_columns.size(), header.columns(), query);

    /// For the matching by name: which columns of the header are found in the result.
    VectorWithMemoryTracking<UInt8> is_found(header.columns());

    readers.reserve(remote_columns.size());
    for (size_t i = 0; i < remote_columns.size(); ++i)
    {
        const auto & remote_column = remote_columns[i];

        ColumnReader reader;
        if (column_matching == ColumnMatching::ByPosition)
        {
            reader.position = i;
        }
        else if (header.has(remote_column.name))
        {
            reader.position = header.getPositionByName(remote_column.name);
            if (is_found[*reader.position])
                throw Exception(ErrorCodes::AMBIGUOUS_COLUMN_NAME,
                    "The query to SQL Server returned more than one column with the name {}: {}", backQuote(remote_column.name), query);
            is_found[*reader.position] = 1;
        }

        if (reader.position)
        {
            const auto & target = header.getByPosition(*reader.position);

            reader.reader = std::make_unique<MSSQL::ValueReader>(remote_column.type, target.name, getTimeZone(target.type));
            reader.is_nullable = removeLowCardinality(target.type)->isNullable();
            reader.type = MSSQL::getNaturalDataType(remote_column.type, target.name);
            if (reader.is_nullable)
                reader.type = makeNullable(reader.type);
            /// The names are compared and not the types: `Bool` is `UInt8` with another name, and a `tinyint`
            /// has to be converted to it like `CAST` does, to 0 or 1.
            reader.needs_conversion = reader.type->getName() != target.type->getName();
        }
        else
        {
            /// A column that nobody asked for: its values are in the rows, and they are skipped, whatever its type is.
            reader.reader = std::make_unique<MSSQL::ValueReader>(remote_column.type, remote_column.name, DateLUT::instance("UTC"));
        }

        readers.push_back(std::move(reader));
    }

    if (column_matching == ColumnMatching::ByName)
    {
        for (size_t position = 0; position < header.columns(); ++position)
            if (!is_found[position])
                throw Exception(ErrorCodes::THERE_IS_NO_COLUMN,
                    "The query to SQL Server did not return the column {}: {}", backQuote(header.getByPosition(position).name), query);
    }
}

Chunk MSSQLSource::generate()
{
    if (result_is_read)
        return {};

    if (!started)
        start();

    const size_t num_columns = readers.size();

    /// A column of the result that nobody asked for has no column here.
    MutableColumns columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        if (readers[i].position)
            columns[i] = readers[i].type->createColumn();

    /// For the columns that are not `Nullable` and are converted to another type: which rows have a value.
    /// A `NULL` becomes the default value of the type of the column, so it is added after the conversion.
    VectorWithMemoryTracking<PaddedPODArray<UInt8>> value_masks(num_columns);

    auto & session = **connection;
    ReadBuffer & in = session.getIn();
    const size_t bytes_before = in.count();
    size_t num_rows = 0;

    while (true)
    {
        const auto event = session.readEvent();

        if (event == MSSQL::Connection::Event::Done)
        {
            result_is_read = true;
            releaseConnection();
            break;
        }

        if (event == MSSQL::Connection::Event::Metadata)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "The query to SQL Server returned more than one result set: {}", query);

        for (size_t i = 0; i < num_columns; ++i)
        {
            auto & reader = readers[i];

            if (!reader.position)
            {
                if (!session.isNullInRow(i))
                    reader.reader->skip(in);
            }
            else if (reader.is_nullable)
            {
                auto & column = assert_cast<ColumnNullable &>(*columns[i]);
                const bool has_value = !session.isNullInRow(i) && reader.reader->read(in, column.getNestedColumn());
                if (!has_value)
                    column.getNestedColumn().insertDefault();
                column.getNullMapData().push_back(!has_value);
            }
            else if (reader.needs_conversion)
            {
                const bool has_value = !session.isNullInRow(i) && reader.reader->read(in, *columns[i]);
                value_masks[i].push_back(has_value);
            }
            else
            {
                const bool has_value = !session.isNullInRow(i) && reader.reader->read(in, *columns[i]);
                if (!has_value)
                    columns[i]->insertDefault();
            }
        }

        ++num_rows;
        if (num_rows >= max_block_size || in.count() - bytes_before >= MAX_BLOCK_BYTES)
            break;
    }

    if (num_rows == 0)
        return {};

    const auto & header = getPort().getHeader();

    Columns result(header.columns());
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (!readers[i].position)
            continue;

        const size_t position_in_header = *readers[i].position;
        ColumnPtr column = std::move(columns[i]);
        if (readers[i].needs_conversion)
        {
            const auto & target = header.getByPosition(position_in_header);
            column = convertColumn(ColumnWithTypeAndName(column, readers[i].type, target.name), target.type);

            const auto & mask = value_masks[i];
            if (std::ranges::find(mask, 0) != mask.end())
            {
                column = column->convertToFullColumnIfConst();
                auto with_defaults = target.type->createColumn();
                with_defaults->reserve(num_rows);

                size_t position = 0;
                for (const UInt8 has_value : mask)
                {
                    if (has_value)
                    {
                        with_defaults->insertFrom(*column, position);
                        ++position;
                    }
                    else
                        with_defaults->insertDefault();
                }
                column = std::move(with_defaults);
            }
        }
        result[position_in_header] = std::move(column);
    }

    return Chunk(std::move(result), num_rows);
}

}

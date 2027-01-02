#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include "config.h"

#if USE_MYSQL
#include <vector>

#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeVariant.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Common/WKB.h>
#include <Functions/geometryConverters.h>
#include <base/range.h>
#include <Common/logger_useful.h>
#include <Common/ThreadStatus.h>
#include <Processors/Sources/MySQLSource.h>
#include <boost/algorithm/string.hpp>

#include <fmt/ranges.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 external_storage_max_read_bytes;
    extern const SettingsUInt64 external_storage_max_read_rows;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 max_wkb_geometry_elements;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

MySQLStreamSettings::MySQLStreamSettings(const Settings & settings, bool auto_close_, bool fetch_by_name_, size_t max_retry_)
    : max_read_mysql_row_nums(
          (settings[Setting::external_storage_max_read_rows]) ? settings[Setting::external_storage_max_read_rows] : settings[Setting::max_block_size])
    , max_read_mysql_bytes_size(settings[Setting::external_storage_max_read_bytes])
    , max_wkb_geometry_elements(
          static_cast<UInt32>(std::min<UInt64>(settings[Setting::max_wkb_geometry_elements], MAX_WKB_GEOMETRY_ELEMENTS_HARD_LIMIT)))
    , auto_close(auto_close_)
    , fetch_by_name(fetch_by_name_)
    , default_num_tries_on_connection_loss(max_retry_)
{
}

MySQLSource::Connection::Connection(
    const mysqlxx::PoolWithFailover::Entry & entry_,
    const std::string & query_str)
    : entry(entry_)
    , query{entry->query(query_str)}
    , result{query.use()}
{
}

/// Used in MySQL tables and in doInvalidateQuery for dictionary source.
MySQLSource::MySQLSource(
    const mysqlxx::PoolWithFailover::Entry & entry,
    const std::string & query_str,
    const Block & sample_block,
    const MySQLStreamSettings & settings_)
    : ISource(std::make_shared<const Block>(sample_block.cloneEmpty()))
    , log(getLogger("MySQLSource"))
    , connection{std::make_unique<Connection>(entry, query_str)}
    , settings{std::make_unique<MySQLStreamSettings>(settings_)}
{
    description.init(sample_block);
    initPositionMappingFromQueryResultStructure();
}

/// For descendant MySQLWithFailoverSource
MySQLSource::MySQLSource(const Block &sample_block_, const MySQLStreamSettings & settings_)
    : ISource(std::make_shared<const Block>(sample_block_.cloneEmpty()))
    , log(getLogger("MySQLSource"))
    , settings(std::make_unique<MySQLStreamSettings>(settings_))
{
    description.init(sample_block_);
}

/// Used by MySQL storage / table function and dictionary source.
MySQLWithFailoverSource::MySQLWithFailoverSource(
    mysqlxx::PoolWithFailoverPtr pool_,
    const std::string & query_str_,
    const Block & sample_block_,
    const MySQLStreamSettings & settings_)
    : MySQLSource(sample_block_, settings_)
    , pool(pool_)
    , query_str(query_str_)
{
}

MySQLWithFailoverSource::~MySQLWithFailoverSource()
{
    /// The entry in `connection` points into `pool`, which is destroyed before the members of `MySQLSource`.
    connection.reset();
}

void MySQLWithFailoverSource::onStart()
{
    size_t count_connect_attempts = 0;

    /// For recovering from "Lost connection to MySQL server during query" errors
    while (true)
    {
        try
        {
            mysqlxx::PoolWithFailover::Entry entry = pool->get();
            mysqlxx::Connection & mysql_conn = entry;
            mysql_connection_id = mysql_conn.getConnectionID();
            LOG_TEST(log, "Get data from database");
            connection = std::make_unique<Connection>(entry, query_str);
            break;
        }
        catch (const mysqlxx::ConnectionLost & ecl)  /// There are two retriable failures: CR_SERVER_GONE_ERROR, CR_SERVER_LOST
        {
            LOG_WARNING(log, "Failed connection ({}/{}). Trying to reconnect... (Info: {})", count_connect_attempts, settings->default_num_tries_on_connection_loss, ecl.displayText());

            ++count_connect_attempts;
            if (count_connect_attempts > settings->default_num_tries_on_connection_loss)
            {
                LOG_ERROR(log, "Failed to create connection to MySQL. ({}/{})", count_connect_attempts, settings->default_num_tries_on_connection_loss);
                throw;
            }
        }
        catch (mysqlxx::ConnectionFailed & ecl)  /// Replica is probably down - try next.
        {
            LOG_WARNING(log, "Failed connection ({}/{}). Trying to reconnect... (Info: {})", count_connect_attempts, settings->default_num_tries_on_connection_loss, ecl.displayText());
        }
        catch (const mysqlxx::BadQuery & e)
        {
            LOG_ERROR(log, "Error processing query '{}': {}", query_str, e.displayText());
            throw;
        }
    }

    initPositionMappingFromQueryResultStructure();
}

Chunk MySQLWithFailoverSource::generate()
{
    try
    {
        if (!is_initialized.load())
        {
            onStart();
            is_initialized = true;
        }

        return MySQLSource::generate();
    }
    catch (const mysqlxx::BadQuery & e)
    {
        LOG_ERROR(log, "Error in MySQLWithFailoverSource::generate(): {}", e.displayText());

        if (!isCancelled())
            throw;

        return {};
    }
}

void MySQLWithFailoverSource::onCancel() noexcept
{
    try
    {
        /// The code is executed only if onStart() was not finished because of freezing
        if (is_initialized.load())
        {
            return;
        }

        uint64_t connection_id = mysql_connection_id.load();
        if (connection_id == 0)
        {
            LOG_DEBUG(log, "No valid MySQL connection ID to cancel");
            return;
        }

        LOG_DEBUG(log, "Attempting to cancel MySQL query with connection ID {}", connection_id);

        std::string kill_query = "KILL QUERY " + std::to_string(connection_id);

        try
        {
            /// May run on a thread of the cancelled query, which would otherwise refuse to acquire a connection.
            ThreadStatus::QueryCancellationBlocker cancellation_blocker;
            /// The statement has no result set, so it is not run as a query of a source.
            mysqlxx::PoolWithFailover::Entry cancel_entry = pool->get();
            cancel_entry->query(kill_query).execute();
            LOG_DEBUG(log, "Successfully cancelled MySQL query with connection ID {}", connection_id);
        }
        catch (const mysqlxx::ConnectionFailed & e)
        {
            LOG_WARNING(log, "Failed to connect for cancel query: {}", e.displayText());
        }
        catch (const mysqlxx::BadQuery & e)
        {
            LOG_WARNING(log, "Failed to execute cancel query: {}", e.displayText());
        }
        catch (const mysqlxx::Exception & e)
        {
            LOG_WARNING(log, "MySQL exception during cancellation: {}", e.displayText());
        }
        catch (const Poco::Exception & e)
        {
            LOG_WARNING(log, "Poco exception during cancellation: {}", e.displayText());
        }
        catch (const std::exception & e)
        {
            LOG_WARNING(log, "std::exception during cancellation: {}", e.what());
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Unexpected error in MySQLWithFailoverSource::onCancel");
    }
}

UInt64 parseMySQLBitValue(std::string_view value)
{
    /// The length comes from the MySQL wire protocol, while a `BIT` value holds at most 64 bits.
    const size_t n = value.size();
    if (n > sizeof(UInt64))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "MySQL sent {} bytes for a value of a `BIT` column, but at most {} bytes are expected",
            n, sizeof(UInt64));

    /// The value is transferred in the big-endian order, most significant byte first. Assembling it
    /// by shifting keeps the result independent of the endianness of the host: writing the bytes
    /// into the object representation instead would left-align a value shorter than 8 bytes on a
    /// big-endian host.
    UInt64 val = 0;
    for (char c : value)
        val = (val << 8) | static_cast<UInt8>(c);

    return val;
}

namespace
{
    using ValueType = ExternalResultDescription::ValueType;

    /// MySQL returns spatial values as a 4-byte SRID prefix followed by a standard WKB payload.
    /// Parse it and insert into the target column, which is either a concrete geometric type
    /// (`MultiPoint`, `LineString`, `Polygon`, `MultiLineString`, `MultiPolygon`) or the umbrella `Geometry`
    /// type (a `Variant` over all of them and `GeometryCollection`). `Point` is read by the dedicated `vtPoint` path.
    void insertGeometryValue(const IDataType & data_type, IColumn & column, const mysqlxx::Value & value, UInt32 max_wkb_geometry_elements)
    {
        ReadBufferFromMemory payload(value.data(), value.size());
        payload.ignore(4); /// Skip the SRID.
        GeometricObject object = parseWKBFormat(payload, max_wkb_geometry_elements);

        /// Serialize the single parsed object into a one-row column of its concrete geometric type.
        ColumnPtr concrete;
        String concrete_type_name;
        std::visit([&](const auto & geometry)
        {
            using T = std::decay_t<decltype(geometry)>;
            if constexpr (std::is_same_v<T, Geo::Point>)
            {
                PointSerializer serializer;
                serializer.add(geometry);
                concrete = serializer.finalize();
                concrete_type_name = "Point";
            }
            else if constexpr (std::is_same_v<T, Geo::LineString>)
            {
                LineStringSerializer serializer;
                serializer.add(geometry);
                concrete = serializer.finalize();
                concrete_type_name = "LineString";
            }
            else if constexpr (std::is_same_v<T, Geo::MultiLineString>)
            {
                MultiLineStringSerializer serializer;
                serializer.add(geometry);
                concrete = serializer.finalize();
                concrete_type_name = "MultiLineString";
            }
            else if constexpr (std::is_same_v<T, Geo::Polygon>)
            {
                PolygonSerializer serializer;
                serializer.add(geometry);
                concrete = serializer.finalize();
                concrete_type_name = "Polygon";
            }
            else if constexpr (std::is_same_v<T, Geo::MultiPolygon>)
            {
                MultiPolygonSerializer serializer;
                serializer.add(geometry);
                concrete = serializer.finalize();
                concrete_type_name = "MultiPolygon";
            }
            else if constexpr (std::is_same_v<T, Geo::MultiPoint>)
            {
                MultiPointSerializer serializer;
                serializer.add(geometry);
                concrete = serializer.finalize();
                concrete_type_name = "MultiPoint";
            }
            else if constexpr (std::is_same_v<T, Geo::GeometryCollection>)
            {
                GeometryCollectionSerializer serializer;
                serializer.add(geometry);
                concrete = serializer.finalize();
                concrete_type_name = "GeometryCollection";
            }
            else
                static_assert(!sizeof(T), "Unhandled geometry type: add a case here");
        }, object);

        if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(&data_type))
        {
            /// The umbrella `Geometry` type: route the value to the matching variant.
            auto discriminator = variant_type->tryGetVariantDiscriminator(concrete_type_name);
            if (!discriminator)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot store a geometry of type {} into a {} column", concrete_type_name, data_type.getName());
            assert_cast<ColumnVariant &>(column).insertIntoVariantFrom(*discriminator, *concrete, 0);
        }
        else
        {
            /// A concrete geometric column (e.g. `LineString`): the WKB subtype must match the column.
            const auto * custom_name = data_type.getCustomName();
            if (!custom_name || custom_name->getName() != concrete_type_name)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Got a geometry of type {} from MySQL, but the column has type {}",
                    concrete_type_name, data_type.getName());
            column.insertFrom(*concrete, 0);
        }
    }

    void insertValue(const IDataType & data_type, IColumn & column, const ValueType type, const mysqlxx::Value & value, size_t & read_bytes_size, mysqlxx::FieldType mysql_type, UInt32 max_wkb_geometry_elements)
    {
        switch (type)
        {
            case ValueType::vtUInt8:
                assert_cast<ColumnUInt8 &>(column).insertValue(static_cast<UInt8>(value.getUInt()));
                read_bytes_size += 1;
                break;
            case ValueType::vtUInt16:
                assert_cast<ColumnUInt16 &>(column).insertValue(static_cast<UInt16>(value.getUInt()));
                read_bytes_size += 2;
                break;
            case ValueType::vtUInt32:
                assert_cast<ColumnUInt32 &>(column).insertValue(static_cast<UInt32>(value.getUInt()));
                read_bytes_size += 4;
                break;
            case ValueType::vtUInt64:
            {
                if (mysql_type == mysqlxx::FieldType::Bit)
                {
                    const size_t n = value.size();
                    assert_cast<ColumnUInt64 &>(column).insertValue(parseMySQLBitValue({value.data(), n}));
                    read_bytes_size += n;
                }
                else
                {
                    assert_cast<ColumnUInt64 &>(column).insertValue(value.getUInt());
                    read_bytes_size += 8;
                }
                break;
            }
            case ValueType::vtInt8:
                assert_cast<ColumnInt8 &>(column).insertValue(static_cast<Int8>(value.getInt()));
                read_bytes_size += 1;
                break;
            case ValueType::vtInt16:
                assert_cast<ColumnInt16 &>(column).insertValue(static_cast<Int16>(value.getInt()));
                read_bytes_size += 2;
                break;
            case ValueType::vtInt32:
                assert_cast<ColumnInt32 &>(column).insertValue(static_cast<Int32>(value.getInt()));
                read_bytes_size += 4;
                break;
            case ValueType::vtInt64:
            {
                if (mysql_type == mysqlxx::FieldType::Time)
                {
                    String time_str(value.data(), value.size());
                    bool negative = time_str.starts_with("-");
                    if (negative) time_str = time_str.substr(1);
                    VectorWithMemoryTracking<String> hhmmss;
                    boost::split(hhmmss, time_str, [](char c) { return c == ':'; });
                    Int64 v = 0;

                    if (hhmmss.size() == 3)
                        v = static_cast<Int64>((std::stoi(hhmmss[0]) * 3600 + std::stoi(hhmmss[1]) * 60 + std::stold(hhmmss[2])) * 1000000);
                    else
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported value format");

                    if (negative) v = -v;
                    assert_cast<ColumnInt64 &>(column).insertValue(v);
                    read_bytes_size += value.size();
                }
                else
                {
                    assert_cast<ColumnInt64 &>(column).insertValue(value.getInt());
                    read_bytes_size += 8;
                }
                break;
            }
            case ValueType::vtFloat32:
                assert_cast<ColumnFloat32 &>(column).insertValue(static_cast<Float32>(value.getDouble()));
                read_bytes_size += 4;
                break;
            case ValueType::vtFloat64:
                assert_cast<ColumnFloat64 &>(column).insertValue(value.getDouble());
                read_bytes_size += 8;
                break;
            case ValueType::vtEnum8:
                assert_cast<ColumnInt8 &>(column).insertValue(static_cast<Int8>(assert_cast<const DataTypeEnum<Int8> &>(data_type).castToValue(value.getString()).safeGet<Int8>()));
                read_bytes_size += assert_cast<ColumnInt8 &>(column).byteSize();
                break;
            case ValueType::vtEnum16:
                assert_cast<ColumnInt16 &>(column).insertValue(static_cast<Int16>(assert_cast<const DataTypeEnum<Int16> &>(data_type).castToValue(value.getString()).safeGet<Int16>()));
                read_bytes_size += assert_cast<ColumnInt16 &>(column).byteSize();
                break;
            case ValueType::vtString:
                assert_cast<ColumnString &>(column).insertData(value.data(), value.size());
                read_bytes_size += assert_cast<ColumnString &>(column).byteSize();
                break;
            case ValueType::vtDate:
                assert_cast<ColumnUInt16 &>(column).insertValue(UInt16(value.getDate().getDayNum()));
                read_bytes_size += 2;
                break;
            case ValueType::vtDate32:
                assert_cast<ColumnInt32 &>(column).insertValue(Int32(value.getDate().getExtenedDayNum()));
                read_bytes_size += 4;
                break;
            case ValueType::vtDateTime:
            {
                ReadBufferFromString in(value);
                time_t time = 0;
                readDateTimeText(time, in, assert_cast<const DataTypeDateTime &>(data_type).getTimeZone());
                time = std::max<time_t>(time, 0);
                assert_cast<ColumnUInt32 &>(column).insertValue(static_cast<UInt32>(time));
                read_bytes_size += 4;
                break;
            }
            case ValueType::vtUUID:
                assert_cast<ColumnUUID &>(column).insert(parse<UUID>(value.data(), value.size()));
                read_bytes_size += assert_cast<ColumnUUID &>(column).byteSize();
                break;
            case ValueType::vtUUID2:
                /// `UUID2` stores the value in the canonical (big-endian) layout, while `parse<UUID>` produces the
                /// half-swapped `UUID` layout, so swap the halves back (matching `SerializationUUID2::deserializeText`).
                assert_cast<ColumnUUID &>(column).insert(UUIDHelpers::swapHalves(parse<UUID>(value.data(), value.size())));
                read_bytes_size += assert_cast<ColumnUUID &>(column).byteSize();
                break;
            case ValueType::vtDateTime64:[[fallthrough]];
            case ValueType::vtDecimal32: [[fallthrough]];
            case ValueType::vtDecimal64: [[fallthrough]];
            case ValueType::vtDecimal128:[[fallthrough]];
            case ValueType::vtDecimal256: [[fallthrough]];
            case ValueType::vtDecimal512:
            {
                ReadBuffer buffer(const_cast<char *>(value.data()), value.size(), 0);
                data_type.getDefaultSerialization()->deserializeWholeText(column, buffer, getDefaultFormatSettings());
                read_bytes_size += column.sizeOfValueIfFixed();
                break;
            }
            case ValueType::vtFixedString:
                assert_cast<ColumnFixedString &>(column).insertData(value.data(), value.size());
                read_bytes_size += column.sizeOfValueIfFixed();
                break;
            case ValueType::vtPoint:
            {
                /// The value is 25 bytes:
                /// 4 bytes for integer SRID (0)
                /// 1 byte for integer byte order (1 = little-endian)
                /// 4 bytes for integer type information (1 = Point)
                /// 8 bytes for double-precision X coordinate
                /// 8 bytes for double-precision Y coordinate
                ReadBufferFromMemory payload(value.data(), value.size());
                payload.ignore(4);

                UInt8 endian = 0;
                readBinary(endian, payload);

                Int32 point_type = 0;
                readBinary(point_type, payload);
                if (point_type != 1)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only Point data type is supported");

                Float64 x = 0;
                Float64 y = 0;
                if (endian == 1)
                {
                    readBinaryLittleEndian(x, payload);
                    readBinaryLittleEndian(y, payload);
                }
                else
                {
                    readBinaryBigEndian(x, payload);
                    readBinaryBigEndian(y, payload);
                }

                assert_cast<ColumnTuple &>(column).insert(Tuple({Field(x), Field(y)}));
                read_bytes_size += value.size();
                break;
            }
            case ValueType::vtGeometry:
            {
                insertGeometryValue(data_type, column, value, max_wkb_geometry_elements);
                read_bytes_size += value.size();
                break;
            }
            default:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported value type");
        }
    }

    void insertDefaultValue(IColumn & column, const IColumn & sample_column) { column.insertFrom(sample_column, 0); }
}


Chunk MySQLSource::generate()
{
    LOG_TEST(log, "Generate a chunk");
    auto row = connection->result.fetch();
    if (!row)
    {
        if (settings->auto_close)
           connection->entry.disconnect();

        return {};
    }

    MutableColumns columns(description.sample_block.columns());
    for (const auto i : collections::range(0, columns.size()))
        columns[i] = description.sample_block.getByPosition(i).column->cloneEmpty();

    size_t num_rows = 0;
    size_t read_bytes_size = 0;

    while (row && !isCancelled())
    {
        for (size_t index = 0; index < position_mapping.size(); ++index)
        {
            const auto value = row[position_mapping[index]];
            const auto & sample = description.sample_block.getByPosition(index);

            bool is_type_nullable = description.types[index].second;

            if (!value.isNull())
            {
                if (is_type_nullable)
                {
                    ColumnNullable & column_nullable = assert_cast<ColumnNullable &>(*columns[index]);
                    const auto & data_type = assert_cast<const DataTypeNullable &>(*sample.type);
                    insertValue(*data_type.getNestedType(), column_nullable.getNestedColumn(), description.types[index].first, value, read_bytes_size, row.getFieldType(position_mapping[index]), settings->max_wkb_geometry_elements);
                    column_nullable.getNullMapData().emplace_back(false);
                }
                else
                {
                    insertValue(*sample.type, *columns[index], description.types[index].first, value, read_bytes_size, row.getFieldType(position_mapping[index]), settings->max_wkb_geometry_elements);
                }
            }
            else
            {
                insertDefaultValue(*columns[index], *sample.column);

                if (is_type_nullable)
                {
                    ColumnNullable & column_nullable = assert_cast<ColumnNullable &>(*columns[index]);
                    column_nullable.getNullMapData().back() = true;
                }
            }
        }

        ++num_rows;
        if (num_rows == settings->max_read_mysql_row_nums || (settings->max_read_mysql_bytes_size && read_bytes_size >= settings->max_read_mysql_bytes_size))
            break;

        row = connection->result.fetch();
    }
    return Chunk(std::move(columns), num_rows);
}

void MySQLSource::initPositionMappingFromQueryResultStructure()
{
    position_mapping.resize(description.sample_block.columns());

    if (!settings->fetch_by_name)
    {
        if (description.sample_block.columns() != connection->result.getNumFields())
            throw Exception(
                ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                "mysqlxx::UseQueryResult contains {} columns while {} expected",
                connection->result.getNumFields(),
                description.sample_block.columns());

        for (const auto idx : collections::range(0, connection->result.getNumFields()))
            position_mapping[idx] = idx;
    }
    else
    {
        const auto & sample_names = description.sample_block.getNames();
        UnorderedSetWithMemoryTracking<std::string> missing_names(sample_names.begin(), sample_names.end());

        size_t fields_size = connection->result.getNumFields();

        for (size_t idx : collections::range(0, fields_size))
        {
            const auto & field_name = connection->result.getFieldName(idx);
            if (description.sample_block.has(field_name))
            {
                const auto & position = description.sample_block.getPositionByName(field_name);
                position_mapping[position] = idx;
                missing_names.erase(field_name);
            }
        }

        if (!missing_names.empty())
            throw Exception(
                ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                "mysqlxx::UseQueryResult must contain columns: {}",
                fmt::join(missing_names, ", "));
    }
}

}

#endif

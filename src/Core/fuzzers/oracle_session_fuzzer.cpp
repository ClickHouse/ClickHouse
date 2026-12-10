#include <Core/Oracle/Connection.h>
#include <Core/Oracle/TypeConversion.h>
#include <Core/fuzzers/PiecewiseReadBuffer.h>
#include <Columns/ColumnNullable.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <IO/NullWriteBuffer.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <base/types.h>
#include <base/unit.h>

#include <memory>


/** Feeds arbitrary bytes as the stream of packets that an Oracle server sends to the client of the Oracle Net protocol
  * (`Oracle::Connection`): the packets of the TNS transport (`ACCEPT`, `REFUSE`, `REDIRECT`, `RESEND`, `DATA`, `MARKER`,
  * `CONTROL`), and inside the `DATA` packets the TTC messages of the negotiation of the protocol and of the data types,
  * of the description of a query, of the rows of a fetch and of the errors.
  *
  * The connection has no socket and no TLS. A redirect is followed in the same stream. The authentication is not
  * a part of the stream: the server has to prove that it knows the password, so the session begins right after
  * the negotiation of the data types.
  *
  * The first byte of the input is the scenario, the second one is the size of the pieces in which the bytes arrive
  * (0 means all at once), and the rest is what the server sends:
  *  0: a query is executed and its rows are fetched and converted like `OracleSource` does;
  *  1: a query is described;
  *  2: a statement is executed with bind variables for two rows, then a commit;
  *  3: only the connection and the negotiation.
  * The bit 4 of the scenario makes the values of the rows to be read as strings, which is the other way to convert the values.
  */

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

constexpr size_t MAX_FETCHES = 8;
constexpr UInt32 ROWS_PER_FETCH = 100;

/// Converts the values of the rows into ClickHouse columns, like `OracleSource`.
class RowReceiver final : public Oracle::IRowReceiver
{
public:
    RowReceiver(const Oracle::ColumnInfos & infos, UInt16 national_charset, bool as_strings)
    {
        for (const auto & info : infos)
        {
            const DataTypePtr type = as_strings
                ? makeNullable(std::make_shared<DataTypeString>())
                : Oracle::getDefaultDataType(info, /* use_nulls= */ true);
            nullable.push_back(type->isNullable());
            readers.push_back(Oracle::createValueReader(info, removeNullable(type), national_charset));
            columns.push_back(type->createColumn());
        }
    }

    void onValue(size_t column, std::string_view value) override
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

    void onNull(size_t column) override
    {
        columns[column]->insertDefault();
    }

    void onRepeatedValue(size_t column) override
    {
        auto & destination = *columns[column];
        if (destination.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "The Oracle server refers to the previous row in the first row of a result");
        destination.insert(destination[destination.size() - 1]);
    }

    void onRowEnd() override
    {
    }

private:
    VectorWithMemoryTracking<Oracle::ValueReader> readers;
    VectorWithMemoryTracking<UInt8> nullable;
    MutableColumns columns;
};

Oracle::BindColumn makeBindColumn()
{
    Oracle::BindColumn bind;
    bind.type = Oracle::TypeNum::VARCHAR;
    bind.charset_form = Oracle::CHARSET_FORM_IMPLICIT;
    bind.buffer_size = 16;
    bind.data.assign("value");
    bind.offsets = {5, 5};
    bind.nulls = {0, 1};
    return bind;
}

}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    MainThreadStatus::getInstance();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 2)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    const UInt8 scenario = data[0];
    const size_t piece_size = data[1] == 0 ? size : data[1];

    try
    {
        Oracle::ConnectionSettings settings;
        settings.host = "localhost";
        settings.service_name = "service";
        settings.user = "user";
        settings.password = "password";
        /// Every address is allowed, the redirects are followed in the same stream.
        settings.check_address = [](const String &, UInt16) {};

        Oracle::Connection connection(
            settings,
            std::make_unique<PiecewiseReadBuffer>(reinterpret_cast<const char *>(data + 2), size - 2, piece_size),
            std::make_unique<NullWriteBuffer>());

        switch (scenario & 0x03)
        {
            case 0:
            {
                const auto columns = connection.executeQuery("SELECT * FROM t");
                RowReceiver receiver(columns, connection.getNationalCharset(), (scenario & 0x10) != 0);
                size_t num_fetches = 0;
                while (num_fetches < MAX_FETCHES && connection.fetch(receiver, ROWS_PER_FETCH))
                    ++num_fetches;
                break;
            }
            case 1:
                UNUSED(connection.describe("SELECT * FROM t"));
                break;
            case 2:
            {
                const Oracle::BindColumn binds[] = {makeBindColumn()};
                UNUSED(connection.executeBatch("INSERT INTO t VALUES (:1)", binds, 2));
                connection.commit();
                break;
            }
            default:
                UNUSED(connection.isReusable());
                break;
        }
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: a malformed response is rejected.
    {
    }

    return 0;
}

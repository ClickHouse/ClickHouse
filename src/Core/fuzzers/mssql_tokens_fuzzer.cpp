#include <Core/MSSQL/Connection.h>
#include <Core/fuzzers/PiecewiseReadBuffer.h>
#include <IO/NullWriteBuffer.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <base/unit.h>

#include <memory>


/** Feeds arbitrary bytes as the stream of packets that SQL Server sends to the client of the TDS protocol (`MSSQL::Connection`):
  * the packet headers, the tokens of the responses (`COLMETADATA`, `ROW`, `NBC_ROW`, `DONE`, `ERROR`, `INFO`, `ENV_CHANGE`,
  * `LOGIN_ACK` and the others) and the values in the rows.
  *
  * The connection has no socket and no encryption, so the TLS handshake of the login is not a part of the stream.
  * The first byte of the input is the scenario, the second one is the size of the pieces in which the bytes arrive
  * (0 means all at once), and the rest is what the server sends:
  *  0: the responses to a few queries, whose rows are read like `MSSQLSource` reads them;
  *  1: the response to `describeQuery` (the rows of `sp_describe_first_result_set`);
  *  2: the response to `execute`, whose rows are skipped;
  *  3: the answer to the pre-login request and the answer to the login, then the responses to queries as in 0.
  * The bit 4 of the scenario sets a time zone other than UTC for the values without a time zone.
  */

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int MSSQL_ERROR;
}

namespace
{

constexpr size_t MAX_QUERIES = 4;

void readResult(MSSQL::Connection & connection, const DateLUTImpl & time_zone)
{
    connection.sendQuery("SELECT 1");

    VectorWithMemoryTracking<std::unique_ptr<MSSQL::ValueReader>> readers;
    MutableColumns columns;

    while (true)
    {
        const auto event = connection.readEvent();
        if (event == MSSQL::Connection::Event::Done)
            break;

        if (event == MSSQL::Connection::Event::Metadata)
        {
            readers.clear();
            columns.clear();
            for (const auto & column : connection.getColumns())
            {
                readers.push_back(std::make_unique<MSSQL::ValueReader>(column.type, column.name, time_zone));

                /// `sql_variant` has no data type: its values can only be skipped, as for a column that nobody asked for.
                if (column.type.id == MSSQL::TypeId::VARIANT)
                    columns.push_back(nullptr);
                else
                    columns.push_back(MSSQL::getNaturalDataType(column.type, column.name)->createColumn());
            }
            continue;
        }

        ReadBuffer & in = connection.getIn();
        for (size_t i = 0; i < readers.size(); ++i)
        {
            if (connection.isNullInRow(i))
                continue;

            if (columns[i] == nullptr)
                readers[i]->skip(in);
            else if (!readers[i]->read(in, *columns[i]))
                columns[i]->insertDefault();
        }
    }
}

/// The server reports an error after the rest of its response, and the connection is ready for the next query then.
void readResults(MSSQL::Connection & connection, const DateLUTImpl & time_zone)
{
    for (size_t query = 0; query < MAX_QUERIES; ++query)
    {
        try
        {
            readResult(connection, time_zone);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::MSSQL_ERROR)
                throw;
        }
    }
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
    const DateLUTImpl & time_zone = DateLUT::instance((scenario & 0x10) ? "Asia/Kolkata" : "UTC");

    try
    {
        MSSQL::ConnectionParameters parameters;
        parameters.host = "localhost";
        parameters.user = "user";
        parameters.password = "password";
        parameters.database = "database";

        MSSQL::Connection connection(parameters, {});
        connection.attachForFuzzing(
            std::make_unique<PiecewiseReadBuffer>(reinterpret_cast<const char *>(data + 2), size - 2, piece_size),
            std::make_unique<NullWriteBuffer>());

        switch (scenario & 0x03)
        {
            case 0:
                readResults(connection, time_zone);
                break;
            case 1:
                UNUSED(connection.describeQuery("SELECT 1"));
                break;
            case 2:
                connection.execute("SELECT 1");
                break;
            case 3:
                connection.receiveLoginForFuzzing();
                readResults(connection, time_zone);
                break;
            default:
                break;
        }
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: a malformed response is rejected.
    {
    }

    return 0;
}

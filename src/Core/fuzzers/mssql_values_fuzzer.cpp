#include <Core/MSSQL/Types.h>
#include <Core/fuzzers/PiecewiseReadBuffer.h>
#include <IO/NullWriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <base/unit.h>

#include <memory>


/** Feeds arbitrary bytes to the decoders of the metadata and of the values of a result set of SQL Server
  * (`MSSQL::ColumnInfo::read`, `MSSQL::ValueReader`), as the client reads them from the `COLMETADATA` and `ROW` tokens.
  *
  * The input is: a byte of flags, the size of the pieces in which the bytes arrive (0 means all at once, as in one packet),
  * the number of columns, the descriptions of the columns in the format of `COLMETADATA`, and then the values of the rows.
  * Flags: 1 is a time zone other than UTC for the types without a time zone, 2 is to skip the values instead of reading them.
  */

using namespace DB;

namespace
{

constexpr size_t MAX_COLUMNS = 64;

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
    if (size < 3)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    const UInt8 flags = data[0];
    const size_t piece_size = data[1] == 0 ? size : data[1];
    const size_t num_columns = std::min<size_t>(data[2], MAX_COLUMNS);
    PiecewiseReadBuffer in(reinterpret_cast<const char *>(data + 3), size - 3, piece_size);

    const DateLUTImpl & time_zone = DateLUT::instance((flags & 1) ? "America/New_York" : "UTC");
    const bool skip_values = (flags & 2) != 0;

    try
    {
        MSSQL::ColumnsInfo columns(num_columns);
        for (auto & column : columns)
        {
            column.read(in);
            UNUSED(column.type.getName());
            UNUSED(column.type.isPartiallyLengthPrefixed());

            /// The description of a type is written back in a bulk load.
            try
            {
                NullWriteBuffer out;
                column.type.write(out);
                out.finalize();
            }
            catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: not every type can be written.
            {
            }
        }

        VectorWithMemoryTracking<std::unique_ptr<MSSQL::ValueReader>> readers;
        MutableColumns result;
        for (const auto & column : columns)
        {
            readers.push_back(std::make_unique<MSSQL::ValueReader>(column.type, column.name, time_zone));

            /// `sql_variant` has no data type: its values can only be skipped.
            if (skip_values || column.type.id == MSSQL::TypeId::VARIANT)
                result.push_back(nullptr);
            else
                result.push_back(MSSQL::getNaturalDataType(column.type, column.name)->createColumn());
        }

        if (readers.empty())
            return 0;

        while (!in.eof())
        {
            for (size_t i = 0; i < readers.size(); ++i)
            {
                if (result[i] == nullptr)
                    readers[i]->skip(in);
                else if (!readers[i]->read(in, *result[i]))
                    result[i]->insertDefault();
            }
        }
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: malformed data is rejected.
    {
    }

    return 0;
}

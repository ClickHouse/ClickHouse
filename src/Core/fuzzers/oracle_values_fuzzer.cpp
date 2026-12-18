#include <Core/Oracle/Connection.h>
#include <Columns/IColumn.h>
#include <Core/Oracle/TypeConversion.h>
#include <DataTypes/DataTypeFactory.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>
#include <base/unit.h>

#include <cstdlib>
#include <iterator>
#include <string_view>


/** Feeds arbitrary bytes to the conversion of the values of the rows from an Oracle server to ClickHouse columns
  * (`Oracle::createValueReader`: `NUMBER`, the dates and timestamps, `BINARY_FLOAT` and `BINARY_DOUBLE`, the intervals,
  * the strings in the national character sets, `BOOLEAN`).
  *
  * The input is: the description of the column as the server sends it (the type, the character set form, the precision
  * and the scale), the national character set (0 is AL32UTF8, 1 is AL16UTF16, 2 is UTF8), the ClickHouse type to read
  * the values into (0 is the type that the table function chooses, the others are from a list), and then the values,
  * each one with a byte of its length in front.
  */

using namespace DB;

namespace
{

constexpr size_t HEADER_SIZE = 6;

constexpr std::string_view TYPES[] = {
    "String",
    "Float64",
    "Float32",
    "Int8",
    "Int16",
    "Int32",
    "Int64",
    "Int128",
    "Int256",
    "UInt8",
    "UInt16",
    "UInt32",
    "UInt64",
    "UInt128",
    "UInt256",
    "Bool",
    "Decimal(9, 2)",
    "Decimal(18, 0)",
    "Decimal(38, 10)",
    "Decimal(76, 38)",
    "Date",
    "Date32",
    "DateTime",
    "DateTime('Asia/Kolkata')",
    "DateTime64(0, 'UTC')",
    "DateTime64(3, 'America/New_York')",
    "DateTime64(9)",
};

constexpr UInt16 NATIONAL_CHARSETS[] = {Oracle::CHARSET_AL32UTF8, Oracle::CHARSET_AL16UTF16, Oracle::CHARSET_UTF8};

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
    if (size < HEADER_SIZE)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    Oracle::ColumnInfo column;
    column.name = "c";
    column.type = data[0];
    column.fetch_type = column.type;
    column.charset_form = data[1];
    column.precision = static_cast<Int8>(data[2]);
    column.scale = static_cast<Int8>(data[3]);
    column.buffer_size = 4000;
    column.max_size = 4000;

    /// As `Connection::executeQuery` asks for them.
    if (column.type == Oracle::TypeNum::CLOB)
        column.fetch_type = Oracle::TypeNum::LONG;
    else if (column.type == Oracle::TypeNum::BLOB)
        column.fetch_type = Oracle::TypeNum::LONG_RAW;

    const UInt16 national_charset = NATIONAL_CHARSETS[data[4] % std::size(NATIONAL_CHARSETS)];
    const size_t type_index = data[5] % (std::size(TYPES) + 1);

    std::string_view input(reinterpret_cast<const char *>(data + HEADER_SIZE), size - HEADER_SIZE);

    try
    {
        const DataTypePtr type = type_index == 0
            ? Oracle::getDefaultDataType(column, /* use_nulls= */ false)
            : DataTypeFactory::instance().get(String(TYPES[type_index - 1]));

        const Oracle::ValueReader reader = Oracle::createValueReader(column, type, national_charset);
        auto result = type->createColumn();

        while (!input.empty())
        {
            const size_t value_size = std::min<size_t>(static_cast<UInt8>(input[0]), input.size() - 1);
            const std::string_view value = input.substr(1, value_size);
            input.remove_prefix(1 + value_size);

            const size_t rows_before = result->size();
            try
            {
                reader(*result, value);
            }
            catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: an invalid value is rejected, the next one is read.
            {
                continue;
            }

            /// A value that is read is one row of the column.
            if (result->size() != rows_before + 1)
                std::abort();
        }
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: the type cannot be read into this ClickHouse type.
    {
    }

    return 0;
}

#pragma once

#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <optional>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class IColumn;
struct FormatSettings;

/// Common code for the `XLSX` and `XLS` (Microsoft Excel) formats.
namespace Excel
{

/// Maximum sizes of a worksheet in the `XLSX` format.
constexpr UInt64 XLSX_MAX_ROWS = 1048576;
constexpr UInt32 XLSX_MAX_COLUMNS = 16384;

enum class CellType : uint8_t
{
    Empty,
    Number,
    String,
    Bool,
    Error,
};

/// What a number format of a cell displays a number as. Excel stores dates and times as numbers
/// (the number of days since an epoch), and only the number format tells that a number is a date.
enum class NumberFormatKind : uint8_t
{
    Number,
    Date,
    DateTime,
    Time,
    /// An elapsed duration like `[h]:mm:ss`: unlike a time of day, it can be longer than a day.
    Duration,
};

struct Cell
{
    CellType type = CellType::Empty;
    NumberFormatKind format = NumberFormatKind::Number;
    /// The value of a `Number` cell, or 0/1 for a `Bool` cell.
    double number = 0;
    /// The value of a `String` cell, the error text (like `#N/A`) of an `Error` cell,
    /// or the original textual representation of a `Number` cell if the file has it (it is exact, unlike the double).
    String text;

    void reset()
    {
        type = CellType::Empty;
        format = NumberFormatKind::Number;
        number = 0;
        text.clear();
    }

    /// The cell has no value: it is absent from the file, or it has only formatting.
    /// Blank cells do not take part in the used range of a sheet, and a row of blank cells is an empty row.
    [[nodiscard]] bool isBlank() const { return type == CellType::Empty; }

    /// The cell is read as `NULL`: it is blank, or its value is an error (like `#N/A`).
    /// A cell with an error is not blank, as in spreadsheet applications: it is inside the used range of the sheet
    /// (the `dimension` of `XLSX` includes it), and `ISBLANK` is false for it. So it keeps its row and its column
    /// in place. Otherwise a column of failed lookups would shift the other columns, and its rows would be skipped.
    [[nodiscard]] bool isNull() const { return type == CellType::Empty || type == CellType::Error; }
};

/// A row of a worksheet as stored in the file: only the cells that are present, ordered by column.
struct Row
{
    /// 0-based.
    UInt64 index = 0;
    VectorWithMemoryTracking<std::pair<UInt32, Cell>> cells;
};

/// A rectangular range of cells. All indices are 0-based; the last row and column are inclusive.
struct CellRange
{
    UInt64 first_row = 0;
    UInt32 first_column = 0;
    std::optional<UInt64> last_row;
    std::optional<UInt32> last_column;
};

/// Reads the rows of one worksheet.
class ISheetReader
{
public:
    virtual ~ISheetReader() = default;

    /// Reads the next row that is present in the file. Rows are returned in ascending order of their index.
    virtual bool readRow(Row & row) = 0;

    /// The range of cells used in the sheet, if the file contains it.
    [[nodiscard]] virtual std::optional<CellRange> getDimension() const = 0;

    /// Whether dates are counted from 1904-01-01 instead of 1900-01-01.
    [[nodiscard]] virtual bool isDate1904() const = 0;
};

/// `A` -> 0, `Z` -> 25, `AA` -> 26.
String columnName(UInt32 column);

/// Parses a cell reference like `B12` into a 0-based row and column. The row or the column may be missing (`B` or `12`).
/// Returns false if the reference is malformed.
bool parseCellReference(std::string_view reference, std::optional<UInt64> & row, std::optional<UInt32> & column);

/// Parses a range like `B2:D10`, `B2:D`, `A:C`, `3:10` or `B2` (only the top-left corner).
CellRange parseCellRange(std::string_view range);

/// Classifies a number format given by its built-in id and its format code (the code is empty for built-in formats).
NumberFormatKind classifyNumberFormat(UInt32 builtin_id, std::string_view format_code);

/// A point in time as Excel represents it: a civil date and the time of day without a time zone.
struct LocalDateTime
{
    Int64 days_since_epoch = 0; /// Since 1970-01-01.
    UInt32 milliseconds_of_day = 0;
};

/// Converts an Excel serial date (the number of days since the epoch of the workbook) to a civil date and time.
std::optional<LocalDateTime> serialToLocalDateTime(double serial, bool date1904);

/// Converts a civil date and the time of day to an Excel serial date in the 1900 date system.
/// Returns nothing for dates before 1900-01-01 or after 9999-12-31, which Excel cannot represent.
std::optional<double> localDateTimeToSerial(Int64 days_since_epoch, double seconds_of_day);

/// The same in the date system of a workbook.
std::optional<double> localDateTimeToSerial(Int64 days_since_epoch, double seconds_of_day, bool date1904);

/// Parses the value of a cell of the date type (`t="d"` in `XLSX`), which is a date, a date and time, or a time in the ISO 8601 format,
/// into a `Number` cell with the serial date in the date system of the workbook. Returns false if the value is valid but cannot be represented
/// as a serial date (a date before 1900 or a time with a time zone offset). Throws if the value is malformed.
bool parseISO8601Cell(std::string_view text, bool date1904, Cell & cell);

/// Formats a cell as text, like it would look in the `String` column.
void cellToString(const Cell & cell, bool date1904, String & out);

/// Decodes the `_xHHHH_` escape sequences that Office Open XML uses for characters that cannot be represented in XML.
void decodeOOXMLEscapes(String & str);

/// Replaces `DateTime` and `DateTime64` types without an explicit time zone (also inside `Nullable` and `LowCardinality`)
/// with the same types in the effective time zone (that respects `session_timezone`), like their serializations do.
/// The result is only used for conversions: the columns of both types are the same.
/// Must be called once per formatter, in the context of the query.
DataTypePtr resolveImplicitTimeZones(const DataTypePtr & type);

/// Inserts a cell into a column of the specified type.
/// Returns false if the cell is empty and the default value of a non-`Nullable` type was inserted in its place
/// (with `input_format_null_as_default`), so the caller can mark it as missing to apply the column's `DEFAULT` expression.
bool insertCell(
    IColumn & column,
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    const Cell & cell,
    bool date1904,
    const FormatSettings & format_settings);

/// Accumulates the kinds of values in a column for schema inference.
class ColumnTypeInferrer
{
public:
    void add(const Cell & cell, bool date1904);
    void addMissing() { has_empty = true; }
    [[nodiscard]] DataTypePtr getType(const FormatSettings & format_settings) const;

private:
    bool has_empty = false;
    bool has_integer = false;
    bool has_float = false;
    bool has_bool = false;
    bool has_date = false;
    bool has_date_time = false;
    bool has_string = false;
};

/** Reads the rows of the selected range of a sheet and returns them as dense arrays of cells.
  * Rows above and columns to the left of the range are skipped. Empty rows before the first non-empty row are always skipped,
  * empty rows after the last non-empty row are never returned, and empty rows in between are skipped if `skip_empty_rows` is set.
  */
/// Reads the whole sheet and returns the leftmost column that has a cell that is not blank, if any.
std::optional<UInt32> findFirstUsedColumn(ISheetReader & sheet_reader);

class RangeReader
{
public:
    RangeReader(std::unique_ptr<ISheetReader> sheet_reader_, const FormatSettings & format_settings);

    /// Returns the next row. `cells[i]` is the cell in the i-th column of the range; `cells` is only as long as needed.
    bool next(VectorWithMemoryTracking<Cell> & cells);

    [[nodiscard]] bool isDate1904() const { return date1904; }

private:
    bool readNonEmptyRow();
    void setEmptyRow(VectorWithMemoryTracking<Cell> & cells) const;

    std::unique_ptr<ISheetReader> sheet_reader;
    CellRange range;
    bool skip_empty_rows;
    bool date1904;

    Row row;
    bool has_pending_row = false;
    bool finished = false;
    /// The range is set by the `input_format_excel_range` setting, rather than the default range of the used cells.
    bool explicit_range = false;
    /// The sheet has no more rows of the range, but the empty rows at the end of the range may be pending.
    bool reached_end = false;
    std::optional<UInt64> previous_row_index;
    UInt64 pending_empty_rows = 0;
};

/// Decides whether the first row of the range is a header, according to the `input_format_excel_header` setting.
bool isHeaderRow(const VectorWithMemoryTracking<Cell> & cells, const FormatSettings & format_settings);

}

}

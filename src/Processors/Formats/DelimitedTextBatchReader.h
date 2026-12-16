#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/DelimitedTextFieldIndex.h>
#include <IO/ReadBuffer.h>

#include <memory>
#include <optional>


class DateLUTImpl;

namespace DB
{

class BlockMissingValues;
struct ColumnMapping;

/// Whether the `\r` at the position of the buffer is followed by `\n`.
/// For a buffer of `DelimitedTextBatchReader::FieldReader`, which has the rest of the row and more.
inline bool isCRAtEndOfRow(ReadBuffer & in)
{
    return in.position() + 1 < in.buffer().end() && in.position()[1] == '\n';
}

/** Reads the rows of a delimited text format (TSV, CSV) in batches instead of one row and one field at a time.
  *
  * A batch is the next several dozen rows that are entirely in the buffer. First the boundaries of all their fields
  * are found (see `DelimitedTextFieldIndex`), then the values are converted one column after another.
  * For the most frequent types (integers, strings) the fields of a column are converted by a loop that knows where
  * every field begins and ends, so it does not look for the delimiter and does not keep the position in the buffer.
  *
  * The result is the same as when the rows are read one by one, and the batch reader has no parser of its own
  * that could disagree with the one of the format:
  * - A loop for a type handles only the fields whose text is obviously a value: digits for an integer,
  *   text without escape sequences for a string, and so on.
  * - Every other field is read by the reader of the format itself, the same one that reads the rows one by one,
  *   from the same place in the text. It is accepted only if that reader stops exactly where the field ends in the index
  *   (or one character later, if it has taken the `\r` of the `\r\n` that ends the row, as the reader of an unquoted
  *   CSV string does).
  * - Otherwise, and also if that reader throws an exception, the batch ends before the row of that field,
  *   and the caller reads the row in the usual way. This is not a way to hide an error: the usual way then throws
  *   the exception of the row, if there is one, as if the batch had never been tried. The values are converted
  *   column by column, so the exception found first is not necessarily the one of the first row that has one,
  *   and it cannot be thrown from here: the rows before it would be lost, and with the settings that allow
  *   to skip the rows with errors another row would be skipped.
  *   An exception is thrown twice then, here and by the usual way. If such rows are skipped and are frequent,
  *   the batches between them do not pay for that, and most of the rows are read in the usual way,
  *   see `next_rows_to_read_one_by_one_after_exception`.
  */
class DelimitedTextBatchReader
{
public:
    enum class Format : UInt8
    {
        TSV,
        TSVRaw,
        CSV,
    };

    /// The reader of the format, that reads the rows one by one.
    class FieldReader
    {
    public:
        virtual ~FieldReader() = default;

        /// Reads the field of the column `column_index` of the header at the position of `in` and appends the value
        /// to the column, as it is done when the rows are read one by one. Leaves the position at the delimiter
        /// that is expected after the field. Returns false if the default value was inserted instead of a value.
        virtual bool readField(ReadBuffer & in, IColumn & column, size_t column_index) = 0;

        /// Skips the field at the position of `in`, as it is done for a field that is not needed.
        virtual void skipField(ReadBuffer & in) = 0;
    };

    struct Settings
    {
        Format format = Format::TSV;
        char csv_delimiter = ',';
        /// An empty field is replaced with the default value of the column.
        bool empty_as_default = false;
        /// The overflow of integers is an error, so they are read only by `FieldReader`.
        bool check_integer_overflow = false;
        /// The dates out of the range of the type are replaced with the closest ones.
        /// Otherwise they are an error, so the dates are read only by `FieldReader`.
        bool saturate_date_time_overflow = true;
        /// `DateTime` is read by `parseDateTimeBestEffort`.
        bool date_time_best_effort = false;
        String null_representation;
    };

    /// What a column of the header needs besides its type.
    struct ColumnSettings
    {
        /// A field with the representation of NULL is replaced with the default value, in a column that is not `Nullable`.
        bool null_as_default = false;
        /// An empty field is a value even if `empty_as_default`.
        bool keep_empty_value = false;
    };

    struct Result
    {
        size_t rows = 0;
        /// The offsets, from the start of the buffer, of the last row that was read, and of the row before it if `rows > 1`.
        size_t offset_of_last_row = 0;
        size_t offset_of_previous_row = 0;
        /// The number of the next rows to read one by one before the next call of `read`, see `rowsToReadOneByOne`.
        size_t rows_to_read_one_by_one = 0;
    };

    DelimitedTextBatchReader(
        const Settings & settings_,
        std::unique_ptr<FieldReader> field_reader_,
        const DataTypes & data_types_,
        const Serializations & serializations_,
        const ColumnMapping & column_mapping_,
        const VectorWithMemoryTracking<ColumnSettings> & column_settings_);

    /// Whether the buffer has enough rows after its position for the batches to pay for the creation of a reader:
    /// a batch never has the last row of the buffer, so two rows in batches need three line feeds.
    /// Reads the next data into the buffer if all its data is read.
    [[nodiscard]] static bool hasRowsForBatches(ReadBuffer & in);

    /** Reads up to `max_rows` rows from the buffer, starting from its position, which is at the start of a row.
      * The sum of `byteSizeAt` of the appended values is less than `max_bytes`.
      * Appends the same number of values to every column, moves the position to the row after the last one read
      * and records the values that were replaced with defaults in `missing_values`, if it is not nullptr.
      *
      * Reads nothing if the next row is not entirely in the buffer or cannot be read in a batch.
      */
    Result read(ReadBuffer & in, MutableColumns & columns, size_t max_rows, size_t max_bytes, BlockMissingValues * missing_values);

private:
    enum class Kind : UInt8
    {
        /// Every field is read by `FieldReader`.
        Generic,
        Int8,
        Int16,
        Int32,
        Int64,
        UInt8,
        UInt16,
        UInt32,
        UInt64,
        Date,
        DateTime,
        String,
    };

    struct FileColumn
    {
        /// The index of the column in the header, if the field is needed.
        std::optional<size_t> column_index;
        Kind kind = Kind::Generic;
        /// The time zone of `Kind::Date` and `Kind::DateTime`.
        const DateLUTImpl * time_zone = nullptr;
        /// The loop for the type fills the nested column of a `Nullable` column and its map of NULLs.
        bool is_nullable = false;
        /// An empty field is replaced with the default value, and the value is marked as missing.
        bool empty_is_default = false;
        /// An empty field is neither a value for the loop of the type nor replaced with the default value.
        bool empty_is_special = false;
        /// A field that is the representation of NULL is not a value.
        bool check_null = false;
        /// A field that is the representation of NULL is marked as missing: the column is not `Nullable`.
        bool null_is_missing = false;
    };

    /// The fields of one column of the file in the batch.
    struct Fields;

    /// Fills a column of numbers from the fields `[from, to)` of the batch: `parse` converts a field if it is obviously a value.
    /// Returns the row of the first field that is neither such a value, nor empty or NULL to be replaced, or `to`.
    template <typename T, typename Parse>
    size_t readValues(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to, Parse && parse);

    template <typename T>
    size_t readIntegers(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to);
    size_t readDates(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to);
    size_t readDateTimes(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to);
    size_t readStrings(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to);

    size_t readColumn(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t rows);
    [[nodiscard]] static bool isColumnForKind(const IColumn & column, const FileColumn & file_column);
    size_t checkSkippedColumn(const Fields & fields, size_t rows);
    bool readGeneric(IColumn & column, const FileColumn & file_column, const char * begin, const char * end, size_t row);

    [[nodiscard]] bool isNull(const char * begin, const char * end) const;
    ReadBuffer & getFieldBuffer(const char * pos);
    void addMissing(const FileColumn & file_column, size_t row);
    /// Returns `next_rows` and doubles it, up to a limit.
    [[nodiscard]] static size_t rowsToReadOneByOne(size_t & next_rows);

    const Settings settings;
    const std::unique_ptr<FieldReader> field_reader;
    const DataTypes & data_types;
    const Serializations & serializations;
    const VectorWithMemoryTracking<size_t> not_presented_columns;

    VectorWithMemoryTracking<FileColumn> file_columns;
    /// The column of the last block, for every column of the file, that was checked to be the one that `Kind` expects.
    VectorWithMemoryTracking<const IColumn *> checked_columns;
    /// The number of rows in a batch.
    size_t batch_rows = 0;
    /// An upper bound of the sum of `byteSizeAt` of the values of a row, in addition to the size of its text.
    /// Empty if there is no bound.
    std::optional<size_t> row_bytes_overhead;

    DelimitedTextFieldIndex index;

    /// The text of the batch and the rest of the buffer after it, for `FieldReader`.
    std::optional<ReadBuffer> field_buffer;
    const char * batch_begin = nullptr;
    const char * buffer_end = nullptr;

    /// The reader of a field has thrown an exception in the current batch: the batch ends before the row of that field.
    bool field_reader_threw = false;

    /// The values replaced with defaults in the current batch: the index of the column in the header and the row of the batch.
    PODArray<std::pair<UInt32, UInt32>> missing;
    bool collect_missing = false;

    /// After a batch that ended before the requested number of rows because of the text, the next batch is tried
    /// only after this number of rows, to bound the work lost on the index and on the fields that are converted
    /// before a batch ends, if most of the batches end like that. The caller counts the rows.
    /// It is doubled every time, and it is one again after a batch that was worth trying, see `read`.
    size_t next_rows_to_read_one_by_one = 1;

    /// The same after a batch that ended at an exception of the reader of a field: the row is read again by the reader
    /// of rows, which throws the exception once more. It is one again when the batches have read enough fields between
    /// two such exceptions to pay for one, so that frequent exceptions are thrown once, and rare ones do not stop the batches.
    size_t next_rows_to_read_one_by_one_after_exception = 1;
    size_t fields_since_exception = 0;

    /// The number of rows of the next batch, at most `batch_rows`. After a batch that ended at a value that could
    /// not be converted, it is the number of rows that the batch has read, and every batch that did not end like
    /// that doubles it. So, if such values are frequent, the index is not built, and the columns before such a value
    /// are not converted, for many more rows than a batch reads.
    size_t next_batch_rows = 0;
};

}

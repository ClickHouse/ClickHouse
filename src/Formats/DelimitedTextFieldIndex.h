#pragma once

#include <Common/PODArray.h>
#include <base/types.h>


namespace DB
{

/** The boundaries of the fields of a batch of rows of a delimited text format (TSV, CSV).
  *
  * The usual way to read such a format is to parse one field after another: the reader of every field looks
  * for the end of its value while it converts it, and the position in the text is passed from one reader to the next.
  * The index is built instead in a single pass over the text, 64 bytes at a time, without looking at the types:
  * it finds the delimiters, and the values can be then converted one column after another, by a loop specialized
  * for the type of the column, over fields with known boundaries.
  *
  * The index contains only complete rows with the expected number of fields. Everything that does not look like
  * such a row - a row with another number of fields, a quote in the middle of an unquoted CSV field and so on -
  * ends the batch, and it is up to the caller to read the next row in the usual way.
  */
class DelimitedTextFieldIndex
{
public:
    /// The text is scanned in blocks of this size, and a block is never read partially,
    /// so the last `BLOCK_SIZE - 1` bytes of the text can remain unscanned.
    static constexpr size_t BLOCK_SIZE = 64;

    /** Finds the fields of up to `max_rows` rows of `fields_per_row` fields in [begin, end) of the TSV format.
      * The fields are separated by tabs and the rows are terminated by line feeds. If `escaped`, a backslash
      * escapes the next character, so an escaped tab or line feed is not a delimiter. Returns the number of rows.
      */
    size_t buildTSV(const char * begin, const char * end, size_t fields_per_row, size_t max_rows, bool escaped);

    /** Finds the fields of up to `max_rows` rows of `fields_per_row` fields in [begin, end) of the CSV format.
      * The fields are separated by `delimiter`, the rows are terminated by `\n` or `\r\n`, and a field can be
      * enclosed in double quotes, with a double quote inside written as two. Returns the number of rows.
      *
      * A row can have an extra delimiter after the last field. Then all the rows of the batch have it,
      * and `getFieldsPerRow` is `fields_per_row + 1`: the extra, empty, field is the last one.
      */
    size_t buildCSV(const char * begin, const char * end, size_t fields_per_row, size_t max_rows, char delimiter);

    [[nodiscard]] size_t getRows() const { return rows; }

    /// The number of fields of a row in the index.
    [[nodiscard]] size_t getFieldsPerRow() const { return stride; }

    /// For every field, the offset from `begin` of the first byte after it: `getRows() * getFieldsPerRow()` values, row by row.
    /// A field begins one byte after the end of the previous field of the row, and the first field at the start of the row.
    [[nodiscard]] const UInt32 * getFieldEnds() const { return field_ends.data(); }

    /// The offset from `begin` of the first byte of every row, and of the first byte after the last row: `getRows() + 1` values.
    [[nodiscard]] const UInt32 * getRowStarts() const { return row_starts.data(); }

    /// Non-zero for a field with an escape sequence: a backslash in TSV, a doubled quote in CSV.
    [[nodiscard]] const UInt8 * getFieldFlags() const { return field_flags.data(); }

    /// Whether any field of the rows in the index has a flag.
    [[nodiscard]] bool hasFlags() const { return has_flags; }

private:
    template <typename Scanner>
    size_t build(Scanner & scanner, const char * begin, const char * end, size_t fields_per_row, size_t max_rows);

    void prepare(size_t max_fields);

    PODArray<UInt32> field_ends;
    PODArray<UInt32> row_starts;
    PODArray<UInt8> field_flags;

    /// For every line feed that ends a row, the number of the field it ends.
    PODArray<UInt32> row_end_fields;
    /// The fields whose flags are set, to clear them before the next batch.
    PODArray<UInt32> flagged_fields;

    size_t rows = 0;
    size_t stride = 0;
    bool has_flags = false;
};

}

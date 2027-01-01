#pragma once

#include <Common/PODArray.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/BlockNameMap.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Formats/FormatSettings.h>

#include <optional>

namespace DB
{

/// The character set of `character_set_client` in a dump, if the byte `\` can be the second byte of one of its two-byte characters.
enum class MySQLDumpCharset : uint8_t
{
    Other,
    SJIS, /// sjis, cp932
    Big5,
    GBK, /// gbk, gb18030
};

/// The session variables that decide how MySQL reads a quoted string of a dump. Empty if a `SET` statement makes it unknown.
struct MySQLDumpSessionState
{
    std::optional<MySQLDumpCharset> charset = MySQLDumpCharset::Other; /// `character_set_client`
    std::optional<bool> backslash_escapes = true; /// No `NO_BACKSLASH_ESCAPES` in `sql_mode`.

    [[nodiscard]] MySQLDumpCharset charsetOrOther() const { return charset.value_or(MySQLDumpCharset::Other); }
};

struct MySQLDumpSession
{
    MySQLDumpSessionState state;
    /// User variables that hold such a value, e.g. `SET @saved_cs_client = @@character_set_client` before `CREATE TABLE`.
    UnorderedMapWithMemoryTracking<String, MySQLDumpSessionState> variables;
    /// The dump creates a stored program that names a user variable, so each `INSERT` can change it, e.g. by a trigger.
    bool has_program_with_variables = false;
    /// Of the last `DELIMITER` command of the `mysql` client, e.g. `;;`. Empty for `;`.
    String delimiter;
};

class MySQLDumpRowInputFormat final : public IRowInputFormat
{
public:
    MySQLDumpRowInputFormat(ReadBuffer & in_, SharedHeader header_, Params params_, const FormatSettings & format_settings_);

    String getName() const override { return "MySQLDumpRowInputFormat"; }
    void readPrefix() override;

private:
    bool readRow(MutableColumns & columns, RowReadExtension &) override;
    bool readField(IColumn & column, size_t column_idx);
    void readQuotedString(IColumn & column, size_t fixed_string_size);
    void skipField();

    bool supportsCountRows() const override { return true; }
    size_t countRows(size_t max_block_size) override;

    String table_name;
    DataTypes types;
    BlockNameMap column_indexes_by_names;
    VectorWithMemoryTracking<bool> is_bit_column;
    /// 0 for a String column, N for a FixedString(N) column, under any Nullable / LowCardinality wrapper; empty otherwise.
    VectorWithMemoryTracking<std::optional<size_t>> string_column_sizes;
    PaddedPODArray<UInt8> quoted_value;
    MySQLDumpSession session;
    const FormatSettings format_settings;
};

class MySQLDumpSchemaReader final : public IRowSchemaReader
{
public:
    MySQLDumpSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings);

private:
    NamesAndTypesList readSchema() override;
    std::optional<DataTypes> readRowAndGetDataTypes() override;
    void transformTypesIfNeeded(DataTypePtr & type, DataTypePtr & new_type) override;

    String table_name;
    MySQLDumpSession session;
};

}

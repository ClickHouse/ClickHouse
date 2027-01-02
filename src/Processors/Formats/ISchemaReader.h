#pragma once

#include <span>
#include <Core/NamesAndTypes.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBuffer.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

enum class NumericValueIntoIPv4Column
{
    /// The format does not accept a numeric value for an `IPv4` destination column.
    None,
    /// The format accepts only a value whose inferred type is `Int32` for an `IPv4` destination column.
    Int32Only,
    /// The format accepts only a value whose inferred type is an unsigned integer up to `UInt64` for an
    /// `IPv4` destination column (the formats that `castColumn` a typed source column: `CAST` into `IPv4`
    /// is implemented only from `UInt8` / `UInt16` / `UInt32` / `UInt64`).
    UnsignedIntegerOnly,
    /// The format accepts a numeric value of any type for an `IPv4` destination column.
    AnyNumeric,
};

enum class BoolValueIntoNumericColumn
{
    /// The format accepts a boolean value for every numeric destination type.
    AllNumeric,
    /// The format accepts a boolean value only for integer-backed destination types.
    IntegerBacked,
    /// The format does not accept a boolean value for numeric destination types.
    None,
};

namespace ErrorCodes
{
    extern const int TYPE_MISMATCH;
    extern const int INCORRECT_DATA;
}

class ColumnMapper;
using ColumnMapperPtr = std::shared_ptr<ColumnMapper>;

/// Base class for schema inference for the data in some specific format.
/// It reads some data from read buffer and tries to determine the schema
/// from read data.
class ISchemaReader
{
public:
    explicit ISchemaReader(ReadBuffer & in_) : in(in_) {}

    virtual NamesAndTypesList readSchema() = 0;

    /// Some formats like Parquet contains number of rows in metadata
    /// and we can read it once during schema inference and reuse it later for fast count;
    virtual std::optional<size_t> readNumberOrRows() { return std::nullopt; }

    /// True if order of columns is important in format.
    /// Exceptions: JSON, TSKV.
    [[nodiscard]] virtual bool hasStrictOrderOfColumns() const { return true; }

    /// True if the column types are declared in the data itself (e.g. the second header row of the
    /// -WithNamesAndTypes formats) and are validated by the parser against the destination types
    /// exactly, rather than inferred from the data values (and therefore widened). A caller that
    /// compares an inferred schema against an expected one can use this to know when an exact type
    /// comparison mirrors the parser and a loose (supertype-based) one would be wrong.
    [[nodiscard]] virtual bool hasExactTypesFromData() const { return false; }

    /// True if, in addition to `hasExactTypesFromData`, the parser validates the declared types by their
    /// names rather than by type equality: the -WithNamesAndTypes formats compare the declared type name
    /// against `getName` of the destination type, so e.g. a declared `Bool` is rejected for a `UInt8`
    /// column even though both types compare equal (`Bool` is a customized `UInt8`). The metadata-based
    /// `JSON*` formats compare types with `equals` instead and keep the default.
    [[nodiscard]] virtual bool validatesDeclaredTypesByName() const { return false; }

    /// The type names exactly as declared in the data by the last `readSchema` call, before they are
    /// parsed and canonicalized by `DataTypeFactory` (a declared `Boolean` becomes `Bool`). Meaningful
    /// only when `validatesDeclaredTypesByName` is true: the parser compares this original text with
    /// `getName` of the destination type. Keyed by the column name, because the schema returned by
    /// `readSchemaFromFormat` drops the columns with empty names and may reorder the rest, so a
    /// position in the types row does not identify an inferred column. A name declared more than once
    /// is left out. Empty if unknown.
    [[nodiscard]] virtual UnorderedMapWithMemoryTracking<String, String> getDeclaredTypeNames() const { return {}; }

    /// True when the schema returned by `readSchema` describes the structure the parser actually reads
    /// and validates. It is false for the metadata-based `JSON*` formats (`JSON`, `JSONCompact`,
    /// `JSONColumnsWithMetadata`) when `input_format_json_validate_types_from_metadata` = 0: schema
    /// inference reads the types declared in the `meta` section, but the parser then ignores those
    /// types entirely and reads the data by value (and, for `JSONCompact`, positionally). The inferred
    /// schema therefore does not correspond to what is parsed. It is also false for `SQLite`, whose parser
    /// selects the expected columns by name and reads every value as text, ignoring the declared column
    /// order and types, and for `Freeform`, whose parser maps fields by name or by position depending
    /// on whether the data names them, and for `PCAP`, whose schema is the fixed list of all the columns
    /// it can produce, of which the parser reads only the requested ones. In these cases a caller comparing an inferred schema
    /// against an expected one must not draw any conclusion from it.
    [[nodiscard]] virtual bool schemaDescribesParsedData() const { return true; }

    /// True if the format legally accepts a number of columns that differs from the destination: missing
    /// trailing columns are filled with defaults and/or extra columns are skipped, so the number of columns
    /// present in the data is not by itself a reliable structure-mismatch signal. It is always true for the
    /// columnar `JSONCompactColumns` format and setting-gated for `CSV` / `TSV` / `CustomSeparated` /
    /// `JSONCompactEachRow` (their `*_allow_variable_number_of_columns` settings), and always true for
    /// `XLSX` / `XLS`, whose parser reads the requested cells of each row. It is also consulted by
    /// `IRowSchemaReader::readSchema` to decide whether rows with a varying number of values are allowed.
    [[nodiscard]] virtual bool allowVariableNumberOfColumns() const { return false; }

    /// True when the parser accepts fewer input columns than the destination, filling the missing
    /// trailing columns with defaults. Most formats that allow a variable number of columns also
    /// accept extra columns; `JSONCompactColumns` is the notable exception.
    [[nodiscard]] virtual bool allowsFewerColumnsThanExpected() const { return allowVariableNumberOfColumns(); }

    /// True if the parser of the format reads typed JSON value tokens (a bare number, `true` / `false`,
    /// an array, an object) and consults the `input_format_json_read_*_as_strings` settings to decide
    /// whether such a token may be read into a `String` column. It is false for the flat-text formats
    /// (`TSV`, `CSV`, `TSKV`, ...), which read every field verbatim into a `String` column regardless of
    /// those settings, and for the `-Strings` JSON variants, whose values are all strings rather than
    /// typed tokens (see `readsStringValuesAsWholeText` below). The formats with a configurable
    /// escaping rule (`CustomSeparated`, `Regexp`, `Template`) read every field through
    /// `deserializeFieldByEscapingRule`, so this is true for them when the configured rule is `JSON`
    /// (for `Template`, whose rule is chosen per placeholder, only when every placeholder uses it).
    /// A caller that compares an inferred schema against an expected one can use this to
    /// know when an inferred non-`String` type going into a `String` destination follows the JSON
    /// settings and when it is unconditionally accepted.
    [[nodiscard]] virtual bool readsTypedJSONValueTokens() const { return false; }

    /// True if every value in the format is a string whose content the parser re-parses with the
    /// whole-text deserializer of the destination type (the `-Strings` JSON variants,
    /// `JSONStringsEachRow` / `JSONCompactStringsEachRow` / ...). There the destination type sees the
    /// unquoted content of the string, so, for example, a quoted `"1"` is accepted into a `Bool`
    /// column, while the typed-token JSON formats reject any string token there and the flat-text
    /// formats hand the `Bool` deserializer the raw (still quoted) field. A caller that compares an
    /// inferred schema against an expected one can use this to know when an inferred `String` says
    /// nothing about the parsability of its content into the destination type.
    [[nodiscard]] virtual bool readsStringValuesAsWholeText() const { return false; }

    /// True when the parser reads a quoted string literal given for a top-level `Array` / `Tuple` /
    /// `Map` column with the whole-text deserializer of the column type, as `Values` does
    /// (`('[1,2]')` is a valid value for an `Array(UInt8)` column there). A caller that compares an
    /// inferred schema against an expected one can use this to know when an inferred `String` may
    /// still be valid for a nested destination.
    [[nodiscard]] virtual bool readsQuotedStringsIntoNestedColumnsAsWholeText() const { return false; }

    /// True when, with `input_format_import_nested_json` enabled, the parser maps a top-level object
    /// field (`{"n": {...}}`) onto the dotted columns of a `Nested` destination (`n.i`, ...). Only the
    /// `JSONEachRowRowInputFormat` family registers such `Nested` prefixes; the other by-name parsers
    /// (`Form`, `TSKV`, the formats with a configurable escaping rule, ...) look field names up exactly
    /// regardless of that setting. A caller comparing an inferred schema against an expected one uses
    /// this to know when that mapping, which schema inference cannot represent, can apply.
    [[nodiscard]] virtual bool importsNestedJSONObjects() const { return false; }

    /// True if the parser reads the raw representation of a field of any type verbatim into a `String`
    /// destination column, as the flat-text formats (`TSV`, `CSV`, ...) do. It is false for formats
    /// that store typed values and reject a non-string value for a `String` column (`BSONEachRow`,
    /// `MsgPack`). It is not consulted for the typed-token JSON formats, which govern this per token
    /// type via the `input_format_json_read_*_as_strings` settings (see `readsTypedJSONValueTokens`
    /// above). A caller that compares an inferred schema against an expected one can use this to know
    /// when an inferred non-`String` type going into a `String` destination is a genuine structure
    /// mismatch.
    [[nodiscard]] virtual bool readsAnyValueIntoStringColumn() const { return true; }

    /// True when the parser reads every field with the quoted-text deserializer
    /// (`ISerialization::deserializeTextQuoted`), as `MySQLDump` does: there the on-wire form of a value
    /// has to match what the destination type accepts, so an unquoted value — the only thing schema
    /// inference can have derived a numeric type from — is rejected by every destination whose
    /// quoted-text deserializer requires an opening quote: `String`, `FixedString`, `UUID`, `IPv4`,
    /// `IPv6`, `Date` / `Date32` and `Enum`. (The other numeric-adjacent destinations do accept a bare
    /// number there: `DateTime` / `DateTime64` read it as a Unix timestamp, and `Decimal` / `Time` /
    /// `Time64` read the number itself.) Note that this is about the form of the value and not about
    /// which types are read verbatim into a `String` column: a quoted value — from which inference
    /// derives a `String`, a date or a `UUID` — is accepted by a `String` destination just as in the
    /// other flat-text formats, so `readsAnyValueIntoStringColumn` stays true for such a format.
    /// Besides `MySQLDump`, this holds for the formats with a configurable escaping rule when that
    /// rule is `Quoted`: `CustomSeparated` / `Regexp` (`format_custom_escaping_rule` /
    /// `format_regexp_escaping_rule`), and `Template` when every placeholder uses it. A
    /// caller comparing an inferred schema against an expected one uses this to flag an inferred
    /// numeric type going into one of those destinations as a structure mismatch, and likewise an
    /// inferred `Array` / `Tuple` / `Map` / `Bool` — derived only from an unquoted bracket or word
    /// token — going into a `String` destination, whose quoted-text deserializer also requires an
    /// opening quote.
    [[nodiscard]] virtual bool readsQuotedTextValues() const { return false; }

    /// True when the parser maps the input's fields to destination columns by name rather than by
    /// position. Besides the inherently name-based formats (`JSONEachRow`, `TSKV`, `BSONEachRow`, ...,
    /// which also return `hasStrictOrderOfColumns() == false`), this holds for a `*WithNames*` format
    /// whose names header the parser is configured to use (`input_format_with_names_use_header`), for
    /// the formats that store named columns and read them by name into the destination: `Native`,
    /// `Avro`, the external-schema `Protobuf` / `CapnProto` families, the columnar `Parquet` / `Arrow` /
    /// `ORC`, and the named columnar JSON formats — and for `MySQLDump` when the dump provided column
    /// names (in a `CREATE` query or in the `INSERT` column list) and
    /// `input_format_mysql_dump_map_column_names` is enabled. Note that
    /// `FormatFactory::checkIfFormatSupportsSubsetOfColumns` is NOT a valid proxy for this property:
    /// `Npy` supports reading a subset of columns yet writes its single column positionally (while its
    /// schema reader always names that column `array`), and `RowBinaryWithNamesAndTypes` maps columns
    /// by name without advertising the subset capability. A caller comparing an inferred schema against
    /// an expected one uses this to match columns by name (tolerating a reordered header) instead of
    /// positionally.
    [[nodiscard]] virtual bool mapsColumnsByName() const { return false; }

    /// True when the parser resolves the input's field names against the destination columns through
    /// `CaseAwareBlockNameMap`, honoring `input_format_column_name_matching_mode` (`auto` by default:
    /// an exact-case match first, then a case-insensitive one). This is how the `JSONEachRow` family,
    /// `BSONEachRow`, the columnar JSON formats and the `*WithNames*` header mapping (through
    /// `ColumnMapping`) work. It is false for the by-name parsers that look names up exactly regardless
    /// of that setting — `TSKV` and `Form` (a plain `HashMap`), `Native` and `Avro`
    /// (`Block::getByName`), the external-schema and columnar formats. A caller comparing an inferred
    /// schema against an expected one uses this to resolve names the same way the parser does: treating
    /// a case-only difference as a match for an exact-lookup parser would suppress a mismatch the
    /// parser detects (an unknown-field error), and the reverse would invent one.
    [[nodiscard]] virtual bool honorsColumnNameMatchingMode() const { return false; }

    /// True when the parser matches input column names case-insensitively through a
    /// format-specific setting rather than `input_format_column_name_matching_mode`.
    [[nodiscard]] virtual bool usesCaseInsensitiveColumnMatching() const { return false; }

    /// Describes which bare numeric values the parser accepts into an `IPv4` destination column. Most
    /// formats require a (quoted) string for `IPv4` — the text / JSON deserializers reject a number —
    /// so they return `None`. The binary formats that store typed values read an integer straight into
    /// the `UInt32`-backed `IPv4` column: `MsgPack` via its `TypeIndex::IPv4` integer arm and `Avro` via
    /// the `TypeIndex::IPv4` arm of `insertNumber` (`AnyNumeric`), while `BSONEachRow` accepts only a
    /// BSON `Int32` there (`readAndInsertIPv4` rejects `Int64` and `Double`), which schema inference
    /// reports as `Int32` (`Int32Only`). The formats that cast a decoded source column to the requested
    /// destination type — the columnar `Parquet` / `Arrow` always, `Native` when
    /// `input_format_native_allow_types_conversion` is enabled — accept an unsigned integer column there
    /// (`UnsignedIntegerOnly`): `CAST` into `IPv4` is implemented only from `UInt8` / `UInt16` /
    /// `UInt32` / `UInt64`, and a signed or floating-point source column fails the cast. Their inferred
    /// type is the actual source column type, not a widened one, so it is checked exactly. `ORC` has no
    /// unsigned integers and reads an `int` column (inferred as `Int32`) through an explicit `Int32` ->
    /// `IPv4` path, while any other integer width goes through the same failing cast (`Int32Only`).
    /// `Values` accepts any number: a value the strict quoted-text path rejects is retried as an
    /// expression, and the literal is then converted to the destination type, while its inferred type is
    /// widened from the text and does not say anything about the literal's type (`AnyNumeric`). A caller
    /// comparing an inferred schema against an expected one uses this to avoid flagging an inferred
    /// numeric type going into an `IPv4` column as a structure mismatch for these formats.
    /// (`UUID` and `IPv6` still require binary data of the exact size in every format, so they stay a
    /// mismatch regardless of this capability.)
    [[nodiscard]] virtual NumericValueIntoIPv4Column readsNumericValueIntoIPv4Column() const { return NumericValueIntoIPv4Column::None; }

    /// True when the parser casts a decoded source `String` column to the requested destination
    /// type. For the columnar formats this means the schema reader cannot tell whether a source
    /// `String` column is a mismatch: individual values may cast cleanly into scalar or nested
    /// destinations, and another column may be the one that actually caused the parse error.
    [[nodiscard]] virtual bool castsStringSourceColumns() const { return false; }

    /// True when the parser may accept a numeric value other than the literal `0` / `1` into a `Bool`
    /// destination column. The formats that read numeric values by value into the `UInt8`-backed
    /// column — the binary formats that store typed values (`BSONEachRow`, `MsgPack`), `Avro`, and
    /// the formats that cast a decoded source column to the destination type (the columnar `Parquet` /
    /// `Arrow` / `ORC`, `Native` under `input_format_native_allow_types_conversion`) — accept e.g. `2`
    /// there, as does `Values`, whose expression fallback converts the literal to the destination type
    /// like `CAST` does. The flat-text row formats (`TSV`, `CSV`, `TSKV`, `CustomSeparated`, `Template`,
    /// `Regexp`, `Form`) instead hand the raw field to the `Bool` deserializers
    /// (`SerializationBool`), which accept only the configured `bool_true_representation` /
    /// `bool_false_representation` and the fixed literal forms (`1` / `0`, `true` / `false`, ...) — so
    /// they return false, and so does `MySQLDump`, whose `deserializeTextQuoted` accepts those forms and
    /// a quoted representation but no other number. The typed-token JSON formats are equally strict
    /// (`SerializationBool::deserializeTextJSON` accepts only `true` / `false` and `1` / `0`), but a
    /// caller already identifies them via `readsTypedJSONValueTokens`, so they keep the default. A
    /// caller comparing an inferred schema against an expected one uses this (together with the actual
    /// sampled values) to know when a numeric value is a genuine structure mismatch for a `Bool` column.
    [[nodiscard]] virtual bool readsNumericValueIntoBoolColumn() const { return true; }

    /// Describes whether the parser accepts a `Bool` value for a numeric (non-`Bool`) destination
    /// column. The flat-text row formats hand the raw field to the numeric deserializer
    /// of the destination type (`readText` / `readFloatText*`), which parses no word forms — so
    /// `TSV`, `CSV`, `TSKV` and `Form` return `None`, and so does `MySQLDump` (whose
    /// `deserializeTextQuoted` equally rejects the bare word) and `CustomSeparated` / `Regexp` /
    /// `Template` under every non-`JSON` escaping rule. The typed-token JSON parsers accept the value
    /// under `input_format_json_read_bools_as_numbers` — and always for the `UInt8` / `Int8` columns
    /// (`SerializationNumber<T>::deserializeTextJSON`) — so a caller identifies them via
    /// `readsTypedJSONValueTokens` and consults the setting itself; a `Template` with heterogeneous
    /// escaping rules may contain a `JSON` placeholder, so it conservatively returns `AllNumeric`. The formats
    /// that convert a decoded value to the destination type return `AllNumeric` too: `Values` retries a
    /// rejected field as an expression and converts the boolean literal like `CAST` does. `BSONEachRow`
    /// is more precise: it returns `IntegerBacked` because only the types handled by
    /// `readAndInsertInteger` accept a BSON boolean. A caller comparing an inferred schema against
    /// an expected one uses this to know when an inferred `Bool` is a genuine structure mismatch for
    /// a numeric destination column.
    [[nodiscard]] virtual BoolValueIntoNumericColumn readsBoolValueIntoNumericColumn() const { return BoolValueIntoNumericColumn::AllNumeric; }

    /// True when the format stores numeric values with their on-wire numeric kind and the parser does
    /// not convert them across the integer / floating-point family boundary. The text / JSON parsers
    /// re-parse a numeric token with the deserializer of the destination type, so any numeric token
    /// fits any numeric column there — but the binary formats that store typed values do not: a
    /// `BSONEachRow` `Double` is accepted only into a `Float*` column (`readAndInsertDouble`) and an
    /// integer only into integer-backed columns, and `MsgPack` floats likewise are accepted only into
    /// the `Float*` columns (`insertFloat32` / `insertFloat64`) while its integers are rejected for
    /// them. A caller comparing an inferred schema against an expected one uses this to know that an
    /// inferred floating-point type is a genuine structure mismatch for a non-floating-point
    /// destination (and vice versa) in such formats.
    [[nodiscard]] virtual bool storesTypedNumericValues() const { return false; }

    /// True when the schema reader reports a logical date / time type (`Date32`, `DateTime64`) for a
    /// value that the format physically stores as a plain integer, and the parser reads that integer
    /// into any integer-backed destination column as well. `Avro` infers an `int` annotated as `date`
    /// as `Date32` and a `long` annotated as `timestamp-millis` / `timestamp-micros` as `DateTime64`,
    /// while `AvroDeserializer` inserts the raw integer with `insertNumber` into a `UInt8`, `Int64`,
    /// `Float64`, `Decimal32`, `IPv4`, ... column. A caller comparing an inferred schema against an
    /// expected one uses this to know that such an inferred type is not a structure mismatch for
    /// those destinations, even though it shares no supertype with them. The same holds for `XLSX` /
    /// `XLS`, where a date-formatted cell is inferred as `Date32` / `DateTime64` but stores the serial
    /// number that `Excel::insertNotNullCell` writes into a numeric destination.
    [[nodiscard]] virtual bool readsLogicalDateTimeValuesAsNumbers() const { return false; }

    /// Together with `readsLogicalDateTimeValuesAsNumbers`: true when the parser accepts such a value
    /// in every integer and `Decimal` destination, including the wide ones (`UInt128`, `Int256`,
    /// `Decimal128`, `Decimal256`, ...). `Excel::insertNotNullCell` writes the serial number of a
    /// date-formatted cell into any `isIntegerOrDecimal` column, while `Avro` `insertNumber` supports
    /// only the native integers and `Decimal32` / `Decimal64`.
    [[nodiscard]] virtual bool readsLogicalDateTimeValuesIntoAnyIntegerOrDecimal() const { return false; }

    /// True when the parser skips input fields that are absent from the destination unconditionally,
    /// without consulting `input_format_skip_unknown_fields`. `Avro` recurses past a path with no
    /// matching column in `AvroDeserializer::createAction`, building a skip action for it, and the
    /// columnar formats (`Parquet`, `Arrow`, `ORC`) read only the requested columns and never touch
    /// the rest of the file. A caller comparing an inferred schema against an expected one uses this
    /// to know that a field present in the data but unknown to the destination is not a structure
    /// mismatch for such a format even when `input_format_skip_unknown_fields` = 0.
    [[nodiscard]] virtual bool alwaysSkipsUnknownFields() const { return false; }

    /// True when a parser that maps columns by name (see `mapsColumnsByName`) fills destination
    /// columns absent from the input with defaults. This holds for most by-name formats, but the
    /// columnar `Parquet`, `Arrow` and `ORC` readers throw `THERE_IS_NO_COLUMN` for a missing column
    /// unless `input_format_parquet_allow_missing_columns` / `input_format_arrow_allow_missing_columns` /
    /// `input_format_orc_allow_missing_columns` is enabled. A caller comparing an inferred schema
    /// against an expected one uses this to know that a destination column missing from the data is
    /// a structure mismatch for such a format.
    [[nodiscard]] virtual bool allowsMissingNamedColumns() const { return true; }

    /// True when `readSchema` read rows ahead to auto-detect a header (`*_detect_header`) and decided
    /// that the data has none. That lookahead reads up to a few rows regardless of
    /// `input_format_max_rows_to_read_for_schema_inference` and keeps their types, so a caller that
    /// needs inference to honor a strict row bound has to disable the detection: the first row is data
    /// then, exactly as the reader decided.
    [[nodiscard]] virtual bool readRowsAheadToDetectHeaderAndFoundNone() const { return false; }

    /// False when `readSchema` auto-detected a header (`*_detect_header`) differently from how the
    /// parser does it for a destination with the columns `expected_names`. The two use different rules:
    /// the reader takes the first row for names when the rows after it hold non-string values, while
    /// the parser takes it for names when its values and the destination names are a subset of one
    /// another (see `RowInputFormatWithNamesAndTypes::tryDetectHeader`). When the decisions differ, the
    /// inferred schema does not describe what the parser read, so a caller comparing it against the
    /// destination must not draw conclusions from it.
    [[nodiscard]] virtual bool headerDetectionAgreesWithParser(const Names & /*expected_names*/) const { return true; }

    /// True when the inferred schema is a metadata section of the input that the parser validates
    /// against the destination with `JSONUtils::validateMetadataByHeader`: a declared name is looked
    /// up exactly (regardless of `input_format_column_name_matching_mode`, which only applies to the
    /// data fields) and a name unknown to the destination is skipped rather than rejected. A caller
    /// comparing the inferred schema against an expected one uses this to compare the declared types
    /// by the same rules: a case-only difference in a declared name is not a type constraint on the
    /// column the data field is matched to.
    [[nodiscard]] virtual bool validatesSchemaAsMetadataByExactName() const { return false; }

    /// True if `readSchemaFromFormat` must apply the setting `schema_inference_hints` to the schema returned by `readSchema`.
    /// It is true for the formats that store the column types in the data and can read the data as other types, like `Parquet`:
    /// their schema readers return the stored types, and the data is converted to the hinted types, like with an explicit structure.
    /// It is false for the schema readers that apply the hints themselves while they infer the types, for the formats that require
    /// the types stored in the data (`-WithNamesAndTypes` formats, `JSON` with metadata), and for the formats whose schema is fixed
    /// by ClickHouse rather than stored in the data, like `ParquetMetadata`.
    [[nodiscard]] virtual bool needSchemaInferenceHintsApplied() const { return false; }

    [[nodiscard]] virtual bool needContext() const { return false; }
    virtual void setContext(const ContextPtr &) {}

    /// Infer the names `column_mapper` gives to the file's field ids, like `IInputFormat::setColumnMapper`.
    virtual void setColumnMapper(const ColumnMapperPtr & /*column_mapper*/) {}

    virtual void setMaxRowsAndBytesToRead(size_t, size_t) {}
    [[nodiscard]] virtual size_t getNumRowsRead() const { return 0; }
    [[nodiscard]] virtual size_t getNumBytesRead() const;

    virtual void transformTypesIfNeeded(DataTypePtr & type, DataTypePtr & new_type);
    virtual void transformTypesFromDifferentFilesIfNeeded(DataTypePtr & type, DataTypePtr & new_type) { transformTypesIfNeeded(type, new_type); }

    /// The schema reader that actually reads the data: a wrapper (such as the one that converts a
    /// `UTF-16` / `UTF-32` input with a BOM to `UTF-8`) returns the wrapped reader, so a caller can
    /// inspect its class.
    [[nodiscard]] virtual const ISchemaReader & getUnderlyingSchemaReader() const { return *this; }

    virtual ~ISchemaReader() = default;

protected:
    ReadBuffer & in;
};

using CommonDataTypeChecker = std::function<DataTypePtr(const DataTypePtr &, const DataTypePtr &)>;

class IIRowSchemaReader : public ISchemaReader
{
public:
    IIRowSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_, DataTypePtr default_type_ = nullptr);

    [[nodiscard]] bool needContext() const override { return !hints_str.empty(); }
    void setContext(const ContextPtr & context) override;

protected:
    void setMaxRowsAndBytesToRead(size_t max_rows, size_t max_bytes) override
    {
        max_rows_to_read = max_rows;
        max_bytes_to_read = max_bytes;
    }
    [[nodiscard]] size_t getNumRowsRead() const override { return rows_read; }

    virtual void transformFinalTypeIfNeeded(DataTypePtr &) {}

    size_t max_rows_to_read;
    size_t max_bytes_to_read;
    size_t rows_read = 0;
    DataTypePtr default_type;
    String hints_str;
    FormatSettings format_settings;
    UnorderedMapWithMemoryTracking<String, DataTypePtr> hints;
    String hints_parsing_error;
};

/// Base class for schema inference for formats that read data row by row.
/// It reads data row by row (up to max_rows_to_read), determines types of columns
/// for each row and compare them with types from the previous rows. If some column
/// contains values with different types in different rows, the default type
/// (from argument default_type_) will be used for this column or the exception
/// will be thrown (if default type is not set). If different columns have different
/// default types, you can provide them by default_types_ argument.
class IRowSchemaReader : public IIRowSchemaReader
{
public:
    IRowSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_);
    IRowSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_, DataTypePtr default_type_);
    IRowSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_, const DataTypes & default_types_);

    NamesAndTypesList readSchema() override;

protected:
    /// Read one row and determine types of columns in it.
    /// Return types in the same order in which the values were in the row.
    /// If it's impossible to determine the type for some column, return nullptr for it.
    /// Return std::nullopt if can't read more data.
    virtual std::optional<DataTypes> readRowAndGetDataTypes() = 0;

    void setColumnNames(std::span<const String> names) { column_names.assign(names.begin(), names.end()); }

    size_t field_index{};

private:
    [[nodiscard]] DataTypePtr getDefaultType(size_t column) const;
    void initColumnNames(const String & column_names_str);

    DataTypes default_types;
    Names column_names;
};

/// Base class for schema inference for formats that read data row by row and each
/// row contains column names and values (ex: JSONEachRow, TSKV).
/// Differ from IRowSchemaReader in that after reading a row we get
/// a map {column_name : type} and some columns may be missed in a single row
/// (in this case we will use types from the previous rows for missed columns).
class IRowWithNamesSchemaReader : public IIRowSchemaReader
{
public:
    IRowWithNamesSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_, DataTypePtr default_type_ = nullptr);
    NamesAndTypesList readSchema() override;
    [[nodiscard]] bool hasStrictOrderOfColumns() const override { return false; }

protected:
    /// Read one row and determine types of columns in it.
    /// Return list with names and types.
    /// If it's impossible to determine the type for some column, return nullptr for it.
    /// Set eof = true if can't read more data.
    virtual NamesAndTypesList readRowAndGetNamesAndDataTypes(bool & eof) = 0;

    /// Get special static types that have the same name/type for each row.
    /// For example, in JSONObjectEachRow format we have static column with
    /// type String and name from a settings for object keys.
    virtual NamesAndTypesList getStaticNamesAndTypes() { return {}; }
};

/// Base class for schema inference for formats that don't need any data to
/// determine the schema: formats with constant schema (ex: JSONAsString, LineAsString)
/// and formats that use external format schema (ex: Protobuf, CapnProto).
class IExternalSchemaReader
{
public:
    virtual NamesAndTypesList readSchema() = 0;

    virtual ~IExternalSchemaReader() = default;
};

template <class SchemaReader>
void chooseResultColumnType(
    SchemaReader & schema_reader,
    DataTypePtr & type,
    DataTypePtr & new_type,
    const DataTypePtr & default_type,
    const String & column_name,
    size_t row,
    const String & hints_parsing_error = "")
{
    if (!type)
    {
        type = new_type;
        return;
    }

    if (!new_type || type->equals(*new_type))
        return;

    schema_reader.transformTypesIfNeeded(type, new_type);
    if (type->equals(*new_type))
        return;

    /// If the new type and the previous type for this column are different,
    /// we will use default type if we have it or throw an exception.
    if (default_type)
        type = default_type;
    else
    {
        if (hints_parsing_error.empty())
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Automatically defined type {} for column '{}' in row {} differs from type defined by previous rows: {}. "
                "You can specify the type for this column using setting schema_inference_hints",
                new_type->getName(),
                column_name,
                row,
                type->getName());
        throw Exception(
            ErrorCodes::TYPE_MISMATCH,
            "Automatically defined type {} for column '{}' in row {} differs from type defined by previous rows: {}. "
            "Column types from setting schema_inference_hints couldn't be parsed because of error: {}",
            new_type->getName(),
            column_name,
            row,
            type->getName(),
            hints_parsing_error);
    }
}

template <class SchemaReader>
void chooseResultColumnTypes(
    SchemaReader & schema_reader,
    DataTypes & types,
    DataTypes & new_types,
    const DataTypePtr & default_type,
    std::span<const String> column_names,
    size_t row)
{
    if (types.size() != new_types.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Rows have different amount of values");

    if (types.size() != column_names.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "The number of column names {} differs from the number of types {}", column_names.size(), types.size());

    for (size_t i = 0; i != types.size(); ++i)
        chooseResultColumnType(schema_reader, types[i], new_types[i], default_type, column_names[i], row);
}

void checkFinalInferredType(
    DataTypePtr & type,
    const String & name,
    const FormatSettings & settings,
    const DataTypePtr & default_type,
    size_t rows_read,
    const String & hints_parsing_error);

Strings splitColumnNames(const String & column_names_str);

}

#pragma once
#include <DataTypes/IDataType.h>
#include <Columns/IColumn_fwd.h>

namespace DB
{

struct FormatSettings;

struct JSONExtractInsertSettings
{
    /// If true, when complex type like Array/Map has both valid and invalid elements,
    /// the default value will be inserted on invalid elements.
    /// For example, if we have [1, "hello", 2] and type Array(UInt32),
    /// we will insert [1, 0, 2] in the column. Used in all JSONExtract functions.
    bool insert_default_on_invalid_elements_in_complex_types = false;
    /// If false, JSON value will be inserted into column only if type of the value is
    /// the same as column type (no conversions like Integer -> String, Integer -> Float, etc).
    bool allow_type_conversion = true;
    /// If true, a string is parsed into a Date/DateTime/DateTime64 value only when schema inference would
    /// infer that type for the string on its own, with the same strictness (no saturation on overflow, no
    /// truncation of fractional seconds). Used in the existing-variants loop of Dynamic so that a string
    /// like `1` stays a String instead of entering an existing DateTime variant as a date in the current year.
    bool parse_date_time_strings_as_schema_inference = false;
    /// If false, a JSON null is rejected by Array, Tuple, Map and JSON types
    /// instead of being inserted as the default value with `null_as_default`.
    bool null_as_default_in_complex_types = true;
    /// If true, during insert into Dynamic column we first try to insert value into existing variants
    /// and only if failed we try to infer the new variant type.
    bool try_existing_variants_in_dynamic_first = true;
    /// If true, during constructing the JSON path dots in keys will be escaped.
    bool escape_dots_in_json_keys = false;
    /// If true, skip typed paths where type coercion fails instead of throwing error.
    /// Skipped fields are treated as missing and use default/null values.
    /// Only applies to JSON type columns with typed paths, not general JSON parsing.
    bool skip_invalid_typed_paths = false;
    /// Use partial match instead of full to skip paths using regular expressions specified
    /// in JSON data type using SKIP REGEXP.
    bool use_partial_match_to_skip_paths_by_regexp = true;
    /// If true, fractional JSON DOUBLE values (e.g. `3.14`) and STRING values that parse
    /// as non-integral floats (e.g. `"3.14"`) are not silently truncated to integer types.
    /// Used inside `VariantNode` so that `Variant(IntT, FloatT)` picks the float member
    /// for fractional values instead of silently dropping the fractional part.
    bool no_int_truncation_from_double = false;
    /// If true, `Bool` accepts only JSON booleans, not numbers or numeric strings.
    /// Used inside `VariantNode` so that `Variant(Bool, IntT)` keeps `2` as `IntT` instead of `true`.
    bool no_number_to_bool_conversion = false;
    /// If false, the caller ignores `error` when an insertion fails, so a node need not set it.
    bool build_error_messages = true;
};

/// The insert settings the `JSON` data type parses its text with.
JSONExtractInsertSettings getJSONTypeInsertSettings(const FormatSettings & format_settings);

template <typename JSONParser>
class JSONExtractTreeNode
{
public:
    JSONExtractTreeNode() = default;
    virtual ~JSONExtractTreeNode() = default;
    virtual bool insertResultToColumn(IColumn &, const typename JSONParser::Element &, const JSONExtractInsertSettings & insert_setting, const FormatSettings & format_settings, String & error) const = 0;
};

/// Build a tree for insertion JSON element into a column with provided data type.
template <typename JSONParser>
std::unique_ptr<JSONExtractTreeNode<JSONParser>> buildJSONExtractTree(const DataTypePtr & type, const char * source_for_exception_message);

/// Build the node the `JSON` type inserts the values of its dynamic paths and shared data with.
template <typename JSONParser>
std::unique_ptr<JSONExtractTreeNode<JSONParser>> buildJSONExtractTreeForDynamicPaths(const DataTypePtr & object_type);

/// Writes the element as JSON text, descending at most `max_depth` levels and writing `...` in place
/// of deeper values. `max_depth` == 0 does not bound the descent, leaving checkStackSize as the only
/// guard. Returns false if anything was elided.
template <typename JSONParser>
bool jsonElementToString(const typename JSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, size_t max_depth = 0);

/// `error` may be nullptr if the caller does not need the reason of a failure.
template <typename JSONParser, typename NumberType>
bool tryGetNumericValueFromJSONElement(NumberType & value, const typename JSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String * error);

}

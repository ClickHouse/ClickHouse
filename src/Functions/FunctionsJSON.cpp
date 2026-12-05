#include <type_traits>

#include <base/range.h>
#include <base/sanitizer_defs.h>

#include <Formats/JSONExtractTree.h>
#include <Formats/FormatFactory.h>

#include <Common/typeid_cast.h>
#include <Common/checkStackSize.h>
#include <Common/assert_cast.h>
#include <Common/StringUtils.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>

#include <Core/Settings.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnNullable.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeObject.h>

#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Common/JSONParsers/DummyJSONParser.h>
#include <Common/JSONParsers/SimdJSONParser.h>
#include <Common/JSONParsers/RapidJSONParser.h>
#include <Functions/FunctionHelpers.h>
#include <Common/FunctionDocumentation.h>

#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include "config.h"


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_simdjson;
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
    extern const SettingsBool json_extract_named_tuples_as_objects;
    extern const SettingsBool json_extract_use_cast_string_to_date_time_mode;
}

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int ILLEGAL_COLUMN;
extern const int BAD_ARGUMENTS;
extern const int CANNOT_COMPILE_REGEXP;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

template <typename T>
concept HasIndexOperator = requires (T t)
{
    t[0];
};

template <typename T>
concept Reservable = requires (T t)
{
    t.reserve(0);
};

template <typename T>
concept ParsableInPlace = requires (T t, typename T::Element & element)
{
    t.parse(std::string_view{}, size_t{0}, element);
};

template <typename T>
concept Preparable = requires (T t)
{
    t.prepare(
        std::declval<const char *>(),
        std::declval<const ColumnsWithTypeAndName&>(),
        std::declval<const DataTypePtr&>()
    );
};

/// Functions to parse JSONs and extract values from it.
/// The first argument of all these functions gets a JSON,
/// after that there are any number of arguments specifying path to a desired part from the JSON's root.
/// For example,
/// select JSONExtractInt('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 1) = -100

class FunctionJSONHelpers
{
public:
    template <typename Name, template <typename> typename Impl, typename JSONParser, bool case_insensitive = false>
    class Executor
    {
    public:
        static ColumnPtr run(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count,
                            const FormatSettings & format_settings)
        {
            if (arguments.empty())
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} requires at least one argument", String(Name::name));

            const auto & first_column = arguments[0];
            bool is_object_input = isObject(first_column.type);

            if (!isString(first_column.type) && !is_object_input)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "The first argument of function {} should be a string containing JSON or a JSON object, illegal type: "
                                "{}", String(Name::name), first_column.type->getName());

            /// For JSON/Object type input, the value at a string path is read directly as a subcolumn,
            /// which is what the value-extracting functions need and is much cheaper than going through
            /// the document. Non-constant string keys are handled the same way, per group of rows with
            /// equal keys.
            /// Every other call shape serializes each row back to JSON text and is handled by the string
            /// implementation below, so that a `JSON` column always gives the same answer as the
            /// equivalent JSON string. This covers the root form without any path key, which has no
            /// subcolumn to read, the functions that navigate the document rather than read one value out
            /// of it, the paths that a subcolumn name cannot express - integer indices, the result types
            /// that the stored value cannot be cast to with `accurateCastOrNull` (such as `Array` and `Map`),
            /// and the paths that descend into a typed path that the subcolumn lookup cannot see into
            /// (`runForObjectColumn` returns `nullptr` for them).
            if (is_object_input)
            {
                const size_t num_path_arguments = Impl<JSONParser>::getNumberOfIndexArguments(arguments);
                const bool use_subcolumns = supportsObjectSubcolumnExtraction() && num_path_arguments != 0
                    && canCastObjectSubcolumnTo(result_type) && arePathArgumentsStrings(arguments, num_path_arguments);
                if (use_subcolumns)
                {
                    ColumnPtr result = arePathArgumentsConstantStrings(arguments, num_path_arguments, input_rows_count)
                        ? runForObjectColumn<Name, Impl, case_insensitive>(arguments, result_type, input_rows_count, format_settings)
                        : runForObjectColumnWithNonConstKeys(arguments, result_type, input_rows_count, format_settings, num_path_arguments);
                    if (result)
                        return result;
                }

                return runForObjectColumnThroughJSONText(arguments, result_type, input_rows_count, format_settings);
            }

            return runForString(arguments, result_type, input_rows_count, format_settings);
        }

    private:
        /// Serializes every row of a `JSON` column back to JSON text and handles it with the string implementation.
        static ColumnPtr runForObjectColumnThroughJSONText(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            const FormatSettings & format_settings)
        {
            ColumnsWithTypeAndName json_arguments = arguments;
            json_arguments[0].column = serializeObjectColumnToJSONText(arguments[0], input_rows_count, format_settings);
            json_arguments[0].type = std::make_shared<DataTypeString>();
            return runForString(json_arguments, result_type, input_rows_count, format_settings);
        }

        /// String input: parse JSON and extract values.
        static ColumnPtr runForString(
            const ColumnsWithTypeAndName & json_arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            const FormatSettings & format_settings)
        {
            MutableColumnPtr to{result_type->createColumn()};
            to->reserve(input_rows_count);

            const ColumnPtr & arg_json = json_arguments[0].column;
            const auto * col_json_const = typeid_cast<const ColumnConst *>(arg_json.get());
            const auto * col_json_string
                = typeid_cast<const ColumnString *>(col_json_const ? col_json_const->getDataColumnPtr().get() : arg_json.get());

            if (!col_json_string)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {}", arg_json->getName());

            const ColumnString::Chars & chars = col_json_string->getChars();
            const ColumnString::Offsets & offsets = col_json_string->getOffsets();

            size_t num_index_arguments = Impl<JSONParser>::getNumberOfIndexArguments(json_arguments);
            VectorWithMemoryTracking<Move> moves = prepareMoves(Name::name, json_arguments, 1, num_index_arguments);

            /// Preallocate memory in parser if necessary.
            JSONParser parser;
            if constexpr (Reservable<JSONParser>)
            {
                size_t max_size = calculateMaxSize(offsets);
                if (max_size)
                    parser.reserve(max_size);
            }

            Impl<JSONParser> impl;

            /// prepare() does Impl-specific preparation before handling each row.
            if constexpr (Preparable<Impl<JSONParser>>)
                impl.prepare(Name::name, json_arguments, result_type);

            using Element = typename JSONParser::Element;

            Element document;
            bool document_ok = false;
            if (col_json_const)
            {
                std::string_view json{reinterpret_cast<const char *>(chars.data()), offsets[0]};
                document_ok = parser.parse(json, document);
            }

            String error;
            const bool trivial_default = result_type->isDefaultInsertTrivial();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                if (!col_json_const)
                {
                    std::string_view json{reinterpret_cast<const char *>(&chars[offsets[static_cast<ssize_t>(i) - 1]]), offsets[i] - offsets[static_cast<ssize_t>(i) - 1]};
                    /// The bytes of the next rows serve as padding, so only the last rows are copied.
                    if constexpr (ParsableInPlace<JSONParser>)
                        document_ok = parser.parse(json, chars.size() - offsets[i], document);
                    else
                        document_ok = parser.parse(json, document);
                }

                bool added_to_column = false;
                if (document_ok)
                {
                    /// Perform moves.
                    Element element;
                    std::string_view last_key;
                    bool moves_ok = performMoves<JSONParser, case_insensitive>(json_arguments, i, document, moves, element, last_key);

                    if (moves_ok)
                        added_to_column = impl.insertResultToColumn(*to, element, last_key, format_settings, error);
                }

                /// We add the default of the result type if something goes wrong, we don't throw exceptions in these JSON functions.
                if (!added_to_column)
                {
                    if (trivial_default)
                        to->insertDefault();
                    else
                        result_type->insertDefaultInto(*to);
                }
            }
            return to;
        }

        /// The `JSON`-object fast path reads the value stored at the requested path as a subcolumn and
        /// casts it to the function's result type. That is what the value-extracting functions need, and
        /// only they: the remaining ones have to look at the document structure, and a cast of the stored
        /// value to their result type is either silently wrong or impossible.
        /// `JSONLength` and `JSONType` would return the type's default (`0` and `Null`) for a value that
        /// is a real object or array, and the structural extractors return an `Array(...)`, which
        /// `accurateCastOrNull` rejects outright with `ILLEGAL_TYPE_OF_ARGUMENT`.
        /// Those functions go through the JSON text of the row instead.
        static constexpr bool supportsObjectSubcolumnExtraction()
        {
            constexpr std::string_view name = Name::name;
            return name == "JSONHas"
                || name == "JSONExtract" || name == "JSONExtractCaseInsensitive"
                || name == "JSONExtractInt" || name == "JSONExtractIntCaseInsensitive"
                || name == "JSONExtractUInt" || name == "JSONExtractUIntCaseInsensitive"
                || name == "JSONExtractFloat" || name == "JSONExtractFloatCaseInsensitive"
                || name == "JSONExtractBool" || name == "JSONExtractBoolCaseInsensitive"
                || name == "JSONExtractString" || name == "JSONExtractStringCaseInsensitive"
                || name == "JSONExtractRaw" || name == "JSONExtractRawCaseInsensitive";
        }

        /// A subcolumn of a `JSON` column is named by a dotted path of literal keys, so it can only be
        /// used when every path argument is a constant string. The accepted shapes mirror the ones
        /// `runForObjectColumn` reads: a `ColumnConst`, or, during constant folding of a scalar query, a
        /// single-row column that is effectively constant but not wrapped in `ColumnConst`.
        static bool arePathArgumentsConstantStrings(
            const ColumnsWithTypeAndName & arguments, size_t num_path_arguments, size_t input_rows_count)
        {
            for (size_t i = 1; i <= num_path_arguments; ++i)
            {
                const auto & argument = arguments[i];
                if (!isString(argument.type) || !argument.column)
                    return false;
                if (typeid_cast<const ColumnConst *>(argument.column.get()))
                    continue;
                if (input_rows_count > 1 || argument.column->empty())
                    return false;
            }
            return true;
        }

        /// The subcolumn route casts the stored value to the result type with `accurateCastOrNull`, which
        /// wraps the target in `Nullable` and so rejects the types that cannot be inside `Nullable`, such as
        /// `Array` and `Map`. A `Tuple` is not produced this way either, whatever its elements are: the stored
        /// value is an object, which cannot be cast to a `Tuple`, so the cast would silently give the default.
        /// Those results are produced by the parser instead.
        static bool canCastObjectSubcolumnTo(const DataTypePtr & type)
        {
            const DataTypePtr nested = removeNullable(removeLowCardinality(type));
            return !isTuple(nested) && nested->canBeInsideNullable();
        }

        /// Casts the value stored at a path to the result type of the function, giving the default of the
        /// result type where the value is absent or cannot be converted - the same as for a JSON string.
        /// `accurateCastOrNull` cannot produce a `LowCardinality` type, so the cast is done to its dictionary
        /// type and the result is converted afterwards. And the default of a type such as `Enum` is not the
        /// zero that `removeNullable` would expose (it may be not a value of the `Enum` at all), so it is
        /// inserted explicitly.
        static ColumnPtr castObjectSubcolumnTo(const ColumnPtr & column, const DataTypePtr & type, const DataTypePtr & result_type)
        {
            const DataTypePtr target = removeLowCardinality(result_type);
            ColumnPtr casted = castColumnAccurateOrNull({column, type, ""}, target);

            if (!target->isNullable())
            {
                casted = casted->convertToFullColumnIfConst();
                const auto * nullable = typeid_cast<const ColumnNullable *>(casted.get());
                if (nullable && !target->isDefaultInsertTrivial())
                {
                    const auto & null_map = nullable->getNullMapData();
                    const IColumn & nested = nullable->getNestedColumn();
                    auto with_defaults = target->createColumn();
                    with_defaults->reserve(null_map.size());
                    for (size_t i = 0; i < null_map.size(); ++i)
                    {
                        if (null_map[i])
                            target->insertDefaultInto(*with_defaults);
                        else
                            with_defaults->insertFrom(nested, i);
                    }
                    casted = std::move(with_defaults);
                }
                else
                    casted = removeNullable(casted);
            }

            if (!target->equals(*result_type))
                casted = castColumn({casted, target, ""}, result_type);
            return casted;
        }

        static bool arePathArgumentsStrings(const ColumnsWithTypeAndName & arguments, size_t num_path_arguments)
        {
            for (size_t i = 1; i <= num_path_arguments; ++i)
                if (!isString(arguments[i].type) || !arguments[i].column)
                    return false;
            return true;
        }

        /// Non-constant string keys cannot name a subcolumn for the whole block, but they still must give
        /// the same answer as the equivalent constant keys - going through the JSON text instead would apply
        /// the stricter coercion rules of the string implementation (e.g. `JSONExtractInt` of a `Bool` value,
        /// or `JSONExtractBool` of the string `"true"`). So the rows are grouped by their keys, and every
        /// group is handled by `runForObjectColumn` with the keys of that group as constants.
        static ColumnPtr runForObjectColumnWithNonConstKeys(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            const FormatSettings & format_settings,
            size_t num_path_arguments)
        {
            if (input_rows_count == 0)
                return result_type->createColumn();

            /// Only the key columns are read row by row here; the other arguments keep their `ColumnConst`
            /// (a literal `JSON` object must not be expanded to `input_rows_count` copies).
            VectorWithMemoryTracking<ColumnPtr> full_columns(arguments.size());
            for (size_t i = 1; i <= num_path_arguments; ++i)
                full_columns[i] = arguments[i].column->convertToFullColumnIfConst();

            /// The keys of a row are encoded with length prefixes, so that distinct key lists never collide.
            UnorderedMapWithMemoryTracking<String, size_t> group_by_keys;
            VectorWithMemoryTracking<VectorWithMemoryTracking<String>> group_keys;
            VectorWithMemoryTracking<MutableColumnPtr> group_rows;
            VectorWithMemoryTracking<size_t> row_group(input_rows_count);
            VectorWithMemoryTracking<size_t> row_position(input_rows_count);
            for (size_t row = 0; row < input_rows_count; ++row)
            {
                String encoded;
                for (size_t i = 1; i <= num_path_arguments; ++i)
                {
                    auto key = full_columns[i]->getDataAt(row);
                    encoded += std::to_string(key.size());
                    encoded += ':';
                    encoded += key;
                }

                auto [it, inserted] = group_by_keys.emplace(std::move(encoded), group_rows.size());
                if (inserted)
                {
                    VectorWithMemoryTracking<String> keys;
                    for (size_t i = 1; i <= num_path_arguments; ++i)
                        keys.emplace_back(full_columns[i]->getDataAt(row));
                    group_keys.emplace_back(std::move(keys));
                    group_rows.emplace_back(ColumnUInt64::create());
                }

                auto & rows = assert_cast<ColumnUInt64 &>(*group_rows[it->second]).getData();
                row_group[row] = it->second;
                row_position[row] = rows.size();
                rows.push_back(row);
            }

            VectorWithMemoryTracking<ColumnPtr> group_results(group_rows.size());
            for (size_t group = 0; group < group_rows.size(); ++group)
            {
                const size_t group_size = group_rows[group]->size();
                ColumnsWithTypeAndName group_arguments = arguments;
                for (size_t i = 0; i < arguments.size(); ++i)
                {
                    if (i >= 1 && i <= num_path_arguments)
                        group_arguments[i].column = arguments[i].type->createColumnConst(group_size, Field(group_keys[group][i - 1]));
                    else if (const auto * col_const = typeid_cast<const ColumnConst *>(arguments[i].column.get()))
                        group_arguments[i].column = ColumnConst::create(col_const->getDataColumnPtr(), group_size);
                    else
                        group_arguments[i].column = arguments[i].column->index(*group_rows[group], 0);
                }
                ColumnPtr group_result = runForObjectColumn<Name, Impl, case_insensitive>(group_arguments, result_type, group_size, format_settings);
                /// The keys of this group cannot be read from subcolumns, so this group, and only it, goes through
                /// the parser, exactly as it does with the same keys given as constants. The other groups keep
                /// the results of the subcolumn route: the parser has different coercion rules, and the result
                /// of a row must not depend on the keys of the other rows of the block.
                if (!group_result)
                    group_result = runForObjectColumnThroughJSONText(group_arguments, result_type, group_size, format_settings);
                group_results[group] = group_result;
            }

            /// The result of a group with a constant object is constant: it holds a single value for all its rows.
            VectorWithMemoryTracking<const IColumn *> group_values(group_results.size());
            VectorWithMemoryTracking<UInt8> group_is_const(group_results.size());
            for (size_t group = 0; group < group_results.size(); ++group)
            {
                const auto * result_const = typeid_cast<const ColumnConst *>(group_results[group].get());
                group_is_const[group] = result_const != nullptr;
                group_values[group] = result_const ? &result_const->getDataColumn() : group_results[group].get();
            }

            auto result = result_type->createColumn();
            result->reserve(input_rows_count);
            for (size_t row = 0; row < input_rows_count; ++row)
            {
                const size_t group = row_group[row];
                result->insertFrom(*group_values[group], group_is_const[group] ? 0 : row_position[row]);
            }
            return result;
        }

        /// The settings `output_format_json_quote_64bit_integers`, `output_format_json_quote_64bit_floats`,
        /// `output_format_json_quote_decimals` and `output_format_float_precision` only change how a number is
        /// presented in output. When a value of a `JSON` column is written as JSON text for `JSONExtract*`
        /// functions, they must not apply, so that the result is the same as for the equivalent JSON string,
        /// where a number is always written unquoted and with all its digits.
        static FormatSettings withoutJSONNumberPresentation(const FormatSettings & format_settings)
        {
            FormatSettings result = format_settings;
            result.json.quote_64bit_integers = false;
            result.json.quote_64bit_floats = false;
            result.json.quote_decimals = false;
            result.float_precision = 0;
            return result;
        }

        /// Serialize a `JSON`/`Object` column back to its JSON text representation.
        /// An internal `castColumn` to `String` cannot be used here: internal casts are created without a
        /// context and therefore serialize with default `FormatSettings`, which would drop the caller's
        /// JSON settings. For example, with `json_type_escape_dots_in_keys = 1` a row `{"a.b": 42}` is
        /// stored with the dot escaped, and only a serialization that sees that setting unescapes it back,
        /// so a default-settings cast would produce `{"a%2Eb": 42}` and the reparsed text would not match
        /// the value the caller stored.
        /// At the same time, the text produced here is not user-facing output but an internal
        /// representation that is parsed straight back, so the settings that change how a value is
        /// presented in JSON output must not apply: `output_format_json_quote_64bit_integers` would turn
        /// `{"n": 18446744073709551615}` into `{"n": "18446744073709551615"}` and `JSONType` would report
        /// `String` instead of `UInt64`. Those switches are reset to the values that reconstruct
        /// parse-equivalent JSON, while the settings that describe how the value is stored are kept.
        static ColumnPtr serializeObjectColumnToJSONText(
            const ColumnWithTypeAndName & column, size_t input_rows_count, const FormatSettings & format_settings)
        {
            const auto * col_const = typeid_cast<const ColumnConst *>(column.column.get());
            const IColumn & object_column = col_const ? col_const->getDataColumn() : *column.column;
            const size_t num_rows = col_const ? 1 : input_rows_count;

            FormatSettings round_trip_settings = withoutJSONNumberPresentation(format_settings);
            /// A bare `inf` or `nan` is not valid JSON and would make the whole document unparseable.
            round_trip_settings.json.quote_denormals = true;
            /// A floating-point value must stay a floating-point number with the same value when the text is
            /// parsed back: `1.0` rather than `1`, which would be read as an integer, and `-0.0` rather than `0`.
            round_trip_settings.json.write_float_type_markers = true;
            round_trip_settings.json.write_named_tuples_as_objects = true;
            round_trip_settings.json.skip_null_value_in_named_tuples = false;
            round_trip_settings.json.write_map_as_array_of_tuples = false;

            auto serialization = column.type->getDefaultSerialization();
            auto col_str = ColumnString::create();
            ColumnString::Chars & data_to = col_str->getChars();
            ColumnString::Offsets & offsets_to = col_str->getOffsets();
            offsets_to.resize(num_rows);

            {
                WriteBufferFromVector<ColumnString::Chars> write_buffer(data_to);
                for (size_t i = 0; i < num_rows; ++i)
                {
                    serialization->serializeText(object_column, i, write_buffer, round_trip_settings);
                    offsets_to[i] = write_buffer.count();
                }
                write_buffer.finalize();
            }

            if (col_const)
                return ColumnConst::create(std::move(col_str), input_rows_count);
            return col_str;
        }

        /// Helper to process ColumnObject directly using subcolumns.
        /// Only supports constant string path keys (no indexes or non-const keys).
        /// - Extract literal subcolumn (json.path) for scalar values
        /// - Extract subobject subcolumn (json.^`path`) for nested objects
        /// - Merge them row-by-row, preferring literal over subobject
        /// - Cast the result to the function's return type
        /// Returns `nullptr` when the requested path cannot be read from subcolumns, so that the caller uses
        /// the parser instead.
        /// Named `is_case_insensitive` (not `case_insensitive`) to avoid shadowing the enclosing Executor's template parameter.
        template <typename TName, template <typename> typename TImpl, bool is_case_insensitive = false>
        static ColumnPtr runForObjectColumn(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            const FormatSettings & format_settings)
        {
            /// A constant object is never expanded to `input_rows_count` copies: the value is extracted once
            /// from its single row, and the result is constant as well. The path keys are constants here too.
            if (const auto * col_const = typeid_cast<const ColumnConst *>(arguments[0].column.get()))
            {
                ColumnsWithTypeAndName single_row_arguments = arguments;
                single_row_arguments[0].column = col_const->getDataColumnPtr();
                ColumnPtr single_row_result
                    = runForObjectColumnImpl<TName, TImpl, is_case_insensitive>(single_row_arguments, result_type, 1, format_settings);
                if (!single_row_result)
                    return nullptr;
                return ColumnConst::create(single_row_result->convertToFullColumnIfConst(), input_rows_count);
            }
            return runForObjectColumnImpl<TName, TImpl, is_case_insensitive>(arguments, result_type, input_rows_count, format_settings);
        }

        template <typename TName, template <typename> typename TImpl, bool is_case_insensitive = false>
        static ColumnPtr runForObjectColumnImpl(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            const FormatSettings & format_settings)
        {
            const auto & first_column = arguments[0];
            const auto & data_type_object = assert_cast<const DataTypeObject &>(*first_column.type);

            const auto * col_object = typeid_cast<const ColumnObject *>(first_column.column.get());

            if (!col_object)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Invalid column type for Object parsing");

            /// Determine number of path arguments (parser type doesn't matter for this).
            size_t num_index_arguments = TImpl<DummyJSONParser>::getNumberOfIndexArguments(arguments);

            /// Build a dotted path from constant string key arguments only.
            /// During constant folding (scalar queries without tables), arguments may not be
            /// wrapped in ColumnConst even if they're effectively constant (single-row columns).
            String path;
            for (size_t i = 1; i <= num_index_arguments; ++i)
            {
                const auto & arg = arguments[i];
                if (!isString(arg.type) || !arg.column)
                    throw Exception(
                        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} with JSON type input supports only constant string path arguments",
                        String(TName::name));

                String key;
                if (const auto * col_const_arg = typeid_cast<const ColumnConst *>(arg.column.get()))
                {
                    key = col_const_arg->getValue<String>();
                }
                else if (input_rows_count <= 1 && !arg.column->empty())
                {
                    /// Constant folding: single-row column that isn't wrapped in ColumnConst.
                    key = (*arg.column)[0].safeGet<String>();
                }
                else
                {
                    throw Exception(
                        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} with JSON type input supports only constant string path arguments",
                        String(TName::name));
                }

                /// With `json_type_escape_dots_in_keys` a literal dot inside a key is stored escaped, so
                /// `{"a.b": "x"}` lives under the path `a%2Eb` while `{"a": {"b": "y"}}` lives under
                /// `a.b`. The requested key is escaped the same way so that it addresses the literal key,
                /// exactly as it does for a JSON string, instead of the nested path with the same text.
                if (format_settings.json.json_type_escape_dots_in_keys)
                    key = escapeDotInJSONKey(key);

                /// The separator is added for every key after the first one, not only when the path
                /// built so far is non-empty: an empty key is a legal JSON key, and `{"": {"b": 1}}`
                /// is stored under the path `.b`, not `b`.
                if (i > 1)
                    path += '.';
                path += key;
            }

            const ColumnPtr & object_column = first_column.column;

            /// Note: an empty `path` is not a special case here. The root form (no path arguments) is
            /// handled by the caller, so getting here with an empty path means a single empty key
            /// argument, which addresses the legal JSON key `""` and is looked up like any other path.

            /// For JSONExtractRaw: serialize each value as a JSON string
            constexpr bool is_extract_raw = std::string_view(TName::name) == std::string_view("JSONExtractRaw")
                        || std::string_view(TName::name) == std::string_view("JSONExtractRawCaseInsensitive");

            /// JSONHas must be UInt8 {0,1} from path presence. The generic `else` below would
            /// cast the extracted value to UInt8 and silently return the value itself.
            constexpr bool is_has = std::string_view(TName::name) == std::string_view("JSONHas");

            /// JSONExtractBool must return UInt8 {0,1} with boolean semantics. Cast to `Bool` instead
            /// of `UInt8` so that `convertToBool` normalizes any non-zero numeric value to 1.
            constexpr bool is_extract_bool = std::string_view(TName::name) == std::string_view("JSONExtractBool")
                        || std::string_view(TName::name) == std::string_view("JSONExtractBoolCaseInsensitive");

            /// For case-insensitive functions, collect every stored path that matches the
            /// user-provided one ignoring case. With one match we read its `@` subcolumn directly;
            /// with several (e.g. rows storing `Name` and `name` for query key `name`) we resolve
            /// the path per row so a row's local match is not shadowed by a column-wide choice.
            VectorWithMemoryTracking<String> case_insensitive_matches;
            if constexpr (!is_case_insensitive)
            {
                /// A typed path can hold a whole object, whatever its type is (`JSON(Obj JSON)`,
                /// `JSON(Obj Tuple(Key Int64))`, `JSON(Obj Map(String, Int64))`, `JSON(Obj Dynamic)`, ...), and the
                /// keys inside it are not stored paths of this column, so the combined subcolumn of a path inside
                /// it is not found. Every path that descends into a typed path is read from the JSON text.
                if (!data_type_object.getTypedPaths().contains(path))
                {
                    for (const auto & [typed_path, _] : data_type_object.getTypedPaths())
                    {
                        if (typed_path.size() < path.size() && path[typed_path.size()] == '.' && path.starts_with(typed_path))
                            return nullptr;
                    }
                }
            }
            else
            {
                /// With `json_type_escape_dots_in_keys` a literal dot inside a key is stored as `%2E`. Folding
                /// the case of that escape sequence would make the requested key `.` (stored as `%2E`) match an
                /// unrelated literal key `%2e`, which is a different logical key and not a case variant. So the
                /// escape sequence is compared as a unit: `%2E` on either side matches only `%2E` on the other.
                const bool escape_dots_in_keys = format_settings.json.json_type_escape_dots_in_keys;
                auto match_case_insensitive = [escape_dots_in_keys](std::string_view a, std::string_view b) -> bool
                {
                    static constexpr std::string_view escaped_dot = "%2E";
                    if (a.size() != b.size())
                        return false;
                    for (size_t i = 0; i < a.size();)
                    {
                        if (escape_dots_in_keys)
                        {
                            bool a_escaped = a.substr(i, escaped_dot.size()) == escaped_dot;
                            bool b_escaped = b.substr(i, escaped_dot.size()) == escaped_dot;
                            if (a_escaped != b_escaped)
                                return false;
                            if (a_escaped)
                            {
                                i += escaped_dot.size();
                                continue;
                            }
                        }
                        if (!equalsCaseInsensitive(a[i], b[i]))
                            return false;
                        ++i;
                    }
                    return true;
                };

                /// A typed path can hold a whole object, whatever its type is (`JSON(Obj JSON)`,
                /// `JSON(Obj Tuple(Key Int64))`, `JSON(Obj Map(String, Int64))`, `JSON(Obj Dynamic)`, ...), and the
                /// keys inside it are not stored paths of this column, so they cannot be matched here. When the
                /// requested path descends into a typed path, the caller reads the value from the JSON text.
                for (const auto & [typed_path, _] : data_type_object.getTypedPaths())
                {
                    if (typed_path.size() < path.size() && path[typed_path.size()] == '.'
                        && match_case_insensitive(typed_path, std::string_view(path).substr(0, typed_path.size())))
                        return nullptr;
                }

                SetWithMemoryTracking<String> seen;
                auto add_match = [&](std::string_view matched)
                {
                    String s(matched);
                    if (seen.insert(s).second)
                        case_insensitive_matches.emplace_back(std::move(s));
                };
                auto try_add = [&](std::string_view candidate)
                {
                    /// Full match: the stored path equals the requested key ignoring case.
                    if (match_case_insensitive(candidate, path))
                    {
                        add_match(candidate);
                        return;
                    }
                    /// Prefix match: the requested key names a sub-object whose leaves are stored as
                    /// dotted paths, e.g. requested `nested` against stored leaf `Nested.InnerKey`. Add the
                    /// original-cased prefix (`Nested`) so the combined `@` subcolumn can merge the whole
                    /// sub-object, mirroring how case-sensitive extraction resolves a sub-object key.
                    if (candidate.size() > path.size() && candidate[path.size()] == '.'
                        && match_case_insensitive(candidate.substr(0, path.size()), path))
                        add_match(candidate.substr(0, path.size()));
                };

                /// Prefer the exact-case match when present so a query key like `name` is resolved
                /// to a stored `name` rather than a sibling `Name` in iteration order.
                bool exact_present = data_type_object.getTypedPaths().contains(path)
                    || col_object->getDynamicPaths().contains(path);
                if (!exact_present)
                {
                    const auto [shared_paths, _] = col_object->getSharedDataPathsAndValues();
                    for (size_t i = 0; i < shared_paths->size(); ++i)
                    {
                        if (shared_paths->getDataAt(i) == path)
                        {
                            exact_present = true;
                            break;
                        }
                    }
                }
                if (exact_present)
                {
                    seen.insert(path);
                    case_insensitive_matches.emplace_back(path);
                }

                for (const auto & [typed_path, _] : data_type_object.getTypedPaths())
                    try_add(typed_path);
                for (const auto & [dynamic_path, _] : col_object->getDynamicPaths())
                    try_add(dynamic_path);
                {
                    const auto [shared_paths, _] = col_object->getSharedDataPathsAndValues();
                    for (size_t i = 0; i < shared_paths->size(); ++i)
                        try_add(shared_paths->getDataAt(i));
                }

                if (case_insensitive_matches.size() == 1)
                    path = std::move(case_insensitive_matches.front());
            }

            /// Typed paths are always present in a JSON column, even when the key was missing
            /// from the inserted JSON (they get the type's default value). For non-typed paths
            /// the combined subcolumn returns a Dynamic column where NULL means absent.
            /// When `type_json_skip_null_typed_paths` is enabled, a NULL typed path is treated as absent.
            /// Computed after case-insensitive resolution so it reflects the resolved stored path.
            const bool skip_null_typed_paths = format_settings.json.type_json_skip_null_typed_paths;
            bool is_typed_path = data_type_object.getTypedPaths().contains(path);
            bool treat_typed_as_always_present = is_typed_path && !skip_null_typed_paths;

            auto read_merged_for_path = [&](const String & p)
            {
                String combined_name = DataTypeObject::getCombinedSubcolumnName(p);

                /// When `type_json_skip_null_typed_paths` is enabled, use `extractCombinedSubcolumn` for every
                /// path (including typed ones) so a NULL typed literal still surfaces a non-empty sub-object,
                /// and a parent whose typed descendants are all NULL is treated as absent.
                auto merged = skip_null_typed_paths
                    ? data_type_object.extractCombinedSubcolumn(p, object_column, true)
                    : data_type_object.getSubcolumn(combined_name, object_column);
                auto merged_type = skip_null_typed_paths
                    ? data_type_object.getDynamicType()
                    : data_type_object.getSubcolumnType(combined_name);
                return std::make_pair(std::move(merged), std::move(merged_type));
            };

            /// `JSONExtractRaw` returns JSON text, which for a string input never has a quoted number.
            const FormatSettings raw_format_settings = withoutJSONNumberPresentation(format_settings);
            auto serialize_raw = [&](const IColumn & merged, const ISerialization & serialization, size_t row, ColumnString & out)
            {
                WriteBufferFromOwnString buf;
                serialization.serializeTextJSON(merged, row, buf, raw_format_settings);
                out.insert(buf.str());
            };

            /// Multiple paths match case-insensitively: resolve per row so each row picks the first
            /// stored path that actually has a value at that row.
            if constexpr (is_case_insensitive)
            {
                if (case_insensitive_matches.size() > 1)
                {
                    const size_t num_paths = case_insensitive_matches.size();
                    VectorWithMemoryTracking<ColumnPtr> per_path_merged(num_paths);
                    VectorWithMemoryTracking<DataTypePtr> per_path_merged_type(num_paths);
                    for (size_t k = 0; k < num_paths; ++k)
                        std::tie(per_path_merged[k], per_path_merged_type[k]) = read_merged_for_path(case_insensitive_matches[k]);

                    /// Typed paths are always present even when the value equals the type's default,
                    /// so presence must not be checked with `isDefaultAt` (see #101721). For non-typed
                    /// paths the combined subcolumn is Dynamic where NULL means absent. With
                    /// `type_json_skip_null_typed_paths` a NULL typed path counts as absent too, which
                    /// only matters for a typed path of a `Nullable` type.
                    VectorWithMemoryTracking<UInt8> path_is_typed(num_paths);
                    for (size_t k = 0; k < num_paths; ++k)
                        path_is_typed[k] = data_type_object.getTypedPaths().contains(case_insensitive_matches[k]);
                    auto path_has_value_at = [&](size_t k, size_t i)
                    {
                        if (path_is_typed[k] && !skip_null_typed_paths)
                            return true;
                        return !per_path_merged[k]->isNullAt(i);
                    };

                    /// A value that is definitely present at this row rather than a placeholder default.
                    /// A typed path reports present regardless of its value, but that value is
                    /// indistinguishable from an absent key when it equals the type default (#101721), so
                    /// only a non-default typed value proves presence. This must not depend on
                    /// `type_json_skip_null_typed_paths`: a non-nullable typed path is never NULL, so
                    /// `isNullAt` would call its default a real value and let it shadow a differently-cased
                    /// key with an actual value. For non-typed paths a non-null Dynamic value proves presence.
                    /// With `type_json_skip_null_typed_paths` the merged column of a typed path is `Dynamic`,
                    /// where only NULL is the default, so the typed literal is read separately for this check.
                    VectorWithMemoryTracking<ColumnPtr> per_path_typed_literal(num_paths);
                    for (size_t k = 0; k < num_paths; ++k)
                        if (path_is_typed[k])
                            per_path_typed_literal[k] = skip_null_typed_paths
                                ? data_type_object.getSubcolumn(DataTypeObject::getCombinedSubcolumnName(case_insensitive_matches[k]), object_column)
                                : per_path_merged[k];
                    auto path_has_real_value_at = [&](size_t k, size_t i)
                    {
                        return path_is_typed[k] ? !per_path_typed_literal[k]->isDefaultAt(i) : !per_path_merged[k]->isNullAt(i);
                    };

                    /// Pick the stored path to use for this row. Prefer a candidate carrying a real value so
                    /// a differently-cased key with an actual value is not shadowed by an earlier typed path
                    /// that only holds its default (e.g. query `NAME` with typed `Name` empty and shared
                    /// `name` = 'alice'). Only when no candidate has a real value do we fall back to a
                    /// present-but-default typed path, matching case-sensitive extraction of that key.
                    auto pick_path_for_row = [&](size_t i) -> size_t
                    {
                        for (size_t k = 0; k < num_paths; ++k)
                            if (path_has_real_value_at(k, i))
                                return k;
                        for (size_t k = 0; k < num_paths; ++k)
                            if (path_has_value_at(k, i))
                                return k;
                        return num_paths;
                    };

                    if constexpr (is_extract_raw)
                    {
                        VectorWithMemoryTracking<SerializationPtr> serializations(num_paths);
                        for (size_t k = 0; k < num_paths; ++k)
                            serializations[k] = per_path_merged_type[k]->getDefaultSerialization();

                        auto raw_col = ColumnString::create();
                        for (size_t i = 0; i < input_rows_count; ++i)
                        {
                            size_t pick = pick_path_for_row(i);
                            if (pick == num_paths)
                                raw_col->insertDefault();
                            else
                                serialize_raw(*per_path_merged[pick], *serializations[pick], i, *raw_col);
                        }
                        return raw_col;
                    }
                    else
                    {
                        /// JSONExtractBoolCaseInsensitive must cast to `Bool` so non-zero values normalize to 1.
                        /// JSONHas has no case-insensitive variant, so it never reaches this branch.
                        DataTypePtr cast_target = is_extract_bool
                            ? DataTypeFactory::instance().get("Bool")
                            : result_type;

                        VectorWithMemoryTracking<ColumnPtr> per_path_casted(num_paths);
                        for (size_t k = 0; k < num_paths; ++k)
                            per_path_casted[k] = castObjectSubcolumnTo(per_path_merged[k], per_path_merged_type[k], cast_target);

                        auto result_column = result_type->createColumn();
                        result_column->reserve(input_rows_count);
                        for (size_t i = 0; i < input_rows_count; ++i)
                        {
                            size_t pick = pick_path_for_row(i);
                            if (pick == num_paths)
                                result_type->insertDefaultInto(*result_column);
                            else
                                result_column->insertFrom(*per_path_casted[pick], i);
                        }
                        return result_column;
                    }
                }
            }

            /// Use combined `@` subcolumn that merges literal value and sub-object.
            /// For typed paths it returns only the literal value. For non-typed paths it returns a Dynamic
            /// column: literal if present, sub-object as JSON if not, NULL otherwise.
            auto [merged, merged_type] = read_merged_for_path(path);

            if constexpr (is_has)
            {
                if (treat_typed_as_always_present)
                    return DataTypeUInt8().createColumnConst(input_rows_count, 1u)->convertToFullColumnIfConst();

                auto result = ColumnVector<UInt8>::create(input_rows_count);
                auto & data = result->getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                    data[i] = merged->isNullAt(i) ? 0 : 1;
                return result;
            }
            else if constexpr (is_extract_bool)
            {
                auto casted = castColumnAccurateOrNull({merged, merged_type, ""}, DataTypeFactory::instance().get("Bool"));
                return removeNullable(casted);
            }
            else if constexpr (is_extract_raw)
            {
                auto raw_col = ColumnString::create();
                auto serialization = merged_type->getDefaultSerialization();
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    if (!treat_typed_as_always_present && merged->isNullAt(i))
                        raw_col->insertDefault();
                    else
                        serialize_raw(*merged, *serialization, i, *raw_col);
                }
                return raw_col;
            }
            else
            {
                return castObjectSubcolumnTo(merged, merged_type, result_type);
            }
        }
    };

private:
    /// Represents a move of a JSON iterator described by a single argument passed to a JSON function.
    /// For example, the call JSONExtractInt('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 1)
    /// contains two moves: {MoveType::ConstKey, "b"} and {MoveType::ConstIndex, 1}.
    /// Keys and indices can be nonconst, in this case they are calculated for each row.
    enum class MoveType : uint8_t
    {
        Key,
        Index,
        ConstKey,
        ConstIndex,
    };

    struct Move
    {
        explicit Move(MoveType type_, Int64 index_ = 0) : type(type_), index(index_) {}
        Move(MoveType type_, const String & key_) : type(type_), key(key_) {}
        MoveType type;
        Int64 index = 0;
        String key;
    };

    /// A UInt64 index above the Int64 range is past the end of any array or object.
    static Int64 getIndex(const ColumnWithTypeAndName & argument, size_t row)
    {
        if (isNativeUInt(argument.type))
            return static_cast<Int64>(std::min<UInt64>(argument.column->getUInt(row), std::numeric_limits<Int64>::max()));
        return argument.column->getInt(row);
    }

    static VectorWithMemoryTracking<FunctionJSONHelpers::Move> prepareMoves(
        const char * function_name,
        const ColumnsWithTypeAndName & columns,
        size_t first_index_argument,
        size_t num_index_arguments)
    {
        VectorWithMemoryTracking<Move> moves;
        moves.reserve(num_index_arguments);
        for (const auto i : collections::range(first_index_argument, first_index_argument + num_index_arguments))
        {
            const auto & column = columns[i];
            if (!isString(column.type) && !isNativeInteger(column.type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "The argument {} of function {} should be a string specifying key "
                                "or an integer specifying index, illegal type: {}",
                                std::to_string(i + 1), String(function_name), column.type->getName());

            if (column.column && isColumnConst(*column.column))
            {
                const auto & column_const = assert_cast<const ColumnConst &>(*column.column);
                if (isString(column.type))
                    moves.emplace_back(MoveType::ConstKey, column_const.getValue<String>());
                else
                    moves.emplace_back(MoveType::ConstIndex, getIndex(column, 0));
            }
            else
            {
                if (isString(column.type))
                    moves.emplace_back(MoveType::Key, "");
                else
                    moves.emplace_back(MoveType::Index, 0);
            }
        }
        return moves;
    }


    /// Performs moves of types MoveType::Index and MoveType::ConstIndex.
    template <typename JSONParser, bool case_insensitive = false>
    static bool performMoves(const ColumnsWithTypeAndName & arguments, size_t row,
                             const typename JSONParser::Element & document, const VectorWithMemoryTracking<Move> & moves,
                             typename JSONParser::Element & element, std::string_view & last_key)
    {
        typename JSONParser::Element res_element = document;
        std::string_view key;

        for (size_t j = 0, size = moves.size(); j != size; ++j)
        {
            switch (moves[j].type)
            {
                case MoveType::ConstIndex:
                {
                    if (!moveToElementByIndex<JSONParser>(res_element, moves[j].index, key))
                        return false;
                    break;
                }
                case MoveType::ConstKey:
                {
                    key = moves[j].key;
                    if constexpr (case_insensitive)
                    {
                        if (!moveToElementByKeyCaseInsensitive<JSONParser>(res_element, key))
                            return false;
                    }
                    else
                    {
                        if (!moveToElementByKey<JSONParser>(res_element, key))
                            return false;
                    }
                    break;
                }
                case MoveType::Index:
                {
                    Int64 index = getIndex(arguments[j + 1], row);
                    if (!moveToElementByIndex<JSONParser>(res_element, index, key))
                        return false;
                    break;
                }
                case MoveType::Key:
                {
                    key = arguments[j + 1].column->getDataAt(row);
                    if constexpr (case_insensitive)
                    {
                        if (!moveToElementByKeyCaseInsensitive<JSONParser>(res_element, key))
                            return false;
                    }
                    else
                    {
                        if (!moveToElementByKey<JSONParser>(res_element, key))
                            return false;
                    }
                    break;
                }
            }
        }

        element = res_element;
        last_key = key;
        return true;
    }

    template <typename JSONParser>
    NO_SANITIZE_UNSIGNED_OVERFLOW
    static bool moveToElementByIndex(typename JSONParser::Element & element, Int64 index, std::string_view & out_key)
    {
        if (element.isArray())
        {
            auto array = element.getArray();
            if (index >= 0)
                --index;
            else
                index += array.size();

            if (static_cast<size_t>(index) >= array.size())
                return false;
            element = array[index];
            out_key = {};
            return true;
        }

        if constexpr (HasIndexOperator<typename JSONParser::Object>)
        {
            if (element.isObject())
            {
                auto object = element.getObject();
                if (index >= 0)
                    --index;
                else
                    index += object.size();

                if (static_cast<size_t>(index) >= object.size())
                    return false;
                std::tie(out_key, element) = object[index];
                return true;
            }
        }

        return {};
    }

    /// Performs moves of types MoveType::Key and MoveType::ConstKey.
    template <typename JSONParser>
    static bool moveToElementByKey(typename JSONParser::Element & element, std::string_view key)
    {
        if (!element.isObject())
            return false;
        auto object = element.getObject();
        return object.find(key, element);
    }

    /// Performs case-insensitive moves of types MoveType::Key and MoveType::ConstKey.
    template <typename JSONParser>
    static bool moveToElementByKeyCaseInsensitive(typename JSONParser::Element & element, std::string_view key)
    {
        if (!element.isObject())
            return false;
        auto object = element.getObject();
        return object.findCaseInsensitive(key, element);
    }

    static size_t calculateMaxSize(const ColumnString::Offsets & offsets)
    {
        size_t max_size = 0;
        for (size_t i = 0; i < offsets.size(); ++i)
        {
            size_t size = offsets[i] - offsets[static_cast<ssize_t>(i) - 1];
            max_size = std::max(max_size, size);
        }
        if (max_size)
            --max_size;
        return max_size;
    }

};

template <typename T>
class JSONExtractImpl;

template <typename T>
class JSONExtractKeysAndValuesImpl;

/**
* Functions JSONExtract and JSONExtractKeysAndValues force the return type - it is specified in the last argument.
* For example - `SELECT JSONExtract(materialize('{"a": 131231, "b": 1234}'), 'b', 'LowCardinality(FixedString(4))')`
* But by default ClickHouse decides on its own whether the return type will be LowCardinality based on the types of
* input arguments.
* And for these specific functions we cannot rely on this mechanism, so these functions have their own implementation -
* just convert all of the LowCardinality input columns to full ones, execute and wrap the resulting column in LowCardinality
* if needed.
*/
template <template<typename> typename Impl>
constexpr bool functionForcesTheReturnType()
{
    return std::is_same_v<Impl<void>, JSONExtractImpl<void>> || std::is_same_v<Impl<void>, JSONExtractKeysAndValuesImpl<void>>;
}

/// A function with `Impl::ignores_allow_simdjson` uses simdjson whenever it is built, as `JSONArrayLength` does.
/// The parsers render some numbers differently, so the setting would make the result depend on the session.
template <template<typename> typename Impl>
constexpr bool functionIgnoresAllowSimdjson()
{
    if constexpr (requires { Impl<DummyJSONParser>::ignores_allow_simdjson; })
        return Impl<DummyJSONParser>::ignores_allow_simdjson;
    else
        return false;
}

/// If the result cannot be wrapped in Nullable (e.g. Array), set the result of the null rows to the default value
/// of the return type (e.g. an empty array). The parser still sees the values under the null map, which are not
/// meaningful: `nullIf(x, x)` keeps `x`, and a null key is an empty string, which is a valid key in JSON.
static ColumnPtr replaceNullRowsWithDefaults(const ColumnPtr & result, const ColumnsWithTypeAndName & args, size_t input_rows_count)
{
    VectorWithMemoryTracking<const NullMap *> null_maps;
    for (const auto & arg : args)
    {
        /// A constant argument can be left wrapped in `ColumnConst` when other arguments are not constant.
        /// If it is null, all rows are null.
        if (isColumnConst(*arg.column))
        {
            if (input_rows_count && arg.column->isNullAt(0))
            {
                auto defaults = result->cloneEmpty();
                defaults->insertManyDefaults(input_rows_count);
                return defaults;
            }
        }
        else if (const auto * nullable = typeid_cast<const ColumnNullable *>(arg.column.get()))
            null_maps.push_back(&nullable->getNullMapData());
    }

    auto is_null_row = [&](size_t row)
    {
        for (const auto * null_map : null_maps)
        {
            if ((*null_map)[row])
                return true;
        }
        return false;
    };

    size_t first_null_row = 0;
    while (first_null_row < input_rows_count && !is_null_row(first_null_row))
        ++first_null_row;
    if (first_null_row == input_rows_count)
        return result;

    auto patched = result->cloneEmpty();
    patched->reserve(input_rows_count);
    patched->insertRangeFrom(*result, 0, first_null_row);
    for (size_t row = first_null_row; row < input_rows_count; ++row)
    {
        if (is_null_row(row))
            patched->insertDefault();
        else
            patched->insertFrom(*result, row);
    }
    return patched;
}

template <typename Name, template<typename> typename Impl, bool case_insensitive = false>
class ExecutableFunctionJSON final : public IExecutableFunction
{

public:
    explicit ExecutableFunctionJSON(const NullPresence & null_presence_, bool allow_simdjson_, const DataTypePtr & json_return_type_, const FormatSettings & format_settings_)
        : null_presence(null_presence_), allow_simdjson(allow_simdjson_), json_return_type(json_return_type_), format_settings(format_settings_)
    {
        /// Don't escape forward slashes during converting JSON elements to raw string.
        format_settings.json.escape_forward_slashes = false;
        /// Don't insert default values on null during traversing the JSON element.
        /// We allow to insert null only to Nullable columns in JSONExtract functions.
        format_settings.null_as_default = false;
    }

    [[nodiscard]] String getName() const override { return Name::name; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override
    {
        if constexpr (requires { Impl<DummyJSONParser>::number_of_constant_arguments; })
        {
            ColumnNumbers res;
            for (size_t i = 1; i <= Impl<DummyJSONParser>::number_of_constant_arguments; ++i)
                res.push_back(i);
            return res;
        }
        else
            return {};
    }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override
    {
        return !functionForcesTheReturnType<Impl>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (null_presence.has_null_constant)
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        if constexpr (requires { Impl<DummyJSONParser>::number_of_constant_arguments; })
        {
            /// A `NULL` in a constant option argument is an error, it must not be turned into a default value by the `Nullable` handling below.
            for (size_t i = 1; i <= Impl<DummyJSONParser>::number_of_constant_arguments && i < arguments.size(); ++i)
            {
                if (arguments[i].type->isNullable() && arguments[i].column && arguments[i].column->size() > 0 && arguments[i].column->isNullAt(0))
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN, "Argument {} of function {} should be a constant non-NULL String", i + 1, Name::name);
            }
        }

        if constexpr (functionForcesTheReturnType<Impl>())
        {
            ColumnsWithTypeAndName columns_without_low_cardinality = arguments;

            for (auto & column : columns_without_low_cardinality)
            {
                column.column = recursiveRemoveLowCardinality(column.column);
                column.type = recursiveRemoveLowCardinality(column.type);
            }

            ColumnsWithTypeAndName temporary_columns = null_presence.has_nullable ? createBlockWithNestedColumns(columns_without_low_cardinality) : columns_without_low_cardinality;
            ColumnPtr temporary_result = chooseAndRunJSONParser(temporary_columns, json_return_type, input_rows_count);

            if (null_presence.has_nullable)
            {
                if (result_type->isNullable())
                    temporary_result = wrapInNullable(temporary_result, columns_without_low_cardinality, result_type, input_rows_count);
                else
                    temporary_result = replaceNullRowsWithDefaults(temporary_result, columns_without_low_cardinality, input_rows_count);
            }

            if (result_type->lowCardinality())
                temporary_result = recursiveLowCardinalityTypeConversion(temporary_result, json_return_type, result_type);

            return temporary_result;
        }
        else
        {
            ColumnsWithTypeAndName temporary_columns = null_presence.has_nullable ? createBlockWithNestedColumns(arguments) : arguments;
            ColumnPtr temporary_result = chooseAndRunJSONParser(temporary_columns, json_return_type, input_rows_count);

            if (null_presence.has_nullable)
            {
                if (result_type->isNullable())
                    temporary_result = wrapInNullable(temporary_result, arguments, result_type, input_rows_count);
                else
                    temporary_result = replaceNullRowsWithDefaults(temporary_result, arguments, input_rows_count);
            }

            if (result_type->lowCardinality())
                temporary_result = recursiveLowCardinalityTypeConversion(temporary_result, json_return_type, result_type);

            return temporary_result;
        }
    }

private:

    [[nodiscard]] ColumnPtr
    chooseAndRunJSONParser(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
#if USE_SIMDJSON
        if (allow_simdjson || functionIgnoresAllowSimdjson<Impl>())
            return FunctionJSONHelpers::Executor<Name, Impl, SimdJSONParser, case_insensitive>::run(arguments, result_type, input_rows_count, format_settings);
#endif

#if USE_RAPIDJSON
        return FunctionJSONHelpers::Executor<Name, Impl, RapidJSONParser, case_insensitive>::run(arguments, result_type, input_rows_count, format_settings);
#else
        return FunctionJSONHelpers::Executor<Name, Impl, DummyJSONParser, case_insensitive>::run(arguments, result_type, input_rows_count, format_settings);
#endif
    }

    NullPresence null_presence;
    bool allow_simdjson;
    DataTypePtr json_return_type;
    FormatSettings format_settings;
};


template <typename Name, template<typename> typename Impl, bool case_insensitive = false>
class FunctionBaseFunctionJSON final : public IFunctionBase
{
public:
    explicit FunctionBaseFunctionJSON(
        const NullPresence & null_presence_,
        bool allow_simdjson_,
        DataTypes argument_types_,
        DataTypePtr return_type_,
        DataTypePtr json_return_type_,
        const FormatSettings & format_settings_,
        UInt64 settings_hash_)
        : null_presence(null_presence_)
        , allow_simdjson(allow_simdjson_)
        , argument_types(std::move(argument_types_))
        , return_type(std::move(return_type_))
        , json_return_type(std::move(json_return_type_))
        , format_settings(format_settings_)
        , settings_hash(settings_hash_)
    {
    }

    String getName() const override { return Name::name; }

    /// The captured settings decide how a JSON value is parsed into the result, see `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const override { hash.update(settings_hash); }

    const DataTypes & getArgumentTypes() const override
    {
        return argument_types;
    }

    const DataTypePtr & getResultType() const override
    {
        return return_type;
    }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_unique<ExecutableFunctionJSON<Name, Impl, case_insensitive>>(null_presence, allow_simdjson, json_return_type, format_settings);
    }

private:
    NullPresence null_presence;
    bool allow_simdjson;
    DataTypes argument_types;
    DataTypePtr return_type;
    DataTypePtr json_return_type;
    FormatSettings format_settings;
    UInt64 settings_hash;
};

/// We use IFunctionOverloadResolver instead of IFunction to handle non-default NULL processing.
/// Both NULL and JSON NULL should generate NULL value. If any argument is NULL, return NULL.
template <typename Name, template<typename> typename Impl, bool case_insensitive = false>
class JSONOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = Name::name;

    String getName() const override { return name; }

    static FunctionOverloadResolverPtr create(ContextPtr context_)
    {
        return std::make_unique<JSONOverloadResolver>(context_);
    }

    explicit JSONOverloadResolver(ContextPtr context)
        : allow_simdjson(context->getSettingsRef()[Setting::allow_simdjson])
        , format_settings(getFormatSettings(context))
    {
        /// Extracting a string JSON value into a DateTime/DateTime64 column is a string-to-type
        /// cast, so we honour `cast_string_to_date_time_mode` (rather than `date_time_input_format`).
        /// Before 26.8 it followed `date_time_input_format`, which `compatibility` restores.
        if (context->getSettingsRef()[Setting::json_extract_use_cast_string_to_date_time_mode])
            format_settings.date_time_input_format = context->getSettingsRef()[Setting::cast_string_to_date_time_mode];

        /// Not a format setting: it governs these functions, so it is applied here rather than in
        /// `getFormatSettings`, which would also reach the `JSON` data type.
        format_settings.json.extract_named_tuples_as_objects = context->getSettingsRef()[Setting::json_extract_named_tuples_as_objects];

        /// Everything captured above, for `FunctionBaseFunctionJSON::updateHash`: `format_settings` through the
        /// hash of the session settings it was derived from, plus the members overridden above.
        SipHash hash;
        hash.update(allow_simdjson);
        hash.update(format_settings.date_time_input_format);
        hash.update(format_settings.json.extract_named_tuples_as_objects);
        hash.update(getFormatSettingsHash(context->getSettingsRef()));
        settings_hash = hash.get64();
    }

    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    bool useDefaultImplementationForNulls() const override { return false; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override
    {
        if constexpr (requires { Impl<DummyJSONParser>::number_of_constant_arguments; })
        {
            ColumnNumbers res;
            for (size_t i = 1; i <= Impl<DummyJSONParser>::number_of_constant_arguments; ++i)
                res.push_back(i);
            return res;
        }
        else
            return {};
    }
    bool useDefaultImplementationForLowCardinalityColumns() const override
    {
        return !functionForcesTheReturnType<Impl>();
    }

    /// `build()` below constructs the result type itself, so the signature is purely
    /// advertised — it does not gate execution. We still surface it through
    /// `system.functions` so users see the expected shape for each JSON function.
    String getSignatureString() const override
    {
        if constexpr (requires { Impl<DummyJSONParser>::signature; })
            return Impl<DummyJSONParser>::signature;
        else
            return {};
    }

    /// `build` computes the result type from `Impl::getReturnType`, which is the authoritative
    /// logic for these functions: it also accepts `Dynamic` / `Variant` JSON arguments and wraps
    /// nullable inputs itself, neither of which the advertised signature expresses. Route both
    /// return-type entry points through the same logic, so that a direct `getReturnType` call
    /// agrees with `build` instead of evaluating the documentation-only signature.
    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return calculateResultType(arguments);
    }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return calculateResultType(columns);
    }

    FunctionBasePtr build(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypePtr json_return_type = Impl<DummyJSONParser>::getReturnType(Name::name, createBlockWithNestedColumns(arguments));
        NullPresence null_presence = getNullPresense(arguments);
        DataTypePtr return_type = wrapReturnType(arguments, json_return_type, null_presence);

        DataTypes argument_types;
        argument_types.reserve(arguments.size());
        for (const auto & argument : arguments)
            argument_types.emplace_back(argument.type);
        return std::make_unique<FunctionBaseFunctionJSON<Name, Impl, case_insensitive>>(
            null_presence, allow_simdjson, argument_types, return_type, json_return_type, format_settings, settings_hash);
    }

private:
    /// Applies the `Nothing` / `Nullable` handling on top of the type `Impl` computed.
    static DataTypePtr wrapReturnType(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & json_return_type, const NullPresence & null_presence)
    {
        for (const auto & arg : arguments)
        {
            if (isNothing(arg.type))
                return std::make_shared<DataTypeNothing>();
        }

        if (null_presence.has_null_constant)
            return makeNullable(std::make_shared<DataTypeNothing>());
        /// If the return type cannot be Nullable (e.g. Array), return it as-is.
        /// Null rows get the default value of the return type (e.g. an empty array), see `replaceNullRowsWithDefaults`.
        if (null_presence.has_nullable)
            return makeNullableSafe(json_return_type);
        return json_return_type;
    }

    static DataTypePtr calculateResultType(const ColumnsWithTypeAndName & arguments)
    {
        DataTypePtr json_return_type = Impl<DummyJSONParser>::getReturnType(Name::name, createBlockWithNestedColumns(arguments));
        return wrapReturnType(arguments, json_return_type, getNullPresense(arguments));
    }

    const bool allow_simdjson;
    FormatSettings format_settings;
    UInt64 settings_hash = 0;
};

struct NameJSONHas { static constexpr auto name{"JSONHas"}; };
struct NameIsValidJSON { static constexpr auto name{"isValidJSON"}; };
struct NameJSONLength { static constexpr auto name{"JSONLength"}; };
struct NameJSONKey { static constexpr auto name{"JSONKey"}; };
struct NameJSONType { static constexpr auto name{"JSONType"}; };
struct NameJSONExtractInt { static constexpr auto name{"JSONExtractInt"}; };
struct NameJSONExtractUInt { static constexpr auto name{"JSONExtractUInt"}; };
struct NameJSONExtractFloat { static constexpr auto name{"JSONExtractFloat"}; };
struct NameJSONExtractBool { static constexpr auto name{"JSONExtractBool"}; };
struct NameJSONExtractString { static constexpr auto name{"JSONExtractString"}; };
struct NameJSONExtract { static constexpr auto name{"JSONExtract"}; };
struct NameJSONExtractKeysAndValues { static constexpr auto name{"JSONExtractKeysAndValues"}; };
struct NameJSONExtractRaw { static constexpr auto name{"JSONExtractRaw"}; };
struct NameJSONExtractArrayRaw { static constexpr auto name{"JSONExtractArrayRaw"}; };
struct NameJSONExtractKeysAndValuesRaw { static constexpr auto name{"JSONExtractKeysAndValuesRaw"}; };
struct NameJSONExtractKeys { static constexpr auto name{"JSONExtractKeys"}; };
struct NameJSONExtractLeafValues { static constexpr auto name{"JSONExtractLeafValues"}; };
struct NameJSONExtractLeafPathsAndValues { static constexpr auto name{"JSONExtractLeafPathsAndValues"}; };

// Case-insensitive variants
struct NameJSONExtractIntCaseInsensitive { static constexpr auto name{"JSONExtractIntCaseInsensitive"}; };
struct NameJSONExtractUIntCaseInsensitive { static constexpr auto name{"JSONExtractUIntCaseInsensitive"}; };
struct NameJSONExtractFloatCaseInsensitive { static constexpr auto name{"JSONExtractFloatCaseInsensitive"}; };
struct NameJSONExtractBoolCaseInsensitive { static constexpr auto name{"JSONExtractBoolCaseInsensitive"}; };
struct NameJSONExtractStringCaseInsensitive { static constexpr auto name{"JSONExtractStringCaseInsensitive"}; };
struct NameJSONExtractCaseInsensitive { static constexpr auto name{"JSONExtractCaseInsensitive"}; };
struct NameJSONExtractKeysAndValuesCaseInsensitive { static constexpr auto name{"JSONExtractKeysAndValuesCaseInsensitive"}; };
struct NameJSONExtractRawCaseInsensitive { static constexpr auto name{"JSONExtractRawCaseInsensitive"}; };
struct NameJSONExtractArrayRawCaseInsensitive { static constexpr auto name{"JSONExtractArrayRawCaseInsensitive"}; };
struct NameJSONExtractKeysAndValuesRawCaseInsensitive { static constexpr auto name{"JSONExtractKeysAndValuesRawCaseInsensitive"}; };
struct NameJSONExtractKeysCaseInsensitive { static constexpr auto name{"JSONExtractKeysCaseInsensitive"}; };


template <typename JSONParser>
class JSONHasImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> UInt8";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &) { return std::make_shared<DataTypeUInt8>(); }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element &, std::string_view, const FormatSettings &, String &)
    {
        ColumnVector<UInt8> & col_vec = assert_cast<ColumnVector<UInt8> &>(dest);
        col_vec.insertValue(1);
        return true;
    }
};


template <typename JSONParser>
class IsValidJSONImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String) -> UInt8";

    static DataTypePtr getReturnType(const char * function_name, const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 1)
        {
            /// IsValidJSON() shouldn't get parameters other than JSON.
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} needs exactly one argument",
                            String(function_name));
        }
        return std::make_shared<DataTypeUInt8>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName &) { return 0; }

    static bool insertResultToColumn(IColumn & dest, const Element &, std::string_view, const FormatSettings &, String &)
    {
        /// This function is called only if JSON is valid.
        /// If JSON isn't valid then `FunctionJSON::Executor::run()` adds default value (=zero) to `dest` without calling this function.
        ColumnVector<UInt8> & col_vec = assert_cast<ColumnVector<UInt8> &>(dest);
        col_vec.insertValue(1);
        return true;
    }
};


template <typename JSONParser>
class JSONLengthImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> UInt64";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_shared<DataTypeUInt64>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings &, String &)
    {
        size_t size = 0;
        if (element.isArray())
            size = element.getArray().size();
        else if (element.isObject())
            size = element.getObject().size();
        else
            return false;

        ColumnVector<UInt64> & col_vec = assert_cast<ColumnVector<UInt64> &>(dest);
        col_vec.insertValue(size);
        return true;
    }
};


template <typename JSONParser>
class JSONKeyImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> String";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_shared<DataTypeString>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element &, std::string_view last_key, const FormatSettings &, String &)
    {
        if (last_key.empty())
            return false;
        ColumnString & col_str = assert_cast<ColumnString &>(dest);
        col_str.insertData(last_key.data(), last_key.size());
        return true;
    }
};


template <typename JSONParser>
class JSONTypeImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature
        = "(String, ...) -> Enum8('Array' = 91, 'Object' = 123, 'String' = 34, 'Int64' = 105, 'UInt64' = 117, 'Double' = 100, 'Bool' = 98, 'Null' = 0)";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        static const DataTypeEnum<Int8>::Values values = {
            {"Array", '['},
            {"Object", '{'},
            {"String", '"'},
            {"Int64", 'i'},
            {"UInt64", 'u'},
            {"Double", 'd'},
            {"Bool", 'b'},
            {"Null", 0}, /// the default value for the column.
        };
        return std::make_shared<DataTypeEnum<Int8>>(values);
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings &, String &)
    {
        UInt8 type = 0;
        switch (element.type())
        {
            case ElementType::INT64:
                type = 'i';
                break;
            case ElementType::UINT64:
                type = 'u';
                break;
            case ElementType::DOUBLE:
                type = 'd';
                break;
            case ElementType::STRING:
                type = '"';
                break;
            case ElementType::ARRAY:
                type = '[';
                break;
            case ElementType::OBJECT:
                type = '{';
                break;
            case ElementType::BOOL:
                type = 'b';
                break;
            case ElementType::NULL_VALUE:
                type = 0;
                break;
        }

        ColumnVector<Int8> & col_vec = assert_cast<ColumnVector<Int8> &>(dest);
        col_vec.insertValue(type);
        return true;
    }
};


template <typename JSONParser, typename NumberType>
class JSONExtractNumericImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature =
        std::is_same_v<NumberType, Int64>  ? "(String, ...) -> Int64"  :
        std::is_same_v<NumberType, UInt64> ? "(String, ...) -> UInt64" :
                                             "(String, ...) -> Float64";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_shared<DataTypeNumber<NumberType>>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static const std::unique_ptr<JSONExtractTreeNode<JSONParser>> & getInsertNode()
    {
        static const std::unique_ptr<JSONExtractTreeNode<JSONParser>> node = buildJSONExtractTree<JSONParser>(std::make_shared<DataTypeNumber<NumberType>>());
    }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String & error)
    {
        NumberType value;

        if (!tryGetNumericValueFromJSONElement<JSONParser, NumberType>(value, element, /*convert_bool_to_number=*/false, /*allow_type_conversion=*/true, /*no_int_truncation_from_double=*/false, format_settings.precise_float_parsing, error))
            return false;
        auto & col_vec = assert_cast<ColumnVector<NumberType> &>(dest);
        col_vec.insertValue(value);
        return true;
    }
};


template <typename JSONParser>
using JSONExtractInt64Impl = JSONExtractNumericImpl<JSONParser, Int64>;
template <typename JSONParser>
using JSONExtractUInt64Impl = JSONExtractNumericImpl<JSONParser, UInt64>;
template <typename JSONParser>
using JSONExtractFloat64Impl = JSONExtractNumericImpl<JSONParser, Float64>;


template <typename JSONParser>
class JSONExtractBoolImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> UInt8";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_shared<DataTypeUInt8>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings &, String &)
    {
        bool value = false;
        switch (element.type())
        {
            case ElementType::BOOL:
                value = element.getBool();
                break;
            case ElementType::INT64:
                value = element.getInt64() != 0;
                break;
            case ElementType::UINT64:
                value = element.getUInt64() != 0;
                break;
            default:
                return false;
        }

        auto & col_vec = assert_cast<ColumnVector<UInt8> &>(dest);
        col_vec.insertValue(static_cast<UInt8>(value));
        return true;
    }
};

template <typename JSONParser>
class JSONExtractRawImpl;

template <typename JSONParser>
class JSONExtractStringImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> String";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_shared<DataTypeString>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String & error)
    {
        if (element.isNull())
            return false;

        if (!element.isString())
            return JSONExtractRawImpl<JSONParser>::insertResultToColumn(dest, element, {}, format_settings, error);

        auto str = element.getString();
        ColumnString & col_str = assert_cast<ColumnString &>(dest);
        col_str.insertData(str.data(), str.size());
        return true;
    }
};

template <typename JSONParser>
class JSONExtractImpl
{
public:
    using Element = typename JSONParser::Element;

    /// Declarative signature — the last argument is a constant string with the
    /// type name; the result is the type produced by `typeFromString` on that
    /// name. The optional middle arguments are JSON-pointer-like index/key
    /// selectors. The signature is documentation-only because the function's
    /// `build()` constructs the return type itself.
    static constexpr auto signature = "(String, ..., const t String) -> typeFromString(t)";

    static DataTypePtr getReturnType(const char * function_name, const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() < 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} requires at least two arguments", String(function_name));

        const auto & col = arguments.back();
        const auto * col_type_const = typeid_cast<const ColumnConst *>(col.column.get());
        if (!col_type_const || !isString(col.type))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                            "The last argument of function {} should "
                            "be a constant string specifying the return data type, illegal value: {}",
                            String(function_name), col.name);

        return DataTypeFactory::instance().get(col_type_const->getValue<String>());
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 2; }

    void prepare(const char * function_name, const ColumnsWithTypeAndName &, const DataTypePtr & result_type)
    {
        extract_tree = buildJSONExtractTree<JSONParser>(result_type, function_name);
        insert_settings.insert_default_on_invalid_elements_in_complex_types = true;
    }

    bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String & error)
    {
        return extract_tree->insertResultToColumn(dest, element, insert_settings, format_settings, error);
    }

protected:
    std::unique_ptr<JSONExtractTreeNode<JSONParser>> extract_tree;
    JSONExtractInsertSettings insert_settings;
};


template <typename JSONParser>
class JSONExtractKeysAndValuesImpl
{
public:
    using Element = typename JSONParser::Element;

    /// Declarative signature — keys are strings; values get parsed via the
    /// trailing constant type-name argument. Result is `Array(Tuple(String,
    /// typeFromString(t)))`. Documentation-only (the function's `build()`
    /// constructs the return type itself).
    static constexpr auto signature = "(String, ..., const t String) -> Array(Tuple(String, typeFromString(t)))";

    static DataTypePtr getReturnType(const char * function_name, const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() < 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} requires at least two arguments", String(function_name));

        const auto & col = arguments.back();
        const auto * col_type_const = typeid_cast<const ColumnConst *>(col.column.get());
        if (!col_type_const || !isString(col.type))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                            "The last argument of function {} should "
                            "be a constant string specifying the values' data type, illegal value: {}",
                            String(function_name), col.name);

        DataTypePtr key_type = std::make_unique<DataTypeString>();
        DataTypePtr value_type = DataTypeFactory::instance().get(col_type_const->getValue<String>());
        DataTypePtr tuple_type = std::make_unique<DataTypeTuple>(DataTypes{key_type, value_type});
        return std::make_unique<DataTypeArray>(tuple_type);
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 2; }

    void prepare(const char * function_name, const ColumnsWithTypeAndName &, const DataTypePtr & result_type)
    {
        const auto tuple_type = typeid_cast<const DataTypeArray *>(result_type.get())->getNestedType();
        const auto value_type = typeid_cast<const DataTypeTuple *>(tuple_type.get())->getElements()[1];
        extract_tree = buildJSONExtractTree<JSONParser>(value_type, function_name);
        insert_settings.insert_default_on_invalid_elements_in_complex_types = true;
    }

    bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String & error)
    {
        if (!element.isObject())
            return false;

        auto object = element.getObject();

        auto & col_arr = assert_cast<ColumnArray &>(dest);
        auto & col_tuple = assert_cast<ColumnTuple &>(col_arr.getData());
        size_t old_size = col_tuple.size();
        auto & col_key = assert_cast<ColumnString &>(col_tuple.getColumn(0));
        auto & col_value = col_tuple.getColumn(1);

        for (const auto & [key, value] : object)
        {
            if (extract_tree->insertResultToColumn(col_value, value, insert_settings, format_settings, error))
                col_key.insertData(key.data(), key.size());
        }

        if (col_tuple.size() == old_size)
            return false;

        col_arr.getOffsets().push_back(col_tuple.size());
        return true;
    }

private:
    std::unique_ptr<JSONExtractTreeNode<JSONParser>> extract_tree;
    JSONExtractInsertSettings insert_settings;
};


template <typename JSONParser>
class JSONExtractRawImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> String";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_shared<DataTypeString>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String & error)
    {
        ColumnString & col_str = assert_cast<ColumnString &>(dest);
        auto & chars = col_str.getChars();
        size_t prev_chars_size = chars.size();
        bool written = false;
        {
            WriteBufferFromVector<ColumnString::Chars> buf(chars, AppendModeTag());
            written = jsonElementToString<JSONParser>(element, buf, format_settings, format_settings.json.max_depth);
        }
        /// A value nested deeper than the limit cannot be rendered whole: a failure to extract it.
        if (!written)
        {
            chars.resize_assume_reserved(prev_chars_size);
            error = fmt::format("Maximum JSON depth ({}) exceeded. Consider raising input_format_json_max_depth setting.", format_settings.json.max_depth);
            return false;
        }
        col_str.getOffsets().push_back(chars.size());
        return true;
    }
};


template <typename JSONParser>
class JSONExtractArrayRawImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> Array(String)";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String & error)
    {
        if (!element.isArray())
            return false;

        auto array = element.getArray();
        ColumnArray & col_res = assert_cast<ColumnArray &>(dest);

        for (auto value : array)
        {
            /// The result keeps one element per array element, also where one cannot be rendered.
            if (!JSONExtractRawImpl<JSONParser>::insertResultToColumn(col_res.getData(), value, {}, format_settings, error))
                col_res.getData().insertDefault();
        }

        col_res.getOffsets().push_back(col_res.getOffsets().back() + array.size());
        return true;
    }
};


template <typename JSONParser>
class JSONExtractKeysAndValuesRawImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> Array(Tuple(String, String))";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        DataTypePtr string_type = std::make_unique<DataTypeString>();
        DataTypePtr tuple_type = std::make_unique<DataTypeTuple>(DataTypes{string_type, string_type});
        return std::make_unique<DataTypeArray>(tuple_type);
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String & error)
    {
        if (!element.isObject())
            return false;

        auto object = element.getObject();

        auto & col_arr = assert_cast<ColumnArray &>(dest);
        auto & col_tuple = assert_cast<ColumnTuple &>(col_arr.getData());
        auto & col_key = assert_cast<ColumnString &>(col_tuple.getColumn(0));
        auto & col_value = assert_cast<ColumnString &>(col_tuple.getColumn(1));

        for (const auto & [key, value] : object)
        {
            col_key.insertData(key.data(), key.size());
            /// Keep one value per key even where the value cannot be rendered.
            if (!JSONExtractRawImpl<JSONParser>::insertResultToColumn(col_value, value, {}, format_settings, error))
                col_value.insertDefault();
        }

        col_arr.getOffsets().push_back(col_arr.getOffsets().back() + object.size());
        return true;
    }
};

template <typename JSONParser>
class JSONExtractKeysImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = "(String, ...) -> Array(String)";

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &)
    {
        return std::make_unique<DataTypeArray>(std::make_shared<DataTypeString>());
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings &, String &)
    {
        if (!element.isObject())
            return false;

        auto object = element.getObject();

        ColumnArray & col_res = assert_cast<ColumnArray &>(dest);
        auto & col_key = assert_cast<ColumnString &>(col_res.getData());

        for (const auto & [key, value] : object)
        {
            col_key.insertData(key.data(), key.size());
        }

        col_res.getOffsets().push_back(col_res.getOffsets().back() + object.size());
        return true;
    }
};

/// Walks a JSON object and emits one entry per scalar leaf (`null` is not a leaf).
/// Arguments after the JSON are options (not path keys): `skip_regex` and `arrays`, both constant strings.
/// With `with_paths` the result is `Array(Tuple(path String, value String))`, otherwise `Array(String)`.
template <typename JSONParser, bool with_paths>
class JSONExtractLeafImpl
{
public:
    using Element = typename JSONParser::Element;
    static constexpr auto signature = with_paths ? "(String [, String [, String]]) -> Array(Tuple(path String, value String))"
                                                 : "(String [, String [, String]]) -> Array(String)";

    /// The options are constant arguments, see `ExecutableFunctionJSON::getArgumentsThatAreAlwaysConstant`.
    static constexpr size_t number_of_constant_arguments = 2;

    /// The result must not depend on the session, because the function can be an index expression,
    /// which is computed at insert, at merge and at query time with different settings.
    static constexpr bool ignores_allow_simdjson = true;

    static DataTypePtr getReturnType(const char * function_name, const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.empty() || arguments.size() > 3)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires from 1 to 3 arguments: json [, skip_regex [, arrays]], got {}",
                function_name,
                arguments.size());

        if (isObject(arguments[0].type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The first argument of function {} should be a string containing JSON, illegal type: {}. "
                "Use the function JSONAllValues for the JSON type",
                function_name,
                arguments[0].type->getName());

        if (!isString(removeLowCardinality(arguments[0].type)) && !isNothing(arguments[0].type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The first argument of function {} should be a String containing JSON, illegal type: {}",
                function_name,
                arguments[0].type->getName());

        for (size_t i = 1; i < arguments.size(); ++i)
        {
            if (isNothing(arguments[i].type))
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN, "Argument {} of function {} should be a constant String, got NULL", i + 1, function_name);
            if (!isString(removeLowCardinality(arguments[i].type)))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Argument {} of function {} should be a constant String, illegal type: {}",
                    i + 1,
                    function_name,
                    arguments[i].type->getName());
        }

        DataTypePtr string_type = std::make_shared<DataTypeString>();
        if constexpr (with_paths)
        {
            DataTypePtr tuple_type = std::make_shared<DataTypeTuple>(DataTypes{string_type, string_type}, Names{"path", "value"});
            return std::make_shared<DataTypeArray>(tuple_type);
        }
        else
            return std::make_shared<DataTypeArray>(string_type);
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName &) { return 0; }

    void prepare(const char * function_name, const ColumnsWithTypeAndName & arguments, const DataTypePtr &)
    {
        if (arguments.size() > 1)
        {
            String skip_regex = getConstantStringOption(function_name, arguments[1]);
            if (!skip_regex.empty())
            {
                re2::RE2::Options options;
                options.set_log_errors(false);
                skip_matcher = std::make_unique<re2::RE2>(skip_regex, options);
                if (!skip_matcher->ok())
                    throw Exception(
                        ErrorCodes::CANNOT_COMPILE_REGEXP,
                        "Cannot compile regular expression '{}' in function {}: {}",
                        skip_regex,
                        function_name,
                        skip_matcher->error());
            }
        }

        build_paths = with_paths || skip_matcher;

        if (arguments.size() > 2)
        {
            String arrays_mode = getConstantStringOption(function_name, arguments[2]);
            if (arrays_mode == "skip")
                arrays = ArraysMode::Skip;
            else if (arrays_mode == "string")
                arrays = ArraysMode::String;
            else if (arrays_mode == "elements")
                arrays = ArraysMode::Elements;
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Third argument of function {} should be one of 'skip', 'string', 'elements', got '{}'",
                    function_name,
                    arrays_mode);
        }
    }

    bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String &)
    {
        if (!element.isObject())
            return false;

        auto & col_arr = assert_cast<ColumnArray &>(dest);
        size_t old_size = col_arr.getData().size();

        String path;
        walkObject(element, path, false, col_arr.getData(), format_settings);

        col_arr.getOffsets().push_back(col_arr.getOffsets().back() + (col_arr.getData().size() - old_size));
        return true;
    }

private:
    enum class ArraysMode
    {
        Skip,
        String,
        Elements,
    };

    static String getConstantStringOption(const char * function_name, const ColumnWithTypeAndName & argument)
    {
        const auto * col_const = typeid_cast<const ColumnConst *>(argument.column.get());
        if (!col_const || col_const->isNullAt(0))
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN, "Options of function {} should be constant non-NULL strings", function_name);
        return col_const->getValue<String>();
    }

    /// Always a partial match, independent of `type_json_use_partial_match_to_skip_paths_by_regexp`, see `ignores_allow_simdjson`.
    [[nodiscard]] bool isSkipped(const String & path) const
    {
        return skip_matcher && re2::RE2::PartialMatch(path, *skip_matcher);
    }

    void walkObject(const Element & object_element, String & path, bool has_parent, IColumn & dest, const FormatSettings & format_settings)
    {
        checkStackSize();

        for (const auto & [key, value] : object_element.getObject())
        {
            size_t old_path_size = path.size();
            if (build_paths)
            {
                if (has_parent)
                    path += '.';
                /// Dots in keys are never escaped, unlike the `JSON` data type with `json_type_escape_dots_in_keys`.
                /// A setting would make the paths, and so the `skip_regex` matches, differ between the index and the query.
                path.append(key);
            }

            walkValue(value, path, dest, format_settings);
            path.resize(old_path_size);
        }
    }

    void walkValue(const Element & value, String & path, IColumn & dest, const FormatSettings & format_settings)
    {
        if (value.isNull() || isSkipped(path))
            return;

        if (value.isObject())
        {
            walkObject(value, path, true, dest, format_settings);
            return;
        }

        if (value.isArray())
        {
            if (arrays == ArraysMode::String)
            {
                insertLeaf(dest, path, value, format_settings);
                return;
            }

            if (arrays == ArraysMode::Elements)
            {
                checkStackSize();

                size_t old_path_size = path.size();
                size_t index = 0;
                for (const auto & array_element : value.getArray())
                {
                    if (build_paths)
                    {
                        path += '[';
                        path += std::to_string(index++);
                        path += ']';
                    }
                    walkValue(array_element, path, dest, format_settings);
                    path.resize(old_path_size);
                }
            }
            return;
        }

        insertLeaf(dest, path, value, format_settings);
    }

    static void insertLeaf(IColumn & dest, const String & path, const Element & value, const FormatSettings & format_settings)
    {
        ColumnString * col_path = nullptr;
        ColumnString * col_value = nullptr;
        if constexpr (with_paths)
        {
            auto & col_tuple = assert_cast<ColumnTuple &>(dest);
            col_path = &assert_cast<ColumnString &>(col_tuple.getColumn(0));
            col_value = &assert_cast<ColumnString &>(col_tuple.getColumn(1));
        }
        else
            col_value = &assert_cast<ColumnString &>(dest);

        if constexpr (with_paths)
            col_path->insertData(path.data(), path.size());

        if (value.isString())
        {
            std::string_view str = value.getString();
            col_value->insertData(str.data(), str.size());
        }
        else
        {
            /// No depth limit, so the result does not depend on `input_format_json_max_depth`.
            /// The parse limit of simdjson (nesting below 1024) bounds the recursion; `checkStackSize` guards RapidJSON.
            auto & chars = col_value->getChars();
            {
                WriteBufferFromVector<ColumnString::Chars> buf(chars, AppendModeTag());
                jsonElementToString<JSONParser>(value, buf, format_settings, /* max_depth = */ 0);
            }
            col_value->getOffsets().push_back(chars.size());
        }
    }

    std::unique_ptr<re2::RE2> skip_matcher;
    /// The path is needed only for the result and for `skip_regex`; building it costs a string append per member.
    bool build_paths = with_paths;
    ArraysMode arrays = ArraysMode::Elements;
};

template <typename JSONParser>
using JSONExtractLeafValuesImpl = JSONExtractLeafImpl<JSONParser, false>;

template <typename JSONParser>
using JSONExtractLeafPathsAndValuesImpl = JSONExtractLeafImpl<JSONParser, true>;

REGISTER_FUNCTION(JSON)
{
    /// JSONHas
    {
        FunctionDocumentation::Description description = R"(
Checks for the existence of the provided value(s) in the JSON document.
        )";
        FunctionDocumentation::Syntax syntax = "JSONHas(json[ ,indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"[ ,indices_or_keys, ...]", "A list of zero or more arguments.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns `1` if the value exists in `json`, otherwise `0`", {"UInt8"}};
        FunctionDocumentation::Examples example = {
        {
            "Usage example",
            R"(
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 1;
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 4) = 0;
            )",
            R"(
1
1
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONHas, JSONHasImpl>>(documentation);
    }

    /// isValidJSON
    {
        FunctionDocumentation::Description description = R"(
Checks that the string passed is valid JSON.
        )";
        FunctionDocumentation::Syntax syntax = "isValidJSON(json)";
        FunctionDocumentation::Arguments argument = {{"json", "JSON string to validate, or a `JSON` object.", {"String", "JSON"}}};
        FunctionDocumentation::ReturnedValue returned_value = {"Returns `1` if the string is valid JSON, otherwise `0`.", {"UInt8"}};
        FunctionDocumentation::Examples example = {
        {
            "Usage example",
            R"(
SELECT isValidJSON('{"a": "hello", "b": [-100, 200.0, 300]}') = 1;
SELECT isValidJSON('not JSON') = 0;
            )",
            R"(
1
1
            )"
        },
        {
            "Using integers to access both JSON arrays and JSON objects",
            R"(
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', 0);
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', 1);
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', 2);
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', -1);
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', -2);
SELECT JSONHas('{"a": "hello", "b": [-100, 200.0, 300]}', 3);
            )",
            R"(
0
1
1
1
1
0
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, argument, {}, returned_value, example, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameIsValidJSON, IsValidJSONImpl>>(documentation);
    }

    /// JSONLength
    {
        FunctionDocumentation::Description description = R"(
Return the length of a JSON array or a JSON object.
If the value does not exist or has the wrong type, `0` will be returned.
        )";
        FunctionDocumentation::Syntax syntax = "JSONLength(json [, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"[, indices_or_keys, ...]", "Optional. A list of zero or more arguments.", {"String", "(U)Int8/16/32/64"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the length of the JSON array or JSON object, otherwise returns `0` if the value does not exist or has the wrong type.", {"UInt64"}};
        FunctionDocumentation::Examples example = {
        {
            "Usage example",
            R"(
SELECT JSONLength('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 3;
SELECT JSONLength('{"a": "hello", "b": [-100, 200.0, 300]}') = 2;
            )",
            R"(
1
1
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONLength, JSONLengthImpl>>(documentation);
    }
    {
        FunctionDocumentation::Description description = R"(
Returns the key of a JSON object field by its index (1-based). If the JSON is passed as a string, it is parsed first. The second argument is a JSON path to navigate into nested objects. The function returns the key name at the specified position.
        )";
        FunctionDocumentation::Syntax syntax = "JSONKey(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object. A `JSON` object does not keep the order of the keys of an object, so on a `JSON` column the keys are seen in the order in which the column stores them.", {"String", "JSON"}},
            {"indices_or_keys", "Optional list of indices or keys specifying a path to a nested element. Each argument can be either a string (access by key) or an integer (access by index starting from 1).", {"String", "Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the key name at the specified position in the JSON object.", {"String"}};
        FunctionDocumentation::Examples example = {
            {
                "Usage example",
                R"(SELECT JSONKey('{"a": "hello", "b": [-100, 200.0, 300]}', 1);)",
                R"(a)"
            }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONKey, JSONKeyImpl>>(documentation);
    }

    /// JSONType
    {
        FunctionDocumentation::Description description = R"(
Return the type of a JSON value. If the value does not exist, `Null=0` will be returned.
        )";
        FunctionDocumentation::Syntax syntax = "JSONType(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"json[, indices_or_keys, ...]", "A list of zero or more arguments, each of which can be either string or integer.", {"String", "(U)Int8/16/32/64"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the type of a JSON value as a string, otherwise if the value doesn't exist it returns `Null=0`", {"Enum"}};
        FunctionDocumentation::Examples example = {
        {
            "Usage example",
            R"(
SELECT JSONType('{"a": "hello", "b": [-100, 200.0, 300]}') = 'Object';
SELECT JSONType('{"a": "hello", "b": [-100, 200.0, 300]}', 'a') = 'String';
SELECT JSONType('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 'Array';
            )",
            R"(
1
1
1
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONType, JSONTypeImpl>>(documentation);
    }
    /// JSONExtractInt
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of Int type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractInt(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns an Int value if it exists, otherwise returns `0`.", {"Int64"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractInt('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 1) AS res;
            )",
            R"(
┌──res─┐
│ -100 │
└──────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractInt, JSONExtractInt64Impl>>(documentation);
    }

    /// JSONExtractUInt
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of UInt type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractUInt(json [, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a UInt value if it exists, otherwise returns `0`.", {"UInt64"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractUInt('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', -1) AS res;
            )",
            R"(
┌─res─┐
│ 300 │
└─────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractUInt, JSONExtractUInt64Impl>>(documentation);
    }

    /// JSONExtractFloat
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of Float type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractFloat(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a Float value if it exists, otherwise returns `0`.", {"Float64"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractFloat('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 2) AS res;
            )",
            R"(
┌─res─┐
│ 200 │
└─────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractFloat, JSONExtractFloat64Impl>>(documentation);
    }

    /// JSONExtractBool
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of Bool type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractBool(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a Bool value if it exists, otherwise returns `0`.", {"Bool"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractBool('{"passed": true}', 'passed') AS res;
            )",
            R"(
┌─res─┐
│   1 │
└─────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractBool, JSONExtractBoolImpl>>(documentation);
    }

    /// JSONExtractString
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of String type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractString(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a String value if it exists, otherwise returns an empty string.", {"String"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractString('{"a": "hello", "b": [-100, 200.0, 300]}', 'a') AS res;
            )",
            R"(
┌─res───┐
│ hello │
└───────┘
            )"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractString, JSONExtractStringImpl>>(documentation);
    }

    /// JSONExtract
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value with given ClickHouse data type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtract(json[, indices_or_keys, ...], return_type)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}},
            {"return_type", "ClickHouse data type to return.", {"String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of specified ClickHouse data type if possible, otherwise returns the default value for that type.", {}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtract('{"a": "hello", "b": [-100, 200.0, 300]}', 'Tuple(String, Array(Float64))') AS res;
            )",
            R"(
┌─res──────────────────────┐
│ ('hello',[-100,200,300]) │
└──────────────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {19, 14};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtract, JSONExtractImpl>>(documentation);
    }

    /// JSONExtractKeysAndValues
    {
        FunctionDocumentation::Description description = R"(
Parses key-value pairs from a JSON where the values are of the given ClickHouse data type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractKeysAndValues(json[, indices_or_keys, ...], value_type)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object. A `JSON` object does not keep the order of the keys of an object, so on a `JSON` column the keys are seen in the order in which the column stores them.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}},
            {"value_type", "ClickHouse data type of the values.", {"String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns an array of tuples with the parsed key-value pairs.", {"Array(Tuple(String, value_type))"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractKeysAndValues('{"x": {"a": 5, "b": 7, "c": 11}}', 'x', 'Int8') AS res
        )",
            R"(
┌─res────────────────────────┐
│ [('a',5),('b',7),('c',11)] │
└────────────────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractKeysAndValues, JSONExtractKeysAndValuesImpl>>(documentation);
    }

    /// JSONExtractRaw
    {
        FunctionDocumentation::Description description = R"(
Returns a part of JSON as unparsed string.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractRaw(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the part of JSON as an unparsed string. If the part does not exist or has a wrong type, an empty string will be returned.", {"String"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractRaw('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') AS res;
            )",
            R"(
┌─res────────────┐
│ [-100,200,300] │
└────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractRaw, JSONExtractRawImpl>>(documentation);
    }

    /// JSONExtractArrayRaw
    {
        FunctionDocumentation::Description description = R"(
Returns an array with elements of JSON array, each represented as unparsed string.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractArrayRaw(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns an array of strings with JSON array elements. If the part is not an array or does not exist, an empty array will be returned.", {"Array(String)"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractArrayRaw('{"a": "hello", "b": [-100, 200.0, "hello"]}', 'b') AS res;
            )",
            R"(
┌─res──────────────────────┐
│ ['-100','200','"hello"'] │
└──────────────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractArrayRaw, JSONExtractArrayRawImpl>>(documentation);
    }

    /// JSONExtractKeysAndValuesRaw
    {
        FunctionDocumentation::Description description = R"(
Returns an array of tuples with keys and values from a JSON object. All values are represented as unparsed strings.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractKeysAndValuesRaw(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object. A `JSON` object does not keep the order of the keys of an object, so on a `JSON` column the keys are seen in the order in which the column stores them.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns an array of tuples with parsed key-value pairs where values are unparsed strings.", {"Array(Tuple(String, String))"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractKeysAndValuesRaw('{"a": [-100, 200.0], "b": "hello"}') AS res;
            )",
            R"(
┌─res──────────────────────────────────┐
│ [('a','[-100,200]'),('b','"hello"')] │
└──────────────────────────────────────┘
            )"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {20, 4};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractKeysAndValuesRaw, JSONExtractKeysAndValuesRawImpl>>(documentation);
    }

    /// JSONExtractKeys
    {
        FunctionDocumentation::Description description = R"(
Parses a JSON string and extracts the keys.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractKeys(json[, indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object. A `JSON` object does not keep the order of the keys of an object, so on a `JSON` column the keys are seen in the order in which the column stores them.", {"String", "JSON"}},
            {"indices_or_keys", "A list of zero or more arguments each of which can be either string or integer.", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns an array with the keys of the JSON object.", {"Array(String)"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSONExtractKeys('{"a": "hello", "b": [-100, 200.0, 300]}') AS res;
            )",
            R"(
┌─res───────┐
│ ['a','b'] │
└───────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {21, 11};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractKeys, JSONExtractKeysImpl>>(documentation);
    }
}

REGISTER_FUNCTION(JSONExtractCaseInsensitive)
{
    /// JSONExtractIntCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of Int type using case-insensitive key matching. This function is similar to [`JSONExtractInt`](#JSONExtractInt).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractIntCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the field. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the extracted Int value, 0 if not found or cannot be converted.", {"Int64"}};
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractIntCaseInsensitive('{"Value": 123}', 'value'))", "123"},
            {"nested", R"(SELECT JSONExtractIntCaseInsensitive('{"DATA": {"COUNT": 42}}', 'data', 'Count'))", "42"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractIntCaseInsensitive, JSONExtractInt64Impl, true>>(documentation);
    }

    /// JSONExtractUIntCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of UInt type using case-insensitive key matching. This function is similar to [`JSONExtractUInt`](#JSONExtractUInt).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractUIntCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the field. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the extracted UInt value, 0 if not found or cannot be converted.",
            {"UInt64"}
        };
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractUIntCaseInsensitive('{"COUNT": 789}', 'count'))", "789"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractUIntCaseInsensitive, JSONExtractUInt64Impl, true>>(documentation);
    }

    /// JSONExtractFloatCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of Float type using case-insensitive key matching. This function is similar to [`JSONExtractFloat`](#JSONExtractFloat).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractFloatCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the field. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the extracted Float value, 0 if not found or cannot be converted.",
            {"Float64"}
        };
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractFloatCaseInsensitive('{"Price": 12.34}', 'PRICE'))", "12.34"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractFloatCaseInsensitive, JSONExtractFloat64Impl, true>>(documentation);
    }

    /// JSONExtractBoolCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a boolean value using case-insensitive key matching. This function is similar to [`JSONExtractBool`](#JSONExtractBool).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractBoolCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the field. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the extracted boolean value (1 for true, 0 for false), 0 if not found.",
            {"UInt8"}
        };
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractBoolCaseInsensitive('{"IsActive": true}', 'isactive'))", "1"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractBoolCaseInsensitive, JSONExtractBoolImpl, true>>(documentation);
    }

    /// JSONExtractStringCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a string using case-insensitive key matching. This function is similar to [`JSONExtractString`](#JSONExtractString).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractStringCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the field. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the extracted string value, empty string if not found.",
            {"String"}
        };
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractStringCaseInsensitive('{"ABC": "def"}', 'abc'))", "def"},
            {"nested", R"(SELECT JSONExtractStringCaseInsensitive('{"User": {"Name": "John"}}', 'user', 'name'))", "John"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractStringCaseInsensitive, JSONExtractStringImpl, true>>(documentation);
    }

    /// JSONExtractCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses JSON and extracts a value of the given ClickHouse data type using case-insensitive key matching. This function is similar to [`JSONExtract`](#JSONExtract).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractCaseInsensitive(json [, indices_or_keys...], return_type)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the field. Keys use case-insensitive matching", {"String", "(U)Int*"}},
            {"return_type", "The ClickHouse data type to extract", {"String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the extracted value in the specified data type.", {"Any"}};
        FunctionDocumentation::Examples examples = {
            {"int_type", R"(SELECT JSONExtractCaseInsensitive('{"Number": 123}', 'number', 'Int32'))", "123"},
            {"array_type", R"(SELECT JSONExtractCaseInsensitive('{"List": [1, 2, 3]}', 'list', 'Array(Int32)'))", "[1,2,3]"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractCaseInsensitive, JSONExtractImpl, true>>(documentation);
    }

    /// JSONExtractKeysAndValuesCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses key-value pairs from JSON using case-insensitive key matching. This function is similar to [`JSONExtractKeysAndValues`](#JSONExtractKeysAndValues).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractKeysAndValuesCaseInsensitive(json [, indices_or_keys...], value_type)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object. A `JSON` object does not keep the order of the keys of an object, so on a `JSON` column the keys are seen in the order in which the column stores them.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the object. Keys use case-insensitive matching", {"String", "(U)Int*"}},
            {"value_type", "The ClickHouse data type of the values", {"String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns an array of tuples containing key-value pairs.", {"Array(Tuple(String, T))"}};
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractKeysAndValuesCaseInsensitive('{"Name": "Alice", "AGE": 30}', 'String'))", "[('Name','Alice'),('AGE','30')]"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractKeysAndValuesCaseInsensitive, JSONExtractKeysAndValuesImpl, true>>(documentation);
    }

    /// JSONExtractRawCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Returns part of the JSON as an unparsed string using case-insensitive key matching. This function is similar to [`JSONExtractRaw`](#JSONExtractRaw).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractRawCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the field. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the raw JSON string of the extracted element.",
            {"String"}
        };
        FunctionDocumentation::Examples examples = {
            {"object", R"(SELECT JSONExtractRawCaseInsensitive('{"Object": {"key": "value"}}', 'OBJECT'))", R"({"key":"value"})"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractRawCaseInsensitive, JSONExtractRawImpl, true>>(documentation);
    }

    /// JSONExtractArrayRawCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Returns an array with elements of JSON array, each represented as unparsed string, using case-insensitive key matching. This function is similar to [`JSONExtractArrayRaw`](#JSONExtractArrayRaw).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractArrayRawCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the array. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns an array of raw JSON strings.",
            {"Array(String)"}
        };
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractArrayRawCaseInsensitive('{"Items": [1, 2, 3]}', 'ITEMS'))", "['1','2','3']"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractArrayRawCaseInsensitive, JSONExtractArrayRawImpl, true>>(documentation);
    }

    /// JSONExtractKeysAndValuesRawCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Extracts raw key-value pairs from JSON using case-insensitive key matching. This function is similar to [`JSONExtractKeysAndValuesRaw`](#JSONExtractKeysAndValuesRaw).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractKeysAndValuesRawCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object. A `JSON` object does not keep the order of the keys of an object, so on a `JSON` column the keys are seen in the order in which the column stores them.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the object. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns an array of tuples containing key-value pairs as raw strings.",
            {"Array(Tuple(String, String))"}
        };
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractKeysAndValuesRawCaseInsensitive('{"Name": "Alice", "AGE": 30}'))", "[('Name','\"Alice\"'),('AGE','30')]"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractKeysAndValuesRawCaseInsensitive, JSONExtractKeysAndValuesRawImpl, true>>(documentation);
    }

    /// JSONExtractKeysCaseInsensitive
    {
        FunctionDocumentation::Description description = R"(
Parses a JSON string and extracts the keys using case-insensitive key matching to navigate to nested objects. This function is similar to [`JSONExtractKeys`](#JSONExtractKeys).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractKeysCaseInsensitive(json [, indices_or_keys]...)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a `JSON` object. A `JSON` object does not keep the order of the keys of an object, so on a `JSON` column the keys are seen in the order in which the column stores them.", {"String", "JSON"}},
            {"indices_or_keys", "Optional. Indices or keys to navigate to the object. Keys use case-insensitive matching", {"String", "(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns an array of keys from the JSON object.",
            {"Array(String)"}
        };
        FunctionDocumentation::Examples examples = {
            {"basic", R"(SELECT JSONExtractKeysCaseInsensitive('{"Name": "Alice", "AGE": 30}'))", "['Name','AGE']"},
            {"nested", R"(SELECT JSONExtractKeysCaseInsensitive('{"User": {"name": "John", "AGE": 25}}', 'user'))", "['name','AGE']"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {25, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONExtractKeysCaseInsensitive, JSONExtractKeysImpl, true>>(documentation);
    }

    /// JSONExtractLeafValues
    {
        FunctionDocumentation::Description description = R"(
Parses a JSON string and returns the values of all scalar leaves of the top-level object as an array of strings, in document order.
A leaf is a string, number or boolean. `null`, empty objects and empty arrays produce no value.
Strings are returned unescaped, numbers and booleans as JSON text (the same as [`JSONExtractRaw`](#JSONExtractRaw) returns them).
If the JSON is invalid, or its top level is not an object, the result is an empty array.
If a key occurs several times, all its values are returned.

The path of a value is formed by the keys joined with `.`, and `[i]` for the index of an array element, for example `a.b`, `a[0]`, `a[0].b`, `a[0][1]`.
Keys are not escaped: a key `a.b` and a nested key `b` inside `a` give the same path `a.b`.
Unlike the `JSON` data type, the setting [`json_type_escape_dots_in_keys`](/reference/settings/formats/other#json_type_escape_dots_in_keys) does not apply.

The `skip_regex` is matched against every visited path (object members at any depth, members inside arrays, and array element paths such as `a[0]`).
A match skips the value and everything below it.
A partial match is enough, as in [`match`](/reference/functions/regular-functions/string-search-functions#match): use `^` and `$` to match the full path.
Unlike the `SKIP REGEXP` of the `JSON` data type, the setting [`type_json_use_partial_match_to_skip_paths_by_regexp`](/reference/settings/formats/type-json#type_json_use_partial_match_to_skip_paths_by_regexp) does not apply.

In the `'string'` mode, an array is returned whole, with no depth limit.

<Note>
The result does not depend on the settings, such as `allow_simdjson`, `input_format_json_max_depth` and `json_type_escape_dots_in_keys`.
So an index over the function gives the same rows as a full scan.
</Note>

Use [`JSONAllValues`](/reference/functions/regular-functions/json-functions#JSONAllValues) for columns of the `JSON` data type.
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractLeafValues(json[, skip_regex[, arrays]])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse.", {"String"}},
            {"skip_regex", "Optional. Constant regular expression ([re2](https://github.com/google/re2/wiki/Syntax) syntax). Paths that match are skipped together with everything below them. An empty string (default) skips nothing.", {"const String"}},
            {"arrays", "Optional. Constant, case-sensitive. How arrays are handled: `'skip'` produces nothing for arrays, `'string'` returns each array as one value in compact JSON, `'elements'` (default) walks the elements, and the element paths are `a[0]`, `a[1]` and so on.", {"const String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the values of the scalar leaves.",
            {"Array(String)"}
        };
        FunctionDocumentation::Examples examples = {
        {
            "Nested objects and arrays",
            R"(
SELECT JSONExtractLeafValues('{"a": {"b": "x", "c": 1.50}, "d": [true, null, {"e": "y"}], "f": null}') AS res;
            )",
            R"(
┌─res────────────────────┐
│ ['x','1.5','true','y'] │
└────────────────────────┘
            )"
        },
        {
            "Skipping paths",
            R"(
SELECT JSONExtractLeafValues('{"a": "x", "b_noindex": {"c": "y"}, "d": [{"e_noindex": "z", "f": "w"}]}', '.*_noindex$') AS res;
            )",
            R"(
┌─res───────┐
│ ['x','w'] │
└───────────┘
            )"
        },
        {
            "Arrays as strings",
            R"(
SELECT JSONExtractLeafValues('{"a": [1, 2], "b": "x"}', '', 'string') AS res;
            )",
            R"(
┌─res───────────┐
│ ['[1,2]','x'] │
└───────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {26, 11};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractLeafValues, JSONExtractLeafValuesImpl>>(documentation);
    }

    /// JSONExtractLeafPathsAndValues
    {
        FunctionDocumentation::Description description = R"(
The same as [`JSONExtractLeafValues`](#JSONExtractLeafValues), but returns a tuple `(path, value)` for every scalar leaf.
See the description of `JSONExtractLeafValues` for the rules of the paths and the arguments `skip_regex` and `arrays`.

<Note>
The result does not depend on the settings, such as `allow_simdjson`, `input_format_json_max_depth` and `json_type_escape_dots_in_keys`.
So an index over the function gives the same rows as a full scan.
</Note>
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractLeafPathsAndValues(json[, skip_regex[, arrays]])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse.", {"String"}},
            {"skip_regex", "Optional. Constant regular expression ([re2](https://github.com/google/re2/wiki/Syntax) syntax). Paths that match are skipped together with everything below them. An empty string (default) skips nothing.", {"const String"}},
            {"arrays", "Optional. Constant, case-sensitive. How arrays are handled: `'skip'`, `'string'` or `'elements'` (default).", {"const String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the paths and the values of the scalar leaves.",
            {"Array(Tuple(path String, value String))"}
        };
        FunctionDocumentation::Examples examples = {
        {
            "Paths and values",
            R"(
SELECT arrayMap(x -> (x.1, x.2), JSONExtractLeafPathsAndValues('{"a": {"b": "x"}, "c": [1, {"d": true}]}')) AS res;
            )",
            R"(
┌─res──────────────────────────────────────────┐
│ [('a.b','x'),('c[0]','1'),('c[1].d','true')] │
└──────────────────────────────────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {26, 11};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<JSONOverloadResolver<NameJSONExtractLeafPathsAndValues, JSONExtractLeafPathsAndValuesImpl>>(documentation);
    }
}

}

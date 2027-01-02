#include <type_traits>

#include <base/range.h>
#include <base/sanitizer_defs.h>

#include <Formats/JSONExtractTree.h>
#include <Formats/FormatFactory.h>

#include <Common/typeid_cast.h>
#include <Common/checkStackSize.h>
#include <Common/assert_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>
#include <Common/MakeIntrusive.h>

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
#include <Functions/FusedJSONFunctions.h>
#include <Common/FunctionDocumentation.h>

#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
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

/// One of the calls that `__JSONFused` evaluates on a document it has parsed, see `FunctionJSONHelpers::FusedExecutor`.
template <typename JSONParser>
class FusedJSONCall
{
public:
    using Element = typename JSONParser::Element;

    virtual ~FusedJSONCall() = default;

    /// Appends the result of the call on `document` to `to`. Like the function itself, it appends the default value
    /// of the result type if the document is invalid (`document` is null) or the call finds nothing in it.
    virtual void run(IColumn & to, const Element * document) = 0;
};

/// The arguments of one call evaluated by `__JSONFused`.
struct FusedJSONCallDescription
{
    String function_name;
    /// As the arguments of the function itself: the document first, then the constant arguments.
    ColumnsWithTypeAndName arguments;
};

/// Splits the arguments of `__JSONFused` into the calls it evaluates, see `FusedJSONFunctions.h`.
static VectorWithMemoryTracking<FusedJSONCallDescription> parseFusedJSONCalls(const ColumnsWithTypeAndName & arguments);

/// Defined after the implementations of all the functions that can be fused.
template <typename JSONParser>
static std::unique_ptr<FusedJSONCall<JSONParser>> createFusedJSONCall(
    const String & function_name,
    ColumnsWithTypeAndName arguments,
    const DataTypePtr & result_type,
    const FormatSettings & format_settings);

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
            MutableColumnPtr to{result_type->createColumn()};
            to->reserve(input_rows_count);

            if (arguments.empty())
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} requires at least one argument", String(Name::name));

            const auto & first_column = arguments[0];
            bool is_object_input = isObject(first_column.type);

            if (!isString(first_column.type) && !is_object_input)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "The first argument of function {} should be a string containing JSON or a JSON object, illegal type: "
                                "{}", String(Name::name), first_column.type->getName());

            /// For JSON/Object type input: use subcolumn extraction (constant string keys only).
            if (is_object_input)
                return runForObjectColumn<Name, Impl>(arguments, result_type, input_rows_count, format_settings);

            /// String input: parse JSON and extract values.
            const ColumnPtr & arg_json = first_column.column;
            const auto * col_json_const = typeid_cast<const ColumnConst *>(arg_json.get());
            const auto * col_json_string
                = typeid_cast<const ColumnString *>(col_json_const ? col_json_const->getDataColumnPtr().get() : arg_json.get());

            if (!col_json_string)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {}", arg_json->getName());

            ColumnString::CharsView chars = col_json_string->getChars();
            ColumnString::OffsetsView offsets = col_json_string->getOffsets();

            size_t num_index_arguments = Impl<JSONParser>::getNumberOfIndexArguments(arguments);
            VectorWithMemoryTracking<Move> moves = prepareMoves(Name::name, arguments, 1, num_index_arguments);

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
                impl.prepare(Name::name, arguments, result_type);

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
                    bool moves_ok = performMoves<JSONParser, case_insensitive>(arguments, i, document, moves, element, last_key);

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

    private:
        /// Helper to process ColumnObject directly using subcolumns.
        /// Only supports constant string path keys (no indexes or non-const keys).
        /// - Extract literal subcolumn (json.path) for scalar values
        /// - Extract subobject subcolumn (json.^`path`) for nested objects
        /// - Merge them row-by-row, preferring literal over subobject
        /// - Cast the result to the function's return type
        template <typename TName, template <typename> typename TImpl>
        static ColumnPtr runForObjectColumn(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            const FormatSettings & format_settings)
        {
            const auto & first_column = arguments[0];
            const auto & data_type_object = assert_cast<const DataTypeObject &>(*first_column.type);

            const auto * col_const = typeid_cast<const ColumnConst *>(first_column.column.get());
            const auto * col_object = typeid_cast<const ColumnObject *>(
                col_const ? col_const->getDataColumnPtr().get() : first_column.column.get());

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

                if (format_settings.json.json_type_escape_dots_in_keys)
                    key = escapeDotInJSONKey(key);

                if (!path.empty())
                    path += '.';
                path += key;
            }

            /// Expand ColumnConst to full column if needed.
            ColumnPtr object_column = col_const ? col_const->convertToFullColumn() : first_column.column;

            /// Root case (no path specified) return defaults for most functions.
            if (path.empty())
                return result_type->createColumnConstWithDefaultValue(input_rows_count)->convertToFullColumnIfConst();

            /// Use combined `@` subcolumn that merges literal value and sub-object.
            /// For typed paths getSubcolumn returns only the literal value. For non-typed paths it returns
            /// a Dynamic column: literal if present, sub-object as JSON if not, NULL otherwise.
            /// When type_json_skip_null_typed_paths is enabled, use extractCombinedSubcolumn for every path
            /// (including typed ones) so a NULL typed literal still surfaces a non-empty sub-object, and
            /// a parent whose typed descendants are all NULL is treated as absent.
            String combined_name = DataTypeObject::getCombinedSubcolumnName(path);
            const bool skip_null = format_settings.json.type_json_skip_null_typed_paths;
            bool is_typed_path = data_type_object.getTypedPaths().contains(path);
            bool treat_typed_as_always_present = is_typed_path && !skip_null;

            auto merged = skip_null
                ? data_type_object.extractCombinedSubcolumn(path, object_column, true)
                : data_type_object.getSubcolumn(combined_name, object_column);
            auto merged_type = skip_null
                ? data_type_object.getDynamicType()
                : data_type_object.getSubcolumnType(combined_name);

            /// JSONHas must be UInt8 {0,1} from path presence. The generic `else` below would
            /// cast the extracted value to UInt8 and silently return the value itself.
            constexpr bool is_has = std::string_view(TName::name) == std::string_view("JSONHas");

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

            /// JSONExtractBool must return UInt8 {0,1} with boolean semantics. Cast to `Bool` instead
            /// of `UInt8` so that `convertToBool` normalizes any non-zero numeric value to 1.
            constexpr bool is_extract_bool = std::string_view(TName::name) == std::string_view("JSONExtractBool")
                        || std::string_view(TName::name) == std::string_view("JSONExtractBoolCaseInsensitive");

            if constexpr (is_extract_bool)
            {
                auto casted = castColumnAccurateOrNull({merged, merged_type, ""}, DataTypeFactory::instance().get("Bool"));
                return removeNullable(casted);
            }

            /// For JSONExtractRaw: serialize each value as a JSON string
            constexpr bool is_extract_raw = std::string_view(TName::name) == std::string_view("JSONExtractRaw")
                        || std::string_view(TName::name) == std::string_view("JSONExtractRawCaseInsensitive");

            if constexpr (is_extract_raw)
            {
                auto raw_col = ColumnString::create();
                auto serialization = merged_type->getDefaultSerialization();
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    if (!treat_typed_as_always_present && merged->isNullAt(i))
                    {
                        raw_col->insertDefault();
                    }
                    else
                    {
                        WriteBufferFromOwnString buf;
                        serialization->serializeTextJSON(*merged, i, buf, format_settings);
                        raw_col->insert(buf.str());
                    }
                }
                return raw_col;
            }
            else
            {
                auto casted = castColumnAccurateOrNull({merged, merged_type, ""}, result_type);
                return result_type->isNullable() ? casted : removeNullable(casted);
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

    static size_t calculateMaxSize(ColumnString::OffsetsView offsets)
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

public:
    /// One call evaluated by `FusedExecutor`: what `Executor::run` does for a row after it has parsed the document.
    /// `arguments` are the arguments of the call, which are all constant, with the column of the document in front.
    template <typename Name, template <typename> typename Impl, typename JSONParser>
    class FusedCallImpl final : public FusedJSONCall<JSONParser>
    {
    public:
        using Element = typename JSONParser::Element;

        FusedCallImpl(ColumnsWithTypeAndName arguments_, DataTypePtr result_type_, const FormatSettings & format_settings_)
            : arguments(std::move(arguments_))
            , result_type(std::move(result_type_))
            , format_settings(format_settings_)
            , trivial_default(result_type->isDefaultInsertTrivial())
        {
            moves = prepareMoves(Name::name, arguments, 1, Impl<JSONParser>::getNumberOfIndexArguments(arguments));

            if constexpr (Preparable<Impl<JSONParser>>)
                impl.prepare(Name::name, arguments, result_type);
        }

        void run(IColumn & to, const Element * document) override
        {
            bool added_to_column = false;
            if (document)
            {
                Element element;
                std::string_view last_key;
                /// All the moves are constant, so they do not depend on the row.
                if (performMoves<JSONParser>(arguments, 0, *document, moves, element, last_key))
                    added_to_column = impl.insertResultToColumn(to, element, last_key, format_settings, error);
            }

            /// We add the default of the result type if something goes wrong, we don't throw exceptions in these JSON functions.
            if (!added_to_column)
            {
                if (trivial_default)
                    to.insertDefault();
                else
                    result_type->insertDefaultInto(to);
            }
        }

    private:
        ColumnsWithTypeAndName arguments;
        DataTypePtr result_type;
        FormatSettings format_settings;
        bool trivial_default;
        VectorWithMemoryTracking<Move> moves;
        Impl<JSONParser> impl;
        String error;
    };

    /// Evaluates the calls described by the arguments of `__JSONFused`: parses every document once, and
    /// evaluates all of the calls on it. Everything about a call but the parsing is the same as in `Executor::run`.
    template <typename JSONParser>
    class FusedExecutor
    {
    public:
        static ColumnPtr run(
            const ColumnsWithTypeAndName & arguments,
            const DataTypePtr & result_type,
            size_t input_rows_count,
            const FormatSettings & format_settings)
        {
            using Element = typename JSONParser::Element;

            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(result_type.get());
            auto descriptions = parseFusedJSONCalls(arguments);
            if (!tuple_type || descriptions.size() != tuple_type->getElements().size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Function {} got {} calls for the result of type {}",
                                FUSED_JSON_FUNCTION_NAME, descriptions.size(), result_type->getName());

            const auto & element_types = tuple_type->getElements();

            VectorWithMemoryTracking<std::unique_ptr<FusedJSONCall<JSONParser>>> calls;
            MutableColumns columns;
            calls.reserve(descriptions.size());
            columns.reserve(descriptions.size());
            for (size_t i = 0; i < descriptions.size(); ++i)
            {
                calls.push_back(createFusedJSONCall<JSONParser>(
                    descriptions[i].function_name, std::move(descriptions[i].arguments), element_types[i], format_settings));
                columns.push_back(element_types[i]->createColumn());
            }

            const auto & first_column = arguments[0];
            if (!isString(first_column.type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "The first argument of function {} should be a string containing JSON, illegal type: {}",
                                FUSED_JSON_FUNCTION_NAME, first_column.type->getName());

            const ColumnPtr & arg_json = first_column.column;
            const auto * col_json_const = typeid_cast<const ColumnConst *>(arg_json.get());
            const auto * col_json_string
                = typeid_cast<const ColumnString *>(col_json_const ? col_json_const->getDataColumnPtr().get() : arg_json.get());

            if (!col_json_string)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {}", arg_json->getName());

            ColumnString::CharsView chars = col_json_string->getChars();
            ColumnString::OffsetsView offsets = col_json_string->getOffsets();

            /// The calls on a constant document are evaluated once, and the result is a constant too, as the result of every
            /// call alone is: the planner evaluates a constant expression once only if the result is a constant.
            const size_t rows = col_json_const ? 1 : input_rows_count;
            for (auto & column : columns)
                column->reserve(rows);

            /// Preallocate memory in parser if necessary.
            JSONParser parser;
            if constexpr (Reservable<JSONParser>)
            {
                size_t max_size = calculateMaxSize(offsets);
                if (max_size)
                    parser.reserve(max_size);
            }

            Element document;
            bool document_ok = false;
            if (col_json_const)
            {
                std::string_view json{reinterpret_cast<const char *>(chars.data()), offsets[0]};
                document_ok = parser.parse(json, document);
            }

            for (size_t i = 0; i < rows; ++i)
            {
                if (!col_json_const)
                {
                    std::string_view json{
                        reinterpret_cast<const char *>(&chars[offsets[static_cast<ssize_t>(i) - 1]]),
                        offsets[i] - offsets[static_cast<ssize_t>(i) - 1]};
                    /// The bytes of the next rows serve as padding, so only the last rows are copied.
                    if constexpr (ParsableInPlace<JSONParser>)
                        document_ok = parser.parse(json, chars.size() - offsets[i], document);
                    else
                        document_ok = parser.parse(json, document);
                }

                const Element * parsed_document = document_ok ? &document : nullptr;
                for (size_t call = 0; call < calls.size(); ++call)
                    calls[call]->run(*columns[call], parsed_document);
            }

            Columns result_columns;
            result_columns.reserve(columns.size());
            for (auto & column : columns)
                result_columns.push_back(std::move(column));

            if (col_json_const)
                return ColumnConst::create(ColumnTuple::create(std::move(result_columns)), input_rows_count);
            return ColumnTuple::create(std::move(result_columns));
        }
    };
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
    VectorWithMemoryTracking<NullMapView> null_maps;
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
        {
            if (auto null_map = nullable->tryGetNullMapData())
                null_maps.push_back(*null_map);
        }
    }

    if (null_maps.empty())
        return result;

    auto is_null_row = [&](size_t row)
    {
        for (auto null_map : null_maps)
        {
            if (null_map[row])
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

/// The settings that the JSON functions capture when they are resolved.
struct JSONFunctionSettings
{
    explicit JSONFunctionSettings(const ContextPtr & context)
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
        hash.update(format_settings.source_settings_hash.value());
        settings_hash = hash.get64();
    }

    bool allow_simdjson;
    FormatSettings format_settings;
    UInt64 settings_hash = 0;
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
        : JSONOverloadResolver(JSONFunctionSettings(context))
    {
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
        const ColumnsWithTypeAndName arguments_without_low_cardinality = removeLowCardinalityFromArguments(arguments);

        DataTypePtr json_return_type
            = Impl<DummyJSONParser>::getReturnType(Name::name, createBlockWithNestedColumns(arguments_without_low_cardinality));
        NullPresence null_presence = getNullPresense(arguments_without_low_cardinality);
        DataTypePtr return_type = wrapReturnType(arguments_without_low_cardinality, json_return_type, null_presence);

        DataTypes argument_types;
        argument_types.reserve(arguments.size());
        for (const auto & argument : arguments)
            argument_types.emplace_back(argument.type);
        return std::make_unique<FunctionBaseFunctionJSON<Name, Impl, case_insensitive>>(
            null_presence, allow_simdjson, argument_types, return_type, json_return_type, format_settings, settings_hash);
    }

private:
    /// `LowCardinality` arguments are unwrapped by the default implementation before `executeImpl` runs,
    /// so the null presence and the result type must be computed from the types without it. A
    /// `LowCardinality(Nullable(T))` argument otherwise reports no nullable argument, because
    /// `DataTypeLowCardinality::isNullable` is false, and `executeImpl` then skips
    /// `createBlockWithNestedColumns` and receives a `Nullable` column it does not accept.
    static ColumnsWithTypeAndName removeLowCardinalityFromArguments(const ColumnsWithTypeAndName & arguments)
    {
        ColumnsWithTypeAndName res = arguments;
        for (auto & column : res)
        {
            /// The column has to be converted together with the type: `createBlockWithNestedColumns` reads
            /// the type to decide how to unwrap the column, so a `Nullable` type over a `LowCardinality`
            /// column would make it unwrap the wrong thing.
            /// `getReturnTypeImpl(const DataTypes &)` builds arguments that carry no column at all, so
            /// convert a column only when one is present.
            if (column.column)
                column.column = recursiveRemoveLowCardinality(column.column);
            column.type = recursiveRemoveLowCardinality(column.type);
        }
        return res;
    }

    /// Applies the `Nothing` / `Nullable` handling on top of the type `Impl` computed.
    static DataTypePtr wrapReturnType(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & json_return_type, const NullPresence & null_presence)
    {
        for (const auto & arg : arguments)
        {
            if (isNothing(arg.type))
                return make_intrusive<DataTypeNothing>();
        }

        if (null_presence.has_null_constant)
            return makeNullable(make_intrusive<DataTypeNothing>());
        /// If the return type cannot be Nullable (e.g. Array), return it as-is.
        /// Null rows get the default value of the return type (e.g. an empty array), see `replaceNullRowsWithDefaults`.
        if (null_presence.has_nullable)
            return makeNullableSafe(json_return_type);
        return json_return_type;
    }

    static DataTypePtr calculateResultType(const ColumnsWithTypeAndName & arguments)
    {
        const ColumnsWithTypeAndName arguments_without_low_cardinality = removeLowCardinalityFromArguments(arguments);

        DataTypePtr json_return_type
            = Impl<DummyJSONParser>::getReturnType(Name::name, createBlockWithNestedColumns(arguments_without_low_cardinality));
        return wrapReturnType(
            arguments_without_low_cardinality, json_return_type, getNullPresense(arguments_without_low_cardinality));
    }

    explicit JSONOverloadResolver(const JSONFunctionSettings & settings)
        : allow_simdjson(settings.allow_simdjson)
        , format_settings(settings.format_settings)
        , settings_hash(settings.settings_hash)
    {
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

    static DataTypePtr getReturnType(const char *, const ColumnsWithTypeAndName &) { return make_intrusive<DataTypeUInt8>(); }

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
        return make_intrusive<DataTypeUInt8>();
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
        return make_intrusive<DataTypeUInt64>();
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
        return make_intrusive<DataTypeString>();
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
        return make_intrusive<DataTypeEnum<Int8>>(values);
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
        return make_intrusive<DataTypeNumber<NumberType>>();
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 1; }

    static const std::unique_ptr<JSONExtractTreeNode<JSONParser>> & getInsertNode()
    {
        static const std::unique_ptr<JSONExtractTreeNode<JSONParser>> node = buildJSONExtractTree<JSONParser>(make_intrusive<DataTypeNumber<NumberType>>());
    }

    static bool insertResultToColumn(IColumn & dest, const Element & element, std::string_view, const FormatSettings & format_settings, String &)
    {
        NumberType value;

        if (!tryGetNumericValueFromJSONElement<JSONParser, NumberType>(value, element, /*convert_bool_to_number=*/false, /*allow_type_conversion=*/true, /*no_int_truncation_from_double=*/false, format_settings.precise_float_parsing, /*error=*/ nullptr))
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
        return make_intrusive<DataTypeUInt8>();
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
        return make_intrusive<DataTypeString>();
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
        insert_settings.build_error_messages = false;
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

        DataTypePtr key_type = make_intrusive<DataTypeString>();
        DataTypePtr value_type = DataTypeFactory::instance().get(col_type_const->getValue<String>());
        DataTypePtr tuple_type = make_intrusive<DataTypeTuple>(DataTypes{key_type, value_type});
        return make_intrusive<DataTypeArray>(tuple_type);
    }

    static size_t getNumberOfIndexArguments(const ColumnsWithTypeAndName & arguments) { return arguments.size() - 2; }

    void prepare(const char * function_name, const ColumnsWithTypeAndName &, const DataTypePtr & result_type)
    {
        const auto tuple_type = typeid_cast<const DataTypeArray *>(result_type.get())->getNestedType();
        const auto value_type = typeid_cast<const DataTypeTuple *>(tuple_type.get())->getElements()[1];
        extract_tree = buildJSONExtractTree<JSONParser>(value_type, function_name);
        insert_settings.insert_default_on_invalid_elements_in_complex_types = true;
        insert_settings.build_error_messages = false;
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
        return make_intrusive<DataTypeString>();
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
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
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
        DataTypePtr string_type = make_intrusive<DataTypeString>();
        DataTypePtr tuple_type = make_intrusive<DataTypeTuple>(DataTypes{string_type, string_type});
        return make_intrusive<DataTypeArray>(tuple_type);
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
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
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

        DataTypePtr string_type = make_intrusive<DataTypeString>();
        if constexpr (with_paths)
        {
            DataTypePtr tuple_type = make_intrusive<DataTypeTuple>(DataTypes{string_type, string_type}, Names{"path", "value"});
            return make_intrusive<DataTypeArray>(tuple_type);
        }
        else
            return make_intrusive<DataTypeArray>(string_type);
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
                        path += std::to_string(index);
                        ++index;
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

/// A function that `__JSONFused` evaluates: the ones that follow a path of constant keys and indexes, and are
/// resolved to a type that does not depend on the argument with the document.
template <typename FunctionName, template <typename> typename FunctionImpl>
struct FusableJSONFunction
{
    static constexpr std::string_view name = FunctionName::name;

    /// Takes the arguments away.
    template <typename JSONParser>
    static std::unique_ptr<FusedJSONCall<JSONParser>>
    createCall(ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const FormatSettings & format_settings)
    {
        return std::make_unique<FunctionJSONHelpers::FusedCallImpl<FunctionName, FunctionImpl, JSONParser>>(
            std::move(arguments), result_type, format_settings);
    }

    static DataTypePtr getReturnType(const ColumnsWithTypeAndName & arguments)
    {
        return FunctionImpl<DummyJSONParser>::getReturnType(FunctionName::name, arguments);
    }
};

/// The functions that `__JSONFused` evaluates, found by their names.
template <typename... Functions>
struct FusableJSONFunctionList
{
    /// `FUSABLE_JSON_FUNCTION_NAMES` is the list that the pass sees, it has to be the same.
    static_assert(sizeof...(Functions) == FUSABLE_JSON_FUNCTION_NAMES.size());
    static_assert((isFusableJSONFunction(Functions::name) && ...));

    /// Null if there is no function with this name, the arguments are taken away only if there is.
    template <typename JSONParser>
    static std::unique_ptr<FusedJSONCall<JSONParser>> createCall(
        std::string_view function_name,
        ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        const FormatSettings & format_settings)
    {
        std::unique_ptr<FusedJSONCall<JSONParser>> call;
        auto create_if_named = [&]<typename Function>()
        {
            if (!call && function_name == Function::name)
                call = Function::template createCall<JSONParser>(arguments, result_type, format_settings);
        };
        (create_if_named.template operator()<Functions>(), ...);
        return call;
    }

    /// Null if there is no function with this name.
    static DataTypePtr getReturnType(std::string_view function_name, const ColumnsWithTypeAndName & arguments)
    {
        DataTypePtr type;
        auto get_if_named = [&]<typename Function>()
        {
            if (!type && function_name == Function::name)
                type = Function::getReturnType(arguments);
        };
        (get_if_named.template operator()<Functions>(), ...);
        return type;
    }
};

using FusableJSONFunctions = FusableJSONFunctionList<
    FusableJSONFunction<NameJSONHas, JSONHasImpl>,
    FusableJSONFunction<NameJSONLength, JSONLengthImpl>,
    FusableJSONFunction<NameJSONType, JSONTypeImpl>,
    FusableJSONFunction<NameJSONExtractInt, JSONExtractInt64Impl>,
    FusableJSONFunction<NameJSONExtractUInt, JSONExtractUInt64Impl>,
    FusableJSONFunction<NameJSONExtractFloat, JSONExtractFloat64Impl>,
    FusableJSONFunction<NameJSONExtractBool, JSONExtractBoolImpl>,
    FusableJSONFunction<NameJSONExtractString, JSONExtractStringImpl>,
    FusableJSONFunction<NameJSONExtractRaw, JSONExtractRawImpl>,
    FusableJSONFunction<NameJSONExtract, JSONExtractImpl>>;

template <typename JSONParser>
static std::unique_ptr<FusedJSONCall<JSONParser>> createFusedJSONCall(
    const String & function_name,
    ColumnsWithTypeAndName arguments,
    const DataTypePtr & result_type,
    const FormatSettings & format_settings)
{
    auto call = FusableJSONFunctions::createCall<JSONParser>(function_name, arguments, result_type, format_settings);
    if (!call)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Function {} cannot evaluate the function {}", FUSED_JSON_FUNCTION_NAME, function_name);
    return call;
}

static DataTypePtr getFusedJSONCallReturnType(const FusedJSONCallDescription & description)
{
    auto type = FusableJSONFunctions::getReturnType(description.function_name, description.arguments);
    if (!type)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Function {} cannot evaluate the function {}", FUSED_JSON_FUNCTION_NAME, description.function_name);
    return type;
}

static VectorWithMemoryTracking<FusedJSONCallDescription> parseFusedJSONCalls(const ColumnsWithTypeAndName & arguments)
{
    if (arguments.empty())
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} requires at least one argument", FUSED_JSON_FUNCTION_NAME);

    auto is_constant = [](const ColumnWithTypeAndName & argument) { return argument.column && isColumnConst(*argument.column); };

    VectorWithMemoryTracking<FusedJSONCallDescription> descriptions;
    size_t position = 1;
    while (position < arguments.size())
    {
        const auto & name_argument = arguments[position];
        if (!isString(name_argument.type) || !is_constant(name_argument))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                            "Argument {} of function {} should be a constant string with the name of a function",
                            position + 1, FUSED_JSON_FUNCTION_NAME);

        FusedJSONCallDescription description;
        description.function_name = assert_cast<const ColumnConst &>(*name_argument.column).getValue<String>();
        if (!isFusableJSONFunction(description.function_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Function {} cannot evaluate the function {}", FUSED_JSON_FUNCTION_NAME, description.function_name);

        if (position + 1 >= arguments.size() || !isNativeUInt(arguments[position + 1].type) || !is_constant(arguments[position + 1]))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                            "Argument {} of function {} should be a constant unsigned integer with the number of the arguments of {}",
                            position + 2, FUSED_JSON_FUNCTION_NAME, description.function_name);

        const UInt64 count = assert_cast<const ColumnConst &>(*arguments[position + 1].column).getValue<UInt64>();
        if (count > arguments.size() - position - 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} got {} arguments for {} but only {} are left",
                            FUSED_JSON_FUNCTION_NAME, count, description.function_name, arguments.size() - position - 2);

        description.arguments.reserve(count + 1);
        description.arguments.push_back(arguments[0]);
        for (size_t i = 0; i < count; ++i)
        {
            const auto & argument = arguments[position + 2 + i];
            if (!is_constant(argument))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                                "Argument {} of function {} should be constant, as the arguments of {} are",
                                position + 3 + i, FUSED_JSON_FUNCTION_NAME, description.function_name);
            if (!isString(argument.type) && !isNativeInteger(argument.type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "Argument {} of function {} should be a string or an integer, as the arguments of {} are, illegal type: {}",
                                position + 3 + i, FUSED_JSON_FUNCTION_NAME, description.function_name, argument.type->getName());
            description.arguments.push_back(argument);
        }

        descriptions.push_back(std::move(description));
        position += 2 + count;
    }

    if (descriptions.empty())
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Function {} requires at least one function to evaluate",
            FUSED_JSON_FUNCTION_NAME);

    return descriptions;
}

class ExecutableFunctionFusedJSON final : public IExecutableFunction
{
public:
    ExecutableFunctionFusedJSON(bool allow_simdjson_, const FormatSettings & format_settings_)
        : allow_simdjson(allow_simdjson_), format_settings(format_settings_)
    {
        /// The same as in `ExecutableFunctionJSON`.
        format_settings.json.escape_forward_slashes = false;
        format_settings.null_as_default = false;
    }

    [[nodiscard]] String getName() const override { return String(FUSED_JSON_FUNCTION_NAME); }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }

    [[nodiscard]] ColumnPtr
    executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
#if USE_SIMDJSON
        if (allow_simdjson)
            return FunctionJSONHelpers::FusedExecutor<SimdJSONParser>::run(arguments, result_type, input_rows_count, format_settings);
#endif

#if USE_RAPIDJSON
        return FunctionJSONHelpers::FusedExecutor<RapidJSONParser>::run(arguments, result_type, input_rows_count, format_settings);
#else
        return FunctionJSONHelpers::FusedExecutor<DummyJSONParser>::run(arguments, result_type, input_rows_count, format_settings);
#endif
    }

private:
    /// Unused if simdjson is not built.
    [[maybe_unused]] bool allow_simdjson;
    FormatSettings format_settings;
};

class FunctionBaseFusedJSON final : public IFunctionBase
{
public:
    FunctionBaseFusedJSON(
        bool allow_simdjson_,
        DataTypes argument_types_,
        DataTypePtr return_type_,
        const FormatSettings & format_settings_,
        UInt64 settings_hash_)
        : allow_simdjson(allow_simdjson_)
        , argument_types(std::move(argument_types_))
        , return_type(std::move(return_type_))
        , format_settings(format_settings_)
        , settings_hash(settings_hash_)
    {
    }

    String getName() const override { return String(FUSED_JSON_FUNCTION_NAME); }

    /// The captured settings decide how a JSON value is parsed into the result, see `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const override { hash.update(settings_hash); }

    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return return_type; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_unique<ExecutableFunctionFusedJSON>(allow_simdjson, format_settings);
    }

private:
    bool allow_simdjson;
    DataTypes argument_types;
    DataTypePtr return_type;
    FormatSettings format_settings;
    UInt64 settings_hash;
};

/// An internal function, see `FusedJSONFunctions.h`.
class FusedJSONOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = FUSED_JSON_FUNCTION_NAME.data();

    String getName() const override { return name; }

    static FunctionOverloadResolverPtr create(ContextPtr context)
    {
        return std::make_unique<FusedJSONOverloadResolver>(context);
    }

    explicit FusedJSONOverloadResolver(ContextPtr context) : settings(context) {}

    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    bool useDefaultImplementationForNulls() const override { return false; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return calculateReturnType(arguments);
    }

    FunctionBasePtr build(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes argument_types;
        argument_types.reserve(arguments.size());
        for (const auto & argument : arguments)
            argument_types.emplace_back(argument.type);

        return std::make_unique<FunctionBaseFusedJSON>(
            settings.allow_simdjson,
            std::move(argument_types),
            calculateReturnType(arguments),
            settings.format_settings,
            settings.settings_hash);
    }

private:
    /// A tuple with the result of every call.
    static DataTypePtr calculateReturnType(const ColumnsWithTypeAndName & arguments)
    {
        auto descriptions = parseFusedJSONCalls(arguments);

        if (!isString(arguments[0].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "The first argument of function {} should be a string containing JSON, illegal type: {}",
                            FUSED_JSON_FUNCTION_NAME, arguments[0].type->getName());

        DataTypes element_types;
        element_types.reserve(descriptions.size());
        for (const auto & description : descriptions)
            element_types.push_back(getFusedJSONCallReturnType(description));

        return make_intrusive<DataTypeTuple>(std::move(element_types));
    }

    JSONFunctionSettings settings;
};

REGISTER_FUNCTION(JSONFused)
{
    factory.registerFunction<FusedJSONOverloadResolver>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
}

REGISTER_FUNCTION(JSON)
{
    /// JSONHas
    {
        FunctionDocumentation::Description description = R"(
Checks for the existence of the provided value(s) in the JSON document.
        )";
        FunctionDocumentation::Syntax syntax = "JSONHas(json[ ,indices_or_keys, ...])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse", {"String"}},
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
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

        factory.registerFunction<JSONOverloadResolver<NameJSONHas, JSONHasImpl>>(documentation);
    }

    /// isValidJSON
    {
        FunctionDocumentation::Description description = R"(
Checks that the string passed is valid JSON.
        )";
        FunctionDocumentation::Syntax syntax = "isValidJSON(json)";
        FunctionDocumentation::Arguments argument = {{"json", "JSON string to validate", {"String"}}};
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse.", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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
            {"json", "JSON string to parse", {"String"}},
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

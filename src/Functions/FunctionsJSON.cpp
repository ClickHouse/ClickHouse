#include <type_traits>

#include <base/range.h>
#include <base/sanitizer_defs.h>

#include <Formats/JSONExtractTree.h>
#include <Formats/FormatFactory.h>
#include <Formats/ObjectColumnJSONParser.h>

#include <Common/typeid_cast.h>
#include <Common/checkStackSize.h>
#include <Common/assert_cast.h>
#include <Common/BitHelpers.h>
#include <Common/DateLUT.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>
#include <Common/StringUtils.h>

#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsCommon.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypesCache.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/getLeastSupertype.h>

#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Common/JSONParsers/DummyJSONParser.h>
#include <Common/JSONParsers/SimdJSONParser.h>
#include <Common/JSONParsers/RapidJSONParser.h>
#include <Functions/FunctionHelpers.h>
#include <Common/FunctionDocumentation.h>

#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <IO/DoubleConverter.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferFromStringWithMemoryTracking.h>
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
extern const int INCORRECT_DATA;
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

template <typename T>
concept ExecutableForObjectColumn = requires (T t)
{
    t.executeForObjectColumn(
        std::declval<const ColumnWithTypeAndName &>(),
        std::declval<const DataTypePtr &>(),
        size_t{0},
        std::declval<const FormatSettings &>());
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

            /// For JSON/Object type input: use the Impl's own traversal of the column if it has one,
            /// otherwise the Impl reads the column through `ObjectColumnJSONParser`.
            if (is_object_input)
            {
                if constexpr (ExecutableForObjectColumn<Impl<JSONParser>>)
                {
                    Impl<JSONParser> impl;
                    if constexpr (Preparable<Impl<JSONParser>>)
                        impl.prepare(Name::name, arguments, result_type);
                    return impl.executeForObjectColumn(first_column, result_type, input_rows_count, format_settings);
                }
                else
                    return runForObjectColumn<Name, Impl, case_insensitive>(arguments, result_type, input_rows_count, format_settings);
            }

            /// String input: parse JSON and extract values.
            const ColumnPtr & arg_json = first_column.column;
            const auto * col_json_const = typeid_cast<const ColumnConst *>(arg_json.get());
            const auto * col_json_string
                = typeid_cast<const ColumnString *>(col_json_const ? col_json_const->getDataColumnPtr().get() : arg_json.get());

            if (!col_json_string)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {}", arg_json->getName());

            const ColumnString::Chars & chars = col_json_string->getChars();
            const ColumnString::Offsets & offsets = col_json_string->getOffsets();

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
    };

private:
    /// For a `JSON` column: the loop of `Executor::run` over the rows of the column, read by `ObjectColumnJSONParser` instead of
    /// parsed. It does not depend on the parser of the `String` input, so it is instantiated once.
    template <typename Name, template <typename> typename Impl, bool case_insensitive>
    static NO_INLINE ColumnPtr runForObjectColumn(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        const FormatSettings & format_settings)
    {
        const auto & first_column = arguments[0];
        const auto & data_type_object = assert_cast<const DataTypeObject &>(*first_column.type);

        const auto * col_const = typeid_cast<const ColumnConst *>(first_column.column.get());
        const ColumnPtr object_column = col_const ? col_const->getDataColumnPtr() : first_column.column;
        const auto * column_object = typeid_cast<const ColumnObject *>(object_column.get());
        if (!column_object)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Invalid column type for Object parsing");

        /// Every row of the column is a valid JSON document.
        if constexpr (std::string_view(Name::name) == "isValidJSON")
            return DataTypeUInt8().createColumnConst(input_rows_count, 1u)->convertToFullColumnIfConst();

        if (auto result = readPathColumn<Name>(
                arguments, result_type, input_rows_count, format_settings, data_type_object, object_column, col_const != nullptr))
            return result;

        MutableColumnPtr to{result_type->createColumn()};
        to->reserve(input_rows_count);

        size_t num_index_arguments = Impl<ObjectColumnJSONParser>::getNumberOfIndexArguments(arguments);
        VectorWithMemoryTracking<Move> moves = prepareMoves(Name::name, arguments, 1, num_index_arguments);

        ObjectColumnJSONParser parser;
        parser.prepare(*column_object, data_type_object, format_settings, Name::name);

        Impl<ObjectColumnJSONParser> impl;
        if constexpr (Preparable<Impl<ObjectColumnJSONParser>>)
            impl.prepare(Name::name, arguments, result_type);

        String error;
        const bool trivial_default = result_type->isDefaultInsertTrivial();
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            auto document = parser.getDocument(col_const ? 0 : i);
            ObjectColumnJSONParser::Element element;
            std::string_view last_key;
            bool added_to_column = performMoves<ObjectColumnJSONParser, case_insensitive>(arguments, i, document, moves, element, last_key)
                && impl.insertResultToColumn(*to, element, last_key, format_settings, error);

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

    /// For a path of plain constant keys, `JSONHas` is the presence of the value at the path, and the extraction of a typed
    /// `String` or integer value as a type that holds it is a cast of the column of the path. Returns nullptr otherwise.
    template <typename Name>
    static ColumnPtr readPathColumn(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        const FormatSettings & format_settings,
        const DataTypeObject & data_type_object,
        const ColumnPtr & object_column,
        bool is_const)
    {
        constexpr std::string_view name = Name::name;
        constexpr bool is_has = name == "JSONHas";
        if constexpr (!is_has && name != "JSONExtract" && name != "JSONExtractString" && name != "JSONExtractInt" && name != "JSONExtractUInt")
            return nullptr;
        else
        {
            size_t num_keys = arguments.size() - (name == "JSONExtract" ? 2 : 1);
            if (num_keys == 0)
                return nullptr;

            /// The value at a path is the value of the key lookup only for non-empty keys without `.` or `%`.
            String path;
            VectorWithMemoryTracking<size_t> prefix_sizes;
            for (size_t i = 1; i <= num_keys; ++i)
            {
                const auto * key_column = typeid_cast<const ColumnConst *>(arguments[i].column.get());
                if (!key_column || !isString(arguments[i].type))
                    return nullptr;
                std::string_view key = key_column->getDataAt(0);
                if (key.empty() || key.find_first_of(".%") != std::string_view::npos)
                    return nullptr;
                if (!path.empty())
                {
                    prefix_sizes.push_back(path.size());
                    path += '.';
                }
                path += key;
            }

            for (const auto & [typed_path, _] : data_type_object.getTypedPaths())
            {
                if (path.size() > typed_path.size() && path.starts_with(typed_path) && path[typed_path.size()] == '.')
                    return nullptr;
            }

            const bool skip_null = format_settings.json.type_json_skip_null_typed_paths;
            const auto typed_it = data_type_object.getTypedPaths().find(path);
            /// `type_json_skip_null_typed_paths` skips only NULL values, so a typed path that cannot be NULL is always present.
            const bool always_present = typed_it != data_type_object.getTypedPaths().end()
                && (!skip_null || !canContainNull(*typed_it->second));

            /// The parser returns a `String` value, or an integer of a type that holds it exactly, as it is stored.
            DataTypePtr from_type;
            DataTypePtr to_type;
            if constexpr (!is_has)
            {
                if (!always_present)
                    return nullptr;
                from_type = removeNullable(removeLowCardinality(typed_it->second));
                to_type = removeNullable(result_type);
                DataTypePtr supertype;
                if (isNativeInteger(from_type) && isNativeInteger(to_type) && !isBool(from_type) && !isBool(to_type)
                    && !isSimpleAggregateFunctionOfBool(*from_type) && !isSimpleAggregateFunctionOfBool(*to_type))
                    supertype = tryGetLeastSupertype(DataTypes{from_type, to_type});
                if (!(isString(from_type) && isString(to_type)) && !(supertype && supertype->equals(*to_type)))
                    return nullptr;
            }

            const size_t num_rows = is_const ? 1 : input_rows_count;
            const auto & column_object = assert_cast<const ColumnObject &>(*object_column);

            /// The literal at the path, else the sub-object.
            auto present = ColumnUInt8::create(num_rows, static_cast<UInt8>(always_present));
            auto & present_data = present->getData();
            if (!always_present)
                markRowsWithPath(column_object, data_type_object, path, true, skip_null, present_data);

            /// The text has a literal at a shorter prefix before the object with the path, and the lookup stops at it.
            PaddedPODArray<UInt8> prefix_literal(num_rows);
            for (size_t prefix_size : prefix_sizes)
            {
                std::fill(prefix_literal.begin(), prefix_literal.end(), 0);
                markRowsWithPath(column_object, data_type_object, std::string_view(path).substr(0, prefix_size), false, skip_null, prefix_literal);
                for (size_t i = 0; i < num_rows; ++i)
                    present_data[i] &= !prefix_literal[i];
            }

            ColumnPtr result;
            if constexpr (is_has)
            {
                result = std::move(present);
            }
            else
            {
                auto value = data_type_object.extractLiteralSubcolumn(path, object_column);
                ColumnPtr values = castColumn({removeNullable(value->convertToFullColumnIfLowCardinality()), from_type, ""}, to_type);
                auto null_map = ColumnUInt8::create(num_rows);
                auto & null_data = null_map->getData();
                for (size_t i = 0; i < num_rows; ++i)
                    null_data[i] = !present_data[i] || value->isNullAt(i);
                if (!memoryIsZero(null_data.data(), 0, num_rows))
                {
                    auto with_defaults = to_type->createColumn();
                    with_defaults->reserve(num_rows);
                    for (size_t i = 0; i < num_rows; ++i)
                    {
                        if (null_data[i])
                            with_defaults->insertDefault();
                        else
                            with_defaults->insertFrom(*values, i);
                    }
                    values = std::move(with_defaults);
                }

                result = values;
                if (result_type->isNullable())
                    result = ColumnNullable::create(values, std::move(null_map));
            }

            if (is_const)
                return ColumnConst::create(result, input_rows_count);
            return result;
        }
    }

    /// Sets `rows[i]` where row `i` stores a value at `path`, or under it with `with_sub_object`, without reading the values.
    static void markRowsWithPath(
        const ColumnObject & column,
        const DataTypeObject & type,
        std::string_view path,
        bool with_sub_object,
        bool skip_null_typed_paths,
        PaddedPODArray<UInt8> & rows)
    {
        const String path_with_dot = with_sub_object ? String(path) + "." : "";
        auto is_selected = [&](std::string_view stored) { return stored == path || (with_sub_object && stored.starts_with(path_with_dot)); };

        bool in_paths = false;
        for (const auto & [typed_path, typed_column] : column.getTypedPaths())
        {
            if (!is_selected(typed_path))
                continue;
            in_paths |= typed_path == path;
            const bool can_be_absent = skip_null_typed_paths && canContainNull(*type.getTypedPaths().at(typed_path));
            for (size_t i = 0; i < rows.size(); ++i)
                rows[i] |= !can_be_absent || !typed_column->isNullAt(i);
        }
        for (const auto & [dynamic_path, dynamic_column] : column.getDynamicPathsPtrs())
        {
            if (!is_selected(dynamic_path))
                continue;
            in_paths |= dynamic_path == path;
            for (size_t i = 0; i < rows.size(); ++i)
                rows[i] |= !dynamic_column->isNullAt(i);
        }

        const auto & shared_data_offsets = column.getSharedDataOffsets();
        const auto & shared_data_paths = *column.getSharedDataPathsAndValues().first;
        for (size_t i = 0; i < rows.size(); ++i)
        {
            size_t begin = shared_data_offsets[static_cast<ssize_t>(i) - 1];
            size_t end = shared_data_offsets[i];
            if (rows[i] || begin == end)
                continue;
            /// A typed or dynamic path is never in the shared data.
            if (!in_paths)
            {
                size_t index = ColumnObject::findPathLowerBoundInSharedData(path, shared_data_paths, begin, end);
                if (index != end && shared_data_paths.getDataAt(index) == path)
                {
                    rows[i] = 1;
                    continue;
                }
            }
            if (with_sub_object)
            {
                size_t index = ColumnObject::findPathLowerBoundInSharedData(path_with_dot, shared_data_paths, begin, end);
                rows[i] = index != end && shared_data_paths.getDataAt(index).starts_with(path_with_dot);
            }
        }
    }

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

        if (!isString(removeLowCardinality(arguments[0].type)) && !isObject(arguments[0].type) && !isNothing(arguments[0].type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The first argument of function {} should be a String containing JSON or a JSON object, illegal type: {}",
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

    /// Reads the typed paths, the dynamic paths and the shared data of a `JSON` column directly.
    /// The result is the same as for the column cast to `String` with the default settings.
    ColumnPtr executeForObjectColumn(
        const ColumnWithTypeAndName & argument, const DataTypePtr & result_type, size_t input_rows_count, const FormatSettings &)
    {
        ColumnPtr column = argument.column->convertToFullColumnIfConst();
        const auto * column_object = typeid_cast<const ColumnObject *>(column.get());
        if (!column_object)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {}", column->getName());

        auto result = result_type->createColumn();
        auto & col_arr = assert_cast<ColumnArray &>(*result);
        auto & offsets = col_arr.getOffsets();
        offsets.reserve(input_rows_count);

        /// A `DateTime` without a time zone in its type is written in the server time zone, see `ignores_allow_simdjson`.
        DateLUT::ServerTimezoneScope server_timezone_scope;

        ObjectViews views;
        const auto & view = getObjectView(*column_object, *argument.type, views);
        String path;
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            walkObjectRow(view, row, path, false, col_arr.getData(), views);
            offsets.push_back(col_arr.getData().size());
        }
        return result;
    }

private:
    enum class ArraysMode
    {
        Skip,
        String,
        Elements,
    };

    /// A typed or dynamic path of a `ColumnObject`.
    struct ObjectEntry
    {
        std::string_view path;
        const IColumn * column = nullptr;
        DataTypePtr type;
        bool is_dynamic = false;
    };

    /// The paths of a `ColumnObject` in sorted order, which is the order of its text form.
    struct ObjectView
    {
        VectorWithMemoryTracking<ObjectEntry> entries;
        const ColumnString * shared_data_paths = nullptr;
        const ColumnString * shared_data_values = nullptr;
        const ColumnArray::Offsets * shared_data_offsets = nullptr;
    };

    using ObjectViews = UnorderedMapWithMemoryTracking<const ColumnObject *, ObjectView>;

    static const ObjectView & getObjectView(const ColumnObject & column, const IDataType & type, ObjectViews & views)
    {
        auto [it, inserted] = views.try_emplace(&column);
        auto & view = it->second;
        if (!inserted)
            return view;

        const auto & typed_path_types = assert_cast<const DataTypeObject &>(type).getTypedPaths();
        DataTypePtr dynamic_type = column.getDynamicType();
        view.entries.reserve(column.getTypedPaths().size() + column.getDynamicPaths().size());
        for (const auto & [path, path_column] : column.getTypedPaths())
            view.entries.push_back({path, path_column.get(), typed_path_types.at(path), false});
        for (const auto & [path, path_column] : column.getDynamicPaths())
            view.entries.push_back({path, path_column.get(), dynamic_type, true});
        std::sort(view.entries.begin(), view.entries.end(), [](const auto & lhs, const auto & rhs) { return lhs.path < rhs.path; });

        std::tie(view.shared_data_paths, view.shared_data_values) = column.getSharedDataPathsAndValues();
        view.shared_data_offsets = &column.getSharedDataOffsets();
        return view;
    }

    /// The text form splits a stored path `a.b.c` into the nested objects `a` and `a.b`, so the walk visits them
    /// first, as `walkValue` does. Returns false if `skip_regex` matches one of them.
    bool appendStoredPath(std::string_view stored_path, String & path, bool has_parent) const
    {
        if (!build_paths)
            return true;

        if (has_parent)
            path += '.';

        size_t start = 0;
        if (skip_matcher)
        {
            for (size_t dot = stored_path.find('.'); dot != std::string_view::npos; dot = stored_path.find('.', start))
            {
                path.append(stored_path.substr(start, dot - start));
                if (isSkipped(path))
                    return false;
                path += '.';
                start = dot + 1;
            }
        }
        path.append(stored_path.substr(start));
        return true;
    }

    void walkObjectRow(const ObjectView & view, size_t row, String & path, bool has_parent, IColumn & dest, ObjectViews & views)
    {
        checkStackSize();

        auto walk_path = [&](std::string_view stored_path, auto && walk)
        {
            size_t old_path_size = path.size();
            if (appendStoredPath(stored_path, path, has_parent) && !isSkipped(path))
                walk();
            path.resize(old_path_size);
        };

        forEachPath(
            view,
            row,
            [&](const ObjectEntry & entry) { walk_path(entry.path, [&] { walkColumnValue(*entry.column, row, entry.type.get(), path, dest, views); }); },
            [&](std::string_view stored_path, std::string_view value) { walk_path(stored_path, [&] { walkEncodedValue(value, path, dest, views); }); });
    }

    /// Calls `on_entry` for the typed paths and the not NULL dynamic paths of a row, and `on_shared_data` for its shared data,
    /// in the sorted order of the paths.
    template <typename OnEntry, typename OnSharedData>
    static void forEachPath(const ObjectView & view, size_t row, OnEntry && on_entry, OnSharedData && on_shared_data)
    {
        auto visit_entry = [&](const ObjectEntry & entry)
        {
            /// A NULL dynamic path is absent.
            if (!entry.is_dynamic || !entry.column->isNullAt(row))
                on_entry(entry);
        };

        /// Typed and dynamic paths never occur in the shared data.
        size_t entry_index = 0;
        size_t shared_data_end = (*view.shared_data_offsets)[row];
        for (size_t i = (*view.shared_data_offsets)[static_cast<ssize_t>(row) - 1]; i < shared_data_end; ++i)
        {
            std::string_view shared_data_path = view.shared_data_paths->getDataAt(i);
            for (; entry_index < view.entries.size() && view.entries[entry_index].path < shared_data_path; ++entry_index)
                visit_entry(view.entries[entry_index]);
            on_shared_data(shared_data_path, view.shared_data_values->getDataAt(i));
        }

        for (; entry_index < view.entries.size(); ++entry_index)
            visit_entry(view.entries[entry_index]);
    }

    /// Replaces a value in `Nullable`, `LowCardinality`, `Variant` or `Dynamic` with the value inside. Returns false for NULL.
    /// A value in the shared variant of `Dynamic` is returned in `encoded_value`.
    static bool unwrapValue(const IColumn *& column, size_t & row, const IDataType *& type, std::optional<std::string_view> & encoded_value)
    {
        while (!column->isNullAt(row))
        {
            switch (type->getTypeId())
            {
                case TypeIndex::Nullable:
                    column = &assert_cast<const ColumnNullable &>(*column).getNestedColumn();
                    type = assert_cast<const DataTypeNullable &>(*type).getNestedType().get();
                    break;
                case TypeIndex::LowCardinality:
                {
                    const auto & column_lc = assert_cast<const ColumnLowCardinality &>(*column);
                    column = column_lc.getDictionary().getNestedNotNullableColumn().get();
                    row = column_lc.getIndexes().getUInt(row);
                    type = removeNullable(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType()).get();
                    break;
                }
                case TypeIndex::Variant:
                {
                    const auto & column_variant = assert_cast<const ColumnVariant &>(*column);
                    auto discriminator = column_variant.globalDiscriminatorAt(row);
                    column = &column_variant.getVariantByGlobalDiscriminator(discriminator);
                    row = column_variant.offsetAt(row);
                    type = assert_cast<const DataTypeVariant &>(*type).getVariants()[discriminator].get();
                    break;
                }
                case TypeIndex::Dynamic:
                {
                    const auto & column_dynamic = assert_cast<const ColumnDynamic &>(*column);
                    const auto & column_variant = column_dynamic.getVariantColumn();
                    auto discriminator = column_variant.globalDiscriminatorAt(row);
                    row = column_variant.offsetAt(row);
                    if (discriminator == column_dynamic.getSharedVariantDiscriminator())
                    {
                        encoded_value = column_dynamic.getSharedVariant().getDataAt(row);
                        return true;
                    }
                    column = &column_variant.getVariantByGlobalDiscriminator(discriminator);
                    type = assert_cast<const DataTypeVariant &>(*column_dynamic.getVariantInfo().variant_type).getVariants()[discriminator].get();
                    break;
                }
                default:
                    return true;
            }
        }
        return false;
    }

    /// Walks a value whose path is not skipped.
    void walkColumnValue(const IColumn & column, size_t row, const IDataType * type, String & path, IColumn & dest, ObjectViews & views)
    {
        checkStackSize();

        const IColumn * value_column = &column;
        std::optional<std::string_view> encoded_value;
        if (!unwrapValue(value_column, row, type, encoded_value))
            return;

        if (encoded_value)
        {
            walkEncodedValue(*encoded_value, path, dest, views);
            return;
        }

        auto walk_member = [&](const IColumn & member_column, size_t member_row, const IDataType * member_type, auto && append_key)
        {
            size_t old_path_size = path.size();
            if (build_paths)
            {
                path += '.';
                append_key();
            }
            if (!isSkipped(path))
                walkColumnValue(member_column, member_row, member_type, path, dest, views);
            path.resize(old_path_size);
        };

        auto walk_element = [&](const IColumn & element_column, size_t element_row, const IDataType * element_type, size_t index)
        {
            size_t old_path_size = path.size();
            if (build_paths)
            {
                path += '[';
                path += std::to_string(index);
                path += ']';
            }
            if (!isSkipped(path))
                walkColumnValue(element_column, element_row, element_type, path, dest, views);
            path.resize(old_path_size);
        };

        /// An array, and a tuple without names, are arrays in the text form, and a tuple with names and a map are objects.
        switch (type->getTypeId())
        {
            case TypeIndex::Object:
            {
                walkObjectRow(getObjectView(assert_cast<const ColumnObject &>(*value_column), *type, views), row, path, true, dest, views);
                return;
            }
            case TypeIndex::Array:
            {
                if (arrays == ArraysMode::String)
                    insertTextLeaf(dest, path, [&](WriteBuffer & buf) { writeJSONText(*value_column, row, type, buf, views); });
                else if (arrays == ArraysMode::Elements)
                {
                    const auto & column_array = assert_cast<const ColumnArray &>(*value_column);
                    const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
                    size_t begin = column_array.getOffsets()[static_cast<ssize_t>(row) - 1];
                    for (size_t i = begin; i < column_array.getOffsets()[row]; ++i)
                        walk_element(column_array.getData(), i, nested_type.get(), i - begin);
                }
                return;
            }
            case TypeIndex::Tuple:
            {
                const auto & type_tuple = assert_cast<const DataTypeTuple &>(*type);
                const auto & column_tuple = assert_cast<const ColumnTuple &>(*value_column);
                const auto & element_types = type_tuple.getElements();
                if (type_tuple.hasExplicitNames())
                {
                    for (size_t i = 0; i < element_types.size(); ++i)
                        walk_member(column_tuple.getColumn(i), row, element_types[i].get(), [&] { path += type_tuple.getElementNames()[i]; });
                }
                else if (arrays == ArraysMode::String)
                    insertTextLeaf(dest, path, [&](WriteBuffer & buf) { writeJSONText(*value_column, row, type, buf, views); });
                else if (arrays == ArraysMode::Elements)
                {
                    for (size_t i = 0; i < element_types.size(); ++i)
                        walk_element(column_tuple.getColumn(i), row, element_types[i].get(), i);
                }
                return;
            }
            case TypeIndex::Map:
            {
                const auto & type_map = assert_cast<const DataTypeMap &>(*type);
                const auto & column_map = assert_cast<const ColumnMap &>(*value_column);
                const auto & offsets = column_map.getNestedColumn().getOffsets();
                const auto & keys = column_map.getNestedData().getColumn(0);
                auto key_serialization = type_map.getKeyType()->getDefaultSerialization();
                for (size_t i = offsets[static_cast<ssize_t>(row) - 1]; i < offsets[row]; ++i)
                    walk_member(column_map.getNestedData().getColumn(1), i, type_map.getValueType().get(), [&]
                    {
                        WriteBufferFromString key_buf(path, AppendModeTag());
                        key_serialization->serializeText(keys, i, key_buf, getFixedFormatSettings());
                    });
                return;
            }
            default:
            {
                auto & col_value = insertLeafPath(dest, path);
                auto & chars = col_value.getChars();
                bool is_leaf = false;
                {
                    WriteBufferFromVector<ColumnString::Chars> buf(chars, AppendModeTag());
                    is_leaf = writeScalar(*value_column, row, type, buf, false);
                }
                /// The text form of a not finite float is `null`, which is not a leaf.
                if (is_leaf)
                    col_value.getOffsets().push_back(chars.size());
                else if constexpr (with_paths)
                    assert_cast<ColumnTuple &>(dest).getColumn(0).popBack(1);
                return;
            }
        }
    }

    void walkEncodedValue(std::string_view value_data, String & path, IColumn & dest, ObjectViews & views)
    {
        forEncodedValue(value_data, views, [&](const IColumn & column, size_t row, const IDataType * type, ObjectViews & value_views)
        {
            walkColumnValue(column, row, type, path, dest, value_views);
        });
    }

    /// Writes a value as JSON text, as the `String` input prints its text form after parsing it.
    void writeJSONText(const IColumn & column, size_t row, const IDataType * type, WriteBuffer & buf, ObjectViews & views)
    {
        checkStackSize();

        const IColumn * value_column = &column;
        std::optional<std::string_view> encoded_value;
        if (!unwrapValue(value_column, row, type, encoded_value))
        {
            writeCString("null", buf);
            return;
        }

        if (encoded_value)
        {
            writeEncodedJSONText(*encoded_value, buf, views);
            return;
        }

        switch (type->getTypeId())
        {
            case TypeIndex::Object:
            {
                writeObjectJSONText(getObjectView(assert_cast<const ColumnObject &>(*value_column), *type, views), row, buf, views);
                return;
            }
            case TypeIndex::Array:
            {
                const auto & column_array = assert_cast<const ColumnArray &>(*value_column);
                const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
                size_t begin = column_array.getOffsets()[static_cast<ssize_t>(row) - 1];
                writeChar('[', buf);
                for (size_t i = begin; i < column_array.getOffsets()[row]; ++i)
                {
                    if (i != begin)
                        writeChar(',', buf);
                    writeJSONText(column_array.getData(), i, nested_type.get(), buf, views);
                }
                writeChar(']', buf);
                return;
            }
            case TypeIndex::Tuple:
            {
                const auto & type_tuple = assert_cast<const DataTypeTuple &>(*type);
                const auto & column_tuple = assert_cast<const ColumnTuple &>(*value_column);
                bool is_object = type_tuple.hasExplicitNames();
                writeChar(is_object ? '{' : '[', buf);
                for (size_t i = 0; i < type_tuple.getElements().size(); ++i)
                {
                    if (i != 0)
                        writeChar(',', buf);
                    if (is_object)
                    {
                        writeJSONString(type_tuple.getElementNames()[i], buf, getFixedFormatSettings());
                        writeChar(':', buf);
                    }
                    writeJSONText(column_tuple.getColumn(i), row, type_tuple.getElements()[i].get(), buf, views);
                }
                writeChar(is_object ? '}' : ']', buf);
                return;
            }
            case TypeIndex::Map:
            {
                const auto & type_map = assert_cast<const DataTypeMap &>(*type);
                const auto & column_map = assert_cast<const ColumnMap &>(*value_column);
                const auto & offsets = column_map.getNestedColumn().getOffsets();
                auto key_serialization = type_map.getKeyType()->getDefaultSerialization();
                size_t begin = offsets[static_cast<ssize_t>(row) - 1];
                writeChar('{', buf);
                for (size_t i = begin; i < offsets[row]; ++i)
                {
                    if (i != begin)
                        writeChar(',', buf);
                    /// The key is consumed before the value, which can contain other maps.
                    {
                        WriteBufferFromStringWithMemoryTracking key_buf(map_key);
                        key_serialization->serializeText(column_map.getNestedData().getColumn(0), i, key_buf, getFixedFormatSettings());
                    }
                    writeJSONString(map_key, buf, getFixedFormatSettings());
                    writeChar(':', buf);
                    writeJSONText(column_map.getNestedData().getColumn(1), i, type_map.getValueType().get(), buf, views);
                }
                writeChar('}', buf);
                return;
            }
            default:
            {
                if (!writeScalar(*value_column, row, type, buf, true))
                    writeCString("null", buf);
                return;
            }
        }
    }

    /// Writes a row of a `JSON` column as its text form: a stored path `a.b` is the member `b` of the object `a`, see `SerializationJSON`.
    void writeObjectJSONText(const ObjectView & view, size_t row, WriteBuffer & buf, ObjectViews & views)
    {
        /// The nested objects that are not closed yet, and the parts of the current path.
        VectorWithMemoryTracking<std::string_view> open_objects;
        VectorWithMemoryTracking<std::string_view> path_parts;
        bool has_members = false;

        auto write_member = [&](std::string_view stored_path, auto && write_value)
        {
            path_parts.clear();
            size_t start = 0;
            for (size_t dot = stored_path.find('.'); dot != std::string_view::npos; dot = stored_path.find('.', start))
            {
                path_parts.push_back(stored_path.substr(start, dot - start));
                start = dot + 1;
            }
            path_parts.push_back(stored_path.substr(start));

            /// The last part is the member, and the parts before it are the objects that contain it.
            size_t common_objects = 0;
            while (common_objects < open_objects.size() && common_objects + 1 < path_parts.size()
                   && open_objects[common_objects] == path_parts[common_objects])
                ++common_objects;

            if (common_objects < open_objects.size())
            {
                for (size_t i = common_objects; i < open_objects.size(); ++i)
                    writeChar('}', buf);
                open_objects.resize(common_objects);
                has_members = true;
            }

            for (size_t i = common_objects; i < path_parts.size(); ++i)
            {
                if (has_members)
                    writeChar(',', buf);
                writeJSONString(path_parts[i], buf, getFixedFormatSettings());
                writeChar(':', buf);
                if (i + 1 == path_parts.size())
                    break;
                writeChar('{', buf);
                open_objects.push_back(path_parts[i]);
                has_members = false;
            }
            write_value();
            has_members = true;
        };

        writeChar('{', buf);
        forEachPath(
            view,
            row,
            [&](const ObjectEntry & entry) { write_member(entry.path, [&] { writeJSONText(*entry.column, row, entry.type.get(), buf, views); }); },
            [&](std::string_view stored_path, std::string_view value)
            { write_member(stored_path, [&] { writeEncodedJSONText(value, buf, views); }); });
        for (size_t i = 0; i <= open_objects.size(); ++i)
            writeChar('}', buf);
    }

    void writeEncodedJSONText(std::string_view value_data, WriteBuffer & buf, ObjectViews & views)
    {
        bool is_written = forEncodedValue(
            value_data,
            views,
            [&](const IColumn & column, size_t row, const IDataType * type, ObjectViews & value_views)
            { writeJSONText(column, row, type, buf, value_views); });
        if (!is_written)
            writeCString("null", buf);
    }

    /// Calls `f(column, row, type, views)` for a value from the shared data or from the shared variant of `Dynamic`:
    /// the binary encoded type and value. Returns false for a value of type `Nothing`, which is NULL.
    template <typename F>
    bool forEncodedValue(std::string_view value_data, ObjectViews & views, F && f)
    {
        ReadBufferFromMemory buf(value_data);
        char type_index = 0;
        if (!buf.peek(type_index))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse shared data value of JSON: no type index found");

        const auto & cache = getSimpleDataTypesCache();
        auto binary_type_index = static_cast<BinaryTypeIndex>(type_index);
        if (cache.hasElement(binary_type_index))
        {
            ++buf.position();
            const auto & element = cache.getElement(binary_type_index);
            if (isNothing(element.type))
                return false;

            /// A value of a simple type contains no encoded values, so its column is not in use when it is reused.
            auto & column = simple_type_columns[static_cast<UInt8>(type_index)];
            if (!column)
                column = element.type->createColumn();
            element.serialization->deserializeBinary(*column, buf, getFixedFormatSettings());
            f(*column, column->size() - 1, element.type.get(), views);
            column->popBack(1);
            return true;
        }

        auto type = decodeDataType(buf);
        if (isNothing(type))
            return false;

        auto column = type->createColumn();
        type->getDefaultSerialization()->deserializeBinary(*column, buf, getFixedFormatSettings());
        ObjectViews value_views;
        f(*column, 0, type.get(), value_views);
        return true;
    }

    /// Writes a scalar as the `String` input prints its text form after parsing it: as JSON text with `as_json`,
    /// otherwise as a leaf, which is a string without quotes. Returns false, and writes nothing, if the text form is `null`.
    static bool writeScalar(const IColumn & column, size_t row, const IDataType * type, WriteBuffer & buf, bool as_json)
    {
        auto write_decimal = [&](const auto & column_decimal)
        {
            writeDecimal(column_decimal.getData()[row], column_decimal.getScale(), buf, as_json);
            return true;
        };

        auto write_big_integer = [&](const auto & column_vector)
        {
            writeInteger(column_vector.getData()[row], buf, as_json);
            return true;
        };

        switch (type->getTypeId())
        {
            case TypeIndex::String:
            case TypeIndex::FixedString:
            {
                if (as_json)
                    writeJSONString(column.getDataAt(row), buf, getFixedFormatSettings());
                else
                    writeString(column.getDataAt(row), buf);
                return true;
            }
            case TypeIndex::UInt8:
            {
                if (type->getName() == "Bool" || isSimpleAggregateFunctionOfBool(*type))
                {
                    writeCString(column.getBool(row) ? "true" : "false", buf);
                    return true;
                }
                [[fallthrough]];
            }
            case TypeIndex::UInt16:
            case TypeIndex::UInt32:
            case TypeIndex::UInt64:
            {
                writeIntText(column.getUInt(row), buf);
                return true;
            }
            case TypeIndex::Int8:
            case TypeIndex::Int16:
            case TypeIndex::Int32:
            case TypeIndex::Int64:
            {
                writeIntText(column.getInt(row), buf);
                return true;
            }
            case TypeIndex::UInt128: return write_big_integer(assert_cast<const ColumnUInt128 &>(column));
            case TypeIndex::UInt256: return write_big_integer(assert_cast<const ColumnUInt256 &>(column));
            case TypeIndex::UInt512: return write_big_integer(assert_cast<const ColumnUInt512 &>(column));
            case TypeIndex::Int128: return write_big_integer(assert_cast<const ColumnInt128 &>(column));
            case TypeIndex::Int256: return write_big_integer(assert_cast<const ColumnInt256 &>(column));
            case TypeIndex::Int512: return write_big_integer(assert_cast<const ColumnInt512 &>(column));
            case TypeIndex::BFloat16: return writeFloat(static_cast<Float32>(assert_cast<const ColumnBFloat16 &>(column).getData()[row]), buf, as_json);
            case TypeIndex::Float32: return writeFloat(assert_cast<const ColumnFloat32 &>(column).getData()[row], buf, as_json);
            case TypeIndex::Float64: return writeFloat(assert_cast<const ColumnFloat64 &>(column).getData()[row], buf, as_json);
            case TypeIndex::Decimal32: return write_decimal(assert_cast<const ColumnDecimal<Decimal32> &>(column));
            case TypeIndex::Decimal64: return write_decimal(assert_cast<const ColumnDecimal<Decimal64> &>(column));
            case TypeIndex::Decimal128: return write_decimal(assert_cast<const ColumnDecimal<Decimal128> &>(column));
            case TypeIndex::Decimal256: return write_decimal(assert_cast<const ColumnDecimal<Decimal256> &>(column));
            case TypeIndex::Decimal512: return write_decimal(assert_cast<const ColumnDecimal<Decimal512> &>(column));
            default:
            {
                /// The text form is a string in quotes: dates, `UUID`, `Enum`, IP addresses and so on.
                auto serialization = type->getDefaultSerialization();
                if (as_json)
                    serialization->serializeTextJSON(column, row, buf, getFixedFormatSettings());
                else
                    serialization->serializeText(column, row, buf, getFixedFormatSettings());
                return true;
            }
        }
    }

    /// The `String` input reads an integer that does not fit into `Int64` or `UInt64` as a string,
    /// so in JSON text it is in quotes.
    template <typename T>
    static void writeInteger(T value, WriteBuffer & buf, bool as_json)
    {
        bool quote = false;
        if constexpr (is_big_int_v<T>)
        {
            if constexpr (is_signed_v<T>)
                quote = value < std::numeric_limits<Int64>::min();
            quote = as_json && (quote || value > std::numeric_limits<UInt64>::max());
        }

        if (quote)
            writeChar('"', buf);
        writeIntText(value, buf);
        if (quote)
            writeChar('"', buf);
    }

    /// The `String` input reads `-0` as the integer 0, and the text form of a float without a fraction as an integer.
    template <typename T>
    static bool writeFloat(T value, WriteBuffer & buf, bool quote_big_integer)
    {
        if (!std::isfinite(value))
            return false;

        if (value == 0)
            value = 0;

        DoubleConverter<false>::BufferType text;
        std::string_view number(text, writeFloatTextFastPath(value, text, false));

        /// An integer that does not fit into `Int64` or `UInt64`, see `writeInteger`.
        bool quote = false;
        if (quote_big_integer && std::ranges::all_of(number.substr(number.starts_with('-')), isNumericASCII))
        {
            std::string_view max_digits = number.starts_with('-') ? "-9223372036854775808" : "18446744073709551615";
            quote = number.size() > max_digits.size() || (number.size() == max_digits.size() && number > max_digits);
        }

        if (quote)
            writeChar('"', buf);
        writeString(number, buf);
        if (quote)
            writeChar('"', buf);
        return true;
    }

    /// The `String` input reads the text form of a decimal without a fraction as an integer, and with one as an unquoted `Float64`.
    template <typename T>
    static void writeDecimal(const T & decimal, UInt32 scale, WriteBuffer & buf, bool as_json)
    {
        using NativeType = typename T::NativeType;
        NativeType multiplier = DecimalUtils::scaleMultiplier<NativeType>(scale);
        if (decimal.value % multiplier == 0)
        {
            writeInteger(NativeType(decimal.value / multiplier), buf, as_json);
            return;
        }

        writeFloat(decimalToFloat64(decimal.value, scale), buf, /*quote_big_integer=*/ false);
    }

    /// The nearest `Float64` to `value / 10^scale`, which is what the parsing of the text form gives.
    template <typename T>
    static Float64 decimalToFloat64(T value, UInt32 scale)
    {
        /// The division rounds once if both operands are exact.
        static constexpr Float64 exact_powers_of_ten[] = {
            1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
        static constexpr Int64 max_exact_integer = 1LL << 53;
        if (scale < std::size(exact_powers_of_ten) && value <= max_exact_integer && value >= -max_exact_integer)
            return static_cast<Float64>(value) / exact_powers_of_ten[scale];

        /// Otherwise the quotient is computed with 55 or 56 significant bits and rounded to 53 bits, half to even.
        using Wide = wide::integer<std::max(sizeof(T), sizeof(Int256)) * 16, unsigned>;
        auto bit_length = [](Wide x)
        {
            size_t bits = 0;
            for (; x >> 64; x >>= 64)
                bits += 64;
            return bits + 64 - getLeadingZeroBits(static_cast<UInt64>(x));
        };

        using UnsignedT = make_unsigned_t<T>;
        UnsignedT magnitude = value < 0 ? UnsignedT(0) - static_cast<UnsignedT>(value) : static_cast<UnsignedT>(value);
        using Multiplier = std::conditional_t<std::is_same_v<T, Int512>, Int512, Int256>;
        Wide numerator = magnitude;
        Wide denominator = static_cast<make_unsigned_t<Multiplier>>(DecimalUtils::scaleMultiplier<Multiplier>(scale));
        int shift = 55 - (static_cast<int>(bit_length(numerator)) - static_cast<int>(bit_length(denominator)));
        if (shift > 0)
            numerator <<= shift;
        else
            denominator <<= -shift;

        UInt64 quotient = static_cast<UInt64>(numerator / denominator);
        bool has_remainder = numerator % denominator != 0;
        size_t dropped_bits = 64 - getLeadingZeroBits(quotient) - 53;
        UInt64 dropped = quotient & ((1ULL << dropped_bits) - 1);
        UInt64 half = 1ULL << (dropped_bits - 1);
        UInt64 mantissa = quotient >> dropped_bits;
        if (dropped > half || (dropped == half && (has_remainder || (mantissa & 1))))
            ++mantissa;

        Float64 result = std::ldexp(static_cast<Float64>(mantissa), static_cast<int>(dropped_bits) - shift);
        return value < 0 ? -result : result;
    }

    /// The default settings of the text form, which do not depend on the session, see `ignores_allow_simdjson`.
    /// The `String` input writes JSON text without escaping `/`, see `ExecutableFunctionJSON`.
    static const FormatSettings & getFixedFormatSettings()
    {
        static const FormatSettings settings = []
        {
            FormatSettings result;
            result.json.quote_denormals = false;
            result.json.escape_forward_slashes = false;
            return result;
        }();
        return settings;
    }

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
        if (value.isString())
        {
            std::string_view str = value.getString();
            insertLeafPath(dest, path).insertData(str.data(), str.size());
        }
        else
        {
            /// No depth limit, so the result does not depend on `input_format_json_max_depth`.
            /// The parse limit of simdjson (nesting below 1024) bounds the recursion; `checkStackSize` guards RapidJSON.
            insertTextLeaf(dest, path, [&](WriteBuffer & buf) { jsonElementToString<JSONParser>(value, buf, format_settings, /* max_depth = */ 0); });
        }
    }

    /// Inserts the path of a leaf, if the result has paths, and returns the column for its value.
    static ColumnString & insertLeafPath(IColumn & dest, const String & path)
    {
        if constexpr (with_paths)
        {
            auto & col_tuple = assert_cast<ColumnTuple &>(dest);
            assert_cast<ColumnString &>(col_tuple.getColumn(0)).insertData(path.data(), path.size());
            return assert_cast<ColumnString &>(col_tuple.getColumn(1));
        }
        else
            return assert_cast<ColumnString &>(dest);
    }

    template <typename WriteValue>
    static void insertTextLeaf(IColumn & dest, const String & path, WriteValue && write_value)
    {
        auto & col_value = insertLeafPath(dest, path);
        auto & chars = col_value.getChars();
        {
            WriteBufferFromVector<ColumnString::Chars> buf(chars, AppendModeTag());
            write_value(buf);
        }
        col_value.getOffsets().push_back(chars.size());
    }

    std::unique_ptr<re2::RE2> skip_matcher;
    /// The path is needed only for the result and for `skip_regex`; building it costs a string append per member.
    bool build_paths = with_paths;
    ArraysMode arrays = ArraysMode::Elements;

    /// For the `JSON` input only.
    std::array<MutableColumnPtr, 256> simple_type_columns;
    StringWithMemoryTracking map_key;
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

For a value of the [`JSON`](/reference/data-types/newjson) data type, the function reads its typed paths, dynamic paths and shared data directly.
The result is the same as for the value cast to `String` with the default settings.
So the paths are the paths of the `JSON` type, in sorted order.
A `DateTime` value without a time zone in its type is written in the server time zone, so the result does not depend on [`session_timezone`](/reference/settings/session-settings#session_timezone).
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractLeafValues(json[, skip_regex[, arrays]])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a value of the `JSON` data type.", {"String", "JSON"}},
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
See the description of `JSONExtractLeafValues` for the rules of the paths, the arguments `skip_regex` and `arrays`, and the `JSON` data type.

<Note>
The result does not depend on the settings, such as `allow_simdjson`, `input_format_json_max_depth` and `json_type_escape_dots_in_keys`.
So an index over the function gives the same rows as a full scan.
</Note>
        )";
        FunctionDocumentation::Syntax syntax = "JSONExtractLeafPathsAndValues(json[, skip_regex[, arrays]])";
        FunctionDocumentation::Arguments arguments = {
            {"json", "JSON string to parse, or a value of the `JSON` data type.", {"String", "JSON"}},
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

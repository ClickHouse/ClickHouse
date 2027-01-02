#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationTuple.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationInfoTuple.h>
#include <DataTypes/DataTypeTuple.h>
#include <Core/Field.h>
#include <Columns/ColumnTuple.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Formats/JSONUtils.h>
#include <Formats/ParseError.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_IN_TUPLE_DOESNT_MATCH;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int CORRUPTED_DATA;
    extern const int INCORRECT_DATA;
    extern const int UNEXPECTED_DATA_AFTER_PARSED_VALUE;
}


static inline IColumn & extractElementColumn(IColumn & column, size_t idx)
{
    return assert_cast<ColumnTuple &>(column).getColumn(idx);
}

static inline const IColumn & extractElementColumn(const IColumn & column, size_t idx)
{
    return assert_cast<const ColumnTuple &>(column).getColumn(idx);
}

UInt128 SerializationTuple::getHash(const ElementSerializations & elems_, bool has_explicit_names_)
{
    SipHash hash;
    hash.update("Tuple");
    hash.update(has_explicit_names_);
    for (const auto & elem : elems_)
    {
        if (has_explicit_names_)
        {
            hash.update(elem->getElementName().size());
            hash.update(elem->getElementName());
        }
        hash.update(elem->getNested()->getHash());
    }
    return hash.get128();
}

void SerializationTuple::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const auto & tuple = field.safeGet<Tuple>();
    for (size_t element_index = 0; element_index < elems.size(); ++element_index)
    {
        const auto & serialization = elems[element_index];
        serialization->serializeBinary(tuple[element_index], ostr, settings);
    }
}

void SerializationTuple::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const
{
    const size_t size = elems.size();

    field = Tuple();
    Tuple & tuple = field.safeGet<Tuple>();
    tuple.reserve(size);
    for (size_t i = 0; i < size; ++i)
        elems[i]->deserializeBinary(tuple.emplace_back(), istr, settings);
}

void SerializationTuple::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    for (size_t element_index = 0; element_index < elems.size(); ++element_index)
    {
        const auto & serialization = elems[element_index];
        serialization->serializeBinary(extractElementColumn(column, element_index), row_num, ostr, settings);
    }
}

void SerializationTuple::serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const
{
    for (size_t element_index = 0; element_index < elems.size(); ++element_index)
    {
        const auto & serialization = elems[element_index];
        serialization->serializeForHashCalculation(extractElementColumn(column, element_index), row_num, ostr);
    }
}


static void restoreElements(size_t num_elems, IColumn & column, size_t old_size)
{
    for (size_t i = 0; i < num_elems; ++i)
    {
        auto & element_column = extractElementColumn(column, i);
        if (element_column.size() > old_size)
            element_column.popBack(element_column.size() - old_size);
    }
}

/// `old_size` is the size of the tuple before `impl` appended to its elements.
template <typename ReturnType, typename F>
static ReturnType addElementSafe(size_t num_elems, IColumn & column, F && impl, size_t old_size)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    auto restore_elements = [&]() { restoreElements(num_elems, column, old_size); };

    try
    {
        if (!impl())
        {
            restore_elements();
            return ReturnType(false);
        }

        assert_cast<ColumnTuple &>(column).addSize(1);


        // Check that all columns now have the same size.
        size_t new_size = column.size();
        for (size_t i = 1; i < num_elems; ++i)
        {
            const auto & element_column = extractElementColumn(column, i);
            if (element_column.size() != new_size)
            {
                restore_elements();
                // This is not a logical error because it may work with
                // user-supplied data.
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::SIZES_OF_COLUMNS_IN_TUPLE_DOESNT_MATCH,
                        "Cannot read a tuple because not all elements are present");
                return ReturnType(false);
            }
        }
    }
    catch (...)
    {
        restore_elements();
        if constexpr (throw_exception)
            throw;
        /// Only a genuine parse failure means "this value did not parse"; other errors
        /// (e.g. MEMORY_LIMIT_EXCEEDED) must propagate instead of being reported as a
        /// failed parse and silently turned into a default/skip.
        rethrowIfNotParseError();
        return ReturnType(false);
    }

    return ReturnType(true);
}

template <typename ReturnType, typename F>
static ReturnType addElementSafe(size_t num_elems, IColumn & column, F && impl)
{
    /// We use the assumption that tuples of zero size do not exist.
    return addElementSafe<ReturnType>(num_elems, column, std::forward<F>(impl), column.size());
}

void SerializationTuple::restoreElementsAfterFailedRead(IColumn & column, size_t old_size)
{
    restoreElements(assert_cast<ColumnTuple &>(column).getColumns().size(), column, old_size);
}

void SerializationTuple::finishElementsRead(IColumn & column, size_t old_size)
{
    addElementSafe<void>(assert_cast<ColumnTuple &>(column).getColumns().size(), column, [] { return true; }, old_size);
}

SerializationTuple::SerializationTuple(ElementSerializations elems_, DataTypes elem_types_, bool has_explicit_names_)
    : elems(std::move(elems_))
    , elem_types(std::move(elem_types_))
    , has_explicit_names(has_explicit_names_)
    , elems_support_pooling(std::ranges::all_of(elems, [](const auto & elem) { return elem->supportsPooling(); }))
    , elems_are_empty_tuples(std::ranges::all_of(elems, [](const auto & elem)
    {
        const auto * tuple = typeid_cast<const SerializationTuple *>(elem->getNested().get());
        return tuple && tuple->elementsAreEmptyTuples();
    }))
{
    chassert(elem_types.size() == elems.size());
}

SerializationPtr SerializationTuple::create(ElementSerializations elems_, DataTypes elem_types_, bool has_explicit_names_)
{
    for (const auto & elem : elems_)
    {
        if (!elem->supportsPooling())
            return std::shared_ptr<ISerialization>(new SerializationTuple(std::move(elems_), std::move(elem_types_), has_explicit_names_));
    }
    auto hash = getHash(elems_, has_explicit_names_);
    return ISerialization::pooled(hash, [e = std::move(elems_), t = std::move(elem_types_), has_explicit_names_]() mutable { return new SerializationTuple(std::move(e), std::move(t), has_explicit_names_); });
}

bool SerializationTuple::isElementSubcolumn(const SubstreamPath & path, const String & element_name)
{
    return !path.empty() && path.back().type == Substream::TupleElement && path.back().name_of_substream == element_name;
}

void SerializationTuple::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    addElementSafe<void>(elems.size(), column, [&]
    {
        for (size_t i = 0; i < elems.size(); ++i)
            elems[i]->deserializeBinary(extractElementColumn(column, i), istr, settings);
        return true;
    });
}

void SerializationTuple::serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const size_t level = settings.hive_text.nesting_level;
    const char separator = getHiveTextDelimiter(settings, level);

    auto child_settings = settings;
    child_settings.hive_text.nesting_level = level + 1;

    for (size_t i = 0; i < elems.size(); ++i)
    {
        if (i != 0)
            writeChar(separator, ostr);

        elems[i]->serializeTextHive(extractElementColumn(column, i), row_num, ostr, child_settings);
    }
}

void SerializationTuple::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    if (settings.pretty_format && settings.pretty.named_tuples_as_json && has_explicit_names)
    {
        serializeTextJSONPretty(column, row_num, ostr, settings, 1);
    }
    else
    {
        writeChar('(', ostr);
        for (size_t i = 0; i < elems.size(); ++i)
        {
            if (i != 0)
                writeChar(',', ostr);
            elems[i]->serializeTextQuoted(extractElementColumn(column, i), row_num, ostr, settings);
        }
        writeChar(')', ostr);
    }
}

template <typename ReturnType>
ReturnType SerializationTuple::deserializeTextImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    const size_t size = elems.size();
    if constexpr (throw_exception)
        assertChar('(', istr);
    else if (!checkChar('(', istr))
        return ReturnType(false);

    auto impl = [&]()
    {
        for (size_t i = 0; i < size; ++i)
        {
            skipWhitespaceIfAny(istr);
            if (i != 0)
            {
                if constexpr (throw_exception)
                    assertChar(',', istr);
                else if (!checkChar(',', istr))
                    return false;

                skipWhitespaceIfAny(istr);
            }

            auto & element_column = extractElementColumn(column, i);
            /// A SerializationPtr converted from elems[i] would update the reference counter shared by all threads per value.
            if constexpr (throw_exception)
            {
                if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(element_column))
                    SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(element_column, istr, settings, elems[i]->getNested(), elem_types[i].get());
                else
                    elems[i]->deserializeTextQuoted(element_column, istr, settings);
            }
            else
            {
                bool ok = false;
                if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(element_column))
                    ok = SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextQuoted(element_column, istr, settings, elems[i]->getNested(), elem_types[i].get());
                else
                    ok = elems[i]->tryDeserializeTextQuoted(element_column, istr, settings);

                if (!ok)
                    return false;
            }
        }

        // Special format for one element tuple (1,)
        if (1 == elems.size())
        {
            skipWhitespaceIfAny(istr);
            // Allow both (1) and (1,)
            checkChar(',', istr);
        }

        skipWhitespaceIfAny(istr);
        if constexpr (throw_exception)
            assertChar(')', istr);
        else if (!checkChar(')', istr))
            return false;

        if (whole && !istr.eof())
        {
            if constexpr (throw_exception)
            {
                /// If empty tuple, temporarily increase size to make sure we can read the parsed
                /// value via serializeText.
                if (elems.empty())
                    assert_cast<ColumnTuple &>(column).addSize(1);
                WriteBufferFromOwnString ostr;
                serializeText(column, column.size() - 1, ostr, settings);

                /// Revert the temporarily added size increment for empty tuple.
                if (elems.empty())
                    assert_cast<ColumnTuple &>(column).popBack(1);

                throw Exception(
                    ErrorCodes::UNEXPECTED_DATA_AFTER_PARSED_VALUE,
                    "Unexpected data '{}' after parsed Tuple value '{}'",
                    std::string(istr.position(), std::min(size_t(10), istr.available())),
                    ostr.str());
            }
            return false;
        }

        return true;
    };

    return addElementSafe<ReturnType>(elems.size(), column, impl);
}

void SerializationTuple::deserializeText(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings, bool whole) const
{
    deserializeTextImpl(column, istr, settings, whole);
}

bool SerializationTuple::tryDeserializeText(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings, bool whole) const
{
    return deserializeTextImpl<bool>(column, istr, settings, whole);
}

void SerializationTuple::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    if (settings.json.write_named_tuples_as_objects
        && has_explicit_names)
    {
        writeChar('{', ostr);

        bool first = true;
        for (size_t i = 0; i < elems.size(); ++i)
        {
            const auto & element_column = extractElementColumn(column, i);
            if (settings.json.skip_null_value_in_named_tuples && element_column.isNullAt(row_num))
                continue;

            if (!first)
                writeChar(',', ostr);

            writeJSONString(elems[i]->getElementName(), ostr, settings);
            writeChar(':', ostr);
            elems[i]->serializeTextJSON(element_column, row_num, ostr, settings);
            first = false;
        }

        writeChar('}', ostr);
    }
    else
    {
        writeChar('[', ostr);
        for (size_t i = 0; i < elems.size(); ++i)
        {
            if (i != 0)
                writeChar(',', ostr);
            elems[i]->serializeTextJSON(extractElementColumn(column, i), row_num, ostr, settings);
        }
        writeChar(']', ostr);
    }
}

void SerializationTuple::serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const
{
    if (settings.json.write_named_tuples_as_objects
        && has_explicit_names)
    {
        writeCString("{\n", ostr);

        bool first = true;
        for (size_t i = 0; i < elems.size(); ++i)
        {
            const auto & element_column = extractElementColumn(column, i);
            if (settings.json.skip_null_value_in_named_tuples && element_column.isNullAt(row_num))
                continue;

            if (!first)
                writeCString(",\n", ostr);

            writeChar(settings.json.pretty_print_indent, (indent + 1) * settings.json.pretty_print_indent_multiplier, ostr);
            writeJSONString(elems[i]->getElementName(), ostr, settings);
            writeCString(": ", ostr);
            elems[i]->serializeTextJSONPretty(extractElementColumn(column, i), row_num, ostr, settings, indent + 1);
            first = false;
        }

        writeChar('\n', ostr);
        const auto final_indent = indent * settings.json.pretty_print_indent_multiplier;
        if (final_indent > 1)
            writeChar(settings.json.pretty_print_indent, final_indent, ostr);
        writeChar('}', ostr);
    }
    else
    {
        writeCString("[\n", ostr);
        for (size_t i = 0; i < elems.size(); ++i)
        {
            if (i != 0)
                writeCString(",\n", ostr);
            writeChar(settings.json.pretty_print_indent, (indent + 1) * settings.json.pretty_print_indent_multiplier, ostr);
            elems[i]->serializeTextJSONPretty(extractElementColumn(column, i), row_num, ostr, settings, indent + 1);
        }
        writeChar('\n', ostr);
        writeChar(settings.json.pretty_print_indent, indent * settings.json.pretty_print_indent_multiplier, ostr);
        writeChar(']', ostr);
    }
}

template <typename ReturnType>
ReturnType SerializationTuple::deserializeTupleJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, auto && deserialize_element) const
{
    static constexpr auto throw_exception = std::is_same_v<ReturnType, void>;

    if (settings.json.read_named_tuples_as_objects
        && has_explicit_names)
    {
        skipWhitespaceIfAny(istr);
        if constexpr (throw_exception)
            assertChar('{', istr);
        else if (!checkChar('{', istr))
            return ReturnType(false);
        skipWhitespaceIfAny(istr);

        auto impl = [&]()
        {
            std::vector<UInt8> seen_elements(elems.size(), 0);
            size_t processed = 0;
            size_t skipped = 0;
            while (!istr.eof() && *istr.position() != '}')
            {
                if (!settings.json.ignore_unknown_keys_in_named_tuple && processed == elems.size())
                {
                    if constexpr (throw_exception)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected number of elements in named tuple. Expected no more than {} (consider enabling input_format_json_ignore_unknown_keys_in_named_tuple setting)", elems.size());
                    return false;
                }

                if (processed + skipped > 0)
                {
                    if constexpr (throw_exception)
                        assertChar(',', istr);
                    else if (!checkChar(',', istr))
                        return false;
                    skipWhitespaceIfAny(istr);
                }

                std::string name;
                if constexpr (throw_exception)
                    readDoubleQuotedString(name, istr);
                else if (!tryReadDoubleQuotedString(name, istr))
                    return false;

                skipWhitespaceIfAny(istr);
                if constexpr (throw_exception)
                    assertChar(':', istr);
                else if (!checkChar(':', istr))
                    return false;
                skipWhitespaceIfAny(istr);

                const size_t element_pos = getPositionByName(name);
                if (element_pos == std::numeric_limits<size_t>::max())
                {
                    if (settings.json.ignore_unknown_keys_in_named_tuple)
                    {
                        if constexpr (throw_exception)
                            skipJSONField(istr, name, settings.json);
                        else if (!trySkipJSONField(istr, name, settings.json))
                            return false;

                        skipWhitespaceIfAny(istr);
                        ++skipped;
                        continue;
                    }

                    if constexpr (throw_exception)
                        throw Exception(
                            ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                            "Tuple doesn't have element with name '{}', enable setting "
                            "input_format_json_ignore_unknown_keys_in_named_tuple",
                            name);
                    return false;
                }

                if (seen_elements[element_pos])
                    throw Exception(ErrorCodes::INCORRECT_DATA, "JSON object contains duplicate key '{}'", name);

                seen_elements[element_pos] = 1;
                auto & element_column = extractElementColumn(column, element_pos);

                if constexpr (throw_exception)
                {
                    try
                    {
                        deserialize_element(element_column, element_pos);
                    }
                    catch (Exception & e)
                    {
                        e.addMessage("(while reading the value of nested key " + name + ")");
                        throw;
                    }
                }
                else
                {
                    if (!deserialize_element(element_column, element_pos))
                        return false;
                }

                skipWhitespaceIfAny(istr);
                ++processed;
            }

            if constexpr (throw_exception)
                assertChar('}', istr);
            else if (!checkChar('}', istr))
                return false;

            /// Check if we have missing elements.
            if (processed != elems.size())
            {
                for (size_t element_pos = 0; element_pos != seen_elements.size(); ++element_pos)
                {
                    if (seen_elements[element_pos])
                        continue;

                    if (!settings.json.defaults_for_missing_elements_in_named_tuple)
                    {
                        if constexpr (throw_exception)
                            throw Exception(
                                ErrorCodes::INCORRECT_DATA,
                                "JSON object doesn't contain tuple element {}. If you want to insert defaults in case of missing elements, "
                                "enable setting input_format_json_defaults_for_missing_elements_in_named_tuple",
                                elems[element_pos]->getElementName());
                        return false;
                    }

                    auto & element_column = extractElementColumn(column, element_pos);
                    if (elem_types[element_pos]->isDefaultInsertTrivial())
                        element_column.insertDefault();
                    else
                        elem_types[element_pos]->insertDefaultInto(element_column);
                }
            }

            return true;
        };

        return addElementSafe<ReturnType>(elems.size(), column, impl);
    }

    skipWhitespaceIfAny(istr);
    if constexpr (throw_exception)
        assertChar('[', istr);
    else if (!checkChar('[', istr))
        return false;
    skipWhitespaceIfAny(istr);

    auto impl = [&]()
    {
        for (size_t i = 0; i < elems.size(); ++i)
        {
            skipWhitespaceIfAny(istr);
            if (i != 0)
            {
                if constexpr (throw_exception)
                    assertChar(',', istr);
                else if (!checkChar(',', istr))
                    return false;
                skipWhitespaceIfAny(istr);
            }

            auto & element_column = extractElementColumn(column, i);

            if constexpr (throw_exception)
                deserialize_element(element_column, i);
            else if (!deserialize_element(element_column, i))
                return false;
        }

        skipWhitespaceIfAny(istr);
        if constexpr (throw_exception)
            assertChar(']', istr);
        else if (!checkChar(']', istr))
            return false;

        return true;
    };

    return addElementSafe<ReturnType>(elems.size(), column, impl);
}

template <typename ReturnType>
ReturnType SerializationTuple::deserializeTextJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto deserialize_nested = [&settings](IColumn & nested_column, ReadBuffer & buf, const SerializationPtr & nested_column_serialization, const IDataType * nested_type) -> ReturnType
    {
        if constexpr (std::is_same_v<ReturnType, void>)
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                SerializationNullable::deserializeNullAsDefaultOrNestedTextJSON(nested_column, buf, settings, nested_column_serialization, nested_type);
            else
                nested_column_serialization->deserializeTextJSON(nested_column, buf, settings);
        }
        else
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                return SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextJSON(nested_column, buf, settings, nested_column_serialization, nested_type);
            return nested_column_serialization->tryDeserializeTextJSON(nested_column, buf, settings);
        }
    };

    if (settings.json.empty_as_default)
        return deserializeTupleJSONImpl<ReturnType>(column, istr, settings,
            [&deserialize_nested, &istr, this](IColumn & nested_column, size_t element_pos) -> ReturnType
            {
                return JSONUtils::deserializeEmpyStringAsDefaultOrNested<ReturnType>(nested_column, istr,
                    [&deserialize_nested, element_pos, this](IColumn & nested_column_, ReadBuffer & buf) -> ReturnType
                    {
                        return deserialize_nested(nested_column_, buf, elems[element_pos]->getNested(), elem_types[element_pos].get());
                    },
                    elem_types[element_pos].get());
            });
    return deserializeTupleJSONImpl<ReturnType>(
        column,
        istr,
        settings,
        [&deserialize_nested, &istr, this](IColumn & nested_column, size_t element_pos) -> ReturnType
        { return deserialize_nested(nested_column, istr, elems[element_pos]->getNested(), elem_types[element_pos].get()); });
}

void SerializationTuple::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeTextJSONImpl<void>(column, istr, settings);
}

bool SerializationTuple::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return deserializeTextJSONImpl<bool>(column, istr, settings);
}


void SerializationTuple::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeCString("<tuple>", ostr);
    for (size_t i = 0; i < elems.size(); ++i)
    {
        writeCString("<elem>", ostr);
        elems[i]->serializeTextXML(extractElementColumn(column, i), row_num, ostr, settings);
        writeCString("</elem>", ostr);
    }
    writeCString("</tuple>", ostr);
}

void SerializationTuple::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    if (settings.csv.serialize_tuple_into_separate_columns)
    {
        for (size_t i = 0; i < elems.size(); ++i)
        {
            if (i != 0)
                writeChar(settings.csv.tuple_delimiter, ostr);
            elems[i]->serializeTextCSV(extractElementColumn(column, i), row_num, ostr, settings);
        }
    }
    else
        serializeTextCSVAsSingleField(column, row_num, ostr, settings);
}

void SerializationTuple::serializeTextCSVAsSingleField(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    WriteBufferFromOwnString wb;
    serializeText(column, row_num, wb, settings);
    writeCSV(wb.str(), ostr);
}

void SerializationTuple::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.csv.deserialize_separate_columns_into_tuple)
    {
        addElementSafe<void>(elems.size(), column, [&]
        {
            const size_t size = elems.size();
            for (size_t i = 0; i < size; ++i)
            {
                if (i != 0)
                {
                    skipWhitespaceIfAny(istr);
                    assertChar(settings.csv.tuple_delimiter, istr);
                    skipWhitespaceIfAny(istr);
                }

                auto & element_column = extractElementColumn(column, i);
                if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(element_column))
                    SerializationNullable::deserializeNullAsDefaultOrNestedTextCSV(element_column, istr, settings, elems[i]->getNested(), elem_types[i].get());
                else
                    elems[i]->deserializeTextCSV(element_column, istr, settings);
            }
            return true;
        });
    }
    else
        deserializeTextCSVFromSingleField(column, istr, settings);
}

void SerializationTuple::deserializeTextCSVFromSingleField(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String s;
    readCSV(s, istr, settings.csv);
    ReadBufferFromString rb(s);
    deserializeText(column, rb, settings, true);
}

bool SerializationTuple::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.csv.deserialize_separate_columns_into_tuple)
    {
        return addElementSafe<bool>(elems.size(), column, [&]
        {
            const size_t size = elems.size();
            for (size_t i = 0; i < size; ++i)
            {
                if (i != 0)
                {
                skipWhitespaceIfAny(istr);
                if (!checkChar(settings.csv.tuple_delimiter, istr))
                    return false;
                skipWhitespaceIfAny(istr);
                }

                auto & element_column = extractElementColumn(column, i);
                if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(element_column))
                {
                if (!SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextCSV(element_column, istr, settings, elems[i]->getNested(), elem_types[i].get()))
                    return false;
                }
                else
                {
                if (!elems[i]->tryDeserializeTextCSV(element_column, istr, settings))
                    return false;
                }
            }

            return true;
        });
    }

    return tryDeserializeTextCSVFromSingleField(column, istr, settings);
}

bool SerializationTuple::tryDeserializeTextCSVFromSingleField(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String s;
    if (!tryReadCSV(s, istr, settings.csv))
        return false;
    ReadBufferFromString rb(s);
    return tryDeserializeText(column, rb, settings, true);
}

struct SerializeBinaryBulkStateTuple : public ISerialization::SerializeBinaryBulkState
{
    std::vector<ISerialization::SerializeBinaryBulkStatePtr> states;
};

struct DeserializeBinaryBulkStateTuple : public ISerialization::DeserializeBinaryBulkState
{
    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> states;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateTuple>();
        new_state->states.reserve(states.size());
        for (const auto & state : states)
            new_state->states.push_back(state ? state->clone(context) : nullptr);

        return new_state;
    }
};

void SerializationTuple::enumerateStreams(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    if (elems.empty())
    {
        ISerialization::enumerateStreams(settings, callback, data);
        return;
    }

    const auto * type_tuple = data.type ? &assert_cast<const DataTypeTuple &>(*data.type) : nullptr;
    const auto * column_tuple = data.column ? &assert_cast<const ColumnTuple &>(*data.column) : nullptr;
    const auto * info_tuple = data.serialization_info ? &assert_cast<const SerializationInfoTuple &>(*data.serialization_info) : nullptr;
    const auto * tuple_deserialize_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateTuple>(data.deserialize_state) : nullptr;

    for (size_t i = 0; i < elems.size(); ++i)
    {
        auto next_data = SubstreamData(elems[i])
            .withType(type_tuple ? type_tuple->getElement(i) : nullptr)
            .withColumn(column_tuple ? column_tuple->getColumnPtr(i) : nullptr)
            .withSerializationInfo(info_tuple ? info_tuple->getElementInfo(i) : nullptr)
            .withDeserializeState(tuple_deserialize_state ? tuple_deserialize_state->states[i] : nullptr);

        elems[i]->enumerateStreams(settings, callback, next_data);
    }
}

void SerializationTuple::serializeBinaryBulkStatePrefix(
    const IColumn & column,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    auto tuple_state = std::make_shared<SerializeBinaryBulkStateTuple>();
    tuple_state->states.resize(elems.size());

    for (size_t i = 0; i < elems.size(); ++i)
        elems[i]->serializeBinaryBulkStatePrefix(extractElementColumn(column, i), settings, tuple_state->states[i]);

    state = std::move(tuple_state);
}

void SerializationTuple::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    auto * tuple_state = checkAndGetState<SerializeBinaryBulkStateTuple>(state);

    for (size_t i = 0; i < elems.size(); ++i)
        elems[i]->serializeBinaryBulkStateSuffix(settings, tuple_state->states[i]);
}

void SerializationTuple::deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const
{
    auto tuple_state = std::make_shared<DeserializeBinaryBulkStateTuple>();
    tuple_state->states.resize(elems.size());

    for (size_t i = 0; i < elems.size(); ++i)
        elems[i]->deserializeBinaryBulkStatePrefix(settings, tuple_state->states[i], cache);

    state = std::move(tuple_state);
}

void SerializationTuple::serializeBinaryBulkWithMultipleStreams(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    if (elems.empty())
    {
        /// The stream of an empty tuple is enumerated by `ISerialization::enumerateStreams`, so its path ends with `Regular`.
        settings.path.push_back(Substream::Regular);
        if (WriteBuffer * stream = settings.getter(settings.path))
        {
            size_t size = column.size();

            if (limit == 0 || offset + limit > size)
                limit = size - offset;

            for (size_t i = 0; i < limit; ++i)
                stream->write('0');
        }
        settings.path.pop_back();

        return;
    }

    auto * tuple_state = checkAndGetState<SerializeBinaryBulkStateTuple>(state);

    for (size_t i = 0; i < elems.size(); ++i)
    {
        const auto & element_col = extractElementColumn(column, i);
        elems[i]->serializeBinaryBulkWithMultipleStreams(element_col, offset, limit, settings, tuple_state->states[i]);
    }
}

void SerializationTuple::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    if (elems.empty())
    {
        /// As in `serializeBinaryBulkWithMultipleStreams`.
        settings.path.push_back(Substream::Regular);
        if (insertDataFromSubstreamsCacheIfAny(cache, settings, column))
        {
            /// Data was inserted from substreams cache.
        }
        else if (ReadBuffer * stream = settings.getter(settings.path))
        {
            size_t prev_size = column.size();
            auto ignored_size = stream->tryIgnore(limit);
            typeid_cast<ColumnTuple &>(column).addSize(ignored_size);
            addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, column.getPtr(), column.size() - prev_size);
        }
        settings.path.pop_back();

        return;
    }

    auto * tuple_state = checkAndGetState<DeserializeBinaryBulkStateTuple>(state);

    auto & column_tuple = assert_cast<ColumnTuple &>(column);

    for (size_t i = 0; i < elems.size(); ++i)
    {
        elems[i]->deserializeBinaryBulkWithMultipleStreams(
            column_tuple.getColumn(i), limit, settings, tuple_state->states[i], cache);
    }

    /// Verify that all Tuple elements have the same size. Use the const overload via `std::as_const`
    /// to avoid `chassert(use_count() == 1)` in `assumeMutableRef` — after the recursive deserialize,
    /// the substream cache may hold references to the inner subcolumns, so non-const `getColumn(i)`
    /// would trip the assertion.
    const auto & const_column_tuple = std::as_const(column_tuple);
    size_t expected_size = const_column_tuple.getColumn(0).size();
    for (size_t i = 1; i < elems.size(); ++i)
    {
        if (const_column_tuple.getColumn(i).size() != expected_size)
            throw Exception(settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA, "Unexpected size of tuple element {}: {}. Expected size: {}", i, const_column_tuple.getColumn(i).size(), expected_size);
    }

    column_tuple.addSize(expected_size);
}

size_t SerializationTuple::getPositionByName(const String & name) const
{
    size_t size = elems.size();
    for (size_t i = 0; i < size; ++i)
        if (elems[i]->getElementName() == name)
            return i;
    return std::numeric_limits<size_t>::max();
}

size_t SerializationTuple::allocatedBytes() const
{
    size_t bytes = sizeof(*this);
    bytes += elems.capacity() * sizeof(ElementSerializationPtr);
    bytes += elem_types.capacity() * sizeof(DataTypePtr);
    return bytes;
}

bool SerializationTuple::supportsPooling() const
{
    return elems_support_pooling;
}

MutableColumnPtr SerializationTuple::createColumnForDeserialization(const IDataType & type) const
{
    const auto & tuple_type = assert_cast<const DataTypeTuple &>(type);
    if (elems.empty())
        return tuple_type.createColumn();

    /// Element serializations are `SerializationNamed` wrappers that forward to the real element serialization, so kinds compose.
    MutableColumns tuple_columns(elems.size());
    for (size_t i = 0; i != elems.size(); ++i)
        tuple_columns[i] = elems[i]->createColumnForDeserialization(*tuple_type.getElement(i));
    return ColumnTuple::create(std::move(tuple_columns));
}

}

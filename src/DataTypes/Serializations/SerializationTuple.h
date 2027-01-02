#pragma once

#include <DataTypes/IDataType_fwd.h>
#include <DataTypes/Serializations/SimpleTextSerialization.h>
#include <DataTypes/Serializations/SerializationNamed.h>

namespace DB
{

class SerializationTuple final : public SimpleTextSerialization
{
public:
    using ElementSerializationPtr = std::shared_ptr<const SerializationNamed>;
    using ElementSerializations = std::vector<ElementSerializationPtr>;

private:
    SerializationTuple(ElementSerializations elems_, DataTypes elem_types_, bool has_explicit_names_);

public:
    static UInt128 getHash(const ElementSerializations & elems_, bool has_explicit_names_);
    static SerializationPtr create(ElementSerializations elems_, DataTypes elem_types_, bool has_explicit_names_);

    /// Whether a resolved subcolumn is really this element, which its name alone cannot tell: a
    /// sibling element can flatten to the same name. `QBit` elements are the same substream.
    static bool isElementSubcolumn(const SubstreamPath & path, const String & element_name);
    size_t allocatedBytes() const override;
    bool supportsPooling() const override;
    /// Whether every element is an empty tuple or a tuple of them, so that a value is serialized as no bytes.
    bool elementsAreEmptyTuples() const { return elems_are_empty_tuples; }

    /// Create each tuple element in the layout its serialization deserializes into (e.g. a sparse element).
    MutableColumnPtr createColumnForDeserialization(const IDataType & type) const override;

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings &, bool whole) const override;
    bool tryDeserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings &, bool whole) const override;
    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const override;
    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    /// Tuples in CSV format will be serialized as separate columns (that is, losing their nesting in the tuple).
    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    /// The whole tuple as one CSV field, regardless of the settings about separate columns.
    void serializeTextCSVAsSingleField(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const;
    void deserializeTextCSVFromSingleField(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;
    bool tryDeserializeTextCSVFromSingleField(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;

    void serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    /** Each sub-column in a tuple is serialized in separate stream.
      */
    void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const override;

    void serializeBinaryBulkStatePrefix(
            const IColumn & column,
            SerializeBinaryBulkSettings & settings,
            SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(
            SerializeBinaryBulkSettings & settings,
            SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkStatePrefix(
            DeserializeBinaryBulkSettings & settings,
            DeserializeBinaryBulkStatePtr & state,
            SubstreamsDeserializeStatesCache * cache) const override;

    void serializeBinaryBulkWithMultipleStreams(
            const IColumn & column,
            size_t offset,
            size_t limit,
            SerializeBinaryBulkSettings & settings,
            SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkWithMultipleStreams(
            IColumn & column,
            size_t limit,
            DeserializeBinaryBulkSettings & settings,
            DeserializeBinaryBulkStatePtr & state,
            SubstreamsCache * cache) const override;

    const ElementSerializations & getElementsSerializations() const { return elems; }

    /// Calls `read_func`, which appends one value to each element of the tuple `column`, and removes what it appended
    /// if it throws or if it did not append to all the elements.
    template <typename ReadFunc>
    static void readElementsSafe(IColumn & column, ReadFunc && read_func)
    {
        const size_t old_size = column.size();
        try
        {
            read_func();
        }
        catch (...)
        {
            restoreElementsAfterFailedRead(column, old_size);
            throw;
        }
        finishElementsRead(column, old_size);
    }

private:
    static void restoreElementsAfterFailedRead(IColumn & column, size_t old_size);
    static void finishElementsRead(IColumn & column, size_t old_size);

    ElementSerializations elems;
    /// Used only for the defaults of missing elements. Not part of the pool key: the key of each element
    /// serialization already determines the default of its type.
    DataTypes elem_types;
    bool has_explicit_names;
    /// Cached result of `supportsPooling` of all elements, see `SerializationArray`.
    bool elems_support_pooling;
    bool elems_are_empty_tuples;

    size_t getPositionByName(const String & name) const;

    template <typename ReturnType = void>
    ReturnType deserializeTextImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const;

    template <typename ReturnType>
    ReturnType deserializeTupleJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, auto && deserialize_element) const;

    template <typename ReturnType>
    ReturnType deserializeTextJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;

    template <typename ReturnType = void>
    ReturnType deserializeTextCSVImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;
};

}

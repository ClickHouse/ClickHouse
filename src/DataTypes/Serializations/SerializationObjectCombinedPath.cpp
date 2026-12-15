#include <Columns/ColumnObject.h>
#include <Common/SipHash.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/Serializations/SerializationObjectCombinedPath.h>
#include <Interpreters/castColumn.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

SerializationObjectCombinedPath::SerializationObjectCombinedPath(
    const SerializationPtr & literal_serialization_,
    const SerializationPtr & sub_object_serialization_,
    const DataTypePtr & dynamic_type_,
    const DataTypePtr & sub_object_type_,
    const DataTypePtr & default_path_type_)
    : literal_serialization(literal_serialization_)
    , sub_object_serialization(sub_object_serialization_)
    , dynamic_type(dynamic_type_)
    , sub_object_type(sub_object_type_)
    , default_path_type(default_path_type_)
{
}

bool SerializationObjectCombinedPath::isCombinedPathSubcolumn(const SubstreamPath & path)
{
    return !path.empty() && path.back().type == Substream::ObjectCombinedPath;
}

UInt128 SerializationObjectCombinedPath::getHash(
    const SerializationPtr & literal_serialization_,
    const SerializationPtr & sub_object_serialization_,
    const DataTypePtr & dynamic_type_,
    const DataTypePtr & sub_object_type_,
    const DataTypePtr & default_path_type_)
{
    SipHash hash;
    hash.update("ObjectCombinedPath");
    hash.update(literal_serialization_->getHash());
    hash.update(sub_object_serialization_->getHash());
    auto dynamic_type_name = dynamic_type_->getName();
    hash.update(dynamic_type_name.size());
    hash.update(dynamic_type_name);
    auto sub_object_type_name = sub_object_type_->getName();
    hash.update(sub_object_type_name.size());
    hash.update(sub_object_type_name);
    auto default_path_type_name = default_path_type_ ? default_path_type_->getName() : "";
    hash.update(default_path_type_name.size());
    hash.update(default_path_type_name);
    return hash.get128();
}

SerializationPtr SerializationObjectCombinedPath::create(
    const SerializationPtr & literal_serialization_,
    const SerializationPtr & sub_object_serialization_,
    const DataTypePtr & dynamic_type_,
    const DataTypePtr & sub_object_type_,
    const DataTypePtr & default_path_type_)
{
    if (!literal_serialization_->supportsPooling() || !sub_object_serialization_->supportsPooling())
        return std::shared_ptr<ISerialization>(new SerializationObjectCombinedPath(literal_serialization_, sub_object_serialization_, dynamic_type_, sub_object_type_, default_path_type_));
    return ISerialization::pooled(
        getHash(literal_serialization_, sub_object_serialization_, dynamic_type_, sub_object_type_, default_path_type_),
        [&] { return new SerializationObjectCombinedPath(literal_serialization_, sub_object_serialization_, dynamic_type_, sub_object_type_, default_path_type_); });
}

size_t SerializationObjectCombinedPath::allocatedBytes() const
{
    return sizeof(*this);
}

bool SerializationObjectCombinedPath::supportsPooling() const
{
    return literal_serialization->supportsPooling() && sub_object_serialization->supportsPooling();
}

struct DeserializeBinaryBulkStateObjectCombinedPath : public ISerialization::DeserializeBinaryBulkState
{
    ISerialization::DeserializeBinaryBulkStatePtr literal_state;
    ISerialization::DeserializeBinaryBulkStatePtr sub_object_state;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateObjectCombinedPath>(*this);
        new_state->literal_state = literal_state ? literal_state->clone(context) : nullptr;
        new_state->sub_object_state = sub_object_state ? sub_object_state->clone(context) : nullptr;
        return new_state;
    }
};

void SerializationObjectCombinedPath::enumerateStreams(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    const auto * deserialize_state = data.deserialize_state
        ? checkAndGetState<DeserializeBinaryBulkStateObjectCombinedPath>(data.deserialize_state)
        : nullptr;

    auto literal_data = SubstreamData(literal_serialization)
                            .withType(default_path_type ? DataTypeObject::getTypeOfRuntimePaths(default_path_type) : data.type)
                            .withColumn(default_path_type ? nullptr : data.column)
                            .withSerializationInfo(data.serialization_info)
                            .withDeserializeState(deserialize_state ? deserialize_state->literal_state : nullptr);
    literal_serialization->enumerateStreams(settings, callback, literal_data);

    auto sub_object_data = SubstreamData(sub_object_serialization)
                               .withType(sub_object_type)
                               .withColumn(nullptr)
                               .withSerializationInfo(data.serialization_info)
                               .withDeserializeState(deserialize_state ? deserialize_state->sub_object_state : nullptr);
    sub_object_serialization->enumerateStreams(settings, callback, sub_object_data);
}

void SerializationObjectCombinedPath::serializeBinaryBulkStatePrefix(const IColumn &, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationObjectCombinedPath");
}

void SerializationObjectCombinedPath::serializeBinaryBulkStateSuffix(SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationObjectCombinedPath");
}

void SerializationObjectCombinedPath::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const
{
    auto combined_state = std::make_shared<DeserializeBinaryBulkStateObjectCombinedPath>();
    literal_serialization->deserializeBinaryBulkStatePrefix(settings, combined_state->literal_state, cache);
    sub_object_serialization->deserializeBinaryBulkStatePrefix(settings, combined_state->sub_object_state, cache);
    state = std::move(combined_state);
}

void SerializationObjectCombinedPath::serializeBinaryBulkWithMultipleStreams(const IColumn &, size_t, size_t, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationObjectCombinedPath");
}

void SerializationObjectCombinedPath::throwNoSerialization()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Text/binary serialization is not implemented for object combined path subcolumn");
}

void SerializationObjectCombinedPath::deserializeBinaryBulkWithMultipleStreams(
    IColumn & result_column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    if (!state)
        return;

    auto * combined_state = checkAndGetState<DeserializeBinaryBulkStateObjectCombinedPath>(state);

    /// Deserialize literal path into a temporary column.
    /// With `DEFAULT PATH TYPE T` the literal is read as `T` (non-Nullable) or `Variant(X)` (Nullable)
    /// and converted to `Dynamic`, with absent values (`default(T)` / NULL) mapped to Dynamic NULL.
    ColumnPtr literal_column;
    if (default_path_type)
    {
        auto literal_type = DataTypeObject::getTypeOfRuntimePaths(default_path_type);
        auto literal_raw_column = literal_type->createColumn();
        literal_serialization->deserializeBinaryBulkWithMultipleStreams(
            *literal_raw_column, limit, settings, combined_state->literal_state, cache);
        ColumnPtr literal_raw_ptr = std::move(literal_raw_column);
        auto casted_literal = castColumn({literal_raw_ptr, literal_type, ""}, dynamic_type);
        const bool is_nullable_default = isNullableOrLowCardinalityNullable(default_path_type);
        const bool trivial_default = is_nullable_default || default_path_type->isDefaultInsertTrivial();
        if (is_nullable_default || (trivial_default && literal_raw_ptr->getNumberOfDefaultRows() == 0))
        {
            literal_column = std::move(casted_literal);
        }
        else
        {
            ColumnPtr default_row = trivial_default ? nullptr : ColumnObject::createSingleDefaultRow(default_path_type);
            auto masked_literal = dynamic_type->createColumn();
            masked_literal->reserve(literal_raw_ptr->size());
            for (size_t i = 0; i != literal_raw_ptr->size(); ++i)
            {
                bool is_default = default_row ? (literal_raw_ptr->compareAt(i, 0, *default_row, 1) == 0) : literal_raw_ptr->isDefaultAt(i);
                if (is_default)
                    masked_literal->insertDefault();
                else
                    masked_literal->insertFrom(*casted_literal, i);
            }
            literal_column = std::move(masked_literal);
        }
    }
    else
    {
        auto mutable_literal_column = dynamic_type->createColumn();
        literal_serialization->deserializeBinaryBulkWithMultipleStreams(
            *mutable_literal_column, limit, settings, combined_state->literal_state, cache);
        literal_column = std::move(mutable_literal_column);
    }

    /// Deserialize sub-object into a temporary column, then keep it as an immutable pointer (we only read it below).
    auto mutable_sub_object_column = sub_object_type->createColumn();
    sub_object_serialization->deserializeBinaryBulkWithMultipleStreams(
        *mutable_sub_object_column, limit, settings, combined_state->sub_object_state, cache);
    ColumnPtr sub_object_column = std::move(mutable_sub_object_column);

    size_t rows = literal_column->size();

    /// If sub-object contains only empty objects, append literal column directly.
    const auto * sub_object_typed_column = assert_cast<const ColumnObject *>(sub_object_column.get());
    if (!sub_object_typed_column->hasNonEmptyRows())
    {
        result_column.insertRangeFrom(*literal_column, 0, rows);
        return;
    }

    /// Cast sub-object to Dynamic.
    auto casted_sub_object = castColumn({sub_object_column, sub_object_type, ""}, dynamic_type);

    /// Merge row-by-row into result: prefer literal, then sub-object, then NULL.
    result_column.reserve(result_column.size() + rows);
    for (size_t i = 0; i < rows; ++i)
    {
        if (!literal_column->isDefaultAt(i))
            result_column.insertFrom(*literal_column, i);
        else if (!sub_object_typed_column->isEmptyAt(i))
            result_column.insertFrom(*casted_sub_object, i);
        else
            result_column.insertDefault();
    }
}

}

#include <AggregateFunctions/SingleValueDataTuple.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Common/Allocator.h>
#include <Common/Arena.h>
#include <Common/assert_cast.h>
#include <Common/memory.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>

#include <bit>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_STRING_SIZE;
}

SingleValueTupleLayout::SingleValueTupleLayout(const DataTypeTuple & type)
    : tuple_type(type.getPtr())
{
    for (const auto & element_type : type.getElements())
        has_strings |= isString(removeNullable(element_type));
    if (has_strings)
    {
        block_size = sizeof(Strings);
        block_alignment = alignof(Strings);
        has_destructor = true;
    }

    /// A tuple with `Variant`, `Dynamic` or `Object` inside has no element of kind `Field` (see `Kind::Generic`).
    const bool can_use_field = canUseFieldForValueData(tuple_type);
    for (const auto & element_type : type.getElements())
    {
        const DataTypePtr nested_type = removeNullable(element_type);
        Element element{
            .kind = Kind::Generic,
            .nullable = false,
            .null_offset = 0,
            .offset = 0,
            .size = 0,
            .type = element_type,
            .serialization = nullptr};
        size_t slot_size = 0;
        /// A `Fixed` value is copied with `memcpy` only, so its slot needs no alignment.
        size_t alignment = 1;
        if (nested_type->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        {
            element.kind = Kind::Fixed;
            element.size = nested_type->getSizeOfValueInMemory();
            slot_size = element.size;
        }
        else if (isString(nested_type))
        {
            element.kind = Kind::String;
            slot_size = sizeof(StringSlot);
            alignment = alignof(StringSlot);
        }
        else if (can_use_field)
        {
            element.kind = Kind::Field;
            slot_size = sizeof(Field);
            alignment = alignof(Field);
        }
        else
        {
            slot_size = sizeof(SingleValueDataGenericWithColumn);
            alignment = alignof(SingleValueDataGenericWithColumn);
        }

        if (element.kind == Kind::Fixed || element.kind == Kind::String)
        {
            element.nullable = element_type->isNullable();
            element.type = nested_type;
            if (element.nullable)
                element.null_offset = block_size++;
        }
        element.serialization = element.type->getDefaultSerialization();
        has_destructor |= element.kind == Kind::Field || element.kind == Kind::Generic;

        element.offset = ::Memory::alignUp(block_size, alignment);
        block_size = element.offset + slot_size;
        block_alignment = std::max(block_alignment, alignment);
        elements.push_back(std::move(element));
    }
}

SingleValueTupleLayout::~SingleValueTupleLayout() = default;

std::unique_ptr<const SingleValueTupleLayout> SingleValueTupleLayout::create(const DataTypePtr & type)
{
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
    if (!tuple_type || tuple_type->getElements().empty())
        return nullptr;
    return std::make_unique<const SingleValueTupleLayout>(*tuple_type);
}

SingleValueDataTuple::~SingleValueDataTuple()
{
    if (!block || !layout->hasDestructor())
        return;
    if (layout->hasStrings() && strings().data)
        Allocator<false>().free(strings().data, strings().capacity);
    for (const auto & element : layout->getElements())
    {
        if (element.kind == Kind::Field)
            field(element).~Field();
        else if (element.kind == Kind::Generic)
            generic(element).~SingleValueDataGenericWithColumn();
    }
}

void SingleValueDataTuple::allocate(Arena * arena)
{
    block = arena->alignedAlloc(layout->getBlockSize(), layout->getBlockAlignment());
    if (layout->hasStrings())
        new (block) Strings{.data = nullptr, .capacity = 0};
    for (const auto & element : layout->getElements())
    {
        if (element.kind == Kind::String)
            new (slot(element)) StringSlot{.offset = 0, .size = 0};
        else if (element.kind == Kind::Field)
            new (slot(element)) Field();
        else if (element.kind == Kind::Generic)
            new (slot(element)) SingleValueDataGenericWithColumn;
    }
}

void SingleValueDataTuple::growStrings(size_t size, size_t keep)
{
    auto & buffer = strings();
    /// jemalloc rounds an allocation up to its size class, so the buffer takes the whole class. It costs no
    /// memory and spares a reallocation for a row that is slightly longer.
    const size_t capacity = ::Memory::getActualAllocationSize(size);
    if (unlikely(capacity > std::numeric_limits<UInt32>::max()))
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "The strings of a tuple are too big ({} bytes)", size);
    /// The new buffer comes first, so a failed allocation leaves the state as it was.
    char * data = static_cast<char *>(Allocator<false>().alloc(capacity));
    if (buffer.data)
    {
        if (keep)
            memcpy(data, buffer.data, keep);
        Allocator<false>().free(buffer.data, buffer.capacity);
    }
    buffer.data = data;
    buffer.capacity = static_cast<UInt32>(capacity);
}

char * SingleValueDataTuple::appendString(const Element & element, size_t size, size_t & strings_size)
{
    if (strings_size + size > strings().capacity)
        growStrings(strings_size + size, strings_size);
    stringSlot(element) = {.offset = static_cast<UInt32>(strings_size), .size = static_cast<UInt32>(size)};
    char * data = strings().data + strings_size;
    strings_size += size;
    return data;
}

void SingleValueDataTuple::setString(const Element & element, std::string_view value, size_t & strings_size)
{
    char * data = appendString(element, value.size(), strings_size);
    if (!value.empty())
        memcpy(data, value.data(), value.size());
}

void SingleValueDataTuple::setElement(
    const Element & element, const IColumn & column, size_t row_num, Arena * arena, size_t & strings_size)
{
    const IColumn * value_column = &column;
    if (element.nullable)
    {
        const auto & nullable_column = assert_cast<const ColumnNullable &>(column);
        const bool is_null = nullable_column.isNullAt(row_num);
        block[element.null_offset] = is_null;
        if (is_null)
            return;
        value_column = &nullable_column.getNestedColumn();
    }

    switch (element.kind)
    {
        case Kind::Fixed:
            memcpy(slot(element), value_column->getDataAt(row_num).data(), element.size);
            break;
        case Kind::String:
            setString(element, assert_cast<const ColumnString &>(*value_column).getDataAt(row_num), strings_size);
            break;
        case Kind::Field:
            value_column->get(row_num, field(element));
            break;
        case Kind::Generic:
            generic(element).set(*value_column, row_num, arena);
            break;
    }
}

void SingleValueDataTuple::set(const IColumn & column, size_t row_num, Arena * arena)
{
    const auto & tuple_column = assert_cast<const ColumnTuple &>(column);
    if (!block)
        allocate(arena);
    const auto & elements = layout->getElements();
    size_t strings_size = 0;
    for (size_t i = 0; i < elements.size(); ++i)
        setElement(elements[i], tuple_column.getColumn(i), row_num, arena, strings_size);
}

void SingleValueDataTuple::setElement(
    const Element & element, const SingleValueDataTuple & source, Arena * arena, size_t & strings_size)
{
    if (element.nullable)
    {
        const bool is_null = source.isNull(element);
        block[element.null_offset] = is_null;
        if (is_null)
            return;
    }

    switch (element.kind)
    {
        case Kind::Fixed:
            memcpy(slot(element), source.slot(element), element.size);
            break;
        case Kind::String:
            setString(element, source.stringValue(element), strings_size);
            break;
        case Kind::Field:
            field(element) = source.field(element);
            break;
        case Kind::Generic:
            generic(element).set(source.generic(element), arena);
            break;
    }
}

void SingleValueDataTuple::set(const SingleValueDataBase & other, Arena * arena)
{
    const auto & source = assert_cast<const SingleValueDataTuple &>(other);
    if (!source.block)
        return;
    if (!block)
        allocate(arena);
    size_t strings_size = 0;
    for (const auto & element : layout->getElements())
        setElement(element, source, arena, strings_size);
}

void SingleValueDataTuple::insertElementInto(const Element & element, IColumn & to) const
{
    IColumn * value_column = &to;
    ColumnNullable * nullable_column = nullptr;
    if (element.nullable)
    {
        nullable_column = &assert_cast<ColumnNullable &>(to);
        if (isNull(element))
        {
            nullable_column->insertDefault();
            return;
        }
        value_column = &nullable_column->getNestedColumn();
    }

    switch (element.kind)
    {
        case Kind::Fixed:
            value_column->insertData(slot(element), element.size);
            break;
        case Kind::String:
        {
            const auto value = stringValue(element);
            value_column->insertData(value.data(), value.size());
            break;
        }
        case Kind::Field:
            value_column->insert(field(element));
            break;
        case Kind::Generic:
            generic(element).insertResultInto(*value_column, element.type);
            break;
    }

    if (nullable_column)
        nullable_column->getNullMapData().push_back(false);
}

void SingleValueDataTuple::insertResultInto(IColumn & to, const DataTypePtr & type) const
{
    if (!block)
    {
        type->insertDefaultInto(to);
        return;
    }
    auto & tuple_column = assert_cast<ColumnTuple &>(to);
    const auto & elements = layout->getElements();
    for (size_t i = 0; i < elements.size(); ++i)
        insertElementInto(elements[i], tuple_column.getColumn(i));
    tuple_column.addSize(1);
}

/// The bytes of `SerializationTuple::serializeBinary`: the binary serialization of every element, which is a
/// null flag and then the nested value for a `Nullable` element. The kinds `Fixed` and `String` give the bytes
/// of both its overloads. The kind `Field` uses the `Field` overload and `Generic` the column overload, as the
/// replaced storage of their tuples does (see `Kind::Generic`).
void SingleValueDataTuple::writeElement(const Element & element, WriteBuffer & buf) const
{
    if (element.nullable)
    {
        writeBinary(isNull(element), buf);
        if (isNull(element))
            return;
    }

    switch (element.kind)
    {
        case Kind::Fixed:
            /// The binary serialization of a fixed-size value is its bytes in little-endian order, and only a
            /// little-endian host comes here (see `write`).
            buf.write(slot(element), element.size);
            break;
        case Kind::String:
        {
            const auto value = stringValue(element);
            /// The replaced storage checks the size on write too (`SerializationString::serializeBinary`), so
            /// every state that is written can be read back.
            SerializationString::checkStringSize(value.size(), getDefaultFormatSettings());
            writeStringBinary(value, buf);
            break;
        }
        case Kind::Field:
            element.serialization->serializeBinary(field(element), buf, getDefaultFormatSettings());
            break;
        case Kind::Generic:
        {
            auto column = element.type->createColumn();
            generic(element).insertResultInto(*column, element.type);
            element.serialization->serializeBinary(*column, 0, buf, getDefaultFormatSettings());
            break;
        }
    }
}

void SingleValueDataTuple::write(WriteBuffer & buf, const ISerialization & serialization) const
{
    /// The bytes are those of the replaced storage: the one of `SingleValueDataGeneric` and
    /// `SingleValueDataGenericWithColumn` that `generateSingleValueFromType` picks for the tuple type. The
    /// elements below give these bytes only on a little-endian host. On a big-endian host the `Field` and the
    /// column overloads of a serialization can differ (`IPv4` is little-endian as a `Field` and native as a
    /// column), so the state goes through the replaced storage itself.
    if constexpr (std::endian::native == std::endian::big)
    {
        const DataTypePtr & type = layout->getTupleType();
        SingleValueDataBaseMemoryBlock replaced{};
        generateSingleValueFromType(type, replaced);
        SCOPE_EXIT(replaced.get().~SingleValueDataBase());
        if (block)
        {
            auto column = type->createColumn();
            insertResultInto(*column, type);
            replaced.get().set(*column, 0, /*arena=*/ nullptr);
        }
        replaced.get().write(buf, serialization);
        return;
    }

    writeBinary(has(), buf);
    if (!block)
        return;
    for (const auto & element : layout->getElements())
        writeElement(element, buf);
}

void SingleValueDataTuple::readElement(const Element & element, ReadBuffer & buf, Arena * arena, size_t & strings_size)
{
    if (element.nullable)
    {
        bool is_null = false;
        readBinary(is_null, buf);
        block[element.null_offset] = is_null;
        if (is_null)
            return;
    }

    switch (element.kind)
    {
        case Kind::Fixed:
            /// Only a little-endian host comes here (see `read`).
            buf.readStrict(slot(element), element.size);
            break;
        case Kind::String:
        {
            UInt64 size = 0;
            readVarUInt(size, buf);
            SerializationString::checkStringSize(size, getDefaultFormatSettings());
            if (buf.available() >= size)
            {
                buf.readStrict(appendString(element, size, strings_size), size);
            }
            else
            {
                /// The state can be truncated, so a value that goes past the buffer does not take its declared
                /// size at once. The staging string grows as the bytes arrive and enforces the memory limit, as in
                /// `readStringBinaryInto`.
                StringWithMemoryTracking staged;
                readStringGrowing(staged, size, buf);
                setString(element, staged, strings_size);
            }
            break;
        }
        case Kind::Field:
            element.serialization->deserializeBinary(field(element), buf, getDefaultFormatSettings());
            break;
        case Kind::Generic:
        {
            auto column = element.type->createColumn();
            element.serialization->deserializeBinary(*column, buf, getDefaultFormatSettings());
            generic(element).set(*column, 0, arena);
            break;
        }
    }
}

void SingleValueDataTuple::read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & type, Arena * arena)
{
    /// A big-endian host reads the bytes of the replaced storage through that storage (see `write`).
    if constexpr (std::endian::native == std::endian::big)
    {
        SingleValueDataBaseMemoryBlock replaced{};
        generateSingleValueFromType(type, replaced);
        SCOPE_EXIT(replaced.get().~SingleValueDataBase());
        replaced.get().read(buf, serialization, type, arena);
        if (replaced.get().has())
        {
            auto column = type->createColumn();
            replaced.get().insertResultInto(*column, type);
            set(*column, 0, arena);
        }
        return;
    }

    bool has_value = false;
    readBinary(has_value, buf);
    if (!has_value)
        return;
    if (!block)
        allocate(arena);
    size_t strings_size = 0;
    for (const auto & element : layout->getElements())
        readElement(element, buf, arena, strings_size);
}

bool SingleValueDataTuple::isEqualTo(const IColumn &, size_t) const
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::isEqualTo must not be called: argMin and argMax never compare their selected value");
}

bool SingleValueDataTuple::isEqualTo(const SingleValueDataBase &) const
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::isEqualTo must not be called: argMin and argMax never compare their selected value");
}

bool SingleValueDataTuple::setIfSmaller(const IColumn &, size_t, Arena *)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::setIfSmaller must not be called: argMin and argMax never compare their selected value");
}

bool SingleValueDataTuple::setIfSmaller(const SingleValueDataBase &, Arena *)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::setIfSmaller must not be called: argMin and argMax never compare their selected value");
}

bool SingleValueDataTuple::setIfGreater(const IColumn &, size_t, Arena *)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::setIfGreater must not be called: argMin and argMax never compare their selected value");
}

bool SingleValueDataTuple::setIfGreater(const SingleValueDataBase &, Arena *)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::setIfGreater must not be called: argMin and argMax never compare their selected value");
}

bool SingleValueDataTuple::wouldSetIfSmaller(const SingleValueDataBase &) const
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::wouldSetIfSmaller must not be called: argMin and argMax never compare their selected value");
}

bool SingleValueDataTuple::wouldSetIfGreater(const SingleValueDataBase &) const
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "SingleValueDataTuple::wouldSetIfGreater must not be called: argMin and argMax never compare their selected value");
}

}

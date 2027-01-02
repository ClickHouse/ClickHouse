#include <AggregateFunctions/SingleValueDataTuple.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Common/Arena.h>
#include <Common/ArenaAllocator.h>
#include <Common/BitHelpers.h>
#include <Common/assert_cast.h>
#include <Common/memory.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/typeid_cast.h>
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
    }

    /// The slot of the last `String` element so far, where the value of the next one starts.
    std::optional<size_t> previous_string_offset;
    for (const auto & element_type : type.getElements())
    {
        const DataTypePtr nested_type = removeNullable(element_type);
        Element element{
            .kind = Kind::Field,
            .nullable = false,
            .null_offset = 0,
            .offset = 0,
            .size = 0,
            .previous_string_offset = std::nullopt,
            .type = element_type,
            .serialization = nullptr};
        size_t slot_size = 0;
        /// A `Fixed` value and the end of a `String` are copied with `memcpy` only, so their slots need no
        /// alignment.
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
            slot_size = sizeof(StringEnd);
        }
        else
        {
            slot_size = sizeof(Field);
            alignment = alignof(Field);
        }

        if (element.kind == Kind::Fixed || element.kind == Kind::String)
        {
            element.nullable = element_type->isNullable();
            element.type = nested_type;
            if (element.nullable)
            {
                element.null_offset = block_size;
                ++block_size;
            }
        }
        element.serialization = element.type->getDefaultSerialization();
        has_destructor |= element.kind == Kind::Field;
        fields_hold_strings |= element.kind == Kind::Field && singleValueTypeHoldsStrings(element.type);

        element.offset = ::Memory::alignUp(block_size, alignment);
        if (element.kind == Kind::String)
        {
            element.previous_string_offset = previous_string_offset;
            previous_string_offset = element.offset;
            last_string_offset = element.offset;
        }
        block_size = element.offset + slot_size;
        block_alignment = std::max(block_alignment, alignment);
        elements.push_back(std::move(element));
    }
}

SingleValueTupleLayout::~SingleValueTupleLayout() = default;

std::unique_ptr<const SingleValueTupleLayout> SingleValueTupleLayout::create(const DataTypePtr & type)
{
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
    if (!tuple_type || tuple_type->getElements().empty() || !canUseFieldForValueData(type))
        return nullptr;
    return std::unique_ptr<const SingleValueTupleLayout>(new SingleValueTupleLayout(*tuple_type));
}

SingleValueDataTuple::~SingleValueDataTuple()
{
    if (!block || !layout->hasDestructor())
        return;
    for (const auto & element : layout->getElements())
        if (element.kind == Kind::Field)
            field(element).~Field();
}

void SingleValueDataTuple::allocate(Arena * arena)
{
    block = arena->alignedAlloc(layout->getBlockSize(), layout->getBlockAlignment());
    if (layout->hasStrings())
        new (block) Strings{.data = nullptr, .capacity = 0};
    for (const auto & element : layout->getElements())
        if (element.kind == Kind::Field)
            new (slot(element)) Field();
}

void SingleValueDataTuple::reserveStrings(size_t size, Arena * arena)
{
    auto & buffer = strings();
    if (size <= buffer.capacity)
        return;
    /// See `Strings` for the sizes.
    const size_t capacity = buffer.capacity ? roundUpToPowerOfTwoOrZero(size) : size;
    buffer.data = arena->alloc(capacity);
    buffer.capacity = capacity;
}

char * SingleValueDataTuple::extendStrings(size_t size, Arena * arena)
{
    auto & buffer = strings();
    buffer.data = static_cast<char *>(ArenaAllocator::realloc(buffer.data, buffer.capacity, buffer.capacity + size, arena));
    char * data = buffer.data + buffer.capacity;
    buffer.capacity += size;
    return data;
}

void SingleValueDataTuple::setString(const Element & element, std::string_view value, size_t & strings_size)
{
    chassert(strings_size + value.size() <= strings().capacity);
    /// A row whose strings are all empty reserves nothing, so the buffer can be null, and `memcpy` must not
    /// take a null pointer even for 0 bytes.
    if (!value.empty())
        memcpy(strings().data + strings_size, value.data(), value.size());
    strings_size += value.size();
    setStringEnd(element, strings_size);
}

size_t SingleValueDataTuple::rowStringsSize(const ColumnTuple & tuple_column, size_t row_num) const
{
    const auto & elements = layout->getElements();
    size_t size = 0;
    for (size_t i = 0; i < elements.size(); ++i)
    {
        if (elements[i].kind != Kind::String)
            continue;
        const IColumn * column = &tuple_column.getColumn(i);
        if (elements[i].nullable)
        {
            const auto & nullable_column = assert_cast<const ColumnNullable &>(*column);
            if (nullable_column.isNullAt(row_num))
                continue;
            column = &nullable_column.getNestedColumn();
        }
        size += assert_cast<const ColumnString &>(*column).getDataAt(row_num).size();
    }
    return size;
}

void SingleValueDataTuple::setElement(const Element & element, const IColumn & column, size_t row_num, size_t & strings_size)
{
    const IColumn * value_column = &column;
    if (element.nullable)
    {
        const auto & nullable_column = assert_cast<const ColumnNullable &>(column);
        const bool is_null = nullable_column.isNullAt(row_num);
        block[element.null_offset] = is_null;
        if (is_null)
        {
            /// A `NULL` ends where it starts (see `StringEnd`).
            if (element.kind == Kind::String)
                setStringEnd(element, strings_size);
            return;
        }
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
    }
}

void SingleValueDataTuple::set(const IColumn & column, size_t row_num, Arena * arena)
{
    const auto & tuple_column = assert_cast<const ColumnTuple &>(column);
    if (!block)
        allocate(arena);
    if (layout->hasStrings())
        reserveStrings(rowStringsSize(tuple_column, row_num), arena);
    const auto & elements = layout->getElements();
    size_t strings_size = 0;
    for (size_t i = 0; i < elements.size(); ++i)
        setElement(elements[i], tuple_column.getColumn(i), row_num, strings_size);
    if (layout->fieldsHoldStrings())
        checkMemoryLimitAfterStoringField();
}

void SingleValueDataTuple::setElement(const Element & element, const SingleValueDataTuple & source, size_t & strings_size)
{
    if (element.nullable)
    {
        const bool is_null = source.isNull(element);
        block[element.null_offset] = is_null;
        if (is_null)
        {
            /// A `NULL` ends where it starts (see `StringEnd`).
            if (element.kind == Kind::String)
                setStringEnd(element, strings_size);
            return;
        }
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
    }
}

void SingleValueDataTuple::set(const SingleValueDataBase & other, Arena * arena)
{
    const auto & source = assert_cast<const SingleValueDataTuple &>(other);
    if (!source.block)
        return;
    if (!block)
        allocate(arena);
    if (layout->hasStrings())
        reserveStrings(source.stringsSize(), arena);
    size_t strings_size = 0;
    for (const auto & element : layout->getElements())
        setElement(element, source, strings_size);
    if (layout->fieldsHoldStrings())
        checkMemoryLimitAfterStoringField();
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
    }

    /// The value went into the nested column directly, so the null map gets its flag here.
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
    /// `ColumnTuple` keeps its own row count for tuples without elements, and the elements went into its
    /// columns directly, so the row is counted here.
    tuple_column.addSize(1);
}

/// The bytes of `SerializationTuple::serializeBinary` for a `Field`: the binary serialization of every
/// element, which is a null flag and then the nested value for a `Nullable` element.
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
            /// Only a little-endian host comes here, where every fixed-size type serializes as the bytes of
            /// the value in memory (see `write`).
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
    }
}

void SingleValueDataTuple::write(WriteBuffer & buf, const ISerialization & serialization) const
{
    /// A `Fixed` element below writes the bytes of its slot, whatever its type. The replaced
    /// `SingleValueDataGeneric` serializes every element by its type, and the byte order differs between
    /// types: little-endian for numbers (`writeBinaryLittleEndian`), the order in memory for `IPv6`
    /// (`writeBinary`). The two agree for every type only on a little-endian host, so a big-endian host
    /// writes the state through a `SingleValueDataGeneric`.
    if constexpr (std::endian::native == std::endian::big)
    {
        SingleValueDataGeneric replaced;
        if (block)
        {
            const DataTypePtr & type = layout->getTupleType();
            auto column = type->createColumn();
            insertResultInto(*column, type);
            replaced.set(*column, 0, /*arena=*/ nullptr);
        }
        replaced.write(buf, serialization);
        return;
    }

    writeBinary(has(), buf);
    if (!block)
        return;
    for (const auto & element : layout->getElements())
        writeElement(element, buf);
}

void SingleValueDataTuple::readElement(const Element & element, ReadBuffer & buf, size_t & strings_size, Arena * arena)
{
    if (element.nullable)
    {
        bool is_null = false;
        readBinary(is_null, buf);
        block[element.null_offset] = is_null;
        if (is_null)
        {
            /// A `NULL` ends where it starts (see `StringEnd`).
            if (element.kind == Kind::String)
                setStringEnd(element, strings_size);
            return;
        }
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
            if (size)
            {
                if (buf.available() >= size)
                {
                    buf.readStrict(extendStrings(size, arena), size);
                }
                else
                {
                    /// The state can be truncated, so a value that goes past the buffer does not take its declared
                    /// size at once. The staging string grows as the bytes arrive and enforces the memory limit, as
                    /// in `readStringBinaryInto`.
                    StringWithMemoryTracking staged;
                    readStringGrowing(staged, size, buf);
                    memcpy(extendStrings(size, arena), staged.data(), size);
                }
            }
            strings_size += size;
            setStringEnd(element, strings_size);
            break;
        }
        case Kind::Field:
            element.serialization->deserializeBinary(field(element), buf, getDefaultFormatSettings());
            break;
    }
}

void SingleValueDataTuple::read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & type, Arena * arena)
{
    /// A big-endian host reads the state through a `SingleValueDataGeneric` (see `write`).
    if constexpr (std::endian::native == std::endian::big)
    {
        SingleValueDataGeneric replaced;
        replaced.read(buf, serialization, type, arena);
        if (replaced.has())
        {
            auto column = type->createColumn();
            replaced.insertResultInto(*column, type);
            set(*column, 0, arena);
        }
        return;
    }

    bool has_value = false;
    readBinary(has_value, buf);
    if (!has_value)
        return;
    /// `deserialize` reads only into a new state, so the strings of the row start at the beginning of an empty
    /// buffer.
    chassert(!block);
    allocate(arena);
    size_t strings_size = 0;
    for (const auto & element : layout->getElements())
        readElement(element, buf, strings_size, arena);
    if (layout->fieldsHoldStrings())
        checkMemoryLimitAfterStoringField();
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

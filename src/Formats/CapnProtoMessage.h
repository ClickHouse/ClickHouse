#pragma once

#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <string_view>

namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// Reading and writing of messages in the Cap'n Proto encoding, see https://capnproto.org/encoding.html
///
/// A message is a sequence of segments, and a segment is an array of 64-bit words. All values are little-endian.
/// An object is either a struct or a list. A struct has a data section, where the values of fixed size are stored,
/// and a pointer section, with one word for every field that refers to another object. The first word of the
/// first segment is a pointer to the root struct.
///
/// The schema defines where a field is in its struct, and this is all that the encoding needs from it.
/// The classes here do not know about schemas, they give access to data fields and pointers by offset.
/// Default values of fields are not supported: a field that is absent from a message is zero or empty.
namespace CapnProto
{

constexpr size_t bytes_per_word = 8;
constexpr size_t bits_per_word = 64;

/// The size of a list element, as it is encoded in a pointer to the list.
enum class ElementSize : UInt8
{
    Void = 0,
    Bit = 1,
    Byte = 2,
    TwoBytes = 3,
    FourBytes = 4,
    EightBytes = 5,
    Pointer = 6,
    /// A list of structs: all the elements have the same size, which is written in a tag word before the first element.
    InlineComposite = 7,
};

/// The size of a struct: of its data section and of its pointer section, both in words.
struct StructSize
{
    UInt16 data_words = 0;
    UInt16 pointers = 0;

    [[nodiscard]] UInt32 total() const { return static_cast<UInt32>(data_words) + pointers; }
};

class MessageReader;
class StructReader;
class ListReader;

/// A pointer in a message that is being read. It refers to a struct, a list, a text or to nothing.
/// The object is validated at the moment it is requested: it must be inside of the message
/// and be of the requested kind. A null pointer gives an empty object.
class PointerReader
{
public:
    PointerReader() = default;

    [[nodiscard]] StructReader getStruct() const;
    /// The elements of the list are at least of the expected size, so they can be read without further checks.
    /// A list of structs is expected as `InlineComposite`, but may be encoded as a list of any other element size
    /// except `Bit`, and vice versa: this is how a list of primitives can be changed to a list of structs in a schema.
    [[nodiscard]] ListReader getList(ElementSize expected_element_size) const;
    /// Without the terminating zero byte.
    [[nodiscard]] std::string_view getText() const;
    [[nodiscard]] std::string_view getData() const;

private:
    friend class MessageReader;
    friend class StructReader;
    friend class ListReader;

    PointerReader(MessageReader * message_, UInt32 segment_, UInt64 word_) : message(message_), segment(segment_), word(word_) {}

    [[nodiscard]] std::string_view getBlob(bool is_text) const;

    /// Null if the pointer is absent from the message.
    MessageReader * message = nullptr;
    UInt32 segment = 0;
    UInt64 word = 0;
};

/// A struct in a message that is being read. The struct in the message may be smaller than the struct in the schema
/// (if it was written with an older version of the schema), the fields outside of it are zero or empty.
class StructReader
{
public:
    /// An empty struct.
    StructReader() = default;

    /// `offset` is in units of the size of the value, for `bool` it is in bits.
    template <typename T>
    [[nodiscard]] T getDataField(UInt32 offset) const
    {
        if constexpr (std::is_same_v<T, bool>)
        {
            if (offset >= data_bits)
                return false;
            return (static_cast<UInt8>(data[offset / 8]) >> (offset % 8)) & 1;
        }
        else
        {
            if ((static_cast<UInt64>(offset) + 1) * sizeof(T) * 8 > data_bits)
                return T{};
            return unalignedLoadLittleEndian<T>(data + static_cast<UInt64>(offset) * sizeof(T));
        }
    }

    [[nodiscard]] PointerReader getPointerField(UInt32 index) const
    {
        if (index >= pointer_count)
            return {};
        return PointerReader(message, segment, pointers_word + index);
    }

private:
    friend class PointerReader;
    friend class ListReader;
    friend class MessageReader;

    StructReader(MessageReader * message_, UInt32 segment_, const char * data_, UInt64 pointers_word_, UInt32 data_bits_, UInt16 pointer_count_)
        : message(message_), segment(segment_), data(data_), pointers_word(pointers_word_), data_bits(data_bits_), pointer_count(pointer_count_)
    {
    }

    MessageReader * message = nullptr;
    UInt32 segment = 0;
    const char * data = nullptr;
    /// The position of the pointer section in the segment.
    UInt64 pointers_word = 0;
    /// The size is in bits, because an element of a list of primitives can be read as a struct with one field.
    UInt32 data_bits = 0;
    UInt16 pointer_count = 0;
};

/// A list in a message that is being read.
class ListReader
{
public:
    /// An empty list.
    ListReader() = default;

    [[nodiscard]] UInt32 size() const { return element_count; }

    /// The type of the value must be the one that corresponds to the element size the list was requested with.
    template <typename T>
    [[nodiscard]] T getDataElement(UInt32 index) const
    {
        chassert(index < element_count);
        if constexpr (std::is_same_v<T, bool>)
        {
            /// The size of the element is not taken into account, like in the reference implementation:
            /// a list of bits cannot be upgraded, and if the elements of the list are larger, its data is read as bits.
            return (static_cast<UInt8>(data[index / 8]) >> (index % 8)) & 1;
        }
        else
        {
            chassert(sizeof(T) * 8 <= step_bits);
            UInt64 bit = static_cast<UInt64>(index) * step_bits;
            return unalignedLoadLittleEndian<T>(data + bit / 8);
        }
    }

    [[nodiscard]] PointerReader getPointerElement(UInt32 index) const
    {
        chassert(index < element_count && struct_pointer_count != 0);
        return PointerReader(message, segment, pointers_word + static_cast<UInt64>(index) * (step_bits / bits_per_word));
    }

    [[nodiscard]] StructReader getStructElement(UInt32 index) const
    {
        chassert(index < element_count);
        UInt64 bit = static_cast<UInt64>(index) * step_bits;
        return StructReader(
            message, segment, data + bit / 8, data_word + (bit + struct_data_bits) / bits_per_word, struct_data_bits, struct_pointer_count);
    }

private:
    friend class PointerReader;

    MessageReader * message = nullptr;
    UInt32 segment = 0;
    const char * data = nullptr;
    /// The position of the first element in the segment.
    UInt64 data_word = 0;
    /// The position of the first pointer of the first element in the segment.
    UInt64 pointers_word = 0;
    UInt32 element_count = 0;
    /// The distance between the elements.
    UInt32 step_bits = 0;
    /// The size of every element, if it is read as a struct.
    UInt32 struct_data_bits = 0;
    UInt16 struct_pointer_count = 0;
};

/// A message that has been read from a stream.
class MessageReader
{
public:
    /// Reads one message: the table of segments and the segments.
    void read(ReadBuffer & in, UInt64 max_message_size);

    /// Skips one message without reading its contents.
    static void skip(ReadBuffer & in);

    StructReader getRoot();

private:
    friend class PointerReader;

    struct Segment
    {
        const char * begin = nullptr;
        UInt64 words = 0;
    };

    /// A pointer after far pointers have been followed: the pointer itself and the place its offset is relative to.
    struct Target
    {
        UInt64 pointer = 0;
        UInt32 segment = 0;
        Int64 word = 0;
        /// Only the pointer itself can be null: a zero pointer that a far pointer refers to is a pointer to an empty struct.
        bool is_null = false;
    };

    /// Reads the table of segments: the sizes of the segments in words. Returns the number of bytes read.
    static size_t readSegmentTable(ReadBuffer & in, VectorWithMemoryTracking<UInt32> & segment_sizes);

    Target follow(UInt32 segment, UInt64 word);
    /// Checks that the object is inside of the segment and returns its address.
    /// A position outside of the segment is replaced by the end of the segment, where only an object of zero size fits.
    const char * getObject(UInt32 segment, Int64 & word, UInt64 size_in_words, const char * kind);
    /// Counts the words that are read. A message can refer to the same object many times and can have lists
    /// of elements that take no space, so a small message can make its reader do a lot of work.
    /// The amount of this work is limited as in the reference implementation.
    void countTraversedWords(UInt64 words);

    PODArray<char> data;
    VectorWithMemoryTracking<Segment> segments;
    UInt64 traversal_limit_in_words = 0;
};

class StructBuilder;
class ListBuilder;
class MessageBuilder;

/// A pointer in a message that is being written. An object is allocated at the end of the message
/// at the moment the pointer is set, and it cannot be resized afterwards.
class PointerBuilder
{
public:
    void setText(std::string_view value) { setBlob(value, true); }
    void setData(std::string_view value) { setBlob(value, false); }

    StructBuilder initStruct(StructSize size);
    /// A list of values or pointers.
    ListBuilder initList(ElementSize element_size, UInt32 element_count);
    ListBuilder initStructList(UInt32 element_count, StructSize element_size);

private:
    friend class StructBuilder;
    friend class ListBuilder;
    friend class MessageBuilder;

    PointerBuilder(MessageBuilder * message_, UInt64 word_) : message(message_), word(word_) {}

    void setBlob(std::string_view value, bool is_text);

    MessageBuilder * message;
    UInt64 word;
};

/// A struct in a message that is being written.
class StructBuilder
{
public:
    /// `offset` is in units of the size of the value, for `bool` it is in bits.
    template <typename T>
    void setDataField(UInt32 offset, T value);

    PointerBuilder getPointerField(UInt32 index)
    {
        chassert(index < size.pointers);
        return PointerBuilder(message, word + size.data_words + index);
    }

private:
    friend class PointerBuilder;
    friend class ListBuilder;
    friend class MessageBuilder;

    StructBuilder(MessageBuilder * message_, UInt64 word_, StructSize size_) : message(message_), word(word_), size(size_) {}

    MessageBuilder * message;
    UInt64 word;
    StructSize size;
};

/// A list in a message that is being written.
class ListBuilder
{
public:
    [[nodiscard]] UInt32 size() const { return element_count; }

    template <typename T>
    void setDataElement(UInt32 index, T value);

    PointerBuilder getPointerElement(UInt32 index)
    {
        chassert(index < element_count && step_bits == bits_per_word);
        return PointerBuilder(message, word + index);
    }

    StructBuilder getStructElement(UInt32 index)
    {
        chassert(index < element_count);
        return StructBuilder(message, word + static_cast<UInt64>(index) * struct_size.total(), struct_size);
    }

private:
    friend class PointerBuilder;

    ListBuilder(MessageBuilder * message_, UInt64 word_, UInt32 element_count_, UInt32 step_bits_, StructSize struct_size_)
        : message(message_), word(word_), element_count(element_count_), step_bits(step_bits_), struct_size(struct_size_)
    {
    }

    MessageBuilder * message;
    UInt64 word;
    UInt32 element_count;
    UInt32 step_bits;
    /// For a list of structs.
    StructSize struct_size;
};

/// A message that is being written. It always has one segment.
class MessageBuilder
{
public:
    /// Starts a new message.
    StructBuilder initRoot(StructSize size);

    /// Writes the table of segments and the segment.
    void write(WriteBuffer & out) const;

private:
    friend class PointerBuilder;
    friend class StructBuilder;
    friend class ListBuilder;

    /// Returns the position of the allocated words, which are filled with zeros.
    UInt64 allocate(UInt64 words);

    char * at(UInt64 word) { return data.data() + word * bytes_per_word; }

    PODArray<char> data;
};

template <typename T>
void StructBuilder::setDataField(UInt32 offset, T value)
{
    char * data = message->at(word);
    if constexpr (std::is_same_v<T, bool>)
    {
        chassert(offset < size.data_words * bits_per_word);
        UInt8 mask = static_cast<UInt8>(1U << (offset % 8));
        UInt8 byte = static_cast<UInt8>(data[offset / 8]);
        data[offset / 8] = static_cast<char>(value ? (byte | mask) : (byte & ~mask));
    }
    else
    {
        chassert((static_cast<UInt64>(offset) + 1) * sizeof(T) <= size.data_words * bytes_per_word);
        unalignedStoreLittleEndian<T>(data + static_cast<UInt64>(offset) * sizeof(T), value);
    }
}

template <typename T>
void ListBuilder::setDataElement(UInt32 index, T value)
{
    chassert(index < element_count);
    char * data = message->at(word);
    if constexpr (std::is_same_v<T, bool>)
    {
        chassert(step_bits == 1);
        UInt8 mask = static_cast<UInt8>(1U << (index % 8));
        UInt8 byte = static_cast<UInt8>(data[index / 8]);
        data[index / 8] = static_cast<char>(value ? (byte | mask) : (byte & ~mask));
    }
    else
    {
        chassert(step_bits == sizeof(T) * 8);
        unalignedStoreLittleEndian<T>(data + static_cast<UInt64>(index) * sizeof(T), value);
    }
}

}

}

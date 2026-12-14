#include <Formats/CapnProtoMessage.h>

#include <Common/Exception.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LIMIT_EXCEEDED;
}

namespace CapnProto
{

namespace
{

/// The two lowest bits of a pointer.
enum class PointerKind : UInt8
{
    Struct = 0,
    List = 1,
    /// A pointer to a pointer in another segment.
    Far = 2,
    /// A capability, which is meaningful only in the RPC protocol.
    Other = 3,
};

/// A message with more segments is most likely corrupted. The limit is the same as in the reference implementation.
constexpr UInt32 max_segments = 512;

/// A message whose traversal takes more words than it has, plus this allowance, is rejected.
/// The allowance is for the elements of lists that take no space in the message,
/// it is equal to the whole traversal limit of the reference implementation.
constexpr UInt64 traversal_allowance_in_words = 8 * 1024 * 1024;

/// An offset in a pointer has 30 bits with a sign, and the number of elements of a list has 29 bits.
constexpr UInt64 max_segment_words = (1ULL << 29) - 1;
constexpr UInt64 max_list_elements = (1ULL << 29) - 1;

PointerKind getKind(UInt64 pointer)
{
    return static_cast<PointerKind>(pointer & 3);
}

/// The offset from the end of the pointer to the object, in words.
Int64 getOffset(UInt64 pointer)
{
    return static_cast<Int32>(static_cast<UInt32>(pointer)) >> 2;
}

StructSize getStructSize(UInt64 pointer)
{
    return {static_cast<UInt16>(pointer >> 32), static_cast<UInt16>(pointer >> 48)};
}

ElementSize getElementSize(UInt64 pointer)
{
    return static_cast<ElementSize>((pointer >> 32) & 7);
}

/// The number of elements of a list. For a list of structs it is the number of words in all the elements.
UInt32 getElementCount(UInt64 pointer)
{
    return static_cast<UInt32>(pointer >> 35);
}

UInt32 getFarSegment(UInt64 pointer)
{
    return static_cast<UInt32>(pointer >> 32);
}

UInt64 getFarWord(UInt64 pointer)
{
    return static_cast<UInt32>(pointer) >> 3;
}

/// If set, a far pointer refers to a pair of words: a far pointer to the object and a pointer that describes it.
bool isDoubleFar(UInt64 pointer)
{
    return (pointer >> 2) & 1;
}

UInt32 getDataBitsPerElement(ElementSize size)
{
    switch (size)
    {
        case ElementSize::Void: return 0;
        case ElementSize::Bit: return 1;
        case ElementSize::Byte: return 8;
        case ElementSize::TwoBytes: return 16;
        case ElementSize::FourBytes: return 32;
        case ElementSize::EightBytes: return 64;
        case ElementSize::Pointer: return 0;
        case ElementSize::InlineComposite: return 0;
    }
}

UInt32 getPointersPerElement(ElementSize size)
{
    return size == ElementSize::Pointer;
}

UInt64 makeStructPointer(UInt64 pointer_word, UInt64 target_word, StructSize size)
{
    Int64 offset = static_cast<Int64>(target_word) - static_cast<Int64>(pointer_word) - 1;
    UInt32 offset_and_kind = static_cast<UInt32>(offset) << 2;
    return offset_and_kind
        | (static_cast<UInt64>(size.data_words) << 32)
        | (static_cast<UInt64>(size.pointers) << 48);
}

UInt64 makeListPointer(UInt64 pointer_word, UInt64 target_word, ElementSize element_size, UInt64 element_count)
{
    Int64 offset = static_cast<Int64>(target_word) - static_cast<Int64>(pointer_word) - 1;
    UInt32 offset_and_kind = (static_cast<UInt32>(offset) << 2) | static_cast<UInt32>(PointerKind::List);
    return offset_and_kind
        | (static_cast<UInt64>(element_size) << 32)
        | (element_count << 35);
}

}


size_t MessageReader::readSegmentTable(ReadBuffer & in, VectorWithMemoryTracking<UInt32> & segment_sizes)
{
    /// The number of segments minus one, as there is at least one segment.
    UInt32 segment_count = 0;
    readBinaryLittleEndian(segment_count, in);
    if (segment_count >= max_segments)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message has too many segments. Most likely, data was corrupted");
    ++segment_count;

    segment_sizes.resize(segment_count);
    for (auto & size : segment_sizes)
        readBinaryLittleEndian(size, in);

    /// The table is padded to a whole number of words.
    size_t table_size = (segment_count / 2 + 1) * bytes_per_word;
    if (segment_count % 2 == 0)
    {
        UInt32 padding = 0;
        readBinaryLittleEndian(padding, in);
    }
    return table_size;
}

void MessageReader::read(ReadBuffer & in, UInt64 max_message_size)
{
    /// The segments of the previous message must not be left if reading fails.
    segments.clear();

    VectorWithMemoryTracking<UInt32> segment_sizes;
    size_t table_size = readSegmentTable(in, segment_sizes);

    UInt64 total_words = 0;
    for (auto size : segment_sizes)
        total_words += size;

    UInt64 message_size = table_size + total_words * bytes_per_word;
    if (message_size > max_message_size)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "CapnProto message size {} exceeds maximum allowed size {}. Most likely, data is corrupted or format mismatch occurred",
            message_size,
            max_message_size);

    /// The exact size, so that the allocation is not larger than the limit of the message size.
    data.resize_exact(total_words * bytes_per_word);
    in.readStrict(data.data(), data.size());

    segments.reserve(segment_sizes.size());
    const char * position = data.data();
    for (auto size : segment_sizes)
    {
        segments.push_back({position, size});
        position += size * bytes_per_word;
    }

    traversal_limit_in_words = total_words + traversal_allowance_in_words;
}

void MessageReader::skip(ReadBuffer & in)
{
    VectorWithMemoryTracking<UInt32> segment_sizes;
    readSegmentTable(in, segment_sizes);

    UInt64 total_words = 0;
    for (auto size : segment_sizes)
        total_words += size;

    in.ignore(total_words * bytes_per_word);
}

StructReader MessageReader::getRoot()
{
    if (segments.empty() || segments[0].words == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message does not contain a root pointer");

    countTraversedWords(1);
    return PointerReader(this, 0, 0).getStruct();
}

MessageReader::Target MessageReader::follow(UInt32 segment, UInt64 word)
{
    UInt64 pointer = unalignedLoadLittleEndian<UInt64>(segments[segment].begin + word * bytes_per_word);
    if (pointer == 0)
        return {.pointer = 0, .segment = segment, .word = 0, .is_null = true};

    if (getKind(pointer) != PointerKind::Far)
        return {.pointer = pointer, .segment = segment, .word = static_cast<Int64>(word) + 1 + getOffset(pointer), .is_null = false};

    /// The object is in another segment. A far pointer refers to a pointer in that segment, which refers to the object.
    UInt32 pad_segment = getFarSegment(pointer);
    if (pad_segment >= segments.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains far pointer to unknown segment");

    Int64 pad_word = static_cast<Int64>(getFarWord(pointer));
    bool double_far = isDoubleFar(pointer);
    const char * pad = getObject(pad_segment, pad_word, double_far ? 2 : 1, "far");
    UInt64 pad_pointer = unalignedLoadLittleEndian<UInt64>(pad);

    /// A far pointer is not followed for the second time: the caller will find that the pointer is of an unexpected kind.
    if (!double_far)
        return {.pointer = pad_pointer, .segment = pad_segment, .word = pad_word + 1 + getOffset(pad_pointer), .is_null = false};

    /// There was no space for the pointer in the segment of the object, so it is in a third segment:
    /// a far pointer to the object and a pointer that describes the object as if it was right after that pointer.
    if (getKind(pad_pointer) != PointerKind::Far)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains double-far pointer whose first word is not a far pointer");

    UInt32 target_segment = getFarSegment(pad_pointer);
    if (target_segment >= segments.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains double-far pointer to unknown segment");

    return {
        .pointer = unalignedLoadLittleEndian<UInt64>(pad + bytes_per_word),
        .segment = target_segment,
        .word = static_cast<Int64>(getFarWord(pad_pointer)),
        .is_null = false};
}

const char * MessageReader::getObject(UInt32 segment, Int64 & word, UInt64 size_in_words, const char * kind)
{
    const auto & target_segment = segments[segment];
    if (word < 0 || static_cast<UInt64>(word) > target_segment.words)
        word = target_segment.words;

    if (size_in_words > target_segment.words - static_cast<UInt64>(word))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains out-of-bounds {} pointer", kind);

    countTraversedWords(size_in_words);
    return target_segment.begin + static_cast<UInt64>(word) * bytes_per_word;
}

void MessageReader::countTraversedWords(UInt64 words)
{
    if (words > traversal_limit_in_words)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Exceeded message traversal limit. Most likely, data was corrupted");
    traversal_limit_in_words -= words;
}


StructReader PointerReader::getStruct() const
{
    if (!message)
        return {};

    auto target = message->follow(segment, word);
    if (target.is_null)
        return {};

    if (getKind(target.pointer) != PointerKind::Struct)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains non-struct pointer where struct pointer was expected");

    auto size = getStructSize(target.pointer);
    const char * data = message->getObject(target.segment, target.word, size.total(), "struct");
    return StructReader(
        message,
        target.segment,
        data,
        static_cast<UInt64>(target.word) + size.data_words,
        static_cast<UInt32>(size.data_words * bits_per_word),
        size.pointers);
}

ListReader PointerReader::getList(ElementSize expected_element_size) const
{
    if (!message)
        return {};

    auto target = message->follow(segment, word);
    if (target.is_null)
        return {};

    if (getKind(target.pointer) != PointerKind::List)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains non-list pointer where list pointer was expected");

    ListReader list;
    list.message = message;
    list.segment = target.segment;

    auto element_size = getElementSize(target.pointer);
    if (element_size == ElementSize::InlineComposite)
    {
        /// A list of structs: a tag word with the number of the elements and their size, then the elements.
        UInt64 word_count = getElementCount(target.pointer);
        const char * tag_position = message->getObject(target.segment, target.word, word_count + 1, "list");
        UInt64 tag = unalignedLoadLittleEndian<UInt64>(tag_position);
        if (getKind(tag) != PointerKind::Struct)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains list of structs whose tag is not a struct pointer");

        /// The number of elements is in the place of the offset, but it has 29 bits like the other sizes of lists.
        UInt64 element_count = (static_cast<UInt32>(tag) >> 2) & max_list_elements;
        auto struct_size = getStructSize(tag);
        if (element_count * struct_size.total() > word_count)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains list of structs whose elements overrun its size");

        /// The elements take no space, so a small message could have a very long list.
        if (struct_size.total() == 0)
            message->countTraversedWords(element_count);

        switch (expected_element_size)
        {
            case ElementSize::Void:
            case ElementSize::InlineComposite:
                break;
            case ElementSize::Bit:
                throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains list of structs where list of bits was expected");
            case ElementSize::Byte:
            case ElementSize::TwoBytes:
            case ElementSize::FourBytes:
            case ElementSize::EightBytes:
                /// The value is the first field of the struct.
                if (struct_size.data_words == 0)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA, "Message contains list of structs without data where list of values was expected");
                break;
            case ElementSize::Pointer:
                /// The pointer is the first pointer of the struct.
                if (struct_size.pointers == 0)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA, "Message contains list of structs without pointers where list of pointers was expected");
                break;
        }

        list.data = tag_position + bytes_per_word;
        list.data_word = static_cast<UInt64>(target.word) + 1;
        list.pointers_word = list.data_word + struct_size.data_words;
        list.element_count = static_cast<UInt32>(element_count);
        list.step_bits = static_cast<UInt32>(struct_size.total() * bits_per_word);
        list.struct_data_bits = static_cast<UInt32>(struct_size.data_words * bits_per_word);
        list.struct_pointer_count = struct_size.pointers;
        return list;
    }

    UInt32 data_bits = getDataBitsPerElement(element_size);
    UInt32 pointer_count = getPointersPerElement(element_size);
    UInt32 step_bits = data_bits + pointer_count * static_cast<UInt32>(bits_per_word);
    UInt64 element_count = getElementCount(target.pointer);
    UInt64 word_count = (element_count * step_bits + bits_per_word - 1) / bits_per_word;
    list.data = message->getObject(target.segment, target.word, word_count, "list");

    /// The elements take no space, so a small message could have a very long list.
    if (element_size == ElementSize::Void)
        message->countTraversedWords(element_count);

    if (element_size == ElementSize::Bit && expected_element_size != ElementSize::Bit)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains list of bits where list of other elements was expected");

    if (getDataBitsPerElement(expected_element_size) > data_bits || getPointersPerElement(expected_element_size) > pointer_count)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains list with incompatible element type");

    list.data_word = static_cast<UInt64>(target.word);
    list.pointers_word = list.data_word;
    list.element_count = static_cast<UInt32>(element_count);
    list.step_bits = step_bits;
    list.struct_data_bits = data_bits;
    list.struct_pointer_count = static_cast<UInt16>(pointer_count);
    return list;
}

std::string_view PointerReader::getText() const
{
    return getBlob(true);
}

std::string_view PointerReader::getData() const
{
    return getBlob(false);
}

std::string_view PointerReader::getBlob(bool is_text) const
{
    if (!message)
        return {};

    auto target = message->follow(segment, word);
    if (target.is_null)
        return {};

    const char * kind = is_text ? "text" : "data";
    if (getKind(target.pointer) != PointerKind::List)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains non-list pointer where {} was expected", kind);

    if (getElementSize(target.pointer) != ElementSize::Byte)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains list pointer of non-bytes where {} was expected", kind);

    UInt64 size = getElementCount(target.pointer);
    const char * data = message->getObject(target.segment, target.word, (size + bytes_per_word - 1) / bytes_per_word, kind);

    if (is_text)
    {
        if (size == 0 || data[size - 1] != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Message contains text that is not terminated by zero byte");
        --size;
    }

    return {data, size};
}


StructBuilder MessageBuilder::initRoot(StructSize size)
{
    data.clear();
    /// The first word is the pointer to the root struct.
    allocate(1);
    return PointerBuilder(this, 0).initStruct(size);
}

void MessageBuilder::write(WriteBuffer & out) const
{
    /// The table of segments: the number of segments minus one and the size of the only segment.
    writeBinaryLittleEndian(static_cast<UInt32>(0), out);
    writeBinaryLittleEndian(static_cast<UInt32>(data.size() / bytes_per_word), out);
    out.write(data.data(), data.size());
}

UInt64 MessageBuilder::allocate(UInt64 words)
{
    UInt64 position = data.size() / bytes_per_word;
    if (words > max_segment_words - position)
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED, "CapnProto message is too large: the limit is {} bytes", max_segment_words * bytes_per_word);

    data.resize_fill(data.size() + words * bytes_per_word);
    return position;
}


StructBuilder PointerBuilder::initStruct(StructSize size)
{
    /// A struct of zero size is not allocated. To be different from a null pointer, the pointer refers to itself.
    UInt64 target = size.total() ? message->allocate(size.total()) : word;
    unalignedStoreLittleEndian<UInt64>(message->at(word), makeStructPointer(word, target, size));
    return StructBuilder(message, target, size);
}

ListBuilder PointerBuilder::initList(ElementSize element_size, UInt32 element_count)
{
    chassert(element_size != ElementSize::InlineComposite);
    if (element_count > max_list_elements)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "CapnProto list is too long: {} elements, the limit is {}", element_count, max_list_elements);

    UInt32 step_bits = getDataBitsPerElement(element_size) + getPointersPerElement(element_size) * static_cast<UInt32>(bits_per_word);
    UInt64 target = message->allocate((static_cast<UInt64>(element_count) * step_bits + bits_per_word - 1) / bits_per_word);
    unalignedStoreLittleEndian<UInt64>(message->at(word), makeListPointer(word, target, element_size, element_count));
    return ListBuilder(message, target, element_count, step_bits, {});
}

ListBuilder PointerBuilder::initStructList(UInt32 element_count, StructSize element_size)
{
    if (element_count > max_list_elements)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "CapnProto list is too long: {} elements, the limit is {}", element_count, max_list_elements);

    /// The elements are preceded by a tag word with their number and size.
    UInt64 word_count = static_cast<UInt64>(element_count) * element_size.total();
    UInt64 target = message->allocate(word_count + 1);
    unalignedStoreLittleEndian<UInt64>(message->at(target), makeStructPointer(0, static_cast<UInt64>(element_count) + 1, element_size));
    unalignedStoreLittleEndian<UInt64>(message->at(word), makeListPointer(word, target, ElementSize::InlineComposite, word_count));
    return ListBuilder(message, target + 1, element_count, static_cast<UInt32>(element_size.total() * bits_per_word), element_size);
}

void PointerBuilder::setBlob(std::string_view value, bool is_text)
{
    /// A text is terminated by zero byte, which is counted in its size.
    UInt64 size = value.size() + is_text;
    if (size > max_list_elements)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "CapnProto value is too long: {} bytes, the limit is {}", size, max_list_elements);

    UInt64 target = message->allocate((size + bytes_per_word - 1) / bytes_per_word);
    if (!value.empty())
        memcpy(message->at(target), value.data(), value.size());
    unalignedStoreLittleEndian<UInt64>(message->at(word), makeListPointer(word, target, ElementSize::Byte, size));
}

}

}

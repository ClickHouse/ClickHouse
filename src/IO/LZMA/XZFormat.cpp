#include <IO/LZMA/XZFormat.h>

#include <IO/LZMA/Filters.h>
#include <IO/LZMA/LZMACommon.h>

#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>


namespace DB::LZMA
{

namespace
{

constexpr UInt8 HEADER_MAGIC[6] = {0xFD, '7', 'z', 'X', 'Z', 0x00};
constexpr UInt8 FOOTER_MAGIC[2] = {'Y', 'Z'};
constexpr size_t STREAM_FLAGS_SIZE = 2;

bool decodeStreamFlags(StreamFlags & flags, const UInt8 * in)
{
    /// The first byte and the highest bits of the second one are reserved.
    if (in[0] != 0x00 || (in[1] & 0xF0))
        return false;
    flags.check = in[1] & 0x0F;
    return true;
}

void encodeStreamFlags(const StreamFlags & flags, UInt8 * out)
{
    out[0] = 0x00;
    out[1] = flags.check;
}

}


const char * toString(Status status)
{
    switch (status)
    {
        case Status::Ok: return "no error";
        case Status::StreamEnd: return "end of stream";
        case Status::MemoryLimitError: return "memory usage limit was reached";
        case Status::FormatError: return "file format not recognized";
        case Status::OptionsError: return "invalid or unsupported options";
        case Status::DataError: return "data is corrupt";
        case Status::BufferError: return "no progress is possible (truncated input or no output space)";
        case Status::ProgramError: return "programming error";
    }
    return "unknown error";
}


Status decodeVLI(UInt64 & value, size_t & vli_pos, const UInt8 *& in, const UInt8 * in_end)
{
    if (vli_pos == 0)
        value = 0;

    while (in != in_end)
    {
        const UInt8 byte = *in;
        ++in;

        value += static_cast<UInt64>(byte & 0x7F) << (vli_pos * 7);
        ++vli_pos;

        if ((byte & 0x80) == 0)
        {
            /// The encoding has to be the shortest one.
            if (byte == 0x00 && vli_pos > 1)
                return Status::DataError;
            return Status::StreamEnd;
        }

        if (vli_pos == VLI_BYTES_MAX)
            return Status::DataError;
    }

    return Status::Ok;
}

bool decodeVLI(UInt64 & value, const UInt8 *& in, const UInt8 * in_end)
{
    size_t vli_pos = 0;
    return decodeVLI(value, vli_pos, in, in_end) == Status::StreamEnd;
}

size_t sizeOfVLI(UInt64 value)
{
    size_t size = 1;
    while (value >= 0x80)
    {
        value >>= 7;
        ++size;
    }
    return size;
}

size_t encodeVLI(UInt64 value, UInt8 * out)
{
    size_t size = 0;
    while (value >= 0x80)
    {
        out[size] = static_cast<UInt8>(value) | 0x80;
        value >>= 7;
        ++size;
    }
    out[size] = static_cast<UInt8>(value);
    return size + 1;
}


Status decodeStreamHeader(StreamFlags & flags, const UInt8 * in)
{
    if (memcmp(in, HEADER_MAGIC, sizeof(HEADER_MAGIC)) != 0)
        return Status::FormatError;

    if (crc32(in + sizeof(HEADER_MAGIC), STREAM_FLAGS_SIZE) != unalignedLoadLittleEndian<UInt32>(in + sizeof(HEADER_MAGIC) + STREAM_FLAGS_SIZE))
        return Status::DataError;

    if (!decodeStreamFlags(flags, in + sizeof(HEADER_MAGIC)))
        return Status::OptionsError;

    flags.backward_size = UNKNOWN_SIZE;
    return Status::Ok;
}

Status decodeStreamFooter(StreamFlags & flags, const UInt8 * in)
{
    if (memcmp(in + sizeof(UInt32) * 2 + STREAM_FLAGS_SIZE, FOOTER_MAGIC, sizeof(FOOTER_MAGIC)) != 0)
        return Status::FormatError;

    if (crc32(in + sizeof(UInt32), sizeof(UInt32) + STREAM_FLAGS_SIZE) != unalignedLoadLittleEndian<UInt32>(in))
        return Status::DataError;

    if (!decodeStreamFlags(flags, in + sizeof(UInt32) * 2))
        return Status::OptionsError;

    flags.backward_size = (static_cast<UInt64>(unalignedLoadLittleEndian<UInt32>(in + sizeof(UInt32))) + 1) * 4;
    return Status::Ok;
}

void encodeStreamHeader(const StreamFlags & flags, UInt8 * out)
{
    memcpy(out, HEADER_MAGIC, sizeof(HEADER_MAGIC));
    encodeStreamFlags(flags, out + sizeof(HEADER_MAGIC));
    unalignedStoreLittleEndian<UInt32>(out + sizeof(HEADER_MAGIC) + STREAM_FLAGS_SIZE, crc32(out + sizeof(HEADER_MAGIC), STREAM_FLAGS_SIZE));
}

void encodeStreamFooter(const StreamFlags & flags, UInt8 * out)
{
    unalignedStoreLittleEndian<UInt32>(out + 4, static_cast<UInt32>(flags.backward_size / 4 - 1));
    encodeStreamFlags(flags, out + 8);
    unalignedStoreLittleEndian<UInt32>(out, crc32(out + 4, 4 + STREAM_FLAGS_SIZE));
    memcpy(out + 10, FOOTER_MAGIC, sizeof(FOOTER_MAGIC));
}


ssize_t encodeFilterProperties(const Filter & filter, UInt8 * out)
{
    switch (filter.id)
    {
        case FilterID::LZMA1:
        case FilterID::LZMA1Ext:
        {
            if (!isLcLpPbValid(filter.lzma.lc, filter.lzma.lp, filter.lzma.pb))
                return -1;
            out[0] = static_cast<UInt8>((filter.lzma.pb * 5 + filter.lzma.lp) * 9 + filter.lzma.lc);
            unalignedStoreLittleEndian<UInt32>(out + 1, filter.lzma.dict_size);
            return 5;
        }
        case FilterID::LZMA2:
        {
            /// The dictionary size is rounded up to 2^n or 2^n + 2^(n-1) and stored as one byte.
            UInt32 d = std::max(filter.lzma.dict_size, DICT_SIZE_MIN);
            --d;
            d |= d >> 2;
            d |= d >> 3;
            d |= d >> 4;
            d |= d >> 8;
            d |= d >> 16;
            if (d == 0xFFFFFFFF)
            {
                out[0] = 40;
            }
            else
            {
                ++d;
                UInt32 log = static_cast<UInt32>(std::bit_width(d)) - 1;
                out[0] = static_cast<UInt8>(2 * log + ((d >> (log - 1)) & 1) - 24);
            }
            return 1;
        }
        case FilterID::Delta:
            if (filter.delta_distance < 1 || filter.delta_distance > 256)
                return -1;
            out[0] = static_cast<UInt8>(filter.delta_distance - 1);
            return 1;
        case FilterID::X86:
        case FilterID::PowerPC:
        case FilterID::IA64:
        case FilterID::ARM:
        case FilterID::ARMThumb:
        case FilterID::SPARC:
        case FilterID::ARM64:
        case FilterID::RISCV:
            /// The default start offset is not stored.
            if (filter.start_offset == 0)
                return 0;
            unalignedStoreLittleEndian<UInt32>(out, filter.start_offset);
            return 4;
    }
    return -1;
}

bool decodeFilterProperties(Filter & filter, const UInt8 * props, size_t props_size)
{
    switch (filter.id)
    {
        case FilterID::LZMA1:
        case FilterID::LZMA1Ext:
            if (props_size != 5)
                return false;
            if (!decodeLcLpPb(props[0], filter.lzma.lc, filter.lzma.lp, filter.lzma.pb))
                return false;
            filter.lzma.dict_size = unalignedLoadLittleEndian<UInt32>(props + 1);
            return true;
        case FilterID::LZMA2:
            if (props_size != 1 || props[0] > 40)
                return false;
            if (props[0] == 40)
            {
                filter.lzma.dict_size = 0xFFFFFFFF;
            }
            else
            {
                filter.lzma.dict_size = 2 | (props[0] & 1U);
                filter.lzma.dict_size <<= props[0] / 2U + 11;
            }
            return true;
        case FilterID::Delta:
            if (props_size != 1)
                return false;
            filter.delta_distance = props[0] + 1U;
            return true;
        case FilterID::X86:
        case FilterID::PowerPC:
        case FilterID::IA64:
        case FilterID::ARM:
        case FilterID::ARMThumb:
        case FilterID::SPARC:
        case FilterID::ARM64:
        case FilterID::RISCV:
            if (props_size == 0)
            {
                filter.start_offset = 0;
                return true;
            }
            if (props_size != 4)
                return false;
            filter.start_offset = unalignedLoadLittleEndian<UInt32>(props);
            return true;
    }
    return false;
}

bool FilterChain::isValid() const
{
    if (size == 0 || size > FILTERS_MAX)
        return false;

    for (size_t i = 0; i < size; ++i)
    {
        const Filter & filter = filters[i];
        const bool is_last = i + 1 == size;
        const bool is_lzma = filter.id == FilterID::LZMA1 || filter.id == FilterID::LZMA1Ext || filter.id == FilterID::LZMA2;

        if (is_lzma != is_last)
            return false;

        if (is_lzma)
        {
            if (!isLcLpPbValid(filter.lzma.lc, filter.lzma.lp, filter.lzma.pb))
                return false;
        }
        else if (!InPlaceFilter::isInPlaceFilter(filter.id))
        {
            return false;
        }
    }
    return true;
}


UInt64 blockUnpaddedSize(const BlockHeader & header, UInt8 check)
{
    if (header.header_size < BLOCK_HEADER_SIZE_MIN || header.header_size > BLOCK_HEADER_SIZE_MAX || (header.header_size & 3)
        || (header.compressed_size != UNKNOWN_SIZE && header.compressed_size > VLI_MAX) || header.compressed_size == 0
        || check > Check::MAX_ID)
        return 0;

    if (header.compressed_size == UNKNOWN_SIZE)
        return UNKNOWN_SIZE;

    const UInt64 unpadded_size = header.compressed_size + header.header_size + Check::size(check);
    if (unpadded_size > UNPADDED_SIZE_MAX)
        return 0;

    return unpadded_size;
}

Status decodeBlockHeader(BlockHeader & header, UInt8 check, const UInt8 * in)
{
    /// The size of the header without the CRC32.
    const size_t in_size = header.header_size - 4;
    const UInt8 * const in_end = in + in_size;

    if (crc32(in, in_size) != unalignedLoadLittleEndian<UInt32>(in_end))
        return Status::DataError;

    /// Reserved bits.
    if (in[1] & 0x3C)
        return Status::OptionsError;

    const UInt8 * pos = in + 2;

    if (in[1] & 0x40)
    {
        if (!decodeVLI(header.compressed_size, pos, in_end))
            return Status::DataError;
        /// Validates the compressed size: the block has to fit in the maximum size of a stream.
        if (blockUnpaddedSize(header, check) == 0)
            return Status::DataError;
    }
    else
    {
        header.compressed_size = UNKNOWN_SIZE;
    }

    if (in[1] & 0x80)
    {
        if (!decodeVLI(header.uncompressed_size, pos, in_end))
            return Status::DataError;
    }
    else
    {
        header.uncompressed_size = UNKNOWN_SIZE;
    }

    const size_t filter_count = (in[1] & 3U) + 1;
    header.filters.size = 0;
    for (size_t i = 0; i < filter_count; ++i)
    {
        UInt64 id = 0;
        if (!decodeVLI(id, pos, in_end))
            return Status::DataError;
        if (id >= FILTER_RESERVED_START)
            return Status::DataError;

        UInt64 props_size = 0;
        if (!decodeVLI(props_size, pos, in_end))
            return Status::DataError;
        if (static_cast<UInt64>(in_end - pos) < props_size)
            return Status::DataError;

        Filter filter;
        filter.id = static_cast<FilterID>(id);
        if (filter.id != FilterID::LZMA2 && !InPlaceFilter::isInPlaceFilter(filter.id))
            return Status::OptionsError;
        if (!decodeFilterProperties(filter, pos, props_size))
            return Status::OptionsError;
        pos += props_size;

        header.filters.add(filter);
    }

    /// The padding.
    while (pos != in_end)
    {
        if (*pos != 0x00)
            return Status::OptionsError;
        ++pos;
    }

    return Status::Ok;
}

bool encodeBlockHeader(BlockHeader & header, UInt8 * out)
{
    if (header.filters.size == 0 || header.filters.size > FILTERS_MAX)
        return false;

    size_t pos = 2;
    out[1] = static_cast<UInt8>(header.filters.size - 1);

    if (header.compressed_size != UNKNOWN_SIZE)
    {
        if (header.compressed_size == 0 || header.compressed_size > VLI_MAX)
            return false;
        out[1] |= 0x40;
        pos += encodeVLI(header.compressed_size, out + pos);
    }

    if (header.uncompressed_size != UNKNOWN_SIZE)
    {
        if (header.uncompressed_size > VLI_MAX)
            return false;
        out[1] |= 0x80;
        pos += encodeVLI(header.uncompressed_size, out + pos);
    }

    for (size_t i = 0; i < header.filters.size; ++i)
    {
        const Filter & filter = header.filters.filters[i];
        if (static_cast<UInt64>(filter.id) >= FILTER_RESERVED_START)
            return false;

        UInt8 props[8];
        ssize_t props_size = encodeFilterProperties(filter, props);
        if (props_size < 0)
            return false;

        pos += encodeVLI(static_cast<UInt64>(filter.id), out + pos);
        pos += encodeVLI(static_cast<UInt64>(props_size), out + pos);
        memcpy(out + pos, props, static_cast<size_t>(props_size));
        pos += static_cast<size_t>(props_size);
    }

    /// The padding and the CRC32.
    const size_t header_size = (pos + 4 + 3) & ~static_cast<size_t>(3);
    memset(out + pos, 0, header_size - 4 - pos);
    out[0] = static_cast<UInt8>(header_size / 4 - 1);
    unalignedStoreLittleEndian<UInt32>(out + header_size - 4, crc32(out, header_size - 4));
    header.header_size = static_cast<UInt32>(header_size);
    return true;
}


void IndexHash::Info::append(UInt64 unpadded_size_, UInt64 uncompressed_size_)
{
    blocks_size += roundUpTo4(unpadded_size_);
    uncompressed_size += uncompressed_size_;
    index_list_size += sizeOfVLI(unpadded_size_) + sizeOfVLI(uncompressed_size_);
    ++count;

    UInt8 sizes[16];
    unalignedStoreLittleEndian<UInt64>(sizes, unpadded_size_);
    unalignedStoreLittleEndian<UInt64>(sizes + 8, uncompressed_size_);
    hash.update(sizes, sizeof(sizes));
}

void IndexHash::reset()
{
    *this = IndexHash();
}

Status IndexHash::append(UInt64 unpadded_size_, UInt64 uncompressed_size_)
{
    if (sequence != Sequence::Block || unpadded_size_ < UNPADDED_SIZE_MIN || unpadded_size_ > UNPADDED_SIZE_MAX || uncompressed_size_ > VLI_MAX)
        return Status::ProgramError;

    blocks.append(unpadded_size_, uncompressed_size_);

    /// The whole stream with the index has to be representable.
    if (blocks.blocks_size > VLI_MAX || blocks.uncompressed_size > VLI_MAX
        || indexSize(blocks.count, blocks.index_list_size) > BACKWARD_SIZE_MAX
        || 2 * STREAM_HEADER_SIZE + blocks.blocks_size + indexSize(blocks.count, blocks.index_list_size) > VLI_MAX)
        return Status::DataError;

    return Status::Ok;
}

Status IndexHash::decode(const UInt8 *& in, const UInt8 * in_end)
{
    /// The CRC32 covers everything before it, and it is calculated piece by piece.
    const UInt8 * const in_start = in;
    Status status = Status::Ok;

    auto update_crc = [&]
    {
        if (in != in_start)
            crc32_value = crc32(in_start, static_cast<size_t>(in - in_start), crc32_value);
    };

    while (in != in_end)
    {
        switch (sequence)
        {
            case Sequence::Block:
                if (*in != INDEX_INDICATOR)
                    return Status::DataError;
                ++in;
                sequence = Sequence::Count;
                break;

            case Sequence::Count:
                status = decodeVLI(remaining, pos, in, in_end);
                if (status != Status::StreamEnd)
                {
                    update_crc();
                    return status;
                }
                /// The number of the records has to match the number of the blocks.
                if (remaining != blocks.count)
                    return Status::DataError;
                pos = 0;
                sequence = remaining == 0 ? Sequence::PaddingInit : Sequence::Unpadded;
                break;

            case Sequence::Unpadded:
            case Sequence::Uncompressed:
            {
                UInt64 & value = sequence == Sequence::Unpadded ? unpadded_size : uncompressed_size;
                status = decodeVLI(value, pos, in, in_end);
                if (status != Status::StreamEnd)
                {
                    update_crc();
                    return status;
                }
                pos = 0;

                if (sequence == Sequence::Unpadded)
                {
                    if (unpadded_size < UNPADDED_SIZE_MIN || unpadded_size > UNPADDED_SIZE_MAX)
                        return Status::DataError;
                    sequence = Sequence::Uncompressed;
                }
                else
                {
                    records.append(unpadded_size, uncompressed_size);

                    /// The records cannot describe more data than there was in the blocks.
                    if (blocks.blocks_size < records.blocks_size || blocks.uncompressed_size < records.uncompressed_size
                        || blocks.index_list_size < records.index_list_size)
                        return Status::DataError;

                    --remaining;
                    sequence = remaining == 0 ? Sequence::PaddingInit : Sequence::Unpadded;
                }
                break;
            }

            case Sequence::PaddingInit:
                pos = (4 - indexSizeUnpadded(records.count, records.index_list_size)) & 3;
                sequence = Sequence::Padding;
                [[fallthrough]];

            case Sequence::Padding:
            {
                if (pos > 0)
                {
                    --pos;
                    if (*in != 0x00)
                        return Status::DataError;
                    ++in;
                    break;
                }

                if (blocks.blocks_size != records.blocks_size || blocks.uncompressed_size != records.uncompressed_size
                    || blocks.index_list_size != records.index_list_size)
                    return Status::DataError;

                UInt8 blocks_digest[SHA256::DIGEST_SIZE];
                UInt8 records_digest[SHA256::DIGEST_SIZE];
                blocks.hash.finish(blocks_digest);
                records.hash.finish(records_digest);
                if (memcmp(blocks_digest, records_digest, sizeof(blocks_digest)) != 0)
                    return Status::DataError;

                update_crc();
                sequence = Sequence::CRC32;
                /// The position is zero here: now it is the number of the checked bytes of the CRC32.
                [[fallthrough]];
            }

            case Sequence::CRC32:
                do
                {
                    if (in == in_end)
                        return Status::Ok;
                    if (((crc32_value >> (pos * 8)) & 0xFF) != *in)
                        return Status::DataError;
                    ++in;
                    ++pos;
                } while (pos < 4);
                return Status::StreamEnd;
        }
    }

    update_crc();
    return Status::Ok;
}


bool getStreamUncompressedSize(const UInt8 * data, size_t size, UInt64 & uncompressed_size)
{
    if (size < 2 * STREAM_HEADER_SIZE)
        return false;

    /// The footer tells the size of the index, which is located right before it.
    const UInt8 * const footer = data + size - STREAM_HEADER_SIZE;
    StreamFlags flags;
    if (decodeStreamFooter(flags, footer) != Status::Ok)
        return false;

    if (flags.backward_size < BACKWARD_SIZE_MIN || flags.backward_size > size - 2 * STREAM_HEADER_SIZE)
        return false;

    const size_t index_size = static_cast<size_t>(flags.backward_size);
    const UInt8 * pos = footer - index_size;
    const UInt8 * const index_end = footer - sizeof(UInt32);

    if (crc32(pos, index_size - sizeof(UInt32)) != unalignedLoadLittleEndian<UInt32>(index_end))
        return false;

    if (*pos != INDEX_INDICATOR)
        return false;
    ++pos;

    UInt64 count = 0;
    if (!decodeVLI(count, pos, index_end))
        return false;

    UInt64 total = 0;
    for (UInt64 i = 0; i < count; ++i)
    {
        UInt64 unpadded_size = 0;
        UInt64 block_uncompressed_size = 0;
        if (!decodeVLI(unpadded_size, pos, index_end) || !decodeVLI(block_uncompressed_size, pos, index_end))
            return false;
        if (unpadded_size < UNPADDED_SIZE_MIN || unpadded_size > UNPADDED_SIZE_MAX)
            return false;

        total += block_uncompressed_size;
        if (total > VLI_MAX)
            return false;
    }

    /// The padding, up to three zero bytes.
    if (index_end - pos > 3)
        return false;
    while (pos != index_end)
    {
        if (*pos != 0x00)
            return false;
        ++pos;
    }

    uncompressed_size = total;
    return true;
}

}

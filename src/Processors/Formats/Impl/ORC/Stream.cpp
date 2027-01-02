#include <Processors/Formats/Impl/ORC/Stream.h>

#include <Common/Exception.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}
}

namespace DB::ORC
{

UInt64 PositionProvider::next()
{
    if (index >= positions.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not enough positions in a row index entry of ORC file");
    const UInt64 position = positions[index];
    ++index;
    return position;
}


InputByteStream::InputByteStream(std::string_view data_, CompressionKind compression_, size_t block_size_, std::string name_)
    : data(data_), length(data_.size()), compression(compression_), block_size(block_size_), name(std::move(name_))
{
}

InputByteStream::InputByteStream(RangeLoader loader_, UInt64 length_, CompressionKind compression_, size_t block_size_, std::string name_)
    : length(length_), loader(std::move(loader_)), compression(compression_), block_size(block_size_), name(std::move(name_))
{
}

std::string_view InputByteStream::getRange(UInt64 offset, UInt64 size)
{
    if (!loader)
        return data.substr(offset, size);

    if (offset < window_offset || offset + size > window_offset + data.size())
    {
        UInt64 load_size = std::min<UInt64>(length - offset, std::max<UInt64>(size, LAZY_READ_SIZE));
        auto range = loader(offset, load_size);
        if (range.data.size() != load_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Loaded {} bytes instead of {} from ORC stream {}", range.data.size(), load_size, name);
        window_holder = std::move(range.holder);
        data = range.data;
        window_offset = offset;
    }
    return data.substr(offset - window_offset, size);
}

InputByteStream::ChunkHeader InputByteStream::readChunkHeader(UInt64 offset)
{
    if (length - offset < COMPRESSION_HEADER_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Truncated compression chunk header in ORC stream {}", name);

    const UInt8 * header = reinterpret_cast<const UInt8 *>(getRange(offset, COMPRESSION_HEADER_SIZE).data());
    UInt32 header_value = header[0] | (header[1] << 8) | (header[2] << 16);
    ChunkHeader chunk{.offset = offset + COMPRESSION_HEADER_SIZE, .length = header_value >> 1, .is_original = (header_value & 1) != 0};

    if (chunk.length > length - chunk.offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Compression chunk of size {} at offset {} goes beyond the end of ORC stream {} of size {}",
            chunk.length, offset, name, length);
    return chunk;
}

size_t InputByteStream::getChunkCapacity(const char * chunk, size_t chunk_length) const
{
    /// The chunk length is at most 8 MiB, so the bound does not overflow.
    return std::min(block_size, maxDecompressedSize(compression, chunk, chunk_length));
}

bool InputByteStream::nextChunk()
{
    while (next_chunk_offset < length)
    {
        if (compression == CompressionKind::NONE)
        {
            UInt64 size = length - next_chunk_offset;
            if (loader)
                size = std::min<UInt64>(size, LAZY_READ_SIZE);
            pos = getRange(next_chunk_offset, size).data();
            end = pos + size;
            next_chunk_offset += size;
            return true;
        }

        ChunkHeader header = readChunkHeader(next_chunk_offset);
        next_chunk_offset = header.offset + header.length;
        const char * chunk = getRange(header.offset, header.length).data();

        if (header.is_original)
        {
            pos = chunk;
            end = chunk + header.length;
        }
        else
        {
            size_t capacity = getChunkCapacity(chunk, header.length);
            if (decompressed.size() < capacity)
                decompressed.resize(capacity);
            size_t size = decompressChunk(compression, chunk, header.length, decompressed.data(), capacity);
            pos = decompressed.data();
            end = decompressed.data() + size;
        }

        if (pos != end)
            return true;
    }

    pos = end = nullptr;
    return false;
}

UInt64 InputByteStream::getDecompressedSizeBound(UInt64 limit)
{
    if (compression == CompressionKind::NONE)
        return std::min(length, limit);

    UInt64 bound = 0;
    for (UInt64 offset = 0; offset < length && bound < limit;)
    {
        ChunkHeader header = readChunkHeader(offset);
        const char * chunk = getRange(header.offset, header.length).data();
        bound += header.is_original ? header.length : getChunkCapacity(chunk, header.length);
        offset = header.offset + header.length;
    }
    return std::min(bound, limit);
}

void InputByteStream::readBytes(char * to, size_t n)
{
    while (n)
    {
        if (pos == end && !nextChunk())
            throwUnexpectedEnd();
        size_t count = std::min(n, static_cast<size_t>(end - pos));
        memcpy(to, pos, count);
        pos += count;
        to += count;
        n -= count;
    }
}

void InputByteStream::skipBytes(size_t n)
{
    while (n)
    {
        if (pos == end && !nextChunk())
            throwUnexpectedEnd();
        size_t count = std::min(n, static_cast<size_t>(end - pos));
        pos += count;
        n -= count;
    }
}

void InputByteStream::seek(PositionProvider & positions)
{
    if (compression == CompressionKind::NONE)
    {
        UInt64 offset = positions.next();
        if (offset > length)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Seek position {} is beyond the end of ORC stream {} of size {}", offset, name, length);
        next_chunk_offset = offset;
        pos = end = nullptr;
        nextChunk();
        return;
    }

    UInt64 chunk_offset = positions.next();
    UInt64 uncompressed_offset = positions.next();
    if (chunk_offset > length)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Seek position {} is beyond the end of ORC stream {} of size {}", chunk_offset, name, length);

    next_chunk_offset = chunk_offset;
    pos = end = nullptr;
    if (!nextChunk())
    {
        if (uncompressed_offset != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Seek position {} is beyond the end of ORC stream {}", uncompressed_offset, name);
        return;
    }

    if (uncompressed_offset > static_cast<size_t>(end - pos))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Seek position {} is beyond the end of the compression chunk of size {} in ORC stream {}",
            uncompressed_offset, end - pos, name);
    pos += uncompressed_offset;
}

void InputByteStream::throwUnexpectedEnd() const
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of ORC stream {}", name);
}


OutputByteStream::OutputByteStream(Compressor * compressor_, size_t block_size_)
    : compressor(compressor_), block_size(block_size_)
{
    buffer.reserve(std::min<size_t>(block_size, 64 * 1024));
}

void OutputByteStream::write(const char * data, size_t size)
{
    while (size)
    {
        if (buffer.size() == block_size)
            flushChunk();
        size_t count = std::min(size, block_size - buffer.size());
        buffer.append(data, count);
        data += count;
        size -= count;
    }
}

void OutputByteStream::recordPosition(VectorWithMemoryTracking<UInt64> & positions) const
{
    if (compressor)
    {
        positions.push_back(output.size());
        positions.push_back(buffer.size());
    }
    else
        positions.push_back(output.size() + buffer.size());
}

void OutputByteStream::flushChunk()
{
    if (buffer.empty())
        return;

    if (!compressor)
    {
        output.append(buffer);
        buffer.clear();
        return;
    }

    size_t header_offset = output.size();
    output.append(COMPRESSION_HEADER_SIZE, '\0');
    size_t compressed_size = compressor->compress(buffer.data(), buffer.size(), output);

    UInt32 header_value = 0;
    if (compressed_size)
        header_value = static_cast<UInt32>(compressed_size << 1);
    else
    {
        output.append(buffer);
        header_value = static_cast<UInt32>((buffer.size() << 1) | 1);
    }

    output[header_offset] = static_cast<char>(header_value & 0xFF);
    output[header_offset + 1] = static_cast<char>((header_value >> 8) & 0xFF);
    output[header_offset + 2] = static_cast<char>((header_value >> 16) & 0xFF);
    buffer.clear();
}

size_t OutputByteStream::finish()
{
    flushChunk();
    return output.size();
}

void OutputByteStream::reset()
{
    buffer.clear();
    output.clear();
}

}

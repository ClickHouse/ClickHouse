#include <IO/Archives/ZipCompression.h>

#include "config.h"

#include <IO/Archives/ZipFormat.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/CompressionLibraryErrors.h>
#include <IO/Deflate/Compressor.h>
#include <IO/Deflate/Decompressor.h>
#include <IO/LZMA/LZMA.h>
#include <IO/LZMAInflatingReadBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferDecorator.h>
#include <IO/ZstdDeflatingWriteBuffer.h>
#include <IO/ZstdInflatingReadBuffer.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <base/unaligned.h>

#if USE_BZIP2
#    include <IO/Bzip2ReadBuffer.h>
#    include <IO/Bzip2WriteBuffer.h>
#endif

#include <zstd.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PACK_ARCHIVE;
    extern const int CANNOT_UNPACK_ARCHIVE;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace ZipCompression
{

namespace
{

/// The window of DEFLATE: a match refers to at most this many previous bytes of the output.
constexpr size_t DEFLATE_WINDOW = 32768;

/// How much of the compressed data is taken from the nested buffer at once.
constexpr size_t DEFLATE_INPUT_CHUNK = 65536;

/// An empty final block with the static Huffman codes: it terminates a DEFLATE stream.
constexpr char DEFLATE_FINAL_BLOCK[2] = {0x03, 0x00};

constexpr int DEFLATE_DEFAULT_LEVEL = 6;
#if USE_BZIP2
constexpr int BZIP2_DEFAULT_LEVEL = 6;
#endif

/** The method `lzma` of zip: a header of 4 bytes (the version of LZMA SDK, 2 bytes, and the size of the properties,
  * 2 bytes), the properties of LZMA (5 bytes) and a raw LZMA stream. The size of the data is not there:
  * the stream either ends with an end-of-stream marker, or is as long as the entry says.
  *
  * The `.lzma` format of liblzma ("LZMA alone") differs only by its header: the properties and the uncompressed size
  * (8 bytes, all bits are set if it is unknown), so the header is converted on the fly.
  */
constexpr size_t LZMA_ZIP_HEADER_SIZE = 4;
constexpr size_t LZMA_PROPERTIES_SIZE = 5;
constexpr size_t LZMA_ALONE_HEADER_SIZE = LZMA_PROPERTIES_SIZE + 8;

/// What the writer puts as the version of LZMA SDK. The readers do not look at it.
constexpr char LZMA_SDK_VERSION_MAJOR = 5;
constexpr char LZMA_SDK_VERSION_MINOR = 8;

/// The limit of the memory of a decoder of LZMA, the same as for `.xz` files: the size of the dictionary
/// is taken from the data, and it can be up to 4 GiB.
constexpr UInt64 LZMA_DECODER_MEMORY_LIMIT = 500ULL << 20;


/// Decompresses a raw DEFLATE stream (RFC 1951): no header, no checksum.
class RawDeflateReadBuffer : public BufferWithOwnMemory<ReadBuffer>
{
public:
    explicit RawDeflateReadBuffer(std::unique_ptr<ReadBuffer> in_)
        /// The layout of `memory`: the window, then the place for the new output.
        : BufferWithOwnMemory<ReadBuffer>(DEFLATE_WINDOW + DBMS_DEFAULT_BUFFER_SIZE), in(std::move(in_))
    {
        input.resize(DEFLATE_INPUT_CHUNK + Deflate::Decompressor::MAX_INPUT_CARRY);
    }

private:
    bool nextImpl() override
    {
        if (is_finished)
            return false;

        /// Move the last 32 KiB of the previous output to the beginning: it is the window for the new output.
        const size_t window_size = std::min(output_end, DEFLATE_WINDOW);
        if (window_size && output_end != window_size)
            memmove(memory.data(), memory.data() + output_end - window_size, window_size);

        char * const output = memory.data() + window_size;
        const size_t output_capacity = memory.size() - window_size;
        size_t output_size = 0;

        while (!output_size && !is_finished)
        {
            if (input_pos == input_end && !is_input_finished)
                fillInput();

            size_t input_used = 0;
            const auto status = decompressor.decompress(
                reinterpret_cast<const UInt8 *>(input.data() + input_pos), input_end - input_pos, is_input_finished,
                reinterpret_cast<UInt8 *>(output), output_capacity, window_size, input_used, output_size);
            input_pos += input_used;

            switch (status)
            {
                case Deflate::DecompressStatus::BadData:
                    /// With the end of the input, the decoder cannot ask for more of it.
                    if (is_input_finished && input_pos == input_end)
                        throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected end of the deflate stream");
                    throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Malformed deflate stream");

                case Deflate::DecompressStatus::Success:
                    if (input_pos != input_end || !in->eof())
                        throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected data after the end of the deflate stream");
                    is_finished = true;
                    break;

                case Deflate::DecompressStatus::NeedInput:
                    /// The decoder has consumed everything up to the last decoded symbol,
                    /// so only a bounded amount of the input is carried over and decoded again.
                    fillInput();
                    break;

                case Deflate::DecompressStatus::NeedOutput:
                    break;
            }
        }

        output_end = window_size + output_size;
        if (!output_size)
            return false;

        working_buffer = WorkingBuffer::fromPaddedStorage(memory, window_size, output_size);
        return true;
    }

    /// Takes the next portion of the compressed data from the nested buffer, after the unconsumed bytes.
    void fillInput()
    {
        if (input_pos > 0)
        {
            memmove(input.data(), input.data() + input_pos, input_end - input_pos);
            input_end -= input_pos;
            input_pos = 0;
        }

        in->nextIfAtEnd();
        const size_t size = std::min(in->available(), DEFLATE_INPUT_CHUNK);
        if (!size)
        {
            is_input_finished = true;
            return;
        }

        if (input_end + size > input.size())
            input.resize(input_end + size);
        memcpy(input.data() + input_end, in->position(), size);
        in->position() += size;
        input_end += size;
    }

    std::unique_ptr<ReadBuffer> in;
    Deflate::Decompressor decompressor;

    /// The compressed data that is not decoded yet: the bytes [input_pos, input_end) of `input`.
    PODArray<char> input;
    size_t input_pos = 0;
    size_t input_end = 0;
    bool is_input_finished = false;

    /// The offset in `memory` right after the output of the previous call: the window is before it.
    size_t output_end = 0;
    bool is_finished = false;
};


/// Compresses to a raw DEFLATE stream. Every filled buffer is compressed at once into non-final blocks
/// that end at a byte boundary, as `ZlibDeflatingWriteBuffer` does, and an empty final block terminates the stream.
class RawDeflateWriteBuffer : public WriteBufferWithOwnMemoryDecorator
{
public:
    RawDeflateWriteBuffer(std::unique_ptr<WriteBuffer> out_, int level)
        : WriteBufferWithOwnMemoryDecorator(std::move(out_), DBMS_DEFAULT_BUFFER_SIZE)
        , compressor(Deflate::Compressor::optionsForZlibLevel(level))
    {
        if (!compressor.isValid())
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Cannot allocate memory for the deflate compressor with the level {}", level);

        scratch.resize(Deflate::Compressor::compressChunkBound(memory.size()));
    }

private:
    void nextImpl() override
    {
        /// After the final block is written, there is nothing to add: it happens only on cancellation.
        if (!offset() || is_finished)
            return;

        const size_t bound = Deflate::Compressor::compressChunkBound(offset());
        if (scratch.size() < bound)
            scratch.resize(bound);

        const size_t compressed_size = compressor.compressChunk(working_buffer.begin(), offset(), scratch.data(), scratch.size());
        if (!compressed_size)
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Cannot compress a chunk of {} bytes with deflate", offset());

        out->write(scratch.data(), compressed_size);
    }

    void finalFlushBefore() override
    {
        next();

        if (is_finished)
            return;
        is_finished = true;

        out->write(DEFLATE_FINAL_BLOCK, sizeof(DEFLATE_FINAL_BLOCK));
    }

    Deflate::Compressor compressor;
    Memory<> scratch;
    bool is_finished = false;
};


/// Decompresses the method `lzma` of zip.
class LZMAReadBuffer : public BufferWithOwnMemory<ReadBuffer>
{
public:
    /// `uncompressed_size` is empty if the stream ends with an end-of-stream marker.
    LZMAReadBuffer(std::unique_ptr<ReadBuffer> in_, std::optional<UInt64> uncompressed_size)
        : BufferWithOwnMemory<ReadBuffer>(DBMS_DEFAULT_BUFFER_SIZE), in(std::move(in_))
    {
        uint8_t header[LZMA_ZIP_HEADER_SIZE];
        if (in->read(reinterpret_cast<char *>(header), sizeof(header)) != sizeof(header)
            || in->read(reinterpret_cast<char *>(alone_header), LZMA_PROPERTIES_SIZE) != LZMA_PROPERTIES_SIZE)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected end of the header of the LZMA stream");

        const size_t properties_size = unalignedLoadLittleEndian<UInt16>(header + 2);
        if (properties_size != LZMA_PROPERTIES_SIZE)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected size of the properties of the LZMA stream: {}", properties_size);

        unalignedStoreLittleEndian<UInt64>(alone_header + LZMA_PROPERTIES_SIZE, uncompressed_size.value_or(LZMA::UNKNOWN_SIZE));

        LZMA::Status status = LZMA::Status::Ok;
        decoder = LZMA::createAloneDecoder(LZMA_DECODER_MEMORY_LIMIT, status);
        if (!decoder)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Cannot initialize the decoder of LZMA: {}",
                lzmaErrorToString(status, /* is_encoder= */ false));

        /// The decoder gets the header before the data of `in`. It takes the input only along with a place for the output.
        input_pos = alone_header;
        input_end = alone_header + sizeof(alone_header);
    }

private:
    bool nextImpl() override
    {
        if (is_finished)
            return false;

        LZMA::Status status = LZMA::Status::Ok;
        UInt8 * const output_begin = reinterpret_cast<UInt8 *>(internal_buffer.begin());
        UInt8 * const output_end = reinterpret_cast<UInt8 *>(internal_buffer.end());
        /// It stays at the beginning while the loop goes on: the loop ends with the first byte of the output.
        UInt8 * output_pos = output_begin;
        do
        {
            if (input_pos == input_end)
            {
                is_header_consumed = true;
                in->nextIfAtEnd();
                input_pos = reinterpret_cast<const UInt8 *>(in->position());
                input_end = reinterpret_cast<const UInt8 *>(in->buffer().end());
            }

            /// With the end of the input, the decoder reports a truncated stream instead of waiting for more.
            const LZMA::Action action = is_header_consumed && in->eof() ? LZMA::Action::Finish : LZMA::Action::Run;

            status = decoder->code(input_pos, input_end, output_pos, output_end, action);
            if (is_header_consumed)
                in->position() = reinterpret_cast<char *>(const_cast<UInt8 *>(input_pos));
        }
        while (status == LZMA::Status::Ok && output_pos == output_begin);

        setWorkingBufferFromInternal();
        working_buffer.resize(static_cast<size_t>(output_pos - output_begin));

        if (status == LZMA::Status::StreamEnd)
        {
            if (!in->eof())
                throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected data after the end of the LZMA stream");
            is_finished = true;
            return !working_buffer.empty();
        }

        if (status != LZMA::Status::Ok)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Cannot decompress the LZMA stream: {}",
                lzmaErrorToString(status, /* is_encoder= */ false));

        return true;
    }

    std::unique_ptr<ReadBuffer> in;
    LZMA::CoderPtr decoder;
    /// The header of the format that the decoder understands: the properties and the uncompressed size.
    UInt8 alone_header[LZMA_ALONE_HEADER_SIZE] = {};
    /// The input that the decoder has not consumed yet: first the header, then the data of `in`.
    const UInt8 * input_pos = nullptr;
    const UInt8 * input_end = nullptr;
    bool is_header_consumed = false;
    bool is_finished = false;
};


/// Compresses with the implementation of LZMA in `IO/LZMA` for the methods `lzma` and `xz` of zip.
/// For `xz` it writes an ordinary `.xz` stream with the only filter LZMA2 and CRC-64, without the BCJ filter
/// that `LZMADeflatingWriteBuffer` adds, to stay readable by the decoders that support only the minimum.
class LZMAWriteBuffer : public WriteBufferWithOwnMemoryDecorator
{
public:
    LZMAWriteBuffer(std::unique_ptr<WriteBuffer> out_, UInt16 method, UInt32 preset)
        : WriteBufferWithOwnMemoryDecorator(std::move(out_), DBMS_DEFAULT_BUFFER_SIZE)
        , is_lzma(method == ZipFormat::METHOD_LZMA)
    {
        LZMA::LZMAOptions options;
        if (!options.setPreset(preset))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected preset of LZMA: {}", preset);

        scratch.resize(SCRATCH_SIZE);

        if (is_lzma)
        {
            char header[LZMA_ZIP_HEADER_SIZE] = {LZMA_SDK_VERSION_MAJOR, LZMA_SDK_VERSION_MINOR};
            unalignedStoreLittleEndian<UInt16>(header + 2, LZMA_PROPERTIES_SIZE);
            out->write(header, sizeof(header));
        }

        LZMA::Status status = LZMA::Status::Ok;
        if (is_lzma)
        {
            /// The encoder always writes an end-of-stream marker.
            encoder = LZMA::createAloneEncoder(options, status);
        }
        else
        {
            LZMA::Filter lzma2;
            lzma2.id = LZMA::FilterID::LZMA2;
            lzma2.lzma = options;
            LZMA::FilterChain filters;
            filters.add(lzma2);
            encoder = LZMA::createStreamEncoder(filters, LZMA::CheckType::CRC64, status);
        }

        if (!encoder)
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Cannot initialize the encoder of {}: {}",
                is_lzma ? "LZMA" : "xz", lzmaErrorToString(status, /* is_encoder= */ true));
    }

private:
    static constexpr size_t SCRATCH_SIZE = 65536;

    void nextImpl() override
    {
        /// After the stream is finished, there is nothing to add: it happens only on cancellation.
        if (!offset() || is_finished)
            return;

        const UInt8 * input_pos = reinterpret_cast<const UInt8 *>(working_buffer.begin());
        encode(input_pos, input_pos + offset(), LZMA::Action::Run);
    }

    void finalFlushBefore() override
    {
        next();

        if (is_finished)
            return;
        is_finished = true;

        /// There is no more input, but the pointer has to be valid.
        static constexpr UInt8 no_input = 0;
        const UInt8 * input_pos = &no_input;
        encode(input_pos, input_pos, LZMA::Action::Finish);
    }

    void encode(const UInt8 *& input_pos, const UInt8 * input_end, LZMA::Action action)
    {
        while (true)
        {
            UInt8 * const output_begin = reinterpret_cast<UInt8 *>(scratch.data());
            UInt8 * const output_end = output_begin + scratch.size();
            UInt8 * output_pos = output_begin;

            const LZMA::Status status = encoder->code(input_pos, input_end, output_pos, output_end, action);
            writeEncoded(scratch.data(), static_cast<size_t>(output_pos - output_begin));

            if (status == LZMA::Status::StreamEnd)
                return;

            if (status != LZMA::Status::Ok)
                throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Cannot compress with {}: {}",
                    is_lzma ? "LZMA" : "xz", lzmaErrorToString(status, /* is_encoder= */ true));

            /// The input is consumed, and the encoder has no more output for now.
            if (action == LZMA::Action::Run && input_pos == input_end && output_pos != output_end)
                return;
        }
    }

    void writeEncoded(const char * data, size_t size)
    {
        /// The encoder of the `.lzma` format starts with the properties and the uncompressed size: the size is dropped.
        while (is_lzma && size && encoded_header_pos < LZMA_ALONE_HEADER_SIZE)
        {
            if (encoded_header_pos < LZMA_PROPERTIES_SIZE)
                out->write(*data);
            ++encoded_header_pos;
            ++data;
            --size;
        }

        out->write(data, size);
    }

    const bool is_lzma;
    LZMA::CoderPtr encoder;
    Memory<> scratch;
    /// How many bytes of the header of the `.lzma` format the encoder has produced.
    size_t encoded_header_pos = 0;
    bool is_finished = false;
};

}


bool isMethodSupported(UInt16 method)
{
    switch (method)
    {
        case ZipFormat::METHOD_STORE:
        case ZipFormat::METHOD_DEFLATE:
        case ZipFormat::METHOD_LZMA:
        case ZipFormat::METHOD_ZSTD_DEPRECATED:
        case ZipFormat::METHOD_ZSTD:
        case ZipFormat::METHOD_XZ:
            return true;
        case ZipFormat::METHOD_BZIP2:
            return USE_BZIP2;
        default:
            return false;
    }
}

std::unique_ptr<ReadBuffer> createDecompressingReadBuffer(std::unique_ptr<ReadBuffer> in, UInt16 method, UInt16 flags, UInt64 uncompressed_size)
{
    switch (method)
    {
        case ZipFormat::METHOD_STORE:
            return in;
        case ZipFormat::METHOD_DEFLATE:
            return std::make_unique<RawDeflateReadBuffer>(std::move(in));
        case ZipFormat::METHOD_LZMA:
            return std::make_unique<LZMAReadBuffer>(
                std::move(in),
                (flags & ZipFormat::FLAG_LZMA_END_OF_STREAM_MARKER) ? std::nullopt : std::make_optional(uncompressed_size));
        case ZipFormat::METHOD_ZSTD_DEPRECATED:
        case ZipFormat::METHOD_ZSTD:
            /// The end of the data of a file inside of a frame is an error, as it is with the other methods.
            return std::make_unique<ZstdInflatingReadBuffer>(
                std::move(in), DBMS_DEFAULT_BUFFER_SIZE, nullptr, 0, 0, /* throw_on_truncated_input_= */ true);
        case ZipFormat::METHOD_XZ:
            return std::make_unique<LZMAInflatingReadBuffer>(std::move(in));
#if USE_BZIP2
        case ZipFormat::METHOD_BZIP2:
            return std::make_unique<Bzip2ReadBuffer>(std::move(in));
#endif
        default:
            break;
    }

    if (method == ZipFormat::METHOD_BZIP2)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "bzip2 compression method is disabled");
    throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "The compression method {} is not supported", method);
}

bool isLevelValid(UInt16 method, int level)
{
    if (level == DEFAULT_LEVEL)
        return true;

    switch (method)
    {
        case ZipFormat::METHOD_STORE:
            return true;
        case ZipFormat::METHOD_ZSTD:
            return level >= ZSTD_minCLevel() && level <= ZSTD_maxCLevel();
        default:
            return level >= 1 && level <= 9;
    }
}

std::unique_ptr<WriteBuffer> createCompressingWriteBuffer(std::unique_ptr<WriteBuffer> out, UInt16 method, int level)
{
    if (!isLevelValid(method, level))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected compression level {} for the method {} of a zip archive", level, method);

    switch (method)
    {
        case ZipFormat::METHOD_STORE:
            return out;
        case ZipFormat::METHOD_DEFLATE:
            return std::make_unique<RawDeflateWriteBuffer>(std::move(out), level == DEFAULT_LEVEL ? DEFLATE_DEFAULT_LEVEL : level);
        case ZipFormat::METHOD_LZMA:
        case ZipFormat::METHOD_XZ:
            return std::make_unique<LZMAWriteBuffer>(std::move(out), method, level == DEFAULT_LEVEL ? LZMA::PRESET_DEFAULT : static_cast<UInt32>(level));
        case ZipFormat::METHOD_ZSTD:
            return std::make_unique<ZstdDeflatingWriteBuffer>(std::move(out), level == DEFAULT_LEVEL ? ZSTD_CLEVEL_DEFAULT : level);
#if USE_BZIP2
        case ZipFormat::METHOD_BZIP2:
            return std::make_unique<Bzip2WriteBuffer>(std::move(out), level == DEFAULT_LEVEL ? BZIP2_DEFAULT_LEVEL : level);
#endif
        default:
            break;
    }

    if (method == ZipFormat::METHOD_BZIP2)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "bzip2 compression method is disabled");
    throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Unknown compression method specified for a zip archive: {}", method);
}

}

}

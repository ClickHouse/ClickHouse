#include <IO/Bzip2/Bzip2.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>


/** Compresses arbitrary bytes to the bzip2 format and decompresses them back: the result must be the original data.
  * The first bytes of the input choose the level, the sizes of the pieces of the input and the output,
  * and the places where the encoder is asked to finish a block.
  */

using namespace DB;
using namespace DB::Bzip2;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

size_t pieceSize(uint8_t code)
{
    /// From 1 byte to 128 KiB, small sizes are frequent.
    return code < 64 ? code + 1 : size_t(1) << (code % 18);
}

void check(bool condition)
{
    if (!condition)
        abort();
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 4)
        return 0;

    const int level = MIN_LEVEL + data[0] % MAX_LEVEL;
    const size_t input_piece = pieceSize(data[1]);
    const size_t output_piece = pieceSize(data[2]);
    /// A flush after every this number of the pieces of the input, if it is not zero.
    const size_t flush_period = data[3] % 8;
    data += 4;
    size -= 4;

    /// A symbol of 17 bits for a byte in the worst case, the tables of every block, and a block of a few bytes after every flush.
    const size_t compressed_capacity = size * 3 + 2048 * (size / input_piece + 2);
    const std::unique_ptr<UInt8[]> compressed = std::make_unique_for_overwrite<UInt8[]>(compressed_capacity);
    size_t compressed_size = 0;

    {
        Encoder encoder(level);
        const UInt8 * in = reinterpret_cast<const UInt8 *>(data);
        const UInt8 * const in_end = in + size;
        size_t num_pieces = 0;
        bool is_finished = false;

        while (!is_finished)
        {
            const UInt8 * const piece_end = in + std::min<size_t>(input_piece, in_end - in);
            ++num_pieces;

            Action action = Action::Run;
            if (piece_end == in_end)
                action = Action::Finish;
            else if (flush_period && num_pieces % flush_period == 0)
                action = Action::Flush;

            while (true)
            {
                check(compressed_size < compressed_capacity);
                UInt8 * out = compressed.get() + compressed_size;
                UInt8 * const out_end = out + std::min(output_piece, compressed_capacity - compressed_size);
                const Status status = encoder.encode(in, piece_end, out, out_end, action);
                compressed_size = out - compressed.get();

                if (status == Status::StreamEnd)
                {
                    check(action == Action::Finish && in == in_end);
                    is_finished = true;
                    break;
                }
                check(status == Status::Ok);

                if (action == Action::Run && in == piece_end && out != out_end)
                    break;
                if (action == Action::Flush && !encoder.hasPendingFlush())
                {
                    check(in == piece_end);
                    break;
                }
            }
        }
    }

    {
        Decoder decoder;
        const std::unique_ptr<UInt8[]> restored = std::make_unique_for_overwrite<UInt8[]>(size + 1);
        const UInt8 * in = compressed.get();
        const UInt8 * const in_end = in + compressed_size;
        UInt8 * out = restored.get();
        UInt8 * const out_end = out + size + 1;

        Status status = Status::Ok;
        while (status == Status::Ok)
        {
            const UInt8 * const piece_end = in + std::min<size_t>(input_piece, in_end - in);
            UInt8 * const out_piece_end = out + std::min<size_t>(output_piece, out_end - out);
            const UInt8 * const in_before = in;
            UInt8 * const out_before = out;
            status = decoder.decode(in, piece_end, out, out_piece_end);
            /// Every call makes progress: there is always room for one more byte than the size of the data.
            check(status != Status::Ok || in != in_before || out != out_before);
        }

        check(status == Status::StreamEnd);
        check(in == in_end);
        check(static_cast<size_t>(out - restored.get()) == size);
        check(size == 0 || memcmp(restored.get(), data, size) == 0);
    }

    return 0;
}

#include <IO/Bzip2/Bzip2.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>


/** Feeds arbitrary data to the decoder of the bzip2 format. The first two bytes of the input choose the sizes
  * of the pieces of the input and the output, so the code for the boundaries of the buffers is covered as well.
  * Several streams one after another are decoded as the wrapper for reading does it.
  */

using namespace DB;
using namespace DB::Bzip2;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 2)
        return 0;

    const size_t input_piece = data[0] == 0 ? size : data[0];
    const size_t output_piece = data[1] == 0 ? 65536 : data[1];
    data += 2;
    size -= 2;

    /// A small input can describe a lot of output: a block of long runs is decoded to 46 MB.
    static constexpr size_t max_output = 8 << 20;

    try
    {
        Decoder decoder;

        UInt8 output[65536];
        const UInt8 * in = reinterpret_cast<const UInt8 *>(data);
        const UInt8 * const in_end = in + size;
        size_t total_output = 0;

        while (total_output < max_output)
        {
            const size_t in_size = std::min<size_t>(input_piece, in_end - in);
            UInt8 * out = output;

            const Status status = decoder.decode(in, in + in_size, out, output + output_piece);
            total_output += out - output;

            if (status == Status::StreamEnd)
            {
                if (in == in_end)
                    break;
                decoder.reset();
                continue;
            }
            if (status != Status::Ok)
                break;
            /// The data is truncated.
            if (in == in_end && out != output + output_piece)
                break;
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: only the memory for a block can fail to be allocated.
    {
    }

    return 0;
}

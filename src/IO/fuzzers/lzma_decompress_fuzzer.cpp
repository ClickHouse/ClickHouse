#include <IO/LZMA/LZMA.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>


/** Feeds arbitrary data to the decoders of the `.xz` and `.lzma` formats and of raw LZMA1 and LZMA2 streams
  * with the BCJ and delta filters. The first bytes of the input choose the decoder and the sizes
  * of the pieces of the input and the output, so the code for the boundaries of the buffers is covered as well.
  */

using namespace DB;
using namespace DB::LZMA;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 4)
        return 0;

    const UInt8 kind = data[0];
    const size_t input_piece = data[1] == 0 ? size : data[1];
    const size_t output_piece = data[2] == 0 ? 65536 : data[2];
    const UInt8 options = data[3];
    data += 4;
    size -= 4;

    /// The dictionary is allocated before decoding, so the limit is small to keep the fuzzer fast.
    static constexpr UInt64 memory_limit = 16 << 20;
    /// A small input can describe a lot of output.
    static constexpr size_t max_output = 8 << 20;

    try
    {
        Status status = Status::Ok;
        CoderPtr decoder;

        switch (kind % 4)
        {
            case 0:
                decoder = createStreamDecoder(memory_limit, DECODER_CONCATENATED, status);
                break;
            case 1:
                /// Without the check of the data, the fuzzer can get deeper into the blocks.
                decoder = createStreamDecoder(memory_limit, DECODER_IGNORE_CHECK, status);
                break;
            case 2:
                decoder = createAloneDecoder(memory_limit, status);
                break;
            default:
            {
                static constexpr FilterID first_filters[] = {
                    FilterID::Delta, FilterID::X86, FilterID::PowerPC, FilterID::IA64, FilterID::ARM,
                    FilterID::ARMThumb, FilterID::SPARC, FilterID::ARM64, FilterID::RISCV};

                FilterChain chain;
                if (options & 0x80)
                {
                    Filter filter;
                    filter.id = first_filters[(options & 0x0F) % std::size(first_filters)];
                    filter.delta_distance = (options >> 4 & 0x07) + 1;
                    chain.add(filter);
                }

                Filter filter;
                filter.id = (kind & 4) ? FilterID::LZMA1 : FilterID::LZMA2;
                filter.lzma.dict_size = 1U << (12 + (kind >> 3) % 8);
                filter.lzma.lc = (kind >> 6) & 3;
                filter.lzma.lp = options & 1;
                filter.lzma.pb = (options >> 1) & 3;
                chain.add(filter);

                decoder = createRawDecoder(chain, status);
                break;
            }
        }

        if (!decoder)
            return 0;

        UInt8 output[65536];
        const UInt8 * in = reinterpret_cast<const UInt8 *>(data);
        const UInt8 * const in_end = in + size;
        size_t total_output = 0;

        while (total_output < max_output)
        {
            const size_t in_size = std::min<size_t>(input_piece, in_end - in);
            const bool is_last = in + in_size == in_end;
            UInt8 * out = output;

            status = decoder->code(in, in + in_size, out, output + output_piece, is_last ? Action::Finish : Action::Run);
            total_output += out - output;

            if (status != Status::Ok)
                break;
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: only the memory limit can be exceeded.
    {
    }

    return 0;
}

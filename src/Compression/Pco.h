#pragma once

#include <base/types.h>

/** The pco format (https://github.com/pcodec/pcodec, docs/format.md): compression of sequences of numbers.
  *
  * The numbers of a chunk are split into one or two "latent variables" by the mode of the chunk (the number itself,
  * a multiplier of a base and a remainder, an index into a dictionary), a latent variable can be delta encoded,
  * and every latent is then written as a bin, coded with tANS (four interleaved streams), and an offset inside
  * the bin, a plain number of the width of the bin. The latents are in batches of 256.
  *
  * This is the decoder of the standalone format (a `.pco` file): versions 0 to 3 of it, with the versions
  * up to 4.1 of the format of the chunks inside, all the number types, modes and delta encodings.
  * It reads what the reference implementation writes.
  */
namespace DB::Pco
{

/// The byte that tells the type of the numbers of a stream.
enum class NumberType : UInt8
{
    U32 = 1,
    U64 = 2,
    I32 = 3,
    I64 = 4,
    F32 = 5,
    F64 = 6,
    U16 = 7,
    I16 = 8,
    F16 = 9,
    U8 = 10,
    I8 = 11,
};

/// Decodes a standalone stream that holds exactly `num_values` numbers of `value_size` bytes each
/// into `dest`, as little endian values; `dest` may be unaligned.
///
/// The type of the numbers is the one that the stream tells. Its size must be `value_size`,
/// and it must be `expected_number_type` unless that is zero.
///
/// The stream is not trusted. If it is damaged, ends early, holds another count of numbers or has bytes
/// after its end, the exception `CANNOT_DECOMPRESS` is thrown; nothing is written outside of `dest`,
/// and the memory that is allocated is bounded by the sizes of the stream and of the result, plus about a megabyte
/// for the tables of the entropy decoder.
void decompress(const char * source, size_t source_size, char * dest, size_t num_values, size_t value_size, UInt8 expected_number_type);

}

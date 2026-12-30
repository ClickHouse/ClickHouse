#pragma once

#include <IO/CodecMemory.h>

#include <base/types.h>

#include <memory>


/** An implementation of the bzip2 compression format that replaces the library libbzip2.
  *
  * The format is a sequence of independent blocks of up to 900 KB. A block is transformed in four steps:
  * run-length encoding of long runs of equal bytes, the Burrows-Wheeler transform (BWT),
  * the move-to-front transform with run-length encoding of zeros, and Huffman coding with up to six code tables.
  *
  * The decoder reads everything that libbzip2 reads and rejects everything that libbzip2 rejects.
  * The encoder makes the same decisions as libbzip2 1.0.8, so its output is byte-identical to the output of libbzip2
  * with the same block size, with one exception: a block that is a repetition of a shorter string
  * (for example, the block made of a long run of equal bytes) has many equal rotations, their order is arbitrary,
  * and the number of the row of the original string in the sorted matrix that is written to the block header
  * can differ from the one that libbzip2 chooses. Every decoder gives the same data for every such number.
  *
  * What is different from libbzip2 is how the work is done:
  * - The BWT is computed by suffix array construction with induced sorting (SA-IS, as in the libraries
  *   sais-lite of Yuta Mori and libsais of Ilya Grebnov) in linear time. The rotations of a block are sorted
  *   as the suffixes of its smallest rotation (a Lyndon word), for which the two orders are the same.
  *   libbzip2 sorts with a radix sort followed by a quicksort with a limit of the work, and it falls back
  *   to a slow algorithm on repetitive data.
  * - The inverse BWT, which is a walk along a linked list of the size of the block in random order,
  *   and so is bound by the latency of the memory, is done as many independent walks at once:
  *   the list is cut at arbitrary places, the parts are decoded in parallel in one thread and put together afterwards.
  * - Huffman codes are decoded with lookup tables, the move-to-front transform is done with vector instructions,
  *   the checksums are computed with carry-less multiplication instead of the byte-wise table.
  *
  * The library is self-contained: it depends only on the headers from `base` and on the checksums of `IO/Deflate`,
  * does not throw exceptions by itself (the only exceptions that can leave it come from memory allocations),
  * and reports errors with `Status`.
  * The wrappers for the rest of the code are `Bzip2ReadBuffer` and `Bzip2WriteBuffer`.
  * Third-party libraries (`libarchive`, `avro`) use it through the facade in `compat/bzlib.h`.
  *
  * The format and the reference implementation are by Julian Seward. The parts of the encoder that have to make
  * the same decisions (the limits of the lengths of the blocks, the construction of the lengths of Huffman codes,
  * the choice of the code tables) are ported from libbzip2, and the decoder accepts and rejects the same streams.
  * The license of libbzip2 is in the file `LICENSE.bzip2.md`.
  */
namespace DB::Bzip2
{

enum class Status : UInt8
{
    /// The operation made progress, or it needs more input or more room in the output.
    Ok,
    /// The end of the compressed stream was reached (decoding), or everything was written (encoding with `Action::Finish`).
    StreamEnd,
    /// The input is corrupted.
    DataError,
    /// The input is not a bzip2 stream.
    MagicError,
    /// The library is used incorrectly, for example, it is called after the end of the stream.
    SequenceError,
};

const char * toString(Status status);

enum class Action : UInt8
{
    /// More input may follow.
    Run,
    /// The input that was passed is to be compressed and written completely: the current block is finished.
    /// This makes the compression worse.
    Flush,
    /// The input that was passed is the last one.
    Finish,
};

/// The level is the size of a block in units of 100 KB.
inline constexpr int MIN_LEVEL = 1;
inline constexpr int MAX_LEVEL = 9;

/** A streaming decoder of one bzip2 stream.
  * Every call consumes some input and produces some output, advancing both pointers.
  */
class Decoder
{
public:
    explicit Decoder(const CodecMemory & memory = {});
    ~Decoder();

    Decoder(const Decoder &) = delete;
    Decoder & operator=(const Decoder &) = delete;

    /** Returns `Status::Ok` if more calls are needed. Then, if there is room left in the output,
      * the decoder has consumed all the input and wants more.
      * When it returns `Status::StreamEnd`, `in` points to the byte after the end of the stream:
      * another stream can follow, and it can be decoded after `reset`.
      */
    Status decode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end);

    /// Prepares the decoder for another stream. The memory is kept.
    void reset();

    /// An estimation of the memory used by the decoder.
    [[nodiscard]] size_t memoryUsage() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/** A streaming encoder of one bzip2 stream.
  * Every call consumes some input and produces some output, advancing both pointers.
  */
class Encoder
{
public:
    /// The level has to be from `MIN_LEVEL` to `MAX_LEVEL`.
    explicit Encoder(int level, const CodecMemory & memory = {});
    ~Encoder();

    Encoder(const Encoder &) = delete;
    Encoder & operator=(const Encoder &) = delete;

    /** With `Action::Run`, it returns `Status::Ok`; if there is room left in the output, all the input is consumed.
      * With `Action::Flush`, it has to be called with the remaining input (possibly empty)
      * until `hasPendingFlush` returns false.
      * With `Action::Finish`, it has to be called with the remaining input (possibly empty)
      * until it returns `Status::StreamEnd`.
      * The last bits of a block that do not make a whole byte are written with the next block or with the end of the stream.
      */
    Status encode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action);

    /// Whether a flush has been started with `Action::Flush` and is not complete yet.
    [[nodiscard]] bool hasPendingFlush() const;

    /// An estimation of the memory used by the encoder.
    [[nodiscard]] size_t memoryUsage() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}

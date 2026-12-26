#pragma once

#include <IO/Deflate/DeflateCommon.h>


namespace DB::Deflate
{

enum class DecompressStatus : UInt8
{
    /// The end of the last block was reached.
    Success,
    /// The compressed data is invalid.
    BadData,
    /// All the input that could be decoded was decoded. The rest of it (`in_size - in_used` bytes: a part of a symbol or
    /// of a block header, at most `Decompressor::MAX_INPUT_CARRY` bytes) has to be passed again, followed by more input.
    NeedInput,
    /// The output is full, and more of it follows.
    NeedOutput,
};

/** A decoder of a raw DEFLATE stream.
  *
  * It decodes into a contiguous buffer where the output of the previous calls (up to the last 32 KiB of it:
  * the window of DEFLATE) immediately precedes the place for the new output, so a match never has to be assembled
  * from two pieces. A call can stop anywhere: in the middle of a match, of an uncompressed block, between symbols,
  * and it always fills the output completely if the stream has more data for it.
  *
  * Most of the time is spent in a loop that needs no checks of bounds inside: it runs while there is a margin
  * of unread input and of free output, enough for the worst case of one iteration. The tails are decoded by
  * a slower loop that checks everything. The technique of the loop is the one of libdeflate by Eric Biggers:
  * a 64-bit buffer of bits that is refilled without branches, tables whose entries have everything that is needed
  * to process a symbol, and the next entry is loaded before the current one is processed. On top of that,
  * an entry of the table can hold two literals, and matches are copied in 16-byte pieces.
  *
  * The object is about 12 KiB, has no pointers to itself, and can be copied with `memcpy`.
  */
class Decompressor
{
public:
    /// The upper bound of the unconsumed input on `NeedInput`: the header of a dynamic Huffman block is the longest thing
    /// that is decoded atomically (17 + 19 * 3 + 316 * 14 bits), and a few more bytes are for the buffer of bits.
    static constexpr size_t MAX_INPUT_CARRY = 576;

    Decompressor() { reset(); } /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)

    /// Start decoding a new stream.
    void reset();

    /** Decode a part of the stream.
      *
      * `history_size` bytes of the previous output of this stream (as much as was produced, but 32 KiB is enough) must be
      * located right before `out`. With `end_of_input`, no more input will follow, and the stream is invalid
      * if it does not end within the given input.
      *
      * Returns the status and the amounts of the consumed input and of the produced output.
      * After `Success`, the consumed input ends at the byte where the stream ends.
      */
    DecompressStatus decompress(
        const UInt8 * in, size_t in_size, bool end_of_input,
        UInt8 * out, size_t out_capacity, size_t history_size,
        size_t & in_used, size_t & out_used);

    /// True if the last block was read up to its end.
    [[nodiscard]] bool isFinished() const { return phase == Phase::Finished; }

    /// True if decoding stopped right after the end of a block, or was not started.
    [[nodiscard]] bool isAtBlockBoundary() const { return phase == Phase::BlockHeader || phase == Phase::Finished; }

    /// True if the block that is being decoded, or was decoded the last, is the last one of the stream.
    [[nodiscard]] bool isInLastBlock() const { return block_is_final; }

    /// The number of the bits of the last consumed byte of the input that are not decoded yet (0 to 7).
    [[nodiscard]] UInt32 getUnusedBits() const { return saved_bitsleft; }

    /// The sizes of the decoding tables: of the main table and the largest possible total size of all its subtables
    /// (the exact numbers are from the program `enough` of zlib).
    static constexpr UInt32 PRECODE_TABLE_BITS = 7;
    static constexpr UInt32 PRECODE_TABLE_SIZE = 128;
    /// A larger main table has more entries that combine two symbols (see Decompressor.cpp), but it takes more
    /// of the L1 cache: 16 KiB instead of 8 KiB. It pays off on AArch64, where the CPUs have 64 KiB of it.
#if defined(__aarch64__)
    static constexpr UInt32 LITLEN_TABLE_BITS = 12;
    /// Every subtable has at least two codewords and at most 2^(15 - 12) entries.
    static constexpr UInt32 LITLEN_TABLE_SIZE = (1U << 12) + (NUM_LITLEN_SYMS / 2) * (1U << 3);
#else
    static constexpr UInt32 LITLEN_TABLE_BITS = 11;
    static constexpr UInt32 LITLEN_TABLE_SIZE = 2342;
#endif
    static constexpr UInt32 OFFSET_TABLE_BITS = 8;
    static constexpr UInt32 OFFSET_TABLE_SIZE = 402;

private:
    enum class Phase : UInt8
    {
        /// Between blocks.
        BlockHeader,
        /// Inside a block with Huffman codes, between symbols. The decoding tables are valid.
        HuffmanBlock,
        /// Inside an uncompressed block: `stored_remaining` bytes of it are not copied yet.
        StoredBlock,
        /// The last block has ended.
        Finished,
    };

    ALWAYS_INLINE DecompressStatus decompressImpl(
        const UInt8 * in, size_t in_size, bool end_of_input,
        UInt8 * out, size_t out_capacity, size_t history_size,
        size_t & in_used, size_t & out_used);

    DecompressStatus decompressDefault(
        const UInt8 * in, size_t in_size, bool end_of_input,
        UInt8 * out, size_t out_capacity, size_t history_size,
        size_t & in_used, size_t & out_used);

#if defined(__x86_64__) && !defined(__BMI2__)
    /// The same code compiled for the CPUs with BMI2: the shifts and the extraction of bits are cheaper there.
    /// It is chosen at run time.
    DecompressStatus decompressBMI2(
        const UInt8 * in, size_t in_size, bool end_of_input,
        UInt8 * out, size_t out_capacity, size_t history_size,
        size_t & in_used, size_t & out_used);
#endif

    /// The state between the calls. The bits of the input that are loaded but not decoded: only those of the last
    /// consumed byte are kept (less than 8), the whole bytes are returned to the input.
    UInt64 saved_bitbuf;
    UInt32 saved_bitsleft;

    /// A match that did not fit into the output: the rest of its length, and its offset.
    UInt32 pending_match_length;
    UInt32 pending_match_offset;
    UInt32 stored_remaining;

    Phase phase;
    bool block_is_final;
    /// The current block uses the static codes: their tables are constants instead of the tables below.
    bool block_is_static;
    /// The second literal of a pair that did not fit into the output.
    bool has_pending_literal;
    UInt8 pending_literal;
    UInt8 litlen_table_bits;

    /// The code lengths of the litlen symbols followed by the ones of the offset symbols, as read from a block header.
    UInt8 lens[NUM_LITLEN_SYMS + NUM_OFFSET_SYMS + MAX_LENS_OVERRUN];
    UInt8 precode_lens[NUM_PRECODE_SYMS];
    UInt16 sorted_syms[MAX_NUM_SYMS];

    UInt32 precode_decode_table[PRECODE_TABLE_SIZE];
    UInt32 offset_decode_table[OFFSET_TABLE_SIZE];
    UInt32 litlen_decode_table[LITLEN_TABLE_SIZE];
};

}

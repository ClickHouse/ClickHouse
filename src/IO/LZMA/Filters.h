#pragma once

#include <IO/LZMA/LZMA.h>


namespace DB::LZMA
{

/** A filter that transforms the data in place without changing its size:
  * a BCJ filter (it converts relative addresses in the machine code of some CPU architecture
  * to absolute ones, which makes the code more compressible) or the delta filter.
  */
class InPlaceFilter
{
public:
    /// The filter can leave less than this number of bytes at the end of the buffer unprocessed.
    static constexpr size_t MAX_LOOKAHEAD = 16;

    /// Returns false if the filter or its options are not supported.
    bool init(const Filter & filter, bool is_encoder_);

    /** Processes the beginning of the buffer and returns the number of the processed bytes.
      * The rest has to be passed again together with the data that follows it.
      * At the end of the data the rest remains as is.
      */
    size_t apply(UInt8 * data, size_t size);

    static bool isInPlaceFilter(FilterID id);

private:
    FilterID id = FilterID::X86;
    bool is_encoder = false;

    /// The position in the data.
    UInt32 now_pos = 0;

    /// The state of the x86 filter.
    UInt32 x86_prev_mask = 0;
    UInt32 x86_prev_pos = 0;

    /// The state of the delta filter: the latest `delta_distance` bytes of the original data.
    UInt32 delta_distance = 0;
    UInt8 delta_history[256]{};
};

/** Several filters that are applied one after another to the data in a buffer.
  * A filter can leave a few bytes at the end unprocessed until more data arrives. These bytes are kept here,
  * and they have to be put before the next portion of the data:
  *
  *     size_t kept = chain.putTails(buffer);
  *     ... append the new data after `buffer + kept` ...
  *     end = chain.apply(buffer, end, is_last_portion);
  *
  * After that, the data from `buffer` to the returned `end` is ready.
  */
class InPlaceFilterChain
{
public:
    static constexpr size_t MAX_FILTERS = FILTERS_MAX - 1;
    /// The maximum total size of the kept bytes.
    static constexpr size_t MAX_TAILS_SIZE = MAX_FILTERS * InPlaceFilter::MAX_LOOKAHEAD;

    /// `filters_` are in the order of application. Returns false if something is not supported.
    bool init(const Filter * filters_, size_t count_, bool is_encoder);

    [[nodiscard]] size_t size() const { return count; }

    size_t putTails(UInt8 * buffer);
    UInt8 * apply(UInt8 * buffer, UInt8 * end, bool is_last);

private:
    InPlaceFilter filters[MAX_FILTERS];
    size_t count = 0;
    UInt8 tails[MAX_FILTERS][InPlaceFilter::MAX_LOOKAHEAD]{};
    size_t tail_sizes[MAX_FILTERS] = {};
    /// The offsets of the tails in the buffer, set by `putTails`.
    size_t starts[MAX_FILTERS] = {};
};

}

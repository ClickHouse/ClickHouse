#include <Common/BufferAllocationPolicy.h>
#include <Core/Defines.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>

#include <algorithm>
#include <functional>
#include <limits>
#include <memory>
#include <queue>
#include <vector>

namespace DB
{

class FixedSizeBufferAllocationPolicy : public BufferAllocationPolicy
{
    const size_t buffer_size = 0;
    size_t buffer_number = 0;

public:
    explicit FixedSizeBufferAllocationPolicy(const BufferAllocationPolicy::Settings & settings_)
        : buffer_size(settings_.strict_size)
    {
        chassert(buffer_size > 0);
    }

    [[nodiscard]] size_t getBufferNumber() const override { return buffer_number; }

    [[nodiscard]] size_t getBufferSize() const override
    {
        chassert(buffer_number > 0);
        return buffer_size;
    }

    void nextBuffer() override
    {
        ++buffer_number;
    }
};


class ExpBufferAllocationPolicy : public DB::BufferAllocationPolicy
{
    const size_t first_size = 0;
    const size_t second_size = 0;

    const size_t multiply_factor = 0;
    const size_t multiply_threshold = 0;
    const size_t max_size = 0;

    size_t current_size = 0;
    size_t buffer_number = 0;

public:
    explicit ExpBufferAllocationPolicy(const BufferAllocationPolicy::Settings & settings_)
        /// For min_size <= max_size this is exactly std::clamp(max_single_size, min_size, max_size).
        /// It is spelled out because min_size > max_size is a pair the Azure settings accept unchanged
        /// (there is no validateUploadSettings for them), and std::clamp with lo > hi is undefined
        /// behavior: the first buffer is then min_size - consistent with the second buffer, which is
        /// handed out at min_size unclamped, and with getMultipartUploadMemory below, which prices every
        /// buffer at max(min_size, max_size).
        : first_size(std::min(std::max(settings_.max_single_size, settings_.min_size), std::max(settings_.min_size, settings_.max_size)))
        , second_size(settings_.min_size)
        , multiply_factor(settings_.multiply_factor)
        , multiply_threshold(settings_.multiply_parts_count_threshold)
        , max_size(settings_.max_size)
    {
        chassert(first_size > 0);
        chassert(second_size > 0);
        chassert(multiply_factor >= 1);
        chassert(multiply_threshold > 0);
        chassert(max_size > 0);
    }

    [[nodiscard]] size_t getBufferNumber() const override { return buffer_number; }

    [[nodiscard]] size_t getBufferSize() const override
    {
        chassert(buffer_number > 0);
        return current_size;
    }

    void nextBuffer() override
    {
        ++buffer_number;

        if (1 == buffer_number)
        {
            current_size = first_size;
            return;
        }

        if (2 == buffer_number)
            current_size = second_size;

        if (0 == ((buffer_number - 1) % multiply_threshold))
        {
            if (common::mulOverflow(current_size, multiply_factor, current_size))
                current_size = max_size;
            current_size = std::min(current_size, max_size);
        }
    }
};


BufferAllocationPolicy::~BufferAllocationPolicy() = default;

BufferAllocationPolicyPtr BufferAllocationPolicy::create(BufferAllocationPolicy::Settings settings_)
{
    if (settings_.strict_size > 0)
        return std::make_unique<FixedSizeBufferAllocationPolicy>(settings_);
    return std::make_unique<ExpBufferAllocationPolicy>(settings_);
}

UInt64 getEffectiveMaxInflightParts(UInt64 max_inflight_parts_for_one_file, bool parallel_part_upload_allowed)
{
    if (parallel_part_upload_allowed)
        return max_inflight_parts_for_one_file;
    return 1;
}

UInt64 getMultipartUploadInitialBufferSize(bool use_adaptive_write_buffer, UInt64 adaptive_write_buffer_initial_size)
{
    if (use_adaptive_write_buffer)
        return std::min<UInt64>(adaptive_write_buffer_initial_size, DBMS_DEFAULT_BUFFER_SIZE);
    return DBMS_DEFAULT_BUFFER_SIZE;
}

MultipartUploadMemory getMultipartUploadMemoryForBufferSize(const MultipartUploadMemory & memory, UInt64 buf_size)
{
    MultipartUploadMemory result = memory;
    if (result.initial_buffer_size_follows_caller)
        result.initial_buffer_size = std::min(result.initial_buffer_size, buf_size);
    return result;
}

MultipartUploadMemory getMultipartUploadMemoryForStream(
    const MultipartUploadMemory & memory, UInt64 buf_size, bool use_adaptive_write_buffer, UInt64 adaptive_write_buffer_initial_size)
{
    MultipartUploadMemory result = memory;
    result.initial_buffer_size = use_adaptive_write_buffer
        ? getMultipartUploadInitialBufferSize(true, adaptive_write_buffer_initial_size)
        : std::min<UInt64>(buf_size, DBMS_DEFAULT_BUFFER_SIZE);
    result.initial_buffer_size_follows_caller = !use_adaptive_write_buffer;
    return result;
}

namespace
{

/// How much more than `first_buffer_size` the first buffer of a writer holds when the writer starts with a buffer
/// of `initial_buffer_size` (see the comment in getMultipartUploadMemory).
UInt64 getFirstBufferRetainedExcess(UInt64 initial_buffer_size, UInt64 first_buffer_size)
{
    return initial_buffer_size > first_buffer_size ? initial_buffer_size - first_buffer_size : 0;
}

}

MultipartUploadMemory getMultipartUploadMemory(const BufferAllocationPolicy::Settings & settings, UInt64 max_inflight_parts_for_one_file)
{
    MultipartUploadMemory result;
    result.allocation_settings = settings;
    result.max_inflight_parts = max_inflight_parts_for_one_file;

    /// Mirror the two policies of create above. FixedSizeBufferAllocationPolicy hands out buffers of
    /// strict_size, the first one included. ExpBufferAllocationPolicy starts at
    /// min(max(max_single_size, min_size), max(min_size, max_size)) - clamp(max_single_size, min_size,
    /// max_size), defined for min_size > max_size too - hands out min_size (unclamped) as the second
    /// buffer, and grows later buffers up to max_size - so the largest buffer it can ever hand out is
    /// max(min_size, max_size), whatever max_single_size is. Including max_single_size here would overstate
    /// the ceiling when max_single_part_upload_size exceeds max_upload_part_size (a configuration
    /// validateUploadSettings accepts), rejecting wide remote merges for memory the writer can never
    /// allocate.
    UInt64 largest_buffer_size = settings.strict_size;
    if (settings.strict_size == 0)
        largest_buffer_size = std::max<UInt64>(settings.min_size, settings.max_size);

    if (max_inflight_parts_for_one_file == 0)
    {
        result.ceiling = MultipartUploadMemory::UNLIMITED;
        return result;
    }

    /// The buffer being filled plus the detached ones, all of them priced at the largest size the policy can
    /// hand out: by the time a writer holds max_inflight_parts_for_one_file parts in flight, the buffer it is
    /// filling has long grown past the first one. The extra buffer over the in-flight limit is not slack:
    /// WriteBufferFromS3::nextImpl detaches a full buffer and allocates the next one before submitting the
    /// first upload (it holds the part back until a second one exists), so two buffers are alive with nothing
    /// in flight at all, and TaskTracker::add erases a finished future as soon as the task notifies, while
    /// the task still owns its PartData for a moment longer. Saturate rather than wrap around - a
    /// configuration that allows an enormous number of in-flight parts is indistinguishable from an unlimited
    /// one here.
    /// The first buffer keeps the allocation of the buffer the writer starts with when that one is larger than
    /// the policy's first part: `allocateBuffer` only shrinks its logical size, and `Memory::resize` never gives
    /// the capacity back. The default initial_buffer_size is the largest one a writer can start with (callers
    /// can only lower it), so the ceiling stays an upper bound for every stream.
    UInt64 live_buffers = 0;
    if (__builtin_add_overflow(max_inflight_parts_for_one_file, static_cast<UInt64>(1), &live_buffers)
        || __builtin_mul_overflow(live_buffers, largest_buffer_size, &result.ceiling)
        || __builtin_add_overflow(result.ceiling, getFirstBufferRetainedExcess(result.initial_buffer_size, largest_buffer_size), &result.ceiling))
        result.ceiling = MultipartUploadMemory::UNLIMITED;

    return result;
}

namespace
{

/// Neither `WriteBufferFromS3` nor `WriteBufferFromAzureBlobStorage` allocates the allocation policy's first
/// buffer up front: both start from the buffer the caller asks for (`initial_buffer_size`, already capped at
/// `DBMS_DEFAULT_BUFFER_SIZE` as in the constructor), and `reallocateFirstBuffer` doubles that allocation -
/// capped by the policy's first buffer size - every time it fills up. Replay that growth, so that output
/// which does not even fill the first buffer is not priced at the whole first part size. Returns false when
/// the doubling overflows.
/// A buffer that the output fills exactly is grown (or detached) as well: the writer is always flushed after
/// the last byte (`MergeTreeWriterStream::preFinalize` finalizes the hashing wrappers, and
/// `HashingWriteBuffer::nextImpl` calls `next` of the file buffer), and `nextImpl` grows a full buffer even
/// when nothing more is written into it.
/// Whether `ExpBufferAllocationPolicy` hands out `buffer_size` for every buffer after the current one, the
/// `buffer_number`-th: from the second buffer on, the policy only multiplies the current size and clamps it to
/// `max_size`, so a size this step leaves unchanged stays forever.
bool isBufferSizeStable(const BufferAllocationPolicy::Settings & settings, size_t buffer_number, UInt64 buffer_size)
{
    if (buffer_number < 2)
        return false;
    UInt64 next_size = 0;
    if (__builtin_mul_overflow(buffer_size, static_cast<UInt64>(settings.multiply_factor), &next_size))
        next_size = std::numeric_limits<UInt64>::max();
    return std::min<UInt64>(next_size, settings.max_size) == buffer_size;
}

bool replayFirstBufferGrowth(UInt64 initial_buffer_size, UInt64 first_policy_buffer_size, UInt64 bytes_written, UInt64 & first_buffer_size)
{
    /// An empty initial buffer cannot be doubled; start the replay from one byte, which still reaches the
    /// same power-of-two sizes the writer would grow through.
    first_buffer_size = std::min<UInt64>(first_policy_buffer_size, std::max<UInt64>(initial_buffer_size, 1));
    while (bytes_written >= first_buffer_size && first_buffer_size < first_policy_buffer_size)
    {
        if (__builtin_mul_overflow(first_buffer_size, static_cast<UInt64>(2), &first_buffer_size))
            return false;
        first_buffer_size = std::min(first_buffer_size, first_policy_buffer_size);
    }
    return true;
}

}

UInt64 getMultipartUploadMemoryCeilingForWrittenBytes(const MultipartUploadMemory & memory, UInt64 bytes_written)
{
    if (memory.ceiling == 0 || bytes_written == 0)
        return memory.ceiling;

    /// An unlimited in-flight-part setting has no finite bound, regardless of which buffer tiers this
    /// amount of output can reach. In particular, do not turn it into one reachable buffer by calculating
    /// max_inflight_parts + 1 below: TaskTracker::waitTilInflightShrink does not constrain the number of
    /// detached buffers when this setting is zero.
    if (memory.ceiling == MultipartUploadMemory::UNLIMITED)
        return MultipartUploadMemory::UNLIMITED;

    const auto & settings = memory.allocation_settings;
    UInt64 largest_reachable_buffer = settings.strict_size;
    if (settings.strict_size != 0)
    {
        /// The writer does not allocate a strict-size first buffer up front. It starts with
        /// initial_buffer_size (at most DBMS_DEFAULT_BUFFER_SIZE) and doubles that allocation in nextImpl until it reaches strict_size.
        /// After that, each complete strict-size part can leave one detached or in-flight buffer behind
        /// while the next buffer is being filled. Do not charge more such buffers than the written data
        /// can reach, otherwise a small merge with a large strict upload part size is rejected for memory
        /// the writer cannot allocate.
        UInt64 first_buffer_size = 0;
        if (!replayFirstBufferGrowth(memory.initial_buffer_size, settings.strict_size, bytes_written, first_buffer_size))
            return MultipartUploadMemory::UNLIMITED;

        /// A first buffer the writer shrank from a larger initial buffer keeps that allocation (see
        /// getMultipartUploadMemory) until its upload releases it.
        const UInt64 first_buffer_excess = getFirstBufferRetainedExcess(memory.initial_buffer_size, first_buffer_size);
        if (bytes_written < first_buffer_size)
            return std::min(memory.ceiling, first_buffer_size + first_buffer_excess);

        /// Every full buffer, including one filled exactly by the last byte, is detached by the final flush,
        /// which then allocates the next buffer.
        /// Clamp before adding the buffer being filled, so that a saturated `bytes_written` with a one-byte
        /// part size does not wrap around to zero buffers.
        const UInt64 live_buffers = std::min(bytes_written / settings.strict_size, memory.max_inflight_parts) + 1;
        if (__builtin_mul_overflow(live_buffers, settings.strict_size, &largest_reachable_buffer)
            || __builtin_add_overflow(largest_reachable_buffer, first_buffer_excess, &largest_reachable_buffer))
            return MultipartUploadMemory::UNLIMITED;
        return std::min(memory.ceiling, largest_reachable_buffer);
    }
    else
    {
        auto policy = BufferAllocationPolicy::create(settings);
        policy->nextBuffer();
        const UInt64 first_policy_buffer_size = policy->getBufferSize();

        /// The first buffer is grown into, not allocated up front, exactly like in the strict-size branch
        /// above. While the output fits into it, that grown buffer is all the writer holds: nothing has been
        /// detached, so no policy-sized buffer exists yet. Charging the policy's first part here would
        /// over-reserve a small remote merge by the whole first tier - 32 MiB per stream with the default S3
        /// sizing - and close `merges_mutations_memory_usage_soft_limit` on memory the writer never allocates.
        UInt64 first_buffer_size = 0;
        if (!replayFirstBufferGrowth(memory.initial_buffer_size, first_policy_buffer_size, bytes_written, first_buffer_size))
            return MultipartUploadMemory::UNLIMITED;

        /// A first buffer the writer shrank from a larger initial buffer keeps that allocation (see
        /// getMultipartUploadMemory): it is replayed at its real capacity, not at its logical size.
        const UInt64 first_buffer_excess = getFirstBufferRetainedExcess(memory.initial_buffer_size, first_buffer_size);
        if (bytes_written < first_buffer_size)
            return std::min(memory.ceiling, first_buffer_size + first_buffer_excess);

        /// The buffer being filled coexists with up to max_inflight_parts earlier, detached or in-flight
        /// buffers (the extra slot over the in-flight limit is explained in getMultipartUploadMemory). Uploads
        /// do not complete in order: TaskTracker::waitTilInflightShrink drops whichever futures finish, so an
        /// old, large buffer (like the first one) can outlive later, smaller ones. Hence the live set is not
        /// the most recent buffers but, in the worst case, the largest earlier ones. The exponential policy
        /// can have several smaller buffers alive while the current buffer has reached a larger tier, so
        /// multiplying every live slot by the largest reached tier would over-reserve small merges. Replay
        /// the policy and keep the largest max_inflight_parts earlier buffers.
        const UInt64 max_earlier_buffers = memory.max_inflight_parts;
        std::priority_queue<UInt64, std::vector<UInt64>, std::greater<>> largest_earlier_buffers;
        UInt64 earlier_memory = 0;
        UInt64 peak_live_memory = 0;
        UInt64 written = 0;
        UInt64 buffer_size = first_policy_buffer_size;
        UInt64 buffer_memory = first_policy_buffer_size + first_buffer_excess;
        UInt64 buffer_number = 1;

        /// Detaches `count` full buffers of `size` bytes each: a buffer takes a free slot among the earlier
        /// buffers, or replaces the smallest earlier buffer if that one is smaller. The live memory never
        /// decreases. The work is bounded by the number of slots, not by `count`.
        auto detach_buffers = [&](UInt64 count, UInt64 size) -> bool
        {
            while (count > 0 && largest_earlier_buffers.size() < max_earlier_buffers)
            {
                largest_earlier_buffers.push(size);
                if (__builtin_add_overflow(earlier_memory, size, &earlier_memory))
                    return false;
                --count;
            }
            while (count > 0 && !largest_earlier_buffers.empty() && largest_earlier_buffers.top() < size)
            {
                earlier_memory += size - largest_earlier_buffers.top();
                largest_earlier_buffers.pop();
                largest_earlier_buffers.push(size);
                --count;
            }
            return true;
        };

        while (true)
        {
            UInt64 live_memory = 0;
            if (__builtin_add_overflow(earlier_memory, buffer_memory, &live_memory))
                return MultipartUploadMemory::UNLIMITED;
            peak_live_memory = std::max(peak_live_memory, live_memory);

            /// Nothing that follows can raise the result past the ceiling it is clamped to.
            if (peak_live_memory >= memory.ceiling)
                return memory.ceiling;

            /// Once the policy hands out the same buffer size forever, the rest of the replay is arithmetic:
            /// every further full buffer either takes a free slot among the earlier ones or replaces the
            /// smallest earlier buffer if it is larger, and the live memory never decreases. Finish it
            /// without replaying every buffer, so that an estimate for a merge writing terabytes through
            /// small upload parts takes as long as one for a small merge (the estimate runs under
            /// `currently_processing_in_background_mutex`).
            if (isBufferSizeStable(settings, buffer_number, buffer_size))
            {
                /// The current buffer and every full one after it are detached, except for the last one.
                UInt64 detached_buffers = (bytes_written - written) / buffer_size;
                const UInt64 free_slots = max_earlier_buffers - largest_earlier_buffers.size();
                const UInt64 filling_free_slots = std::min(detached_buffers, free_slots);
                UInt64 added_memory = 0;
                if (__builtin_mul_overflow(filling_free_slots, buffer_size, &added_memory)
                    || __builtin_add_overflow(earlier_memory, added_memory, &earlier_memory))
                    return MultipartUploadMemory::UNLIMITED;
                detached_buffers -= filling_free_slots;
                while (detached_buffers > 0 && !largest_earlier_buffers.empty() && largest_earlier_buffers.top() < buffer_size)
                {
                    earlier_memory += buffer_size - largest_earlier_buffers.top();
                    largest_earlier_buffers.pop();
                    --detached_buffers;
                }
                if (__builtin_add_overflow(earlier_memory, buffer_size, &live_memory))
                    return MultipartUploadMemory::UNLIMITED;
                peak_live_memory = std::max(peak_live_memory, live_memory);
                break;
            }

            if (buffer_number >= 2)
            {
                /// From the second buffer on, the policy keeps handing out the same size until the buffer whose
                /// number minus one is a multiple of `multiply_parts_count_threshold`. Process such a run of
                /// equal buffers at once: with a large threshold and small parts it can span millions of buffers.
                const UInt64 threshold = settings.multiply_parts_count_threshold;
                const UInt64 run_length = threshold - (buffer_number - 1) % threshold;
                const UInt64 full_buffers = (bytes_written - written) / buffer_size;
                if (full_buffers < run_length)
                {
                    /// The last buffer - partially filled, or allocated by the final flush after an exact fill -
                    /// is still of the same size.
                    if (!detach_buffers(full_buffers, buffer_size)
                        || __builtin_add_overflow(earlier_memory, buffer_size, &live_memory))
                        return MultipartUploadMemory::UNLIMITED;
                    peak_live_memory = std::max(peak_live_memory, live_memory);
                    break;
                }

                /// The last buffer of the run coexists with the earlier ones before it is detached as well.
                if (!detach_buffers(run_length - 1, buffer_size)
                    || __builtin_add_overflow(earlier_memory, buffer_size, &live_memory))
                    return MultipartUploadMemory::UNLIMITED;
                peak_live_memory = std::max(peak_live_memory, live_memory);
                if (!detach_buffers(1, buffer_size))
                    return MultipartUploadMemory::UNLIMITED;

                /// `full_buffers >= run_length`, so this does not exceed `bytes_written`.
                written += run_length * buffer_size;
                buffer_number += run_length;
                UInt64 next_size = 0;
                if (__builtin_mul_overflow(buffer_size, static_cast<UInt64>(settings.multiply_factor), &next_size))
                    next_size = std::numeric_limits<UInt64>::max();
                buffer_size = std::min<UInt64>(next_size, settings.max_size);
                buffer_memory = buffer_size;
                continue;
            }

            const UInt64 written_into_buffer = std::min(buffer_size, bytes_written - written);
            written += written_into_buffer;
            /// A buffer the output does not fill is the last one. One filled exactly by the last byte is still
            /// detached by the final flush, which allocates the next buffer.
            if (written_into_buffer < buffer_size)
                break;

            /// The filled buffer is detached; keep it if it is among the largest earlier ones.
            largest_earlier_buffers.push(buffer_memory);
            earlier_memory += buffer_memory;
            if (largest_earlier_buffers.size() > max_earlier_buffers)
            {
                earlier_memory -= largest_earlier_buffers.top();
                largest_earlier_buffers.pop();
            }

            policy->nextBuffer();
            buffer_number = policy->getBufferNumber();
            buffer_size = policy->getBufferSize();
            buffer_memory = buffer_size;
        }

        return std::min(memory.ceiling, peak_live_memory);
    }
}

}

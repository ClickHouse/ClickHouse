#pragma once

#include <Common/Exception.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <utility>

namespace DB
{
namespace ErrorCodes
{
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
}

/// Limits what all connections of a listener hold together in requests or responses, however slow the clients are.
class KafkaMemory
{
public:
    class Lease
    {
    public:
        Lease(KafkaMemory & memory_, size_t size_)
            : memory(&memory_)
            , bytes(size_)
        {
        }
        ~Lease() { shrink(0); }
        Lease(Lease && other) noexcept
            : memory(other.memory)
            , bytes(std::exchange(other.bytes, 0))
        {
        }
        Lease & operator=(Lease &&) = delete;

        size_t size() const { return bytes; }
        void shrink(size_t size_)
        {
            if (size_ >= bytes)
                return;
            {
                std::lock_guard lock(memory->mutex);
                memory->used -= bytes - size_;
            }
            bytes = size_;
            memory->released.notify_all();
        }

    private:
        KafkaMemory * memory;
        size_t bytes;
    };

    explicit KafkaMemory(size_t limit_)
        : limit(limit_)
    {
    }

    /// Waits until others release enough.
    Lease reserve(size_t size, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock(mutex);
        if (!released.wait_for(lock, timeout, [&] { return used == 0 || used + size <= limit; }))
            throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES, "Kafka clients have {} bytes in requests, the limit is {}", used, limit);
        used += size;
        return Lease(*this, size);
    }

    /// Does not wait. For those who already hold memory: if they waited for each other, nobody would release any.
    std::optional<Lease> tryReserve(size_t size)
    {
        std::lock_guard lock(mutex);
        if (used + size > limit)
            return {};
        used += size;
        return Lease(*this, size);
    }

    /// Does not wait. At least `min_size`, so that everyone makes progress.
    Lease reserveUpTo(size_t size, size_t min_size)
    {
        std::lock_guard lock(mutex);
        size = std::min(size, std::max(min_size, limit - std::min(limit, used)));
        used += size;
        return Lease(*this, size);
    }

private:
    const size_t limit;
    std::mutex mutex;
    std::condition_variable released;
    size_t used = 0;
};
}

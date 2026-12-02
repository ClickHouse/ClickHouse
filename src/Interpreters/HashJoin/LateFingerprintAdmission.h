#pragma once

#include <Interpreters/HashJoin/FingerprintProbeHistory.h>

#include <atomic>
#include <exception>
#include <mutex>

namespace DB
{

/// Revisit a volume decline once enough completed input has reached this frozen table.
class LateFingerprintAdmission
{
public:
    static constexpr uint64_t volume = 1U << 21;

    void start() { stage.store(Stage::Counting, std::memory_order_release); }

    void finishInitialDecision()
    {
        /// No other probe can pass initial selection until the caller leaves the once block.
        if (stage.load(std::memory_order_relaxed) == Stage::Idle)
            stage.store(Stage::Finished, std::memory_order_release);
    }

    bool mayNeedHistory() const
    {
        const auto current = stage.load(std::memory_order_relaxed);
        return current == Stage::Idle || current == Stage::Counting || current == Stage::Ready;
    }

    bool counting() const { return stage.load(std::memory_order_relaxed) == Stage::Counting; }

    uint64_t nextStreamNumber() { return next_stream.fetch_add(1, std::memory_order_relaxed); }

    void complete(FingerprintProbeHistory & stream, const FingerprintProbeCounts & block, uint64_t interval)
    {
        stream.pending.add(block);
        stream.completed_rows += block.rows;
        if (++stream.blocks < interval)
            return;

        std::lock_guard lock(mutex);
        if (counting())
        {
            total.add(stream.pending);
            if (total.rows >= volume)
                stage.store(Stage::Ready, std::memory_order_release);
        }
        stream.pending = {};
        stream.blocks = 0;
    }

    /// The release of Ready freezes the totals. One reader samples and constructs the index,
    /// while other readers can finish their blocks on the original cells.
    template <typename Evaluate>
    bool consider(bool can_sample, Evaluate && evaluate)
    {
        auto expected = stage.load(std::memory_order_acquire);
        if (expected == Stage::Failed)
            std::rethrow_exception(error);
        if (expected != Stage::Ready || !can_sample)
            return false;
        if (!stage.compare_exchange_strong(expected, Stage::Evaluating, std::memory_order_acq_rel))
        {
            if (expected == Stage::Failed)
                std::rethrow_exception(error);
            return false;
        }
        try
        {
            bool admitted = evaluate(total);
            stage.store(Stage::Finished, std::memory_order_release);
            return admitted;
        }
        catch (...)
        {
            error = std::current_exception();
            stage.store(Stage::Failed, std::memory_order_release);
            throw;
        }
    }

    /// Called once after all probe streams drain, when there are no concurrent completions.
    bool awaitingMoreInput() const
    {
        const auto current = stage.load(std::memory_order_acquire);
        return current == Stage::Counting || current == Stage::Ready;
    }

private:
    enum class Stage : uint8_t
    {
        Idle,
        Counting,
        Ready,
        Evaluating,
        Finished,
        Failed
    };
    std::atomic<Stage> stage{Stage::Idle};
    std::atomic<uint64_t> next_stream{0};
    std::mutex mutex;
    FingerprintProbeCounts total;
    std::exception_ptr error;
};

}

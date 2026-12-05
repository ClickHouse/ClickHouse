#pragma once

#include <cstddef>
#include <utility>
#include <atomic>
#include <base/defines.h>
#include <base/types.h>
#include <base/strong_typedef.h>

/** Allows to count number of simultaneously happening processes or current value of some metric.
  *  - for high-level profiling.
  *
  * See also ProfileEvents.h
  * ProfileEvents counts number of happened events - for example, how many times queries was executed.
  * CurrentMetrics counts number of simultaneously happening events - for example, number of currently executing queries, right now,
  *  or just current value of some metric - for example, replica delay in seconds.
  *
  * CurrentMetrics are updated instantly and are correct for any point in time.
  * For periodically (asynchronously) updated metrics, see .h
  */

namespace CurrentMetrics
{
    /// Hidden, which makes every `extern const Metric` hidden: they are defined in non-LTO `CurrentMetrics.cpp` and read without the GOT.
    struct __attribute__((__visibility__("hidden"))) MetricTag;
    /// Metric identifier (index in array).
    using Metric = StrongTypedef<size_t, MetricTag>;
    using Value = Int64;

    /// Get name of metric by identifier. Returns statically allocated string.
    const std::string_view & getName(Metric event);
    /// Get text description of metric by identifier. Returns statically allocated string.
    const std::string_view & getDocumentation(Metric event);

    /// Metric identifier -> current value of metric.
    extern std::atomic<Value> values[];

    /// Get index just after last metric identifier.
    extern const Metric num_metrics; /// NOLINT(used here)
    inline Metric end() { return num_metrics; }

    /// Set value of specified metric.
    inline void set(Metric metric, Value value)
    {
        values[metric].store(value, std::memory_order_relaxed);
    }

    /// Get value of specified metric.
    inline Value get(Metric metric)
    {
        return values[metric].load(std::memory_order_relaxed);
    }

    /// Add value for specified metric. You must subtract value later; or see class Increment below.
    inline void add(Metric metric, Value value = 1)
    {
        values[metric].fetch_add(value, std::memory_order_relaxed);
    }

    inline void sub(Metric metric, Value value = 1)
    {
        add(metric, -value);
    }

    inline bool cas(Metric metric, Value expected, Value desired)
    {
        return values[metric].compare_exchange_strong(expected, desired, std::memory_order_relaxed);
    }

    inline void max(Metric metric, Value value)
    {
        __atomic_fetch_max(reinterpret_cast<Value *>(&values[metric]), value, __ATOMIC_RELAXED);
    }

    /// For lifetime of object, add amount for specified metric. Then subtract.
    class Increment
    {
    private:
        std::atomic<Value> * what{};
        Value amount{};

        Increment(std::atomic<Value> * what_, Value amount_)
            : what(what_), amount(amount_)
        {
            *what += amount;
        }

    public:
        explicit Increment(Metric metric, Value amount_ = 1)
            : Increment(&values[metric], amount_)
        {
            // in src/Core/tests/gtest_BackgroundSchedulePool.cpp we create pool as
            // auto pool = BackgroundSchedulePool::create(4, 4, 0, CurrentMetrics::end(), CurrentMetrics::end(), "tests");
            // which leads as to creation of Increment with metric == CurrentMetrics::end()
            // actually this is not a real metric, however it is presented in CurrentMetrics::values array
            // so we are able to increment it and we should not assert here when metric == CurrentMetrics::end()
            chassert(metric <= CurrentMetrics::end());
        }

        ~Increment()
        {
            if (what)
                what->fetch_sub(amount, std::memory_order_relaxed);
        }

        Increment(Increment && old) noexcept
        {
            *this = std::move(old);
        }

        Increment & operator=(Increment && old) noexcept
        {
            if (this == &old)
                return *this;
            /// Release what this object holds, otherwise the amount is never subtracted.
            if (what)
                what->fetch_sub(amount, std::memory_order_relaxed);
            what = old.what;
            amount = old.amount;
            old.what = nullptr;
            return *this;
        }

        void changeTo(Value new_amount)
        {
            what->fetch_add(new_amount - amount, std::memory_order_relaxed);
            amount = new_amount;
        }

        void sub(Value value = 1)
        {
            what->fetch_sub(value, std::memory_order_relaxed);
            amount -= value;
        }

        void add(Value value = 1)
        {
            what->fetch_add(value, std::memory_order_relaxed);
            amount += value;
        }

        /// Subtract value before destructor.
        void destroy()
        {
            what->fetch_sub(amount, std::memory_order_relaxed);
            what = nullptr;
        }
    };
}

#pragma once

#include <cfloat>
#include <cmath>
#include <cstring>
#include <numeric>
#include <IO/ArraysLittleEndian.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <boost/math/distributions/fisher_f.hpp>
#include <boost/math/distributions/normal.hpp>
#include <boost/math/distributions/students_t.hpp>
#include <Common/TargetSpecific.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/arithmeticOverflow.h>
#include <base/sanitizer_defs.h>
#include <Common/NaNUtils.h>

namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

/// The moments are little-endian in the state of an aggregate function, on every platform:
/// the state is stored in tables and sent to other servers.
template <typename... Ts>
void writeMoments(WriteBuffer & buf, const Ts &... moments)
{
    (writeBinaryLittleEndian(moments, buf), ...);
}

template <typename... Ts>
void readMoments(ReadBuffer & buf, Ts &... moments)
{
    (readBinaryLittleEndian(moments, buf), ...);
}

/// Zeroes the value's bit pattern when the flag is not set. Unlike multiplying by the
/// flag, this keeps NaN/Inf values in discarded rows from poisoning the accumulators.
/// Unlike a branch or a ternary select, it is if-converted and vectorized.
template <typename T>
NO_SANITIZE_UNSIGNED_OVERFLOW
inline T ALWAYS_INLINE maskFloatingPoint(T x, bool keep)
{
    using EquivalentInteger = std::conditional_t<sizeof(T) == 4, UInt32, UInt64>;
    EquivalentInteger bits;
    std::memcpy(&bits, &x, sizeof(T));
    bits &= EquivalentInteger(!keep) - 1;
    std::memcpy(&x, &bits, sizeof(T));
    return x;
}


/**
    Calculating univariate central moments
    Levels:
        level 2 (pop & samp): var, stddev
        level 3: skewness
        level 4: kurtosis
    References:
        https://en.wikipedia.org/wiki/Moment_(mathematics)
        https://en.wikipedia.org/wiki/Skewness
        https://en.wikipedia.org/wiki/Kurtosis
*/
template <typename T, size_t _level>
struct VarMoments
{
    T m[_level + 1]{};

    void add(T x)
    {
        ++m[0];
        m[1] += x;
        m[2] += x * x;
        if constexpr (_level >= 3) m[3] += x * x * x;
        if constexpr (_level >= 4) m[4] += x * x * x * x;
    }

    /// How many partial accumulators the vectorized kernels below unroll into.
    /// FP addition is not associative, so the compiler cannot unroll the reduction
    /// itself; this exact factor is what clang needs to vectorize the loops.
    static constexpr size_t unroll_count = 128 / sizeof(T);

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value>
    void NO_INLINE
    ), addManyImpl, MULTITARGET_FUNCTION_BODY((const Value * __restrict ptr, size_t row_begin, size_t row_end) /// NOLINT
    {
        T partials[_level][unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                T x = static_cast<T>(ptr[i + j]);
                partials[0][j] += x;
                partials[1][j] += x * x;
                if constexpr (_level >= 3) partials[2][j] += x * x * x;
                if constexpr (_level >= 4) partials[3][j] += x * x * x * x;
            }
        }
        m[0] += static_cast<T>(i - row_begin);
        for (size_t k = 1; k <= _level; ++k)
            for (size_t j = 0; j < unroll_count; ++j)
                m[k] += partials[k - 1][j];
        for (; i < row_end; ++i)
            add(static_cast<T>(ptr[i]));
    })
    )

    template <typename Value>
    void addMany(const Value * __restrict ptr, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyImpl_x86_64_v4(ptr, row_begin, row_end);
            return;
        }
#endif

        addManyImpl(ptr, row_begin, row_end);
    }

    /// `addManyImpl` for elements that carry a scale: the division happens inside the accumulation
    /// loop. Only callers on targets without x86-64's register pressure use this - see
    /// `AggregateFunctionVarianceSimple::addBatchSinglePlace` - so there is no multitarget variant.
    /// One was tried: on `x86-64-v4` it does get `vcvtqq2pd` on `zmm` and stops spilling, but it
    /// still vectorizes only half its lanes and measured slower than converting into a buffer.
    template <typename Value>
    void NO_INLINE addManyDividedImpl(const Value * __restrict ptr, T divisor, size_t row_begin, size_t row_end)
    {
        T partials[_level][unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                T x = static_cast<T>(ptr[i + j].value) / divisor;
                partials[0][j] += x;
                partials[1][j] += x * x;
                if constexpr (_level >= 3) partials[2][j] += x * x * x;
                if constexpr (_level >= 4) partials[3][j] += x * x * x * x;
            }
        }
        m[0] += static_cast<T>(i - row_begin);
        for (size_t k = 1; k <= _level; ++k)
            for (size_t j = 0; j < unroll_count; ++j)
                m[k] += partials[k - 1][j];
        for (; i < row_end; ++i)
            add(static_cast<T>(ptr[i].value) / divisor);
    }

    template <typename Value>
    void addManyDivided(const Value * __restrict ptr, T divisor, size_t row_begin, size_t row_end)
    {
        addManyDividedImpl(ptr, divisor, row_begin, row_end);
    }

    /// `addManyConditionalImpl` for elements that carry a scale, with the same placement rule and
    /// the same absence of a multitarget variant as `addManyDividedImpl`.
    template <typename Value, bool add_if_zero>
    void NO_INLINE addManyConditionalDividedImpl(
        const Value * __restrict ptr, T divisor, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end)
    {
        T partials[_level + 1][unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                bool keep = !condition_map[i + j] == add_if_zero;
                T x = maskFloatingPoint(static_cast<T>(ptr[i + j].value) / divisor, keep);
                partials[0][j] += keep;
                partials[1][j] += x;
                partials[2][j] += x * x;
                if constexpr (_level >= 3) partials[3][j] += x * x * x;
                if constexpr (_level >= 4) partials[4][j] += x * x * x * x;
            }
        }
        for (size_t k = 0; k <= _level; ++k)
            for (size_t j = 0; j < unroll_count; ++j)
                m[k] += partials[k][j];
        for (; i < row_end; ++i)
            if (!condition_map[i] == add_if_zero)
                add(static_cast<T>(ptr[i].value) / divisor);
    }

    template <typename Value, bool add_if_zero>
    void addManyConditionalDivided(
        const Value * __restrict ptr, T divisor, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end)
    {
        addManyConditionalDividedImpl<Value, add_if_zero>(ptr, divisor, condition_map, row_begin, row_end);
    }

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value, bool add_if_zero>
    void NO_INLINE
    ), addManyConditionalImpl, MULTITARGET_FUNCTION_BODY((const Value * __restrict ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end) /// NOLINT
    {
        T partials[_level + 1][unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                bool keep = !condition_map[i + j] == add_if_zero;
                T x = maskFloatingPoint(static_cast<T>(ptr[i + j]), keep);
                partials[0][j] += keep;
                partials[1][j] += x;
                partials[2][j] += x * x;
                if constexpr (_level >= 3) partials[3][j] += x * x * x;
                if constexpr (_level >= 4) partials[4][j] += x * x * x * x;
            }
        }
        for (size_t k = 0; k <= _level; ++k)
            for (size_t j = 0; j < unroll_count; ++j)
                m[k] += partials[k][j];
        for (; i < row_end; ++i)
            if (!condition_map[i] == add_if_zero)
                add(static_cast<T>(ptr[i]));
    })
    )

    template <typename Value, bool add_if_zero>
    void addManyConditional(const Value * __restrict ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyConditionalImpl_x86_64_v4<Value, add_if_zero>(ptr, condition_map, row_begin, row_end);
            return;
        }
#endif

        addManyConditionalImpl<Value, add_if_zero>(ptr, condition_map, row_begin, row_end);
    }

    void merge(const VarMoments & rhs)
    {
        m[0] += rhs.m[0];
        m[1] += rhs.m[1];
        m[2] += rhs.m[2];
        if constexpr (_level >= 3) m[3] += rhs.m[3];
        if constexpr (_level >= 4) m[4] += rhs.m[4];
    }

    void write(WriteBuffer & buf) const
    {
        for (const T & moment : m)
            writeMoments(buf, moment);
    }

    void read(ReadBuffer & buf)
    {
        for (T & moment : m)
            readMoments(buf, moment);
    }

    [[nodiscard]] T get() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Variation moments should be obtained by either 'getSample' or 'getPopulation' method");
    }

    [[nodiscard]] T getPopulation() const
    {
        if (m[0] == 0)
            return std::numeric_limits<T>::quiet_NaN();

        /// Due to numerical errors, the result can be slightly less than zero,
        /// but it should be impossible. Trim to zero. A NaN (from a NaN or an infinity in the data) is kept:
        /// `std::max` would turn it into zero.
        T result = (m[2] - m[1] * m[1] / m[0]) / m[0];
        return isNaN(result) ? result : std::max(T{}, result);
    }

    [[nodiscard]] T getSample() const
    {
        if (m[0] <= 1)
            return std::numeric_limits<T>::quiet_NaN();
        T result = (m[2] - m[1] * m[1] / m[0]) / (m[0] - 1);
        return isNaN(result) ? result : std::max(T{}, result);
    }

    [[nodiscard]] T getMoment3() const
    {
        if constexpr (_level < 3)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Variation moments should be obtained by either 'getSample' or 'getPopulation' method");
        }
        else
        {
            if (m[0] == 0)
                return std::numeric_limits<T>::quiet_NaN();
            // to avoid accuracy problem
            if (m[0] == 1)
                return 0;
            /// \[ \frac{1}{m_0} (m_3 - (3 * m_2 - \frac{2 * {m_1}^2}{m_0}) * \frac{m_1}{m_0});\]
            return (m[3]
                - (3 * m[2]
                    - 2 * m[1] * m[1] / m[0]
                ) * m[1] / m[0]
            ) / m[0];
        }
    }

    [[nodiscard]] T getMoment4() const
    {
        if constexpr (_level < 4)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Variation moments should be obtained by either 'getSample' or 'getPopulation' method");
        }
        else
        {
            if (m[0] == 0)
                return std::numeric_limits<T>::quiet_NaN();
            // to avoid accuracy problem
            if (m[0] == 1)
                return 0;
            /// \[ \frac{1}{m_0}(m_4 - (4 * m_3 - (6 * m_2 - \frac{3 * m_1^2}{m_0} ) \frac{m_1}{m_0})\frac{m_1}{m_0})\]
            return (m[4]
                - (4 * m[3]
                    - (6 * m[2]
                        - 3 * m[1] * m[1] / m[0]
                    ) * m[1] / m[0]
                ) * m[1] / m[0]
            ) / m[0];
        }
    }
};


/**
    Calculating multivariate central moments
    Levels:
        level 2 (pop & samp): covar
    References:
        https://en.wikipedia.org/wiki/Moment_(mathematics)
*/
template <typename T>
struct CovarMoments
{
    T m0{};
    T x1{};
    T y1{};
    T xy{};

    void add(T x, T y)
    {
        ++m0;
        x1 += x;
        y1 += y;
        xy += x * y;
    }

    static constexpr size_t unroll_count = 128 / sizeof(T);

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value1, typename Value2>
    void NO_INLINE
    ), addManyImpl, MULTITARGET_FUNCTION_BODY((const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, size_t row_begin, size_t row_end) /// NOLINT
    {
        T px[unroll_count]{};
        T py[unroll_count]{};
        T pxy[unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                T x = static_cast<T>(x_ptr[i + j]);
                T y = static_cast<T>(y_ptr[i + j]);
                px[j] += x;
                py[j] += y;
                pxy[j] += x * y;
            }
        }
        m0 += static_cast<T>(i - row_begin);
        for (size_t j = 0; j < unroll_count; ++j)
        {
            x1 += px[j];
            y1 += py[j];
            xy += pxy[j];
        }
        for (; i < row_end; ++i)
            add(static_cast<T>(x_ptr[i]), static_cast<T>(y_ptr[i]));
    })
    )

    template <typename Value1, typename Value2>
    void addMany(const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyImpl_x86_64_v4(x_ptr, y_ptr, row_begin, row_end);
            return;
        }
#endif

        addManyImpl(x_ptr, y_ptr, row_begin, row_end);
    }

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value1, typename Value2, bool add_if_zero>
    void NO_INLINE
    ), addManyConditionalImpl, MULTITARGET_FUNCTION_BODY((const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end) /// NOLINT
    {
        T p0[unroll_count]{};
        T px[unroll_count]{};
        T py[unroll_count]{};
        T pxy[unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                bool keep = !condition_map[i + j] == add_if_zero;
                T x = maskFloatingPoint(static_cast<T>(x_ptr[i + j]), keep);
                T y = maskFloatingPoint(static_cast<T>(y_ptr[i + j]), keep);
                p0[j] += keep;
                px[j] += x;
                py[j] += y;
                pxy[j] += x * y;
            }
        }
        for (size_t j = 0; j < unroll_count; ++j)
        {
            m0 += p0[j];
            x1 += px[j];
            y1 += py[j];
            xy += pxy[j];
        }
        for (; i < row_end; ++i)
            if (!condition_map[i] == add_if_zero)
                add(static_cast<T>(x_ptr[i]), static_cast<T>(y_ptr[i]));
    })
    )

    template <typename Value1, typename Value2, bool add_if_zero>
    void addManyConditional(const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyConditionalImpl_x86_64_v4<Value1, Value2, add_if_zero>(x_ptr, y_ptr, condition_map, row_begin, row_end);
            return;
        }
#endif

        addManyConditionalImpl<Value1, Value2, add_if_zero>(x_ptr, y_ptr, condition_map, row_begin, row_end);
    }

    void merge(const CovarMoments & rhs)
    {
        m0 += rhs.m0;
        x1 += rhs.x1;
        y1 += rhs.y1;
        xy += rhs.xy;
    }

    void write(WriteBuffer & buf) const
    {
        writeMoments(buf, m0, x1, y1, xy);
    }

    void read(ReadBuffer & buf)
    {
        readMoments(buf, m0, x1, y1, xy);
    }

    [[nodiscard]] T get() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Covariation moments should be obtained by either 'getSample' or 'getPopulation' method");
    }

    [[nodiscard]] T getMoment3() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Covariation moments should be obtained by either 'getSample' or 'getPopulation' method");
    }

    [[nodiscard]] T getMoment4() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Covariation moments should be obtained by either 'getSample' or 'getPopulation' method");
    }

    [[nodiscard]] T NO_SANITIZE_UNDEFINED getPopulation() const
    {
        return (xy - x1 * y1 / m0) / m0;
    }

    [[nodiscard]] T NO_SANITIZE_UNDEFINED getSample() const
    {
        if (m0 == 0)
            return std::numeric_limits<T>::quiet_NaN();
        return (xy - x1 * y1 / m0) / (m0 - 1);
    }
};

template <typename T>
struct CorrMoments
{
    T m0{};
    T x1{};
    T y1{};
    T xy{};
    T x2{};
    T y2{};

    void add(T x, T y)
    {
        ++m0;
        x1 += x;
        y1 += y;
        xy += x * y;
        x2 += x * x;
        y2 += y * y;
    }

    static constexpr size_t unroll_count = 128 / sizeof(T);

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value1, typename Value2>
    void NO_INLINE
    ), addManyImpl, MULTITARGET_FUNCTION_BODY((const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, size_t row_begin, size_t row_end) /// NOLINT
    {
        T px[unroll_count]{};
        T py[unroll_count]{};
        T pxy[unroll_count]{};
        T px2[unroll_count]{};
        T py2[unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                T x = static_cast<T>(x_ptr[i + j]);
                T y = static_cast<T>(y_ptr[i + j]);
                px[j] += x;
                py[j] += y;
                pxy[j] += x * y;
                px2[j] += x * x;
                py2[j] += y * y;
            }
        }
        m0 += static_cast<T>(i - row_begin);
        for (size_t j = 0; j < unroll_count; ++j)
        {
            x1 += px[j];
            y1 += py[j];
            xy += pxy[j];
            x2 += px2[j];
            y2 += py2[j];
        }
        for (; i < row_end; ++i)
            add(static_cast<T>(x_ptr[i]), static_cast<T>(y_ptr[i]));
    })
    )

    template <typename Value1, typename Value2>
    void addMany(const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyImpl_x86_64_v4(x_ptr, y_ptr, row_begin, row_end);
            return;
        }
#endif

        addManyImpl(x_ptr, y_ptr, row_begin, row_end);
    }

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value1, typename Value2, bool add_if_zero>
    void NO_INLINE
    ), addManyConditionalImpl, MULTITARGET_FUNCTION_BODY((const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end) /// NOLINT
    {
        T p0[unroll_count]{};
        T px[unroll_count]{};
        T py[unroll_count]{};
        T pxy[unroll_count]{};
        T px2[unroll_count]{};
        T py2[unroll_count]{};
        size_t i = row_begin;
        for (; i + unroll_count <= row_end; i += unroll_count)
        {
            for (size_t j = 0; j < unroll_count; ++j)
            {
                bool keep = !condition_map[i + j] == add_if_zero;
                T x = maskFloatingPoint(static_cast<T>(x_ptr[i + j]), keep);
                T y = maskFloatingPoint(static_cast<T>(y_ptr[i + j]), keep);
                p0[j] += keep;
                px[j] += x;
                py[j] += y;
                pxy[j] += x * y;
                px2[j] += x * x;
                py2[j] += y * y;
            }
        }
        for (size_t j = 0; j < unroll_count; ++j)
        {
            m0 += p0[j];
            x1 += px[j];
            y1 += py[j];
            xy += pxy[j];
            x2 += px2[j];
            y2 += py2[j];
        }
        for (; i < row_end; ++i)
            if (!condition_map[i] == add_if_zero)
                add(static_cast<T>(x_ptr[i]), static_cast<T>(y_ptr[i]));
    })
    )

    template <typename Value1, typename Value2, bool add_if_zero>
    void addManyConditional(const Value1 * __restrict x_ptr, const Value2 * __restrict y_ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyConditionalImpl_x86_64_v4<Value1, Value2, add_if_zero>(x_ptr, y_ptr, condition_map, row_begin, row_end);
            return;
        }
#endif

        addManyConditionalImpl<Value1, Value2, add_if_zero>(x_ptr, y_ptr, condition_map, row_begin, row_end);
    }

    void merge(const CorrMoments & rhs)
    {
        m0 += rhs.m0;
        x1 += rhs.x1;
        y1 += rhs.y1;
        xy += rhs.xy;
        x2 += rhs.x2;
        y2 += rhs.y2;
    }

    void write(WriteBuffer & buf) const
    {
        writeMoments(buf, m0, x1, y1, xy, x2, y2);
    }

    void read(ReadBuffer & buf)
    {
        readMoments(buf, m0, x1, y1, xy, x2, y2);
    }

    [[nodiscard]] T NO_SANITIZE_UNDEFINED get() const
    {
        return (m0 * xy - x1 * y1) / std::sqrt((m0 * x2 - x1 * x1) * (m0 * y2 - y1 * y1));
    }

    [[nodiscard]] T getSample() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Correlation moments should be obtained by the 'get' method");
    }

    [[nodiscard]] T getPopulation() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Correlation moments should be obtained by the 'get' method");
    }

    [[nodiscard]] T getMoment3() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Correlation moments should be obtained by either 'getSample' or 'getPopulation' method");
    }

    [[nodiscard]] T getMoment4() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Correlation moments should be obtained by either 'getSample' or 'getPopulation' method");
    }
};

/// Data for calculation of Student and Welch T-Tests.
template <typename T>
struct TTestMoments
{
    T nx{};
    T ny{};
    T x1{};
    T y1{};
    T x2{};
    T y2{};

    void addX(T value)
    {
        ++nx;
        x1 += value;
        x2 += value * value;
    }

    void addY(T value)
    {
        ++ny;
        y1 += value;
        y2 += value * value;
    }

    void merge(const TTestMoments & rhs)
    {
        nx += rhs.nx;
        ny += rhs.ny;
        x1 += rhs.x1;
        y1 += rhs.y1;
        x2 += rhs.x2;
        y2 += rhs.y2;
    }

    void write(WriteBuffer & buf) const
    {
        writeMoments(buf, nx, ny, x1, y1, x2, y2);
    }

    void read(ReadBuffer & buf)
    {
        readMoments(buf, nx, ny, x1, y1, x2, y2);
    }

    [[nodiscard]] Float64 getMeanX() const
    {
        return x1 / nx;
    }

    [[nodiscard]] Float64 getMeanY() const
    {
        return y1 / ny;
    }

    [[nodiscard]] Float64 getStandardError() const
    {
        /// The original formulae looks like  \frac{1}{size_x - 1} \sum_{i = 1}^{size_x}{(x_i - \bar{x}) ^ 2}
        /// But we made some mathematical transformations not to store original sequences.
        /// Also we dropped sqrt, because later it will be squared later.
        Float64 mean_x = getMeanX();
        Float64 mean_y = getMeanY();

        Float64 sx2 = (x2 + nx * mean_x * mean_x - 2 * mean_x * x1) / (nx - 1);
        Float64 sy2 = (y2 + ny * mean_y * mean_y - 2 * mean_y * y1) / (ny - 1);

        return std::sqrt(sx2 / nx + sy2 / ny);
    }

    [[nodiscard]] std::pair<Float64, Float64> getConfidenceIntervals(Float64 confidence_level, Float64 degrees_of_freedom, Float64 se) const
    {
        Float64 mean_x = getMeanX();
        Float64 mean_y = getMeanY();

        boost::math::students_t dist(degrees_of_freedom);
        Float64 t = boost::math::quantile(boost::math::complement(dist, (1.0 - confidence_level) / 2.0));
        Float64 mean_diff = mean_x - mean_y;
        Float64 ci_low = mean_diff - t * se;
        Float64 ci_high = mean_diff + t * se;

        return {ci_low, ci_high};
    }

    [[nodiscard]] bool isEssentiallyConstant() const
    {
        return getStandardError() < 10 * DBL_EPSILON * std::max(std::abs(getMeanX()), std::abs(getMeanY()));
    }
};

/// Data for calculation of One-Sample T-Tests.
template <typename T>
struct OneSampleTTestMoments
{
    T n{};      // sample size
    T x1{};     // sum of values
    T x2{};     // sum of squared values
    Float64 population_mean = 0.0;  // known population mean

    void add(T value)
    {
        ++n;
        x1 += value;
        x2 += value * value;
    }

    void setPopulationMean(Float64 mean)
    {
        population_mean = mean;
    }

    void merge(const OneSampleTTestMoments & rhs)
    {
        /// The population mean is set by the first value a state sees, so a state without values does not
        /// have it yet. A merge usually starts from such a state (`-Merge`, `finalizeAggregation`,
        /// `WITH TOTALS`, the results of several shards or parts), which has to take the mean from the
        /// state it is merged with: otherwise the test is done against zero. It is the same for all the
        /// states of one aggregation, so a state that already has values keeps its own.
        if (n == 0 && rhs.n != 0)
            population_mean = rhs.population_mean;

        n += rhs.n;
        x1 += rhs.x1;
        x2 += rhs.x2;
    }

    void write(WriteBuffer & buf) const
    {
        writeMoments(buf, n, x1, x2, population_mean);
    }

    void read(ReadBuffer & buf)
    {
        readMoments(buf, n, x1, x2, population_mean);
    }

    [[nodiscard]] Float64 getMean() const
    {
        return x1 / n;
    }

    [[nodiscard]] Float64 getVariance() const
    {
        if (n <= 1)
            return std::numeric_limits<Float64>::quiet_NaN();
        Float64 mean = getMean();
        return (x2 + n * mean * mean - 2 * mean * x1) / (n - 1);
    }

    [[nodiscard]] Float64 getStandardError() const
    {
        Float64 variance = getVariance();
        return std::sqrt(variance / n);
    }

    [[nodiscard]] Float64 getTStatistic() const
    {
        Float64 sample_mean = getMean();
        Float64 standard_error = getStandardError();
        return (sample_mean - population_mean) / standard_error;
    }

    [[nodiscard]] Float64 getDegreesOfFreedom() const
    {
        return n - 1;
    }

    [[nodiscard]] std::pair<Float64, Float64> getConfidenceIntervals(Float64 confidence_level) const
    {
        Float64 sample_mean = getMean();
        Float64 standard_error = getStandardError();
        Float64 degrees_of_freedom = getDegreesOfFreedom();

        boost::math::students_t dist(degrees_of_freedom);
        Float64 t = boost::math::quantile(boost::math::complement(dist, (1.0 - confidence_level) / 2.0));

        Float64 ci_low = sample_mean - t * standard_error;
        Float64 ci_high = sample_mean + t * standard_error;

        return {ci_low, ci_high};
    }

    [[nodiscard]] bool isEssentiallyConstant() const
    {
        Float64 standard_error = getStandardError();
        return standard_error < 10 * DBL_EPSILON * std::abs(getMean());
    }

    [[nodiscard]] bool hasEnoughObservations() const
    {
        return n > 1;
    }
};

template <typename T>
struct ZTestMoments
{
    T nx{};
    T ny{};
    T x1{};
    T y1{};

    void addX(T value)
    {
        ++nx;
        x1 += value;
    }

    void addY(T value)
    {
        ++ny;
        y1 += value;
    }

    void merge(const ZTestMoments & rhs)
    {
        nx += rhs.nx;
        ny += rhs.ny;
        x1 += rhs.x1;
        y1 += rhs.y1;
    }

    void write(WriteBuffer & buf) const
    {
        writeMoments(buf, nx, ny, x1, y1);
    }

    void read(ReadBuffer & buf)
    {
        readMoments(buf, nx, ny, x1, y1);
    }

    [[nodiscard]] Float64 getMeanX() const
    {
        return x1 / nx;
    }

    [[nodiscard]] Float64 getMeanY() const
    {
        return y1 / ny;
    }

    [[nodiscard]] Float64 getStandardError(Float64 pop_var_x, Float64 pop_var_y) const
    {
        /// \sqrt{\frac{\sigma_{1}^{2}}{n_{1}} + \frac{\sigma_{2}^{2}}{n_{2}}}
        return std::sqrt(pop_var_x / nx + pop_var_y / ny);
    }

    [[nodiscard]] std::pair<Float64, Float64> getConfidenceIntervals(Float64 pop_var_x, Float64 pop_var_y, Float64 confidence_level) const
    {
        /// (\bar{x_{1}} - \bar{x_{2}}) \pm zscore \times \sqrt{\frac{\sigma_{1}^{2}}{n_{1}} + \frac{\sigma_{2}^{2}}{n_{2}}}
        Float64 mean_x = getMeanX();
        Float64 mean_y = getMeanY();

        Float64 z = boost::math::quantile(boost::math::complement(
            boost::math::normal(0.0, 1.0), (1.0 - confidence_level) / 2.0));
        Float64 se = getStandardError(pop_var_x, pop_var_y);
        Float64 ci_low = (mean_x - mean_y) - z * se;
        Float64 ci_high = (mean_x - mean_y) + z * se;

        return {ci_low, ci_high};
    }
};

template <typename T>
struct AnalysisOfVarianceMoments
{
    constexpr static size_t MAX_GROUPS_NUMBER = 1024 * 1024;

    /// Sums of values within a group
    VectorWithMemoryTracking<T> xs1{};
    /// Sums of squared values within a group
    VectorWithMemoryTracking<T> xs2{};
    /// Sizes of each group. Total number of observations is just a sum of all these values
    VectorWithMemoryTracking<size_t> ns{};

    void resizeIfNeeded(size_t possible_size)
    {
        if (xs1.size() >= possible_size)
            return;

        if (possible_size > MAX_GROUPS_NUMBER)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many groups for analysis of variance (should be no more than {}, got {})",
                            MAX_GROUPS_NUMBER, possible_size);

        xs1.resize(possible_size, 0.0);
        xs2.resize(possible_size, 0.0);
        ns.resize(possible_size, 0);
    }

    void add(T value, size_t group)
    {
        if (group == std::numeric_limits<size_t>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many groups for analysis of variance (should be no more than {}, got {})",
                MAX_GROUPS_NUMBER, group);

        resizeIfNeeded(group + 1);
        xs1[group] += value;
        xs2[group] += value * value;
        ns[group] += 1;
    }

    [[nodiscard]] size_t getTotalCount() const
    {
        size_t total = 0;
        for (const size_t n : ns)
        {
            if (common::addOverflow(total, n, total))
                throw Exception(
                    ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                    "The total number of rows in a state of aggregate function analysisOfVariance does not fit into UInt64");
        }
        return total;
    }

    void merge(const AnalysisOfVarianceMoments & rhs)
    {
        for (size_t i = 0; i < rhs.ns.size(); ++i)
        {
            const size_t count = i < ns.size() ? ns[i] : 0;
            size_t merged_count = 0;
            if (common::addOverflow(count, rhs.ns[i], merged_count))
                throw Exception(
                    ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                    "Cannot merge states of aggregate function analysisOfVariance: the number of rows in group {} ({} + {}) does not fit into UInt64",
                    i,
                    count,
                    rhs.ns[i]);
        }

        resizeIfNeeded(rhs.xs1.size());
        for (size_t i = 0; i < rhs.xs1.size(); ++i)
        {
            xs1[i] += rhs.xs1[i];
            xs2[i] += rhs.xs2[i];
            ns[i] += rhs.ns[i];
        }
    }

    void write(WriteBuffer & buf) const
    {
        writeVectorLittleEndian(xs1, buf);
        writeVectorLittleEndian(xs2, buf);
        writeVectorLittleEndian(ns, buf);
    }

    void read(ReadBuffer & buf)
    {
        /// add and merge cap the group count at MAX_GROUPS_NUMBER via resizeIfNeeded, but read
        /// trusts the serialized lengths. Enforce the same bound here, before the vectors are
        /// resized, so a crafted state cannot exceed the aggregate's own invariant.
        readVectorLittleEndian(xs1, buf, MAX_GROUPS_NUMBER);
        readVectorLittleEndian(xs2, buf, MAX_GROUPS_NUMBER);
        readVectorLittleEndian(ns, buf, MAX_GROUPS_NUMBER);

        /// The three vectors hold one entry per group and must stay equal in length.
        /// The finalize path iterates up to xs1.size() and indexes xs2 and ns with the
        /// same position, so a state with mismatched lengths reads out of bounds.
        if (xs1.size() != xs2.size() || xs1.size() != ns.size())
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Sizes of nested arrays in analysisOfVariance state do not match: {}, {}, {}",
                xs1.size(),
                xs2.size(),
                ns.size());
    }

    [[nodiscard]] Float64 getMeanAll() const
    {
        const auto n = getTotalCount();
        if (n == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There are no observations to calculate mean value");

        return std::accumulate(xs1.begin(), xs1.end(), 0.0) / static_cast<Float64>(n);
    }

    [[nodiscard]] Float64 getMeanGroup(size_t group) const
    {
        if (ns[group] == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no observations for group {}", group);

        return xs1[group] / static_cast<T>(ns[group]);
    }

    [[nodiscard]] Float64 getBetweenGroupsVariation() const
    {
        Float64 res = 0;
        auto mean = getMeanAll();

        for (size_t i = 0; i < xs1.size(); ++i)
        {
            auto group_mean = getMeanGroup(i);
            res += static_cast<Float64>(ns[i]) * (group_mean - mean) * (group_mean - mean);
        }
        return res;
    }

    [[nodiscard]] Float64 getWithinGroupsVariation() const
    {
        Float64 res = 0;
        for (size_t i = 0; i < xs1.size(); ++i)
        {
            auto group_mean = getMeanGroup(i);
            res += xs2[i] + static_cast<Float64>(ns[i]) * group_mean * group_mean - 2 * group_mean * xs1[i];
        }
        return res;
    }

    [[nodiscard]] Float64 getFStatistic() const
    {
        const auto k = xs1.size();
        const auto n = getTotalCount();

        if (k == 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There should be more than one group to calculate f-statistics");

        if (k == n)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is only one observation in each group");

        return (getBetweenGroupsVariation() * static_cast<double>(n - k)) / (getWithinGroupsVariation() * static_cast<double>(k - 1));
    }

    [[nodiscard]] Float64 getPValue(Float64 f_statistic) const
    {
        if (unlikely(!std::isfinite(f_statistic)))
            return std::numeric_limits<Float64>::quiet_NaN();

        const auto k = xs1.size();
        const auto n = getTotalCount();

        if (k == 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There should be more than one group to calculate f-statistics");

        if (k == n)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is only one observation in each group");

        return 1.0 - boost::math::cdf(boost::math::fisher_f(static_cast<double>(k - 1), static_cast<double>(n - k)), f_statistic);
    }
};

}

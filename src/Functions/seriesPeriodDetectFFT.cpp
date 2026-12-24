#include "config.h"

#if USE_POCKETFFT
#    pragma clang diagnostic push
#    pragma clang diagnostic ignored "-Wshadow"
#    pragma clang diagnostic ignored "-Wextra-semi-stmt"
#    pragma clang diagnostic ignored "-Wzero-as-null-pointer-constant"
#    pragma clang diagnostic ignored "-Wimplicit-int-float-conversion"

#    include <pocketfft_hdronly.h>

#    pragma clang diagnostic pop

#    include <algorithm>
#    include <cmath>
#    include <complex>
#    include <limits>
#    include <type_traits>
#    include <Columns/ColumnArray.h>
#    include <Columns/ColumnsNumber.h>
#    include <DataTypes/DataTypeArray.h>
#    include <DataTypes/DataTypesNumber.h>
#    include <Functions/FunctionFactory.h>
#    include <Functions/FunctionHelpers.h>
#    include <Functions/IFunction.h>
#    include <Common/VectorWithMemoryTracking.h>

namespace DB
{
namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
}

/*Detect Period in time series data using FFT.
 * FFT - Fast Fourier transform (https://en.wikipedia.org/wiki/Fast_Fourier_transform)
 * 1. Convert time series data to frequency domain using FFT.
 * 2. Remove the 0th (the DC component)
 * 3. Find the peak value (highest) for dominant frequency component.
 * 4. Inverse of the dominant frequency component is the period.
*/

class FunctionSeriesPeriodDetectFFT final : public IFunction
{
public:
    static constexpr auto name = "seriesPeriodDetectFFT";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionSeriesPeriodDetectFFT>(); }

    [[nodiscard]] std::string getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Array) -> Float64";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeFloat64>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        ColumnPtr array_ptr = arguments[0].column;
        const ColumnArray & array = checkAndGetColumn<ColumnArray>(*array_ptr);

        const IColumn & src_data = array.getData();
        ColumnArray::OffsetsView offsets = array.getOffsets();

        auto res = ColumnFloat64::create(input_rows_count);
        auto & res_data = res->getData();

        ColumnArray::Offset prev_src_offset = 0;

        Float64 period = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            ColumnArray::Offset curr_offset = offsets[i];
            if (executeNumbers<UInt8>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<UInt16>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<UInt32>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<UInt64>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<Int8>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<Int16>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<Int32>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<Int64>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<Float32>(src_data, period, prev_src_offset, curr_offset)
                || executeNumbers<Float64>(src_data, period, prev_src_offset, curr_offset))
            {
                res_data[i] = period;
                prev_src_offset = curr_offset;
            }
            else
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Illegal column {} of first argument of function {}",
                    arguments[0].column->getName(),
                    getName());
        }
        return res;
    }

    template <typename T>
    bool executeNumbers(const IColumn & src_data, Float64 & period, ColumnArray::Offset & start, ColumnArray::Offset & end) const
    {
        const ColumnVector<T> * src_data_concrete = checkAndGetColumn<ColumnVector<T>>(&src_data);
        if (!src_data_concrete)
            return false;

        PaddedSpan<const T> src_vec = src_data_concrete->getData();

        chassert(start <= end);
        size_t len = end - start;
        if (len < 4)
        {
            period = std::numeric_limits<Float64>::quiet_NaN(); // At least four data points are required to detect period
            return true;
        }

        // FFT round-off can produce nonzero magnitudes even for a constant series.
        const T first = src_vec[start];
        if (std::isfinite(first) && std::all_of(src_vec.begin() + start + 1, src_vec.begin() + end, [first](T value) { return value == first; }))
        {
            period = 0;
            return true;
        }

        /// Integers are kept as they are until the offset is subtracted: `Float64` would round the large ones.
        using Value = std::conditional_t<std::is_floating_point_v<T>, Float64, T>;
        using Limits = std::numeric_limits<Value>;
        Value min = Limits::has_infinity ? Limits::infinity() : Limits::max();
        Value max = Limits::has_infinity ? -Limits::infinity() : Limits::lowest();
        for (size_t i = start; i < end; ++i)
        {
            min = std::min(min, static_cast<Value>(src_vec[i]));
            max = std::max(max, static_cast<Value>(src_vec[i]));
        }

        /// A constant offset affects only the zero frequency, which is not used, but the FFT round-off it causes
        /// can exceed a weak signal. The value of the range closest to zero is subtracted: it does not increase any
        /// magnitude, so integers cannot overflow and an outlier cannot make the small samples lose precision.
        const bool is_finite = std::isfinite(min) && std::isfinite(max);
        const Value offset = is_finite ? std::clamp(Value(0), min, max) : Value(0);
        auto subtract_offset = [offset](Value value) { return static_cast<Float64>(static_cast<Value>(value - offset)); };

        VectorWithMemoryTracking<Float64> src;
        src.reserve(len);
        for (size_t i = start; i < end; ++i)
            src.push_back(subtract_offset(static_cast<Value>(src_vec[i])));

        if (is_finite)
        {
            /// Scale extreme inputs by a common power of two before FFT butterflies can overflow
            /// or the Nyquist adjustment can underflow. Only relative amplitudes matter.
            const double peak = std::max(std::abs(subtract_offset(min)), std::abs(subtract_offset(max)));
            if (peak > 0 && (peak > 0x1p500 || peak < 0x1p-500))
            {
                const int exponent = std::ilogb(peak);
                for (auto & value : src)
                    value = std::scalbn(value, -exponent);
            }
        }

        VectorWithMemoryTracking<std::complex<double>> out((len / 2) + 1);

        pocketfft::shape_t shape{len};

        pocketfft::shape_t axes;
        axes.reserve(shape.size());
        for (size_t i = 0; i < shape.size(); ++i)
            axes.push_back(i);

        pocketfft::stride_t stride_src{sizeof(double)};
        pocketfft::stride_t stride_out{sizeof(std::complex<double>)};

        pocketfft::r2c(shape, stride_src, stride_out, axes, pocketfft::FORWARD, src.data(), out.data(), static_cast<double>(1));

        size_t spec_end = len / 2 + 1;

        /// Only the even-length Nyquist bin has no negative-frequency partner among nonzero frequencies:
        /// halve it to compare amplitudes on the same scale as the other bins.
        if (len % 2 == 0)
            out[len / 2] *= 0.5;

        double max_mag = 0;
        size_t idx = 1;
        for (size_t i = 1; i < spec_end; ++i)
        {
            /// The sum bounds the magnitude, so only potential peaks need a hypot calculation.
            if (std::abs(out[i].real()) + std::abs(out[i].imag()) < max_mag)
                continue;

            /// `std::abs` does not overflow or underflow on the squares of large or tiny components.
            double magnitude = std::abs(out[i]);
            if (magnitude > max_mag)
            {
                max_mag = magnitude;
                idx = i;
            }
        }

        if (max_mag == 0)
        {
            period = 0;
            return true;
        }

        period = std::round(static_cast<double>(len) / static_cast<double>(idx));
        return true;
    }
};

REGISTER_FUNCTION(SeriesPeriodDetectFFT)
{
    FunctionDocumentation::Description description = R"(
Finds the period of the given series data using FFT - [Fast Fourier transform](https://en.wikipedia.org/wiki/Fast_Fourier_transform)
    )";
    FunctionDocumentation::Syntax syntax = "seriesPeriodDetectFFT(series)";
    FunctionDocumentation::Arguments arguments = {
        {"series", "An array of numeric values.", {"Array((U)Int8/16/32/64)", "Array(Float*)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a real value equal to the period of series data. NaN when number of data points are less than four.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Period detection with simple pattern",
        "SELECT seriesPeriodDetectFFT([1, 4, 6, 1, 4, 6, 1, 4, 6, 1, 4, 6, 1, 4, 6, 1, 4, 6, 1, 4, 6]) AS print_0",
        R"(
┌─print_0─┐
│       3 │
└─────────┘
        )"
    },
    {
        "Period detection with complex pattern",
        "SELECT seriesPeriodDetectFFT(arrayMap(x -> abs((x % 6) - 3), range(1000))) AS print_0",
        R"(
┌─print_0─┐
│       6 │
└─────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionSeriesPeriodDetectFFT>(documentation);
}
}

#endif

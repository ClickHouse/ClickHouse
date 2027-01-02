#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/castTypeToEither.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/castColumn.h>
#include <Common/NaNUtils.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <pdqsort.h>
#include <Common/iota.h>

namespace DB
{
static constexpr size_t MAX_ARRAY_SIZE = 1 << 20;

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

struct Impl
{
    template <typename T1, typename T2>
    static void vectorConst(
        PaddedSpan<const T1> array_predicted_data,
        ColumnArray::OffsetsView array_predicted_offsets,
        PaddedSpan<const T2> array_labels_const,
        PaddedPODArray<Float64> & col_gini_predicted,
        PaddedPODArray<Float64> & col_gini_labels,
        PaddedPODArray<Float64> & col_gini_normalized)
    {
        size_t size = col_gini_predicted.size();
        size_t array_size = array_labels_const.size();

        if (array_size > MAX_ARRAY_SIZE)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too large array size in function arrayNormalizedGini: {}, maximum: {}",
                array_size,
                MAX_ARRAY_SIZE);

        for (size_t i = 0; i < size; ++i)
        {
            size_t array1_size = array_predicted_offsets[i] - array_predicted_offsets[static_cast<ssize_t>(i) - 1];
            if (array1_size != array_size)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "All arrays in function arrayNormalizedGini should have same size");

            // Why we need to create a new array here every loop, because array2 will be sorted in calculateNormalizedGini.
            PODArrayWithStackMemory<T2, 1024> array2(array_labels_const.begin(), array_labels_const.end());

            auto [gini_predicted, gini_labels, gini_normalized] = calculateNormalizedGini(array_predicted_data, array_predicted_offsets[static_cast<ssize_t>(i) - 1], array2, array_size);

            col_gini_predicted[i] = gini_predicted;
            col_gini_labels[i] = gini_labels;
            col_gini_normalized[i] = gini_normalized;
        }
    }

    template <typename T1, typename T2>
    static void vectorVector(
        PaddedSpan<const T1> array_predicted_data,
        ColumnArray::OffsetsView array_predicted_offsets,
        PaddedSpan<const T2> array_labels_data,
        ColumnArray::OffsetsView array_labels_offsets,
        PaddedPODArray<Float64> & col_gini_predicted,
        PaddedPODArray<Float64> & col_gini_labels,
        PaddedPODArray<Float64> & col_gini_normalized)
    {
        size_t size = col_gini_predicted.size();

        for (size_t i = 0; i < size; ++i)
        {
            size_t array_size = array_predicted_offsets[i] - array_predicted_offsets[static_cast<ssize_t>(i) - 1];
            size_t array2_size = array_labels_offsets[i] - array_labels_offsets[static_cast<ssize_t>(i) - 1];

            if (array_size > MAX_ARRAY_SIZE)
                throw Exception(
                    ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size in arrayNormalizedGini: {}, maximum: {}", array_size, MAX_ARRAY_SIZE);

            if (array2_size != array_size)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Prediction and label arrays in function arrayNormalizedGini should have same size for each row");

            PODArrayWithStackMemory<T2, 1024> array2(array_labels_data.data() + array_labels_offsets[static_cast<ssize_t>(i) - 1], array_labels_data.data() + array_labels_offsets[i]);

            auto [gini_predicted, gini_labels, gini_normalized] = calculateNormalizedGini(array_predicted_data, array_predicted_offsets[static_cast<ssize_t>(i) - 1], array2, array_size);

            col_gini_predicted[i] = gini_predicted;
            col_gini_labels[i] = gini_labels;
            col_gini_normalized[i] = gini_normalized;
        }
    }

    template <typename T1, typename T2>
    static void constVector(
        PaddedSpan<const T1> array_predicted_const,
        PaddedSpan<const T2> array_labels_data,
        ColumnArray::OffsetsView array_labels_offsets,
        PaddedPODArray<Float64> & col_gini_predicted,
        PaddedPODArray<Float64> & col_gini_labels,
        PaddedPODArray<Float64> & col_gini_normalized)
    {
        size_t size = col_gini_predicted.size();
        size_t array_size = array_predicted_const.size();

        if (array_size > MAX_ARRAY_SIZE)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size in arrayNormalizedGini: {}, maximum: {}", array_size, MAX_ARRAY_SIZE);

        for (size_t i = 0; i < size; ++i)
        {
            size_t array1_size = array_labels_offsets[i] - array_labels_offsets[static_cast<ssize_t>(i) - 1];
            if (array1_size != array_size)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "All arrays in function arrayNormalizedGini should have same size");

            PODArrayWithStackMemory<T2, 1024> array2(array_labels_data.data() + array_labels_offsets[static_cast<ssize_t>(i) - 1], array_labels_data.data() + array_labels_offsets[i]);

            auto [gini_predicted, gini_labels, gini_normalized] = calculateNormalizedGini(array_predicted_const, 0, array2, array_size);

            col_gini_predicted[i] = gini_predicted;
            col_gini_labels[i] = gini_labels;
            col_gini_normalized[i] = gini_normalized;
        }
    }

private:
    /// Exact summation of finite values (Shewchuk's algorithm, as in Python's `math.fsum`): the sum is kept as a list of
    /// non-overlapping partials, so no term is lost when larger terms cancel, at any number of different magnitudes.
    /// The result is the correctly rounded sum. Non-finite values are summed separately and take precedence.
    class ExactSum
    {
    public:
        void add(Float64 value)
        {
            if (!std::isfinite(value))
            {
                non_finite += value;
                return;
            }

            size_t count = 0;
            for (Float64 partial : partials)
            {
                if (std::abs(value) < std::abs(partial))
                    std::swap(value, partial);
                const Float64 high = value + partial;
                const Float64 low = partial - (high - value);
                if (low != 0)
                {
                    partials[count] = low;
                    ++count;
                }
                value = high;
            }
            partials.resize(count);
            partials.push_back(value);
        }

        [[nodiscard]] Float64 get() const
        {
            if (non_finite != 0 || std::isnan(non_finite))
                return non_finite;

            size_t count = partials.size();
            if (count == 0)
                return 0;

            --count;
            Float64 high = partials[count];
            Float64 low = 0;
            while (count > 0)
            {
                const Float64 value = high;
                --count;
                const Float64 partial = partials[count];
                high = value + partial;
                low = partial - (high - value);
                if (low != 0)
                    break;
            }

            /// Round half to even correctly when the remaining partials are on the same side as `low`.
            if (count > 0 && ((low < 0 && partials[count - 1] < 0) || (low > 0 && partials[count - 1] > 0)))
            {
                const Float64 doubled_low = low * 2;
                const Float64 rounded = high + doubled_low;
                if (doubled_low == rounded - high)
                    high = rounded;
            }
            return high;
        }

    private:
        PODArrayWithStackMemory<Float64, 64 * sizeof(Float64)> partials;
        Float64 non_finite = 0;
    };

    /// Tied predictions get the average rank of their group, so the result does not depend on the order of the records.
    ///
    /// With `n` labels summing to `T`, where the label `j` is included in `w_j` of the `n` cumulative gains,
    /// the coefficient is `(n + 1) / (2 n) - sum(w_j * label_j) / (n T)`. Since the labels sum to `T`, it equals
    /// `sum((w_mean - w_j) * label_j) / (n T)` with `w_mean = (n + 1) / 2`, and `w_mean - w_j` is `(begin + end - n) / 2`
    /// for a group of records `[begin, end)` in the sort order. Every term of this sum is bounded by the label itself,
    /// and the sum is divided by `T` only once, so large signed labels that cancel each other in `T` or in a cumulative
    /// gain do not overflow intermediate values. The products `(begin + end - n) * label_j` are split into their rounded
    /// value and exact error, and both are summed exactly, so small terms that remain after cancellation are kept, and
    /// the sum is divided by `2 n` only once at the end.
    template <typename T1, typename T2>
    static std::tuple<Float64, Float64, Float64> calculateNormalizedGini(
        PaddedSpan<const T1> array1, size_t offset,
        PODArrayWithStackMemory<T2, 1024> & array2, size_t array_size)
    {
        static constexpr Float64 nan = std::numeric_limits<Float64>::quiet_NaN();

        /// NaN has no place in the sort orders below.
        if (std::any_of(array2.begin(), array2.end(), [](T2 x) { return isNaN(x); }))
            return {nan, nan, nan};

        bool has_nan_prediction = false;
        for (size_t i = 0; i < array_size; ++i)
            has_nan_prediction |= isNaN(array1[offset + i]);

        Float64 max_abs_label = 0;
        for (T2 label : array2)
            max_abs_label = std::max(max_abs_label, std::abs(static_cast<Float64>(label)));

        /// Scaling all labels by the same power of two preserves the result. Large labels are scaled down to leave room for
        /// the weighted sums of the labels (up to `n` terms, each up to `n` times the label), and small labels are scaled up,
        /// so that the error terms of the products and the final division by `2 n` do not underflow.
        static constexpr int max_array_size_log2 = std::countr_zero(MAX_ARRAY_SIZE);
        int label_shift = 0;
        if (max_abs_label > std::ldexp(std::numeric_limits<Float64>::max(), -2 * max_array_size_log2 - 1))
        {
            label_shift = -2 * max_array_size_log2 - 1;
        }
        else if (max_abs_label > 0 && max_abs_label < 1)
        {
            int exponent = 0;
            std::frexp(max_abs_label, &exponent);
            label_shift = -exponent;
        }
        const auto label_at = [&](size_t index) { return std::ldexp(static_cast<Float64>(array2[index]), label_shift); };

        /// Adds `label * weight` exactly: the weight is an integer and the product of finite values does not overflow
        /// after the scaling above.
        const auto add_product = [](ExactSum & sum, Float64 label, Float64 weight)
        {
            const Float64 product = label * weight;
            sum.add(product);
            if (std::isfinite(product))
                sum.add(std::fma(label, weight, -product));
        };

        const auto n = static_cast<Float64>(array_size);
        const auto signed_size = static_cast<ssize_t>(array_size);

        ExactSum pred_weighted_sum;
        if (!has_nan_prediction)
        {
            auto sort_idx = sortIndexes(array1, offset, array2, array_size);
            for (size_t begin = 0; begin < array_size;)
            {
                size_t end = begin + 1;
                while (end < array_size && array1[offset + sort_idx[begin]] == array1[offset + sort_idx[end]])
                    ++end;

                const auto weight = static_cast<Float64>(static_cast<ssize_t>(begin + end) - signed_size);
                for (size_t i = begin; i < end; ++i)
                    add_product(pred_weighted_sum, label_at(sort_idx[i]), weight);
                begin = end;
            }
        }

        /// Equal labels are interchangeable, so the sorted labels do not need average ranks.
        pdqsort(array2.begin(), array2.end());

        /// The sum is taken in the sort order, which is the same for every permutation of the records.
        ExactSum total;
        ExactSum labels_weighted_sum;
        for (size_t i = 0; i < array_size; ++i)
        {
            total.add(label_at(i));
            const auto weight = static_cast<Float64>(2 * static_cast<ssize_t>(i) + 1 - signed_size);
            add_product(labels_weighted_sum, label_at(i), weight);
        }
        const Float64 total_sum = total.get();

        /// The sums can be subnormal after cancellation while their ratio is an ordinary number, so the mantissas are
        /// divided first and the difference of the exponents is applied once at the end: an intermediate value never
        /// underflows or overflows unless the result itself does.
        /// Avoid a negative zero for a negative sum of the labels.
        const auto finalize = [&](const ExactSum & weighted_sum)
        {
            const Float64 weighted = weighted_sum.get();
            Float64 gini = 0;
            if (weighted == 0 || total_sum == 0 || !std::isfinite(weighted) || !std::isfinite(total_sum))
            {
                gini = weighted / (2 * n) / total_sum;
            }
            else
            {
                int weighted_exponent = 0;
                int total_exponent = 0;
                const Float64 weighted_mantissa = std::frexp(weighted, &weighted_exponent);
                const Float64 total_mantissa = std::frexp(total_sum, &total_exponent);
                gini = std::ldexp(weighted_mantissa / (2 * n) / total_mantissa, weighted_exponent - total_exponent);
            }
            return gini == 0 ? 0.0 : gini;
        };

        const Float64 pred_gini = has_nan_prediction ? nan : finalize(pred_weighted_sum);
        const Float64 gini_labels = finalize(labels_weighted_sum);

        return std::make_tuple(pred_gini, gini_labels, pred_gini / gini_labels);
    }

    template <typename T1, typename T2>
    static PODArrayWithStackMemory<size_t, 1024> sortIndexes(
        PaddedSpan<const T1> predictions, size_t offset, const PODArrayWithStackMemory<T2, 1024> & labels, size_t array_size)
    {
        PODArrayWithStackMemory<size_t, 1024> idx(array_size);
        iota(idx.data(), idx.size(), size_t{0});
        pdqsort(idx.begin(), idx.end(), [&](size_t lhs, size_t rhs)
        {
            if (predictions[offset + lhs] == predictions[offset + rhs])
                return labels[lhs] < labels[rhs];
            return predictions[offset + lhs] < predictions[offset + rhs];
        });
        return idx;
    }
};

/**
 * Calculate the normalized Gini coefficient. See https://arxiv.org/pdf/1912.07753
 */
class FunctionArrayNormalizedGini final : public IFunction
{
public:
    static constexpr auto name = "arrayNormalizedGini";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionArrayNormalizedGini>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Array(Number), Array(Number)) -> Tuple(Float64, Float64, Float64)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be 2",
                getName(), arguments.size());

        const DataTypeArray * arg1_type = checkAndGetDataType<DataTypeArray>(arguments[0].get());
        if (arg1_type == nullptr || !isNumber(arg1_type->getNestedType()))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be an Array of numeric type, got {}",
                getName(),
                arguments[0]->getName());

        const DataTypeArray * arg2_type = checkAndGetDataType<DataTypeArray>(arguments[1].get());
        if (arg2_type == nullptr || !isNumber(arg2_type->getNestedType()))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Second argument for function {} must be an Array of numeric type, got {}",
                getName(),
                arguments[1]->getName());

        return make_intrusive<DataTypeTuple>(
            DataTypes{make_intrusive<DataTypeFloat64>(), make_intrusive<DataTypeFloat64>(), make_intrusive<DataTypeFloat64>()});
    }

    /// Replaces the elements of each array by their ranks in the original type, equal elements share a rank.
    static ColumnPtr rankArrayElements(const ColumnPtr & column)
    {
        const ColumnConst * column_const = checkAndGetColumn<ColumnConst>(column.get());
        const ColumnArray & array = assert_cast<const ColumnArray &>(column_const ? column_const->getDataColumn() : *column);
        const IColumn & data = array.getData();
        const auto & offsets = array.getOffsets();

        auto ranks = ColumnUInt64::create(data.size());
        auto & ranks_data = ranks->getData();
        IColumn::Permutation idx;
        for (size_t row = 0; row < offsets.size(); ++row)
        {
            size_t begin = offsets[static_cast<ssize_t>(row) - 1];
            size_t end = offsets[row];
            idx.resize(end - begin);
            iota(idx.data(), idx.size(), begin);
            pdqsort(idx.begin(), idx.end(), [&data](size_t i1, size_t i2) { return data.compareAt(i1, i2, data, 1) < 0; });
            UInt64 rank = 0;
            for (size_t i = 0; i < idx.size(); ++i)
            {
                if (i > 0 && data.compareAt(idx[i - 1], idx[i], data, 1) != 0)
                    ++rank;
                ranks_data[idx[i]] = rank;
            }
        }

        ColumnPtr result = ColumnArray::create(std::move(ranks), array.getOffsetsPtr());
        return column_const ? ColumnConst::create(result, column_const->size()) : result;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments_, const DataTypePtr &, size_t input_rows_count) const override
    {
        /// castType only handles native numbers, so BFloat16, Decimal and wide integer arrays are converted to Array(Float64).
        /// Float64 cannot tell close wide integer or Decimal predictions apart, so those are replaced by their ranks instead.
        ColumnsWithTypeAndName arguments = arguments_;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            auto & argument = arguments[i];
            const auto & nested_type = typeid_cast<const DataTypeArray &>(*argument.type).getNestedType();
            if (isNativeNumber(nested_type))
                continue;

            if (i == 0 && !WhichDataType(nested_type).isBFloat16())
            {
                DataTypePtr rank_array_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>());
                argument = {rankArrayElements(argument.column), rank_array_type, argument.name};
                continue;
            }

            DataTypePtr float_array_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat64>());
            argument = {castColumn(argument, float_array_type), float_array_type, argument.name};
        }

        const auto & col_predicted = arguments[0].column;
        const auto & col_labels = arguments[1].column;

        Columns result(3);
        for (size_t i = 0; i < 3; ++i)
            result[i] = DataTypeFloat64().createColumn();

        if (const ColumnArray * array_predicted = checkAndGetColumn<ColumnArray>(col_predicted.get()))
        {
            const auto & array_predicted_offsets = array_predicted->getOffsets();
            const auto & array_predicted_type = typeid_cast<const DataTypeArray *>(arguments[0].type.get())->getNestedType();

            if (const ColumnConst * array_labels_const = checkAndGetColumn<ColumnConst>(col_labels.get()))
            {
                const ColumnArray * column_array_const_internal_array = checkAndGetColumn<ColumnArray>(array_labels_const->getDataColumnPtr().get());
                const auto & array_labels_type = typeid_cast<const DataTypeArray *>(arguments[1].type.get())->getNestedType();

                if (castBothTypes(
                        array_predicted_type.get(),
                        array_labels_type.get(),
                        [&](const auto & type_predicted, const auto & type_labels)
                        {
                            using TypePredicted = typename std::decay_t<decltype(type_predicted)>::FieldType;
                            const ColumnVector<TypePredicted> * array_predicted_data = checkAndGetColumn<ColumnVector<TypePredicted>>(array_predicted->getDataPtr().get());

                            using TypeLabels = typename std::decay_t<decltype(type_labels)>::FieldType;
                            const ColumnVector<TypeLabels> * col_labels_data = checkAndGetColumn<ColumnVector<TypeLabels>>(column_array_const_internal_array->getDataPtr().get());

                            auto col_gini_predicted = ColumnFloat64::create(input_rows_count);
                            auto col_gini_labels = ColumnFloat64::create(input_rows_count);
                            auto col_gini_normalized = ColumnFloat64::create(input_rows_count);

                            Impl::vectorConst(
                                array_predicted_data->getData(),
                                array_predicted_offsets,
                                col_labels_data->getData(),
                                col_gini_predicted->getData(),
                                col_gini_labels->getData(),
                                col_gini_normalized->getData());

                            result[0] = std::move(col_gini_predicted);
                            result[1] = std::move(col_gini_labels);
                            result[2] = std::move(col_gini_normalized);

                            return true;
                        }))
                {
                    return ColumnTuple::create(result);
                }
            }
            else
            {
                const ColumnArray * array_labels = checkAndGetColumn<ColumnArray>(col_labels.get());
                const auto & array_label_offsets = array_labels->getOffsets();
                const auto & array_labels_type = typeid_cast<const DataTypeArray *>(arguments[1].type.get())->getNestedType();

                if (castBothTypes(
                        array_predicted_type.get(),
                        array_labels_type.get(),
                        [&](const auto & type_predicted, const auto & type_labels)
                        {
                            using TypePredicted = typename std::decay_t<decltype(type_predicted)>::FieldType;
                            const ColumnVector<TypePredicted> * array_predicted_data = checkAndGetColumn<ColumnVector<TypePredicted>>(array_predicted->getDataPtr().get());

                            using TypeLabels = typename std::decay_t<decltype(type_labels)>::FieldType;
                            const ColumnVector<TypeLabels> * col_labels_data = checkAndGetColumn<ColumnVector<TypeLabels>>(array_labels->getDataPtr().get());

                            auto col_gini_predicted = ColumnFloat64::create(input_rows_count);
                            auto col_gini_labels = ColumnFloat64::create(input_rows_count);
                            auto col_gini_normalized = ColumnFloat64::create(input_rows_count);

                            Impl::vectorVector(
                                array_predicted_data->getData(),
                                array_predicted_offsets,
                                col_labels_data->getData(),
                                array_label_offsets,
                                col_gini_predicted->getData(),
                                col_gini_labels->getData(),
                                col_gini_normalized->getData());

                            result[0] = std::move(col_gini_predicted);
                            result[1] = std::move(col_gini_labels);
                            result[2] = std::move(col_gini_normalized);

                            return true;
                        }))
                {
                    return ColumnTuple::create(result);
                }
            }
        }
        else if (const ColumnConst * array_predicted_const = checkAndGetColumn<ColumnConst>(col_predicted.get()))
        {
            /// Note that const-const case is handled by useDefaultImplementationForConstants.

            const ColumnArray * column_array_const = checkAndGetColumn<ColumnArray>(array_predicted_const->getDataColumnPtr().get());
            const auto & array_predicted_type = typeid_cast<const DataTypeArray *>(arguments[0].type.get())->getNestedType();

            const ColumnArray * array_labels = checkAndGetColumn<ColumnArray>(col_labels.get());
            const auto & array_label_offsets = array_labels->getOffsets();
            const auto & array_labels_type = typeid_cast<const DataTypeArray *>(arguments[1].type.get())->getNestedType();

            if (castBothTypes(
                    array_predicted_type.get(),
                    array_labels_type.get(),
                    [&](const auto & type_predicted, const auto & type_labels)
                    {
                        using TypePredicted = typename std::decay_t<decltype(type_predicted)>::FieldType;
                        const ColumnVector<TypePredicted> * array_predicted_data = checkAndGetColumn<ColumnVector<TypePredicted>>(column_array_const->getDataPtr().get());

                        using TypeLabels = typename std::decay_t<decltype(type_labels)>::FieldType;
                        const ColumnVector<TypeLabels> * col_labels_data = checkAndGetColumn<ColumnVector<TypeLabels>>(array_labels->getDataPtr().get());

                        auto col_gini_predicted = ColumnFloat64::create(input_rows_count);
                        auto col_gini_labels = ColumnFloat64::create(input_rows_count);
                        auto col_gini_normalized = ColumnFloat64::create(input_rows_count);

                        Impl::constVector(
                            array_predicted_data->getData(),
                            col_labels_data->getData(),
                            array_label_offsets,
                            col_gini_predicted->getData(),
                            col_gini_labels->getData(),
                            col_gini_normalized->getData());

                        result[0] = std::move(col_gini_predicted);
                        result[1] = std::move(col_gini_labels);
                        result[2] = std::move(col_gini_normalized);

                        return true;
                    }))
            {
                return ColumnTuple::create(result);
            }
        }

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column of argument of function {}", getName());
    }

private:
    template <typename F>
    static bool castType(const IDataType * type, F && f)
    {
        return castTypeToEither<
            DataTypeInt8,
            DataTypeInt16,
            DataTypeInt32,
            DataTypeInt64,
            DataTypeUInt8,
            DataTypeUInt16,
            DataTypeUInt32,
            DataTypeUInt64,
            DataTypeFloat32,
            DataTypeFloat64>(type, std::forward<F>(f));
    }

    template <typename F>
    static bool castBothTypes(const IDataType * left, const IDataType * right, F && f)
    {
        return castType(left, [&](const auto & left_)
        {
            return castType(right, [&](const auto & right_)
            {
                return f(left_, right_);
            });
        });
    }

};

REGISTER_FUNCTION(NormalizedGini)
{
    FunctionDocumentation::Description doc_description = "Calculates the normalized Gini coefficient.\n\nIf a predicted value is `NaN`, the first and the third element of the result are `NaN`. If a label is `NaN`, all three are `NaN`.";
    FunctionDocumentation::Syntax doc_syntax = "arrayNormalizedGini(predicted, label)";
    FunctionDocumentation::Arguments doc_arguments = {
        {"predicted", "The predicted value.", {"Array(T)"}},
        {"label", "The actual value.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue doc_returned_value = {"A tuple containing the Gini coefficients of the predicted values, the Gini coefficient of the normalized values, and the normalized Gini coefficient (= the ratio of the former two Gini coefficients)", {"Tuple(Float64, Float64, Float64)"}};
    FunctionDocumentation::Examples doc_examples = {
        {"Usage example", "SELECT arrayNormalizedGini([0.9, 0.3, 0.8, 0.7],[6, 1, 0, 2]);", "(0.18055555555555558,0.2638888888888889,0.6842105263157896)"}
    };
    FunctionDocumentation::IntroducedIn doc_introduced_in = {25, 1};
    FunctionDocumentation::Category doc_category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {doc_description, doc_syntax, doc_arguments, {}, doc_returned_value, doc_examples, doc_introduced_in, doc_category};

    factory.registerFunction<FunctionArrayNormalizedGini>(documentation, FunctionFactory::Case::Sensitive);
}

}

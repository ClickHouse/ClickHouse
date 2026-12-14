#pragma once

#include <optional>
#include <variant>

#include <base/defines.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramRecord.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesResultWriter.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The result of a grid point that is the float value of a sample or a histogram. The histogram must live until the result is
/// stored.
template <typename ValueType>
using AggregateFunctionTimeSeriesFloatOrHistogramResult = std::variant<ValueType, const TimeSeriesHistogramRecord *>;

/// Whether a grid point of a function with the result `ResultType` can hold a histogram.
template <typename ResultType>
inline constexpr bool returnsTimeSeriesHistograms = false;

template <typename ValueType>
inline constexpr bool returnsTimeSeriesHistograms<AggregateFunctionTimeSeriesFloatOrHistogramResult<ValueType>> = true;


/// Writes the array `histograms` of the result of a `timeSeries*ToGrid` function returning histograms, one row per aggregation
/// state: per grid point the payload of a histogram or NULL. The array of a row is opened at its first histogram, back-filled
/// with NULLs up to there, and stays empty if the row has no histogram (see StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS). Every grid
/// point of a row is stored once and in order, so nothing is written ahead or undone.
class AggregateFunctionTimeSeriesHistogramGridWriter
{
public:
    static DataTypePtr createResultType()
    {
        return TimeSeriesHistogramsColumns::getHistogramGridType();
    }

    explicit AggregateFunctionTimeSeriesHistogramGridWriter(IColumn & column)
        : array(typeid_cast<ColumnArray &>(column))
        , elements(typeid_cast<ColumnNullable &>(array.getData()))
        , null_map(elements.getNullMapColumn())
        , payloads(makeTimeSeriesHistogramPayloadColumnsViewFromPayloadTuple(typeid_cast<ColumnTuple &>(elements.getNestedColumn())))
    {
    }

    /// Reserves space for `rows_count` more rows with `elements_count` grid points in all of them.
    void reserve(size_t rows_count, size_t elements_count)
    {
        array.getOffsets().reserve(array.getOffsets().size() + rows_count);

        const size_t size = elements.size() + elements_count;
        null_map.getData().reserve_exact(size);
        for (IColumn * const column : payloads.getPayloadColumnsInStoredOrder())
        {
            /// Only the offsets of the buckets and of the custom values: how many of them the histograms have is not known
            /// in advance, and many of these arrays stay empty, e.g. the ones of the other flavour.
            if (auto * const array_column = typeid_cast<ColumnArray *>(column))
                array_column->getOffsets().reserve_exact(size);
            else
                column->reserve(size);
        }
    }

    void addRow()
    {
        row_opened = false;
    }

    /// Stores `histogram` at grid point `grid_index` of the current row or absence of the histogram if null.
    /// Inlined: it is called per grid point, also for the rows without histograms.
    ALWAYS_INLINE void store(size_t grid_index, const TimeSeriesHistogramRecord * histogram)
    {
        if (!histogram)
        {
            if (row_opened)
                elements.insertDefault();
            return;
        }

        if (!row_opened)
            openRow(grid_index);
        null_map.insertValue(0);
        histogram->insertInto(payloads);
    }

    void finishRow()
    {
        array.getOffsets().push_back(elements.size());
    }

    /// Adds a row without histograms.
    void addEmptyRow()
    {
        array.getOffsets().push_back(elements.size());
    }

private:
    /// Opens the array of the current row at its first histogram, the earlier grid points NULL.
    /// Once per row, so it stays out of the inlined `store`.
    NO_INLINE void openRow(size_t grid_index)
    {
        for (size_t i = 0; i < grid_index; ++i)
            elements.insertDefault();
        row_opened = true;
    }

    ColumnArray & array;
    ColumnNullable & elements;
    ColumnUInt8 & null_map;                                         /// Of `elements`.
    const TimeSeriesHistogramPayloadColumnsMutableView payloads;    /// Over the nested tuple of `elements`.
    bool row_opened = false;
};


/// Writes the array of the float values of a function returning histograms: the whole column of a float form, the array `values`
/// of the form `(samples, histograms)`. It also takes the results of the function for the rows that have no histograms.
template <typename ValueType>
class AggregateFunctionTimeSeriesFloatValuesWriter : public AggregateFunctionTimeSeriesResultWriter<ValueType>
{
public:
    using Base = AggregateFunctionTimeSeriesResultWriter<ValueType>;
    using FloatOrHistogramResult = AggregateFunctionTimeSeriesFloatOrHistogramResult<ValueType>;

    using Base::Base;
    using Base::store;

    /// Stores the result for the grid point `grid_index` of the current row; the result must not be a histogram.
    /// Inlined and without a call on the way of a float value: a call in the loop over the grid points makes the compiler
    /// reload the members of the writer per grid point.
    ALWAYS_INLINE void store(size_t grid_index, const std::optional<FloatOrHistogramResult> & result)
    {
        /// No pointer into `result` is kept: with one the compiler leaves the result on the stack and reloads it per grid point.
        const bool is_value = result && std::holds_alternative<ValueType>(*result);
        if (result && !is_value)
            throwUnexpectedHistogram();

        Base::store(grid_index, is_value ? std::optional{*std::get_if<ValueType>(&*result)} : std::nullopt);
    }

private:
    /// Out of line to keep the exception's construction out of the inlined `store`.
    [[noreturn]] static NO_INLINE void throwUnexpectedHistogram()
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected histogram grid point result");
    }
};


/// The results are float values or histograms, written as `Tuple(values Array(Nullable(ValueType)), histograms)` for the form
/// `(samples, histograms)`, with the array `histograms` of `AggregateFunctionTimeSeriesHistogramGridWriter`. An array of a row
/// is empty if the row has nothing of its kind. A float form of the function has no histograms, and its column is the array of
/// the float values, written by `FloatFormWriter`.
template <typename ValueType>
class AggregateFunctionTimeSeriesResultWriter<AggregateFunctionTimeSeriesFloatOrHistogramResult<ValueType>>
{
public:
    using ResultType = AggregateFunctionTimeSeriesFloatOrHistogramResult<ValueType>;
    using FloatFormWriter = AggregateFunctionTimeSeriesFloatValuesWriter<ValueType>;

    static DataTypePtr createResultType()
    {
        DataTypes element_types{FloatFormWriter::createResultType(), HistogramsWriter::createResultType()};
        Strings element_names{"values", "histograms"};
        return make_intrusive<DataTypeTuple>(std::move(element_types), std::move(element_names));
    }

    AggregateFunctionTimeSeriesResultWriter(IColumn & column, size_t grid_size_)
        : grid_size(grid_size_)
        , values(typeid_cast<ColumnTuple &>(column).getColumn(0), grid_size)
        , histograms(typeid_cast<ColumnTuple &>(column).getColumn(1))
    {
    }

    /// Reserves space for `rows_count` more rows, of which `rows_with_values` have float values and `rows_with_histograms`
    /// have histograms.
    void reserve(size_t rows_count, size_t rows_with_values, size_t rows_with_histograms)
    {
        values.reserve(rows_count, rows_with_values);
        histograms.reserve(rows_count, rows_with_histograms * grid_size);
    }

    /// A row without a result at any grid point.
    void addEmptyRow()
    {
        values.addEmptyRow();
        histograms.addEmptyRow();
    }

    /// A row whose grid points are float values only: its `histograms` array is empty, and the returned writer takes the row.
    FloatFormWriter & addRowWithoutHistograms()
    {
        histograms.addEmptyRow();
        return values;
    }

    /// A row that can have histograms: `store` takes every grid point, `finishRow` completes the row.
    void addRow()
    {
        values_row_opened = false;
        histograms.addRow();
    }

    /// Stores the result for the grid point `grid_index` of the current row.
    /// Inlined: it is called per grid point.
    ALWAYS_INLINE void store(size_t grid_index, const std::optional<ResultType> & result)
    {
        /// No pointer into `result` is kept: with one the compiler leaves the result on the stack and reloads it per grid point.
        const bool is_value = result && std::holds_alternative<ValueType>(*result);
        if (is_value && !values_row_opened)
        {
            openValuesRow(grid_index);
        }

        if (values_row_opened)
        {
            values.store(grid_index, is_value ? std::optional{*std::get_if<ValueType>(&*result)} : std::nullopt);
        }

        const TimeSeriesHistogramRecord * const histogram
            = (result && !is_value) ? *std::get_if<const TimeSeriesHistogramRecord *>(&*result) : nullptr;

        chassert(!result || is_value || histogram);
        histograms.store(grid_index, histogram);
    }

    void finishRow()
    {
        if (!values_row_opened)
            values.addEmptyRow();
        histograms.finishRow();
    }

private:
    using HistogramsWriter = AggregateFunctionTimeSeriesHistogramGridWriter;

    /// Opens the array `values` of the current row at its first float value, the earlier grid points NULL.
    /// Once per row, so it stays out of the inlined `store`.
    NO_INLINE void openValuesRow(size_t grid_index)
    {
        values.addRow();
        for (size_t i = 0; i < grid_index; ++i)
            values.store(i, std::optional<ValueType>{});
        values_row_opened = true;
    }

    const size_t grid_size;
    FloatFormWriter values;
    HistogramsWriter histograms;
    bool values_row_opened = false;
};

}

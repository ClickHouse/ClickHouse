#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunction.h>

#include <Common/Exception.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyClampFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyDateTimeFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionAbsent.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionDoubleExponentialSmoothing.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionIntegral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionPredictLinear.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionQuantileOverTime.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionScalar.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionSort.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionTimestamp.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionVector.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyHistogramQuantile.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyMinMaxOfFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentMathFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyRoundFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromFunctionPi.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromFunctionTime.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromQueryContextFunction.h>


namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}


namespace DB::PrometheusQueryToSQL
{

bool isLabelPreservingRangeFunction(std::string_view function_name)
{
    return isFunctionOverRange(function_name) || isFunctionQuantileOverTime(function_name) || isFunctionPredictLinear(function_name)
        || isFunctionDoubleExponentialSmoothing(function_name) || isFunctionIntegral(function_name);
}


SQLQueryPiece applyFunction(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    std::string_view function_name = function_node->function_name;

    if (isFunctionVector(function_name))
        return applyFunctionVector(function_node, std::move(arguments), context);

    if (isFunctionScalar(function_name))
        return applyFunctionScalar(function_node, std::move(arguments), context);

    if (isQueryContextFunction(function_name))
        return fromQueryContextFunction(function_node, std::move(arguments), context);

    if (isFunctionTime(function_name))
        return fromFunctionTime(function_node, std::move(arguments), context);

    if (isFunctionAbsent(function_name))
        return applyFunctionAbsent(function_node, std::move(arguments), context);

    if (isDateTimeFunction(function_name))
        return applyDateTimeFunction(function_node, std::move(arguments), context);

    if (isOneArgumentMathFunction(function_name))
        return applyOneArgumentMathFunction(function_node, std::move(arguments), context);

    if (isClampFunction(function_name))
        return applyClampFunction(function_node, std::move(arguments), context);

    if (isMinMaxOfFunction(function_name))
        return applyMinMaxOfFunction(function_node, std::move(arguments), context);

    if (isRoundFunction(function_name))
        return applyRoundFunction(function_node, std::move(arguments), context);

    if (isFunctionPi(function_name))
        return fromFunctionPi(function_node, std::move(arguments), context);

    /// The functions `label_replace` and `label_join` aren't handled here: the converter applies a chain of such functions
    /// at once by calling `applyLabelManipulationFunction`.

    if (isFunctionPredictLinear(function_name))
        return applyFunctionPredictLinear(function_node, std::move(arguments), context);

    if (isFunctionQuantileOverTime(function_name))
        return applyFunctionQuantileOverTime(function_node, std::move(arguments), context);

    if (isFunctionTimestamp(function_name))
        return applyFunctionTimestamp(function_node, std::move(arguments), context);

    if (isFunctionOverRange(function_name))
        return applyFunctionOverRange(function_node, std::move(arguments), context);

    if (isHistogramQuantile(function_name))
        return applyHistogramQuantile(function_node, std::move(arguments), context);

    if (isFunctionDoubleExponentialSmoothing(function_name))
        return applyFunctionDoubleExponentialSmoothing(function_node, std::move(arguments), context);

    if (isFunctionIntegral(function_name))
        return applyFunctionIntegral(function_node, std::move(arguments), context);

    if (isFunctionSort(function_name))
        return applyFunctionSort(function_node, std::move(arguments), context);

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not implemented", function_node->getTypeAndName());
}

}

#pragma once

#include <utility>
#include <DataTypes/IDataType_fwd.h>


namespace DB
{

/// Splits data type `Array(Tuple(<timestamp_type>, <value_type>))` into <timestamp_type> and <value_type>.
std::pair<DataTypePtr, DataTypePtr> splitTimeSeriesType(const DataTypePtr & time_series_type);

}

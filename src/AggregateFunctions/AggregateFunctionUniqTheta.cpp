#include <AggregateFunctions/createAggregateFunctionUniq.h>

namespace DB
{

#if USE_DATASKETCHES
template AggregateFunctionPtr createAggregateFunctionUniq<AggregateFunctionUniqThetaData, AggregateFunctionUniqThetaDataForVariadic>(
    const std::string &, const DataTypes &, const Array &, const Settings *);
#endif

}

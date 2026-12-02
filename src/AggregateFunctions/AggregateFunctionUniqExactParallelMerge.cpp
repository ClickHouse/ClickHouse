#include <AggregateFunctions/createAggregateFunctionUniq.h>

namespace DB
{

template AggregateFunctionPtr createAggregateFunctionUniq<true, AggregateFunctionUniqExactData, AggregateFunctionUniqExactDataForVariadic, true>(
    const std::string &, const DataTypes &, const Array &, const Settings *);

}

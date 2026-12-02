#include <AggregateFunctions/createAggregateFunctionUniq.h>

namespace DB
{

template AggregateFunctionPtr createAggregateFunctionUniq<AggregateFunctionUniqUniquesHashSetData, AggregateFunctionUniqUniquesHashSetDataForVariadic>(
    const std::string &, const DataTypes &, const Array &, const Settings *);

}

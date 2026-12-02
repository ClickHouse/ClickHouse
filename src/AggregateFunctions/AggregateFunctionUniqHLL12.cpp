#include <AggregateFunctions/createAggregateFunctionUniq.h>

namespace DB
{

template AggregateFunctionPtr createAggregateFunctionUniq<false, AggregateFunctionUniqHLL12Data, AggregateFunctionUniqHLL12DataForVariadic, false>(
    const std::string &, const DataTypes &, const Array &, const Settings *);

}

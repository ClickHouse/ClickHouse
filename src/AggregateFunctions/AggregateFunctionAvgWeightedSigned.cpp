#include <AggregateFunctions/AggregateFunctionAvgWeighted.h>


namespace DB
{

#define M(Value) \
    template IAggregateFunction * createAggregateFunctionAvgWeightedOfValues<Value>(const IDataType &, const DataTypes &);
FOR_AVG_WEIGHTED_SIGNED_VALUE_TYPES(M)
#undef M

}

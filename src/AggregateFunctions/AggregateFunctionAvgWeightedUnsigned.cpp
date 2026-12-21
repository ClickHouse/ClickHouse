#include <AggregateFunctions/AggregateFunctionAvgWeighted.h>


namespace DB
{

#define M(Value) \
    template IAggregateFunction * createAggregateFunctionAvgWeightedOfValues<Value>(const IDataType &, const DataTypes &);
FOR_AVG_WEIGHTED_UNSIGNED_VALUE_TYPES(M)
#undef M

}

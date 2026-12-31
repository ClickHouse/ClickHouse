#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Core/ColumnsWithTypeAndName.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>


namespace DB
{

class ActionsDAG;
class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;
class IQueryPlanStep;
class IQueryTreeNode;

/** `EXPLAIN` must not run Tensor Engine: a query can be a long computation. So, while a query is planned to be only described,
  *  - a function that Tensor Engine computes is not replaced by its value if the arguments are constant, see `describeOnly`;
  *  - a scalar subquery with such functions is not executed. It gets a value of its type, and its plan is kept here to be shown.
  * `Context::getExplainedSubqueries` is set for such a query, and not for `EXPLAIN ANALYZE`, which also runs the query.
  */
class ExplainedSubqueries
{
public:
    struct Subquery
    {
        String hash;
        /// The alias. Can be empty.
        String name;
        QueryPlan plan;
        ContextPtr context;
    };

    void add(Subquery subquery);

    /// In the order in which they would be executed.
    VectorWithMemoryTracking<std::unique_ptr<Subquery>> subqueries;
};

/// The same function, if Tensor Engine computes it, but without values. The result of its execution has only default values.
/// It is needed for the types and the headers. Other functions are returned as they are.
FunctionBasePtr describeOnly(FunctionBasePtr function, const ColumnsWithTypeAndName & arguments);

/// Whether the execution of a part of a resolved query would run Tensor Engine.
bool callsTensorEngine(const IQueryTreeNode & node);
bool callsTensorEngine(const QueryPlan & plan);

/// A node of an expression that calls Tensor Engine.
struct TensorEngineCall
{
    /// The name of the result.
    String name;
    /// See `describeTensorOperators`.
    String operators;
};

/// The calls for one block, after `fuseTensorFunctions` if the setting is enabled. Also those in lambda functions.
VectorWithMemoryTracking<TensorEngineCall> getTensorEngineCalls(const ActionsDAG & actions_dag);
VectorWithMemoryTracking<TensorEngineCall> getTensorEngineCalls(const IQueryPlanStep & step);

}

#endif

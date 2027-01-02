#include <Functions/identity.h>
#include <Functions/FunctionFactory.h>
#include <Common/FunctionDocumentation.h>

namespace DB
{

REGISTER_FUNCTION(Identity)
{
    FunctionDocumentation::Description description = R"(
This function returns the argument you pass to it, which is useful for debugging and testing. It lets you bypass index usage to see full scan performance instead. The query analyzer ignores anything inside identity functions when looking for indexes to use, and it also disables constant folding.
)";
    FunctionDocumentation::Syntax syntax = "identity(x)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "Input value.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the input value unchanged.", {"Any"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT identity(42)", "42"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction("identity", [](ContextPtr){ return FunctionIdentityBase::create({}, "identity", true); }, documentation);
}

REGISTER_FUNCTION(CacheCondition)
{
    FunctionDocumentation::Description description = R"(
Marks a stable predicate for reuse in the [query condition cache](/concepts/features/performance/caches/query-condition-cache#condition-cache-hint) as other conditions change.
The argument still filters rows. Wrap one deterministic predicate or conjunction at the start of a `MergeTree` `PREWHERE`.
In `WHERE`, the optimizer gives the marked condition priority when it can safely move to the start of `PREWHERE`.
Enable `use_query_condition_cache` and `enable_multiple_prewhere_read_steps` to cache the marked predicate separately.
)";
    FunctionDocumentation::Syntax syntax = "cacheCondition(predicate)";
    FunctionDocumentation::Arguments arguments = {{"predicate", "The condition to reuse.", {"Any"}}};
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the argument unchanged.", {"Any"}};
    FunctionDocumentation::Examples examples
        = {{"Read a page of matching events",
            R"(
CREATE TABLE events (id UInt64, service String) ENGINE = MergeTree ORDER BY id;
INSERT INTO events VALUES (1, 'api'), (2, 'web'), (3, 'api');
SELECT id FROM events PREWHERE cacheCondition(service = 'api') AND id < 3 ORDER BY id DESC LIMIT 1;
)",
            "1"}};
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction(
        "cacheCondition", [](ContextPtr) { return FunctionIdentityBase::create({}, "cacheCondition", false); }, documentation);
}

REGISTER_FUNCTION(ScalarSubqueryResult)
{
    factory.registerFunction("__scalarSubqueryResult", [](ContextPtr){ return FunctionIdentityBase::create({}, "__scalarSubqueryResult", false); }, FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
}

REGISTER_FUNCTION(ActionName)
{
    factory.registerFunction("__actionName", [](ContextPtr){ return FunctionActionName::create({}); }, FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
}

}

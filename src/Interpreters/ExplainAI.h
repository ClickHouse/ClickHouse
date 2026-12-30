#pragma once

#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IAST;
class QueryPlan;
class WriteBuffer;

struct ExplainAISettings
{
    bool show_functions = false;
    bool estimate_calls = false;
    Int64 sample = 1;
    Int64 response_bytes = 0;
    Int64 output_tokens = 0;
    Int64 input_cents_per_million = 0;
    Int64 output_cents_per_million = 0;

    bool enabled() const { return show_functions || estimate_calls; }
    void validate(const IAST & query, const ContextPtr & context, bool local_text_plan) const;
    void explain(QueryPlan & plan, const IAST & query, const ContextPtr & context, WriteBuffer & out) const;
};

}

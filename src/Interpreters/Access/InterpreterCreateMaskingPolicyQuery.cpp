#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/Access/InterpreterCreateMaskingPolicyQuery.h>

#include <Interpreters/executeDDLQueryOnCluster.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}


BlockIO InterpreterCreateMaskingPolicyQuery::execute()
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Masking Policies are available only in ClickHouse Cloud");
}

void registerInterpreterCreateMaskingPolicyQuery(InterpreterFactory & factory);
void registerInterpreterCreateMaskingPolicyQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateMaskingPolicyQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateMaskingPolicyQuery", create_fn);
}

}

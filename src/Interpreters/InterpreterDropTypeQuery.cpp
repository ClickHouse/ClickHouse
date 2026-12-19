#include <Interpreters/InterpreterDropTypeQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/UserDefinedTypeCatalog.h>
#include <Parsers/ASTDropTypeQuery.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool fsync_metadata;
}

BlockIO InterpreterDropTypeQuery::execute()
{
    const auto & query = query_ptr->as<const ASTDropTypeQuery &>();
    const auto current_context = getContext();
    current_context->checkAccess(AccessType::DROP_TYPE);
    const bool fsync_metadata = current_context->getSettingsRef()[Setting::fsync_metadata];
    current_context->getUserDefinedTypeCatalog().drop(query.name, query.if_exists, fsync_metadata);
    return {};
}

void registerInterpreterDropTypeQuery(InterpreterFactory & factory);
void registerInterpreterDropTypeQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterDropTypeQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterDropTypeQuery", create_fn);
}

}

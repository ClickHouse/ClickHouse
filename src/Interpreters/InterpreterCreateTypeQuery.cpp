#include <Interpreters/InterpreterCreateTypeQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/UserDefinedTypeCatalog.h>
#include <Parsers/ASTCreateTypeQuery.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool fsync_metadata;
}

BlockIO InterpreterCreateTypeQuery::execute()
{
    const auto & query = query_ptr->as<const ASTCreateTypeQuery &>();
    const auto current_context = getContext();
    current_context->checkAccess(AccessType::CREATE_TYPE);
    if (query.or_replace)
        current_context->checkAccess(AccessType::DROP_TYPE);

    const bool fsync_metadata = current_context->getSettingsRef()[Setting::fsync_metadata];
    current_context->getUserDefinedTypeCatalog().create(query, current_context, fsync_metadata);
    return {};
}

void registerInterpreterCreateTypeQuery(InterpreterFactory & factory);
void registerInterpreterCreateTypeQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateTypeQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateTypeQuery", create_fn);
}

}

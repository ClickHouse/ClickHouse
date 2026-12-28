#include <Interpreters/Access/InterpreterCheckGrantQuery.h>

#include <Access/AccessControl.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterFactory.h>
#include <Parsers/Access/ASTCheckGrantQuery.h>
#include <Processors/Sources/SourceFromSingleChunk.h>


namespace DB
{

BlockIO InterpreterCheckGrantQuery::execute()
{
    auto & query = query_ptr->as<ASTCheckGrantQuery &>();

    /// Collect access rights elements which will be checked.
    AccessRightsElements & elements_to_check_grant = query.access_rights_elements;
    elements_to_check_grant.throwIfFilterIsNotCompilable();
    AccessControl::canonicalizeFunctionNames(elements_to_check_grant);
    String current_database = getContext()->getCurrentDatabase();
    elements_to_check_grant.replaceEmptyDatabase(current_database);
    elements_to_check_grant.eraseNotGrantable();

    /// `ContextAccess::isGranted` also applies the settings that restrict the session, such as `readonly`.
    auto access_rights = getContext()->getAccess()->getAccessRightsWithImplicit();
    bool is_granted = access_rights->isGranted(elements_to_check_grant);

    BlockIO res;
    res.pipeline = QueryPipeline(
        std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(Block{{ColumnUInt8::create(1, is_granted), make_intrusive<DataTypeUInt8>(), "result"}})));

    return res;
}

void registerInterpreterCheckGrantQuery(InterpreterFactory & factory);
void registerInterpreterCheckGrantQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCheckGrantQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCheckGrantQuery", create_fn);
}

}

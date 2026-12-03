#pragma once

#include <Core/QualifiedTableName.h>
#include <Interpreters/Context_fwd.h>

#include <Poco/AutoPtr.h>

namespace Poco
{
namespace Util
{
class AbstractConfiguration;
}
}

namespace DB
{

class ASTCreateQuery;
using DictionaryConfigurationPtr = Poco::AutoPtr<Poco::Util::AbstractConfiguration>;

/// Convert dictionary AST to Poco::AbstractConfiguration
/// This function is necessary because all loadable objects configuration are Poco::AbstractConfiguration
/// Can throw exception if query is ill-formed
DictionaryConfigurationPtr
getDictionaryConfigurationFromAST(const ASTCreateQuery & query, ContextPtr context, const std::string & database_ = "");

struct ClickHouseDictionarySourceInfo
{
    QualifiedTableName table_name;
    String query;
    bool is_local = false;
    /// The host did not resolve, so locality is unknown rather than remote.
    bool host_unresolved = false;
};

std::optional<ClickHouseDictionarySourceInfo>
getInfoIfClickHouseDictionarySource(DictionaryConfigurationPtr & config, ContextPtr global_context);

/// Whether the dictionary may read from this server, so its source would read as the user it names.
/// Unknown counts as local: an unresolved host, or one hidden in a named collection.
bool mayBeLocalClickHouseDictionarySource(const ASTCreateQuery & query, ContextPtr context, const std::string & database_ = "");

/// Whether the definition has the `ClickHouse` source and names no credentials (`user`, `password`) in it.
/// The queries that such a source runs on this server have no user to authenticate as, so the SQL security
/// of the dictionary says who runs them. It is the same condition as the one the source checks when it is created
/// (see `registerDictionarySourceClickHouse`), except that a named collection can still bring credentials then.
bool isClickHouseDictionarySourceWithoutCredentials(const ASTCreateQuery & query);

/// The SQL security of a dictionary created by a query, as `getDictionaryConfigurationFromAST` writes it, relative
/// to the dictionary. It is outside of the `source` element, whose keys are the ones written in the definition.
inline constexpr auto dictionary_sql_security_type_key = "sql_security.type";
inline constexpr auto dictionary_sql_security_definer_key = "sql_security.definer";

}

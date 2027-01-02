#pragma once

namespace DB
{

/// Server settings used by `ContextAccess::addImplicitAccessRights`.
struct ImplicitExpansionSettings
{
    bool select_from_system_db_requires_grant = false;
    bool select_from_information_schema_requires_grant = false;
    bool user_query_log_enabled = false;
    bool table_engines_require_grant = false;

    bool operator ==(const ImplicitExpansionSettings &) const = default;
};

}

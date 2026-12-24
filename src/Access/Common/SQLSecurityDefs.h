#pragma once
#include <Core/Types.h>


/// SQL security enum. Used in ASTSQLSecurity::type. For more info, please refer to the docs/sql-reference/statements/create/view.md#sql_security
enum class SQLSecurityType : uint8_t
{
    INVOKER,  /// All queries will be executed with the current user's context.
    DEFINER, /// All queries will be executed with the specified user's context.
    NONE, /// All queries will be executed with the global context.
};

/// What a view with `SQL SECURITY DEFINER` or `NONE` that hides rows takes from the query of the user who reads it.
enum class SQLSecurityViewIsolation : uint8_t
{
    OPAQUE, /// Nothing: the view is read in full.
    KEY_LOOKUP, /// The conditions `column = constant` and `column IN (constants)` on the key columns of its table.
    UNSEALED, /// The setting value `transparent`. Everything, as before 26.10: the view is not sealed, and the query's conditions and optimizations reach into it. Not named `TRANSPARENT`, because `wingdi.h` defines a macro with that name.
};

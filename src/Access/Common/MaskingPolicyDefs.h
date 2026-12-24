#pragma once

#include <Core/Types.h>


namespace DB
{

/// Represents the full name of a masking policy, e.g. "mask_email ON mydb.mytable".
struct MaskingPolicyName
{
    String short_name;
    String database;
    String table_name;

    [[nodiscard]] bool empty() const { return short_name.empty(); }
    [[nodiscard]] String toString() const;
    [[nodiscard]] auto toTuple() const { return std::tie(short_name, database, table_name); }
    friend bool operator ==(const MaskingPolicyName & left, const MaskingPolicyName & right) { return left.toTuple() == right.toTuple(); }
    friend bool operator !=(const MaskingPolicyName & left, const MaskingPolicyName & right) { return left.toTuple() != right.toTuple(); }
};

}

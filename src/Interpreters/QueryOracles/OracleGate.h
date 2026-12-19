#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <cstdint>

namespace DB
{

class ASTSelectQuery;

/// Per-oracle relaxations of the standard `isSafeForOracle` shape gate. Each bit skips exactly
/// one rejection clause; an oracle that sets a bit takes ownership of the soundness obligation
/// that clause protected.
enum class GateRelax : uint32_t
{
    None                   = 0,
    AllowArrayJoinClause   = 1u << 0,
    AllowGroupingModifiers = 1u << 1,   /// CUBE / ROLLUP / GROUPING SETS / GROUP BY ALL
    AllowDistinct          = 1u << 2,
    AllowLimit             = 1u << 3,   /// LIMIT / OFFSET / LIMIT BY / LIMIT AFTER / UNTIL
    AllowPrewhere          = 1u << 4,
    AllowWindow            = 1u << 5,   /// with the oracle's own window allowlist on top
};

inline bool hasRelax(GateRelax mask, GateRelax bit)
{
    return (static_cast<uint32_t>(mask) & static_cast<uint32_t>(bit)) != 0;
}

/// Exactly one physical table in FROM (no JOIN / ARRAY JOIN / subquery / table function),
/// resolved through DatabaseCatalog. nullptr on any failure or ambiguity.
StoragePtr resolveSingleTableStorage(const ASTSelectQuery & select, const ContextPtr & context);

}

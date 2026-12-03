#pragma once
#include <Core/Joins.h>
#include <Interpreters/joinDispatch.h>
namespace DB
{
/// A probe row may produce several output rows and needs a replication offset.
constexpr bool needsReplication(JoinKind kind, JoinStrictness strictness)
{
    return strictness == JoinStrictness::All
        || (kind == JoinKind::Right && (strictness == JoinStrictness::Any || strictness == JoinStrictness::Semi));
}

constexpr bool needsProbeFilter(JoinKind kind, JoinStrictness strictness)
{
    return !needsReplication(kind, strictness)
        && (isInnerOrRight(kind) || (kind == JoinKind::Left && (strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti)));
}

template <JoinKind KIND, JoinStrictness STRICTNESS, typename Map>
struct JoinFeatures
{
    static constexpr bool is_any_join = STRICTNESS == JoinStrictness::Any;
    static constexpr bool is_all_join = STRICTNESS == JoinStrictness::All;
    static constexpr bool is_asof_join = STRICTNESS == JoinStrictness::Asof;
    static constexpr bool is_semi_join = STRICTNESS == JoinStrictness::Semi;
    static constexpr bool is_anti_join = STRICTNESS == JoinStrictness::Anti;
    static constexpr bool is_any_or_semi_join = is_any_join || STRICTNESS == JoinStrictness::RightAny || (is_semi_join && KIND == JoinKind::Left);

    static constexpr bool left = KIND == JoinKind::Left;
    static constexpr bool right = KIND == JoinKind::Right;
    static constexpr bool inner = KIND == JoinKind::Inner;
    static constexpr bool full = KIND == JoinKind::Full;

    static constexpr bool need_replication = needsReplication(KIND, STRICTNESS);
    static constexpr bool need_filter = needsProbeFilter(KIND, STRICTNESS);

    /// Whether we need to add default values for columns from the left table.
    static constexpr bool add_missing = (left || full) && !is_semi_join;

    /// Whether we need to store flags for rows from the right table table
    /// that indicates if they have matches in the left table.
    static constexpr bool need_flags = MapGetter<KIND, STRICTNESS, mapsKindOf<Map>()>::flagged;

    static constexpr bool is_maps_all = std::is_same_v<std::decay_t<Map>, HashJoin::MapsAll>;

    /// Whether the maps are only built for a join of one clause: INNER ANY on a set map needs one disjunct, and RIGHT ANTI
    /// on one row per key is used for `EXCEPT DISTINCT`, which always has a single clause.
    static constexpr bool one_clause_only = (inner && is_any_join && SetJoinMaps<Map>)
        || (right && is_anti_join && std::is_same_v<std::decay_t<Map>, HashJoin::MapsOne>);
};

}

#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Sections.h>

/** The first stage of the overlay of two areal geometries: the turns, i.e. the points where the boundaries meet,
  * with the operations that say which boundary to follow after each of them.
  *
  * The turns are the same, and in the same order, as Boost.Geometry finds them:
  * the later stages depend on every bit of them and on their order.
  *
  * The functions are defined for the coordinate systems `Cartesian` and `Spherical`.
  * On the sphere they look at the same points many times, and keep the trigonometric functions of the points
  * in a table for the time of a call. A `SphericalTrigCache` of the caller is used instead if there is one:
  * create it around several calls for the same geometries.
  */

namespace DB
{
struct CancellationBudget;
}

namespace DB::Geo
{

/// Appends to `turns` the turns between the rings of two geometries: the same turns, in the same order, as
/// `boost::geometry::get_turns` with the policy `assign_policy_only_start_turns` gives for two geometries of the same kind.
/// The geometries are the sources 0 and 1 of the segment identifiers. With `reverse1` (`reverse2`) the rings
/// of the geometry are read backwards, and the segment indexes refer to the reversed rings.
template <typename CS>
void getTurns(const ArealGeometry & geometry1, const ArealGeometry & geometry2, bool reverse1, bool reverse2, Turns & turns);

/// The same with explicit sources: the first operation of every turn is on a segment of `geometry1` and gets
/// `source_index1`, the second one is on a segment of `geometry2` and gets `source_index2`.
///
/// It is needed to reproduce `boost::geometry::get_turns` for geometries of different kinds. When the first
/// geometry is a multi-polygon and the second one is a polygon, or the first one is a ring and the second one is
/// a polygon or a multi-polygon, Boost.Geometry finds the turns with the geometries swapped, each keeping its source
/// index: `get_turns<Reverse1, Reverse2>(a, b)` is then `getTurns<CS>(b, 1, reverse2, a, 0, reverse1, turns)`.
/// The swap changes the order of the turns and the order of the two operations in every turn.
/// `cancellation`, if not null, is charged with the work, so that a long search can be cancelled.
template <typename CS>
void getTurns(
    const ArealGeometry & geometry1, Int32 source_index1, bool reverse1,
    const ArealGeometry & geometry2, Int32 source_index2, bool reverse2,
    Turns & turns, CancellationBudget * cancellation = nullptr);

/// Appends the turns of a geometry with itself (between its different rings, and between the parts of one ring):
/// the same as `boost::geometry::detail::self_get_turn_points::self_turns` with the policy `assign_policy_only_start_turns`.
/// Both segment identifiers of the turns get `source_index`.
template <typename CS>
void getSelfTurns(const ArealGeometry & geometry, bool reverse, Int32 source_index, Turns & turns);


/** The general forms of the functions above, for the algorithms other than the overlay
  * (the predicates and the check of validity): with a choice of which intersections make turns,
  * and with a way to stop the search early.
  */

/// Which intersections of two segments make turns, in addition to the ones that always do (the segments cross,
/// or one or both of them end at the common point, or they overlap and have the same direction).
/// The flags are the ones of the "assign policies" of Boost.Geometry.
struct TurnPolicy
{
    /// One segment ends where the other one starts, or both start at the common point, or (if `include_start_turn`
    /// is not set) one starts in the interior of the other: a turn with the method `None` and both operations `Continue`.
    bool include_no_turn = false;
    /// A segment of zero length lies on the other segment: the same kind of turn.
    bool include_degenerate = false;
    /// The segments overlap and have opposite directions: turns with the operations `Opposite` for the common points
    /// that otherwise make no turns (with the method `None` if the segments are equal, and `Collinear` if not).
    bool include_opposite = false;
    /// One segment starts in the interior of the other: a turn with the method `Start`.
    bool include_start_turn = false;
};

/// The policy of the overlay: `assign_policy_only_start_turns`. The functions above use it.
inline constexpr TurnPolicy turn_policy_overlay{.include_start_turn = true};
/// `assign_null_policy`: the check of validity looks for the self turns with it.
inline constexpr TurnPolicy turn_policy_null{};
/// What `relate` uses for two areal geometries (`detail::relate::turns::assign_policy<false>`): the same flags.
inline constexpr TurnPolicy turn_policy_relate{};
/// `assign_disjoint_policy`: every common point of two segments makes a turn.
inline constexpr TurnPolicy turn_policy_disjoint{.include_no_turn = true, .include_degenerate = true, .include_opposite = true};

/// A callback that can stop the search. It is called after the turns of a pair of segments are appended:
/// the new turns are `turns[first_new_turn]` and the ones after it. It returns true to stop the search.
///
/// It is not called for the pairs of segments that make no turns. (Boost.Geometry calls its "interrupt policies"
/// with an empty range of turns then; the ones it has do nothing in this case, and return what they returned before.)
struct TurnInterrupt
{
    using Function = bool (*)(void * context, const Turns & turns, size_t first_new_turn);

    /// No callback: the search is never stopped.
    Function function = nullptr;
    void * context = nullptr;

    /// Makes the callback of an object with `bool operator()(const Turns & turns, size_t first_new_turn)`.
    /// The object must live until the search ends.
    template <typename Callable>
    static TurnInterrupt of(Callable & callable)
    {
        return TurnInterrupt{
            [](void * callable_, const Turns & turns, size_t first_new_turn)
            {
                return (*static_cast<Callable *>(callable_))(turns, first_new_turn);
            },
            &callable};
    }
};

/// As `getTurns` with explicit sources. Returns false if the search was stopped by `interrupt`:
/// `turns` has the turns that were found before it, the last of them are the ones the callback was called for.
///
/// `boost::geometry::get_turns` swaps geometries of different kinds, as described above. But `disjoint` and `relate`
/// call the implementation directly (`dispatch::get_turns`), without the swap, for any kinds of geometries.
/// `cancellation`, if not null, is charged with the work, so that a long search can be cancelled.
template <typename CS>
bool getTurns(
    const ArealGeometry & geometry1, Int32 source_index1, bool reverse1,
    const ArealGeometry & geometry2, Int32 source_index2, bool reverse2,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation = nullptr);

/// As `getSelfTurns`. With `skip_adjacent`, the pairs of adjacent segments of a ring are not looked at: the segments
/// that follow each other (also with zero-length segments in between), and the first segment with the last one.
/// Returns false if the search was stopped by `interrupt`.
///
/// The check of validity of Boost.Geometry finds the self turns as `self_turns<false, assign_null_policy>(geometry,
/// strategy, turns, interrupt_policy, 0, true)`, which is `getSelfTurns<CS>(geometry, false, 0, true, turn_policy_null,
/// interrupt, turns)`.
template <typename CS>
bool getSelfTurns(
    const ArealGeometry & geometry, bool reverse, Int32 source_index, bool skip_adjacent,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns);

/// The sections of the rings of a geometry (see `Sections.h`): what every search for turns makes of a geometry first.
/// Each of the functions above makes them for its call. When the same geometry, read the same way, takes part
/// in several searches (the turns between two geometries and then the self turns of each of them, as the overlay
/// needs for geometries of several rings), make the sections once and give them to the searches below:
/// the results are the same.
template <typename CS>
class TurnSections
{
public:
    /// With `reverse` the rings are read backwards. The geometry must live while the sections are used.
    TurnSections(const ArealGeometry & geometry, bool reverse);

    [[nodiscard]] const Detail::SectionList & sections() const { return list; }
    [[nodiscard]] size_t pointCount() const { return point_count; }

private:
    Detail::SectionList list;
    size_t point_count;
};

/// `getTurns` and `getSelfTurns` with the policy and the callback, for sections that are made already.
/// `cancellation`, if not null, is charged with the work, so that a long search can be cancelled.
template <typename CS>
bool getTurns(
    const TurnSections<CS> & sections1, Int32 source_index1, const TurnSections<CS> & sections2, Int32 source_index2,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation = nullptr);

/// `cancellation`, if not null, is charged with the work, so that a long search can be cancelled.
template <typename CS>
bool getSelfTurns(
    const TurnSections<CS> & sections, Int32 source_index, bool skip_adjacent,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation = nullptr);

}

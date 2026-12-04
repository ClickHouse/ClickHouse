#pragma once

#include <base/types.h>

namespace DB::Geo
{

/** One call of the kernel can run for a long time: the union of a million polygons, the noding of lines with
  * millions of intersections, a triangulation of a million points. A query is looked at between its blocks,
  * not inside a call of a function, so nothing but the kernel itself can stop such a call when the query is
  * cancelled or its time limit is exceeded.
  *
  * The loops of the kernel that are not linear in the size of the input, or that do much work for an element,
  * call `checkInterrupt` for every step. Once in `interrupt_period` steps it asks the query of the current thread,
  * and the exception of the cancellation is thrown out of the kernel if the query has to stop.
  * It is thrown from the places where the loop is between two steps, and the kernel is ready for an exception
  * anyway: every allocation can throw the one of the memory limit. Outside of a query nothing is thrown.
  */

/// The number of steps between two looks at the query. A step is from a few nanoseconds to a few microseconds
/// of work, so the query is looked at many times in a second, and the look itself (tens of nanoseconds) costs nothing.
inline constexpr UInt32 interrupt_period = 1 << 14;

/// The steps that are left until the next look at the query.
extern thread_local constinit UInt32 interrupt_countdown;

/// Throws if the query of the current thread is cancelled, and starts the count of the steps again.
void checkInterruptNow();

/// `steps` is the amount of work since the previous call: one for a step of a loop, or the number of elements
/// that a loop without a call of its own has gone through.
inline void checkInterrupt(size_t steps = 1)
{
    if (steps < interrupt_countdown) [[likely]]
        interrupt_countdown -= static_cast<UInt32>(steps);
    else
        checkInterruptNow();
}

/// For a loop over the elements of a large array whose step is a few instructions, so that the count of the steps
/// in a thread-local variable would cost as much as the step: `index` is the number of the step, and the query is
/// looked at when `interrupt_period` steps are done. A loop of less steps does not look at the query at all:
/// where there can be many such loops in one call, their steps are counted by `checkInterrupt` before the loop.
inline void checkInterruptAtStep(size_t index)
{
    if ((index & (interrupt_period - 1)) == interrupt_period - 1) [[unlikely]]
        checkInterruptNow();
}

/// For a pass without a call in its loop over the elements of one thing that is gone through more than once:
/// over the digits of a number, which are found and then parsed, over the characters of a string or of the text
/// of an element of XML, over the points of a geometry that has been read. It is called after the pass with
/// the number of the elements. The number, the string or the geometry of an ordinary size adds nothing to the steps
/// of the loop that it is an element of; one of megabytes is many steps, so that the query is looked at before
/// the next pass over it. A reader of a text does not look at the query at every character: that costs it
/// a tenth of its instructions and more.
inline void checkInterruptAfterPass(size_t elements)
{
    constexpr size_t elements_of_step = 64;
    if (elements >= elements_of_step) [[unlikely]]
        checkInterrupt(elements / elements_of_step);
}

}

#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <iterator>
#include <string_view>
#include <type_traits>
#include <utility>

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
  *
  * The loops that are linear look at the query as well. One geometry can have tens of millions of points:
  * a pass over them is tenths of a second, and a function makes a few passes, so a call that looks at the query
  * only between its passes notices the time limit seconds late. A loop over the parts of a geometry counts
  * a part as a step, and a loop over the points either counts them (`checkInterruptAtStep`), or goes through them
  * in blocks (`forEachWithInterrupt`, `forEachIndexWithInterrupt`), or counts them after it is done
  * (`checkInterruptAfterPass`) if it is a library call over a block of memory.
  *
  * The steps of all loops of a call add up in one count. That matters for a geometry of thousands of parts of
  * thousands of points each: no loop over one of its parts is long, and the parts are too few to be the steps
  * between two looks, but all of them together are the tens of millions of points.
  *
  * An array that is full copies itself to a larger memory when an element is added, and for an array of gigabytes
  * that is a pass of a part of a second inside one `push_back`. The arrays that are as large as a geometry or larger
  * (the points of a result, the text of a writer) get their memory by `reserveWithInterrupt`, which copies a large
  * array in blocks.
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

/// `checkInterrupt(steps)` as a call that is not inlined, for the rare branch of a loop over the elements of an array.
/// The count in the place of the call is a store to a thread-local variable and a call that can do anything,
/// in two branches that come back into the loop: after them the loop reads again from the memory everything that
/// it had in the registers (the size of the array that it fills), on every step. One call in a cold branch
/// leaves the loop as it is without it.
[[gnu::cold]] void checkInterruptOutOfLine(size_t steps);

/// For a loop over the elements of a large array whose step is a few instructions, so that the count of the steps
/// in a thread-local variable would cost as much as the step: `index` is the number of the step, and the steps
/// are counted once in `steps_of_count` of them. A loop of less steps counts nothing: where there can be many
/// such loops in one call (the loops over the points of the parts of a geometry), every one of them is a step
/// of the loop that they are in.
inline void checkInterruptAtStep(size_t index)
{
    constexpr size_t steps_of_count = 64;
    if ((index & (steps_of_count - 1)) == steps_of_count - 1) [[unlikely]]
        checkInterruptOutOfLine(steps_of_count);
}

/// For a pass without a call in its loop over the elements of one thing that is gone through more than once:
/// over the digits of a number, which are found and then parsed, over the characters of a string or of the text
/// of an element of XML, over the points of a geometry that has been read. It is called after the pass with
/// the number of the elements. The number, the string or the geometry of an ordinary size adds nothing to the steps
/// of the loop that it is an element of; one of megabytes is many steps, so that the query is looked at before
/// the next pass over it. A reader of a text does not look at the query at every character: that costs it
/// a tenth of its instructions and more.
///
/// The count is inlined, unlike the one of `checkInterruptAtStep`: it is after the loop and not in it, and a pass over
/// a ring of a hundred points, which is the usual one, would make a call for a subtraction.
inline void checkInterruptAfterPass(size_t elements)
{
    constexpr size_t elements_of_step = 64;
    if (elements >= elements_of_step)
        checkInterrupt(elements / elements_of_step);
}

/// The same for the characters of one token of a text (a number, a name, a run of whitespace), which are a few
/// as a rule: the count is one call in a branch that is out of the way, so that the functions of a reader
/// stay small enough to be inlined into each other.
inline void checkInterruptAfterToken(size_t characters)
{
    constexpr size_t characters_of_step = 64;
    if (characters >= characters_of_step) [[unlikely]]
        checkInterruptOutOfLine(characters / characters_of_step);
}

/// A loop of a reader over the characters of one token of a text: a string, a number, a run of whitespace,
/// a comment, a section of character data. A token is a few characters as a rule, but one token can be all of
/// a text of gigabytes, and a look at the query only after it would come seconds late. The characters from `pos`
/// are gone through in blocks of a megabyte, with a look at the query after a block (a short token is
/// one block, and the look after it counts nothing, as `checkInterruptAfterToken` does).
///
/// `step` is called while `pos` is before `end`: it reads the character at `pos` (the variable that is passed here,
/// which it captures by reference), moves `pos` past it, and returns true, or returns false at the character
/// that ends the token. It can move `pos` by more than one character (an escape sequence), but not past `end`.
/// It returns when `step` returns false, or when `pos` is at `end`.
template <typename Step>
ALWAYS_INLINE void scanTokenWithInterrupt(const char *& pos, const char * const end, Step && step)
{
    constexpr size_t token_block_size = 1 << 20;
    while (pos < end)
    {
        const char * const block_begin = pos;
        const char * const block_end = pos + std::min<size_t>(static_cast<size_t>(end - pos), token_block_size);
        while (pos < block_end)
        {
            if (!step())
            {
                checkInterruptAfterToken(static_cast<size_t>(pos - block_begin));
                return;
            }
        }
        checkInterruptAfterToken(static_cast<size_t>(pos - block_begin));
    }
}

/// The position of the first character of `text` from `pos` for which `predicate` is false, or the size of `text`.
/// For a run of characters of a token that has been found before and is gone through again: the digits of a number
/// that is parsed after a reader of a text has found where it ends, which can be all of a text of gigabytes.
/// The characters are gone through as `scanTokenWithInterrupt` goes through them.
template <typename Predicate>
ALWAYS_INLINE size_t skipWithInterrupt(std::string_view text, size_t pos, Predicate && predicate)
{
    const char * p = text.data() + pos;
    scanTokenWithInterrupt(p, text.data() + text.size(), [&]
    {
        if (!predicate(*p))
            return false;
        ++p;
        return true;
    });
    return static_cast<size_t>(p - text.data());
}

/// The first occurrence of `pattern` (that is not empty) in `text`, or `npos`, as `text.find(pattern)`:
/// the end of a comment or of a section of character data, which can be gigabytes. The text is searched
/// in blocks of a megabyte, with a look at the query between them.
inline size_t findInTextWithInterrupt(std::string_view text, std::string_view pattern)
{
    constexpr size_t text_block_size = 1 << 20;
    for (size_t block_begin = 0;; block_begin += text_block_size)
    {
        /// An occurrence that begins in the block can end after it.
        const size_t block_end = std::min(text.size(), block_begin + text_block_size + pattern.size() - 1);
        const size_t found = text.substr(0, block_end).find(pattern, block_begin);
        if (found != std::string_view::npos || block_end == text.size())
            return found;
        checkInterruptAfterPass(text_block_size);
    }
}

/// `a == b` for strings that can be gigabytes: the text of the parameters of a function, which is compared with
/// the one of the previous row for every row. The strings are compared in blocks of a megabyte, with a look at
/// the query between them.
inline bool equalsWithInterrupt(std::string_view a, std::string_view b)
{
    if (a.size() != b.size())
        return false;
    constexpr size_t text_block_size = 1 << 20;
    for (size_t begin = 0; begin < a.size(); begin += text_block_size)
    {
        const size_t count = std::min(a.size() - begin, text_block_size);
        if (a.substr(begin, count) != b.substr(begin, count))
            return false;
        checkInterruptAfterPass(count);
    }
    return true;
}

/// A pass over the elements of an array whose step is a few instructions: over the points of a geometry, which can be
/// tens of millions, so that one pass is tenths of a second. The elements are gone through in blocks of
/// `interrupt_period` with `checkInterruptAfterPass` after a block. The loop over a block has no call in it,
/// so it is compiled as the plain loop is, with its vector instructions. It is always inlined: what the step
/// accumulates (a sum, a box) is in the registers then, and not in the memory behind the closure.
template <typename Range, typename Step>
ALWAYS_INLINE void forEachWithInterrupt(Range && range, Step && step)
{
    auto * const data = std::data(range);
    const size_t size = std::size(range);
    for (size_t begin = 0; begin < size; begin += interrupt_period)
    {
        const size_t end = std::min<size_t>(size, begin + interrupt_period);
        for (size_t i = begin; i < end; ++i)
            step(data[i]);
        checkInterruptAfterPass(end - begin);
    }
}

/// The same for a loop that needs the number of the element: `step(i)` for every `i` of `[begin, end)`.
template <typename Step>
ALWAYS_INLINE void forEachIndexWithInterrupt(size_t begin, size_t end, Step && step)
{
    for (size_t block_begin = begin; block_begin < end; block_begin += interrupt_period)
    {
        const size_t block_end = std::min<size_t>(end, block_begin + interrupt_period);
        for (size_t i = block_begin; i < block_end; ++i)
            step(i);
        checkInterruptAfterPass(block_end - block_begin);
    }
}

/// For a loop whose steps are counted before it, by `checkInterrupt` with their number: it stops at the first `i`
/// of `[begin, end)` for which `step(i)` returns true, and returns it, or `end`. A loop of less steps than there are
/// between two looks at the query is the plain loop, with nothing after it; a longer one looks at the query
/// after every block.
template <typename Step>
ALWAYS_INLINE size_t findIndexInCountedLoop(size_t begin, size_t end, Step && step)
{
    for (size_t block_begin = begin; block_begin < end; block_begin += interrupt_period)
    {
        const size_t block_end = std::min<size_t>(end, block_begin + interrupt_period);
        for (size_t i = block_begin; i < block_end; ++i)
            if (step(i))
                return i;
        if (block_end != end) [[unlikely]]
            checkInterruptOutOfLine(interrupt_period);
    }
    return end;
}

/// The same for a loop that can stop: the first `i` of `[begin, end)` for which `step(i)` returns true, or `end`.
/// A loop that only has to stop does not need what is returned.
template <typename Step>
ALWAYS_INLINE size_t findIndexWithInterrupt(size_t begin, size_t end, Step && step)
{
    for (size_t block_begin = begin; block_begin < end; block_begin += interrupt_period)
    {
        const size_t block_end = std::min<size_t>(end, block_begin + interrupt_period);
        for (size_t i = block_begin; i < block_end; ++i)
            if (step(i))
                return i;
        checkInterruptAfterPass(block_end - block_begin);
    }
    return end;
}

/// `array.reserve(capacity)` for an array that can be gigabytes. `reserve` copies the array to its new memory
/// in one pass; here a large array is copied in blocks, with a look at the query between them.
///
/// If the look throws, an array of numbers or of points is as it was. The elements of another type (an array
/// of geometries) are moved, and the ones that were moved are left empty: such an array is a result that is being
/// built, and it is not used after the exception.
template <typename Container>
void reserveWithInterrupt(Container & array, size_t capacity)
{
    using Value = typename Container::value_type;

    if (capacity <= array.capacity())
        return;

    /// A smaller array is copied in milliseconds.
    constexpr size_t large_array_bytes = 1 << 24;
    const size_t size = array.size();
    if (size * sizeof(Value) < large_array_bytes
        || !(std::is_trivially_copyable_v<Value> || std::is_nothrow_move_constructible_v<Value>))
    {
        array.reserve(capacity);
        return;
    }

    Container grown;
    grown.reserve(capacity);
    auto * const data = array.data();
    for (size_t begin = 0; begin < size; begin += interrupt_period)
    {
        const size_t count = std::min<size_t>(size - begin, interrupt_period);
        if constexpr (std::is_trivially_copyable_v<Value>)
            grown.insert(grown.end(), data + begin, data + begin + count);
        else
            grown.insert(grown.end(), std::make_move_iterator(data + begin), std::make_move_iterator(data + begin + count));
        checkInterruptAfterPass(count);
    }
    array.swap(grown);
}

/// The memory for one more element of an array that is full: twice what it has, as `push_back` takes it.
/// An element that is added after it must not be a reference to an element of the array.
template <typename Container>
NO_INLINE void growWithInterrupt(Container & array)
{
    reserveWithInterrupt(array, std::max<size_t>(2 * array.capacity(), array.size() + 1));
}

/// The place for one more element at the end of an array that can be gigabytes, before an `emplace_back`.
template <typename Container>
ALWAYS_INLINE void growIfFullWithInterrupt(Container & array)
{
    if (array.size() == array.capacity()) [[unlikely]]
        growWithInterrupt(array);
}

/// `array.push_back(value)` for an array that can grow to gigabytes one element after another: the curves of a buffer,
/// the points of a result. Its new memory is taken by `reserveWithInterrupt`. The value can be an element of the array.
template <typename Container>
ALWAYS_INLINE void pushBackWithInterrupt(Container & array, const typename Container::value_type & value)
{
    if (array.size() == array.capacity()) [[unlikely]]
    {
        /// A copy: the array moves.
        const typename Container::value_type copy = value;
        growWithInterrupt(array);
        array.push_back(copy);
    }
    else
        array.push_back(value);
}

/// Takes the memory for `count` more elements of an array that grows, twice the memory it has at least,
/// as `push_back` does. For the elements that a loop adds with `push_back`, when their number is known before the loop:
/// nothing is called in the loop then, and the array does not move inside it.
template <typename Container>
ALWAYS_INLINE void reserveMoreWithInterrupt(Container & array, size_t count)
{
    if (array.capacity() - array.size() < count) [[unlikely]]
        reserveWithInterrupt(array, std::max(array.size() + count, 2 * array.capacity()));
}

/// Adds the elements `[begin, end)` to the end of a vector in blocks, with a look at the query between them.
/// The memory is taken for all of them at once, and not less than twice what the vector has, as one `insert`
/// of the range would take it: the vector is not moved to a new memory block by block.
/// The elements must not be the ones of the vector itself.
template <typename Container, typename T>
void appendWithInterrupt(Container & to, const T * begin, const T * end)
{
    const size_t total = static_cast<size_t>(end - begin);
    reserveMoreWithInterrupt(to, total);

    while (begin != end)
    {
        const size_t count = std::min<size_t>(end - begin, interrupt_period);
        to.insert(to.end(), begin, begin + count);
        begin += count;
        checkInterruptAfterPass(count);
    }
}

/// The same for a range: the points of a line or of a ring.
template <typename Container, typename Range>
void appendWithInterrupt(Container & to, const Range & range)
{
    appendWithInterrupt(to, std::data(range), std::data(range) + std::size(range));
}

/// `array.resize(count)` and `array.resize(count, value)` for an array that can be as large as a geometry:
/// the new elements are filled, which is a pass over their memory, so the array grows in steps, with a look
/// at the query between them. `resize(size)` is what the array does to get `size` elements.
template <typename Container, typename Resize>
ALWAYS_INLINE void resizeInStepsWithInterrupt(Container & array, size_t count, Resize && resize)
{
    if (array.size() >= count)
    {
        array.resize(count);
        return;
    }

    if (array.capacity() < count)
        reserveWithInterrupt(array, std::max(count, 2 * array.capacity()));

    constexpr size_t fill_step = 64 * interrupt_period;
    while (array.size() < count)
    {
        const size_t step = std::min(count - array.size(), fill_step);
        resize(array.size() + step);
        checkInterruptAfterPass(step);
    }
}

/// The new elements are the default ones: zeros for the numbers and the points, which the array sets
/// as a block of memory.
template <typename Container>
void resizeWithInterrupt(Container & array, size_t count)
{
    resizeInStepsWithInterrupt(array, count, [&](size_t size) { array.resize(size); });
}

template <typename Container>
void resizeWithInterrupt(Container & array, size_t count, const typename Container::value_type & value)
{
    resizeInStepsWithInterrupt(array, count, [&](size_t size) { array.resize(size, value); });
}

/// `array.assign(count, value)` in the same way.
template <typename Container>
void assignWithInterrupt(Container & array, size_t count, const typename Container::value_type & value)
{
    array.clear();
    resizeWithInterrupt(array, count, value);
}

/// `std::reverse` for the points of a geometry: a long range is reversed in blocks, with a look at the query between them.
template <typename T>
void reverseWithInterrupt(T * begin, T * end)
{
    const size_t size = end - begin;
    if (size < 2 * interrupt_period)
    {
        std::reverse(begin, end);
        checkInterruptAfterPass(size);
        return;
    }
    forEachIndexWithInterrupt(0, size / 2, [&](size_t i) { std::swap(begin[i], begin[size - 1 - i]); });
}

/// `std::rotate` for the points of a geometry: a long range is rotated by three reversals.
template <typename T>
void rotateWithInterrupt(T * begin, T * middle, T * end)
{
    if (static_cast<size_t>(end - begin) < 2 * interrupt_period)
    {
        std::rotate(begin, middle, end);
        checkInterruptAfterPass(static_cast<size_t>(end - begin));
        return;
    }
    reverseWithInterrupt(begin, middle);
    reverseWithInterrupt(middle, end);
    reverseWithInterrupt(begin, end);
}

}

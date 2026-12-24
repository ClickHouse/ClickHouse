#pragma once

#include <base/defines.h>

#include <cstdint>

namespace detail
{

/// The frames of the current thread at addresses in [`lowest`, `lowest` + `size`) use the allowed part of its stack.
/// It is empty until the stack of the thread is detected, and frames on other stacks (coroutines, fibers) are outside of it.
struct StackSizeCheckWindow
{
    uintptr_t lowest = 0;
    uintptr_t size = 0;
};

extern constinit thread_local StackSizeCheckWindow stack_size_check_window;

void checkStackSizeSlow(const void * frame_address);

}

/** If the stack is large enough and is near its size, throw an exception.
  * You can call this function in "heavy" functions that may be called recursively
  *  to prevent possible stack overflows.
  */
inline void checkStackSize()
{
    const void * frame_address = __builtin_frame_address(0);
    const uintptr_t frame = reinterpret_cast<uintptr_t>(frame_address);
    const auto & window = detail::stack_size_check_window;
    if (likely(frame >= window.lowest && frame - window.lowest < window.size))
        return;

    detail::checkStackSizeSlow(frame_address);
}

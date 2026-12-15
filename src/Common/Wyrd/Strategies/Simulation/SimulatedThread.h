#pragma once

#include <base/types.h>

#include <boost/context/fiber.hpp>

#include <functional>

namespace DB::Wyrd::SimulationMode
{

struct SimulatedThread
{
    SimulatedThread(UInt32 id_, size_t stack_size, std::function<void()> body_);

    void resume();
    void suspend();
    [[nodiscard]] bool finished() const;

    /// The readable part of the fiber stack, without its guard page.
    struct Stack
    {
        void * begin = nullptr;
        size_t size = 0;
    };
    [[nodiscard]] Stack stack() const { return fiber_stack; }

    const UInt32 id;

private:
    Stack fiber_stack;
    boost::context::fiber fiber;
    boost::context::fiber kernel;
};

}

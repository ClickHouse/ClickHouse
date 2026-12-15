#include <Common/Wyrd/Strategies/Simulation/SimulatedThread.h>

#include <boost/context/protected_fixedsize_stack.hpp>

#include <memory>

namespace DB::Wyrd::SimulationMode
{

namespace
{

/// `protected_fixedsize_stack` that reports where it put the stack.
class RecordingStack
{
public:
    RecordingStack(size_t size, SimulatedThread::Stack & stack_)
        : impl(size)
        , stack(stack_)
    {
    }

    boost::context::stack_context allocate()
    {
        boost::context::stack_context context = impl.allocate();
        const size_t guard_size = boost::context::stack_traits::page_size();
        stack.begin = static_cast<char *>(context.sp) - context.size + guard_size;
        stack.size = context.size - guard_size;
        return context;
    }

    void deallocate(boost::context::stack_context & context) noexcept
    {
        impl.deallocate(context);
    }

private:
    boost::context::protected_fixedsize_stack impl;
    SimulatedThread::Stack & stack;
};

}

SimulatedThread::SimulatedThread(UInt32 id_, size_t stack_size, std::function<void()> body_)
    : id(id_)
{
    auto routine = [this, body = std::move(body_)](boost::context::fiber && caller)
    {
        kernel = std::move(caller);
        body();
        return std::move(kernel);
    };

    fiber = boost::context::fiber(std::allocator_arg, RecordingStack(stack_size, fiber_stack), std::move(routine));
}

void SimulatedThread::resume()
{
    fiber = std::move(fiber).resume();
}

void SimulatedThread::suspend()
{
    kernel = std::move(kernel).resume();
}

bool SimulatedThread::finished() const
{
    return !fiber;
}

}

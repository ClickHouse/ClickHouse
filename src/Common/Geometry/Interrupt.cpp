#include <Common/Geometry/Interrupt.h>

#include <Common/CurrentThread.h>

namespace DB::Geo
{

thread_local constinit UInt32 interrupt_countdown = interrupt_period;

void checkInterruptNow()
{
    interrupt_countdown = interrupt_period;
    CurrentThread::checkIfNotCancelled();
}

void checkInterruptOutOfLine(size_t steps)
{
    checkInterrupt(steps);
}

}

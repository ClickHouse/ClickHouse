#include <Processors/Executors/Runtime/V2/Pipeline/Updates/UpdatesChannel.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Processors/Port.h>
#include <Common/Wyrd/Facade/Invariants.h>

namespace DB
{

namespace Runtime::V2
{

template <class PortT>
UpdatesChannel<PortT>::UpdatesChannel(const UpdatesChannel & other)
{
    if (other.isConnected())
        Wyrd::abort("Cannot copy a port with a connected update channel");
}

template <class PortT>
void UpdatesChannel<PortT>::connect(ExecutingProcessor & owner_, PortT & port_)
{
    if (isConnected())
        Wyrd::abort("Update channel is already connected");

    port = &port_;
    owner = &owner_;
}

template <class PortT>
void UpdatesChannel<PortT>::disconnect()
{
    if (owner)
        owner->incoming_updates.remove(*port);

    port = nullptr;
    owner = nullptr;
}

template <class PortT>
bool UpdatesChannel<PortT>::isConnected() const
{
    return owner != nullptr;
}

template <class PortT>
ExecutingProcessor & UpdatesChannel<PortT>::getOwner() const
{
    if (!isConnected())
        Wyrd::abort("Update channel is not connected: the port was connected outside a pipeline update");

    return *owner;
}

template <class PortT>
void UpdatesChannel<PortT>::notifyChanges()
{
    if (!owner || in_round_updates)
        return;

    in_round_updates = true;
    owner->round_updates.push(*port);
}

template <class PortT>
void UpdatesChannel<PortT>::markDrained()
{
    in_round_updates = false;
}

template class UpdatesChannel<InputPort>;
template class UpdatesChannel<OutputPort>;

}

}

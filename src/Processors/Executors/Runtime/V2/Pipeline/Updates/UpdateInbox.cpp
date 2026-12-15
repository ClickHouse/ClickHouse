#include <Processors/Executors/Runtime/V2/Pipeline/Updates/UpdateInbox.h>
#include <Processors/Port.h>

#include <utility>

namespace DB
{

namespace Runtime::V2
{

static UpdateInboxEntry bottom;

namespace
{

void unlink(UpdateInboxEntry *& head, UpdateInboxEntry & entry)
{
    for (UpdateInboxEntry ** link = &head; *link != &bottom; link = &(*link)->next)
    {
        if (*link == &entry)
        {
            *link = std::exchange(entry.next, nullptr);
            return;
        }
    }
}

}

UpdateInbox::UpdateInbox()
    : inputs(&bottom)
    , outputs(&bottom)
{
}

template <class PortT>
void UpdateInbox::drain(UpdateInboxEntry *& head, VectorWithMemoryTracking<PortT *> & ports_out)
{
    ports_out.clear();

    for (UpdateInboxEntry * entry = std::exchange(head, &bottom); entry != &bottom; entry = std::exchange(entry->next, nullptr))
        ports_out.push_back(entry->as<PortT>());
}

void UpdateInbox::push(InputPort & port)
{
    if (port.next)
        return;

    port.next = inputs;
    inputs = &port;
}

void UpdateInbox::push(OutputPort & port)
{
    if (port.next)
        return;

    port.next = outputs;
    outputs = &port;
}

void UpdateInbox::remove(InputPort & port)
{
    unlink(inputs, port);
}

void UpdateInbox::remove(OutputPort & port)
{
    unlink(outputs, port);
}

void UpdateInbox::drain(IProcessor::UpdatedInputPorts & inputs_out, IProcessor::UpdatedOutputPorts & outputs_out)
{
    drain(inputs, inputs_out);
    drain(outputs, outputs_out);
}

}

}

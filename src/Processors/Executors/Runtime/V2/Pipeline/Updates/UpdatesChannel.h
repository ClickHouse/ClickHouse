#pragma once

namespace DB
{

class InputPort;
class OutputPort;

namespace Runtime::V2
{

struct ExecutingProcessor;

/// Connects a port to the execution state of its processor, so that changes of the port are noticed.
template <class PortT>
class UpdatesChannel
{
public:
    UpdatesChannel() = default;
    UpdatesChannel(const UpdatesChannel & other);
    UpdatesChannel & operator=(const UpdatesChannel &) = delete;

    void connect(ExecutingProcessor & owner_, PortT & port_);
    void disconnect();
    [[nodiscard]] bool isConnected() const;
    [[nodiscard]] ExecutingProcessor & getOwner() const;

    void notifyChanges();
    void markDrained();

private:
    PortT * port = nullptr;
    ExecutingProcessor * owner = nullptr;
    bool in_round_updates = false;
};

extern template class UpdatesChannel<InputPort>;
extern template class UpdatesChannel<OutputPort>;

}

}

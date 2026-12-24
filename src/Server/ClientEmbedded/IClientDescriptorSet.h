#pragma once

namespace DB
{


// Interface, which handles descriptor pairs, that could be attached to an embedded client.
// The client reads and writes the descriptors through its own buffers.
class IClientDescriptorSet
{
public:
    struct DescriptorSet
    {
        int in = -1;
        int out = -1;
        int err = -1;
    };

    virtual DescriptorSet getDescriptorsForClient() = 0;

    virtual DescriptorSet getDescriptorsForServer() = 0;

    [[nodiscard]] virtual bool isPty() const = 0;

    virtual void closeServerDescriptors() = 0;

    virtual void closeStdIn() = 0;

    virtual ~IClientDescriptorSet() = default;
};

}

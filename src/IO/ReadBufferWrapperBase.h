#pragma once

namespace DB
{

class ReadBuffer;

}


namespace DB
{

class ReadBufferWrapperBase
{
public:
    [[nodiscard]] virtual const ReadBuffer & getWrappedReadBuffer() const = 0;
    virtual ~ReadBufferWrapperBase() = default;
};

}

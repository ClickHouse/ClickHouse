#pragma once

#include <Common/XML/InputDecoder.h>
#include <IO/ReadBuffer.h>


namespace DB
{

/// Lets the XML parser read a document from a `ReadBuffer`: pass it to `Poco::XML::InputSource`.
/// The exceptions of the buffer pass through the parser.
class XMLInputFromReadBuffer final : public XML::IInput
{
public:
    explicit XMLInputFromReadBuffer(ReadBuffer & in_) : in(in_) {}

    size_t read(char * to, size_t size) override
    {
        /// The buffer is not asked again after it has reported the end of the data.
        if (is_finished)
            return 0;

        size_t bytes_read = in.read(to, size);
        if (bytes_read < size)
            is_finished = true;
        return bytes_read;
    }

private:
    ReadBuffer & in;
    bool is_finished = false;
};

}

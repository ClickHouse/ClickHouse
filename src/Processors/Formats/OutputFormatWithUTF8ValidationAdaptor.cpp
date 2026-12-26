#include <Processors/Formats/OutputFormatWithUTF8ValidationAdaptor.h>

namespace DB
{

void FormatWriteBuffers::enableUTF8Validation()
{
    validating_ostr = std::make_unique<WriteBufferValidUTF8>(out);
}

void FormatWriteBuffers::enableRollback()
{
    peekable_out = std::make_unique<AutoCanceledWriteBuffer<PeekableWriteBuffer>>(*validatingOrOut());
}

WriteBuffer * FormatWriteBuffers::top()
{
    return peekable_out ? peekable_out.get() : validatingOrOut();
}

WriteBuffer * FormatWriteBuffers::validatingOrOut()
{
    return validating_ostr ? validating_ostr.get() : &out;
}

void FormatWriteBuffers::next()
{
    if (peekable_out)
        peekable_out->next();
    if (validating_ostr)
        validating_ostr->next();
}

void FormatWriteBuffers::reattach()
{
    if (peekable_out)
        peekable_out->reattachToSubBuffer();
}

void FormatWriteBuffers::finalize()
{
    if (peekable_out && !peekable_out->isCanceled())
        peekable_out->finalize();
    if (validating_ostr)
        validating_ostr->finalize();
}

void FormatWriteBuffers::reset()
{
    if (validating_ostr)
        validating_ostr = std::make_unique<WriteBufferValidUTF8>(out);
    if (peekable_out)
        peekable_out = std::make_unique<PeekableWriteBuffer>(*validatingOrOut());
}

}

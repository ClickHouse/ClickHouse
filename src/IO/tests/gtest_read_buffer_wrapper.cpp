#include <gtest/gtest.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>

using namespace DB;

namespace
{

/// Its refill gives `ab` with the position after `a`.
class RefillWithOffset : public ReadBuffer
{
public:
    RefillWithOffset() : ReadBuffer(nullptr, 0) {}

private:
    char data[2] = {'a', 'b'};
    bool done = false;

    bool nextImpl() override
    {
        if (done)
            return false;
        done = true;
        working_buffer = Buffer(data, data + sizeof(data));
        nextimpl_working_buffer_offset = 1;
        return true;
    }
};

}

TEST(ReadBufferWrapper, KeepsThePositionOfTheWrappedBufferAfterRefill)
{
    RefillWithOffset in;
    auto wrapper = wrapReadBufferReference(in);
    String result;
    readStringUntilEOF(result, *wrapper);
    EXPECT_EQ(result, "b");
    EXPECT_EQ(wrapper->count(), 1);
}

TEST(ReadBufferWrapper, CountsOnlyTheBytesReadThroughTheWrapper)
{
    ReadBufferFromString in(std::string_view("abc"));
    in.ignore(1);
    auto wrapper = wrapReadBufferReference(in);
    String result;
    readStringUntilEOF(result, *wrapper);
    EXPECT_EQ(result, "bc");
    EXPECT_EQ(wrapper->count(), 2);
}

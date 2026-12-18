#pragma once

#include <base/types.h>
#include <Common/MD5.h>

#include <cstdint>

namespace BuzzHouse
{

class MD5Impl
{
private:
    /// 8 KB buffer
    static const constexpr size_t inputBufferSize = 8192;

    uint8_t inputBuffer[inputBufferSize]{};

public:
    void hashFile(const String & filePath, DB::MD5Hasher::Digest & res);
};

}

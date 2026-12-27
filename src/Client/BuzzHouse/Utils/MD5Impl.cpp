#include <Client/BuzzHouse/Utils/MD5Impl.h>
#include <Common/Exception.h>

#include <fstream>

namespace DB
{
namespace ErrorCodes
{
extern const int BUZZHOUSE;
}
}

namespace BuzzHouse
{

void MD5Impl::hashFile(const String & filePath, DB::MD5Hasher::Digest & res)
{
    std::ifstream file(filePath, std::ios::binary);

    if (!file)
    {
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Could not open file: {}", filePath);
    }
    DB::MD5Hasher ctx;
    while (file.read(reinterpret_cast<char *>(inputBuffer), inputBufferSize) || file.gcount() > 0)
    {
        ctx.update(inputBuffer, static_cast<size_t>(file.gcount()));
    }
    res = ctx.finalize();
}

}

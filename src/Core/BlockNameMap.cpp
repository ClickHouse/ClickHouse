#include <Core/BlockNameMap.h>
#include <Core/Block.h>

namespace DB
{

BlockNameMap getNamesToIndexesMap(const Block & block)
{
    auto const & index_by_name = block.getIndexByName();

    BlockNameMap res;
    res.reserve(index_by_name.size());
    for (const auto & [name, index] : index_by_name)
        res[name] = index;
    return res;
}

}

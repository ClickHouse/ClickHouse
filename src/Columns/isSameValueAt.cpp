#include <Columns/isSameValueAt.h>

#include <Common/Arena.h>

namespace DB
{

bool isSameValueAt(const IColumn & lhs, size_t n, const IColumn & rhs, size_t m)
{
    Arena arena;
    const char * lhs_begin = nullptr;
    const std::string_view lhs_value = lhs.serializeValueIntoArena(n, arena, lhs_begin, nullptr);
    const char * rhs_begin = nullptr;
    const std::string_view rhs_value = rhs.serializeValueIntoArena(m, arena, rhs_begin, nullptr);
    return lhs_value == rhs_value;
}

}

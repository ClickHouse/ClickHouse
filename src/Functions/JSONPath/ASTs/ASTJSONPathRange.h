#pragma once

#include <vector>
#include <Parsers/IAST.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
class ASTJSONPathRange : public IAST
{
public:
    String getID(char) const override { return "ASTJSONPathRange"; }

    MutableASTPtr clone() const override { return make_intrusive<ASTJSONPathRange>(*this); }

    /// Ranges to lookup in json array ($[0, 1, 2, 4 to 9])
    /// Range is represented as <start, end (non-inclusive)>
    /// Single index is represented as <start, start + 1>
    VectorWithMemoryTracking<std::pair<UInt32, UInt32>> ranges;
    bool is_star = false;
};

}

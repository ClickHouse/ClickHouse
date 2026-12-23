#pragma once

#include <DataTypes/Serializations/StringGranule.h>

namespace DB::StringGranules
{

struct Payload
{
    PaddedPODArray<char> sizes;
    PaddedPODArray<char> data;

    void encodeDictionary(const Dictionary & dictionary);
    VectorWithMemoryTracking<std::string_view> decodeDictionary() const;
};

struct Record
{
    PaddedPODArray<char> layout;
    Payload payload;

    void encode(Rows rows, const Granule & granule, const Choice & choice);
    void verify(Rows rows, Rows dictionary) const;
};

}

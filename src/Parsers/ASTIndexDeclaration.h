#pragma once

#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTFunction;

/** name BY expr TYPE typename(args) GRANULARITY int in create query
  */
class ASTIndexDeclaration : public IAST
{
public:
    static constexpr auto DEFAULT_INDEX_GRANULARITY = 1uz;
    static constexpr auto DEFAULT_TEXT_INDEX_GRANULARITY = 100'000'000uz;
    /// A `bloom_sliced` index must stay a single granule for the whole part: the reader treats the bitmap
    /// of granule zero as covering every row. A part with this index has at most `UInt32` max rows, and
    /// every complete mark has at least one row, so a granularity of 2^32 marks is never reached and the
    /// writer never starts a second granule. It is `UInt64`, not `size_t`: 2^32 does not fit a 32-bit `size_t` (wasm32).
    static constexpr UInt64 DEFAULT_BLOOM_SLICED_INDEX_GRANULARITY = 4'294'967'296ull;
    static constexpr auto DEFAULT_VECTOR_SIMILARITY_INDEX_GRANULARITY = 100'000'000uz;

    ASTIndexDeclaration() : granularity(0) {}
    ASTIndexDeclaration(ASTPtr expression, ASTPtr type, const String & name_);

    String name;
    UInt64 granularity = DEFAULT_INDEX_GRANULARITY;
    bool part_of_create_index_query = false;

    /** Get the text that identifies this element. */
    String getID(char) const override { return "Index"; }

    ASTPtr clone() const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr getExpression() const;
    boost::intrusive_ptr<ASTFunction> getType() const;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;

private:
    static constexpr size_t expression_idx = 0;
    static constexpr size_t type_idx = 1;
};

class ASTFunction;
UInt64 getSecondaryIndexGranularity(const boost::intrusive_ptr<ASTFunction> & type, const ASTPtr & granularity);

}

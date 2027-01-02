#pragma once

#include <memory>
#include <ranges>

#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Interpreters/BloomFilter.h>
#include <Interpreters/ITokenizer.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

struct MergeTreeIndexGranuleBloomFilterText final : public IMergeTreeIndexGranule
{
    explicit MergeTreeIndexGranuleBloomFilterText(
        const String & index_name_,
        size_t columns_number,
        const BloomFilterParameters & params_);

    ~MergeTreeIndexGranuleBloomFilterText() override = default;

    void serializeBinary(WriteBuffer & ostr) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;

    [[nodiscard]] bool empty() const override { return !has_elems; }

    [[nodiscard]] size_t memoryUsageBytes() const override;

    const String index_name;
    const BloomFilterParameters params;

    std::vector<BloomFilter> bloom_filters;
    bool has_elems;
};

using MergeTreeIndexGranuleBloomFilterTextPtr = std::shared_ptr<MergeTreeIndexGranuleBloomFilterText>;

struct MergeTreeIndexAggregatorBloomFilterText final : IMergeTreeIndexAggregator
{
    explicit MergeTreeIndexAggregatorBloomFilterText(
        const Names & index_columns_,
        const String & index_name_,
        const BloomFilterParameters & params_,
        TokenizerPtr tokenizer_);

    ~MergeTreeIndexAggregatorBloomFilterText() override = default;

    [[nodiscard]] bool empty() const override { return !granule || granule->empty(); }
    MergeTreeIndexGranulePtr getGranuleAndReset() override;

    void update(const Block & block, size_t * pos, size_t limit) override;

    Names index_columns;
    String index_name;
    BloomFilterParameters params;

    std::unique_ptr<ITokenizer> owned_tokenizer;
    TokenizerPtr tokenizer;

    MergeTreeIndexGranuleBloomFilterTextPtr granule;
};


class MergeTreeConditionBloomFilterText final : public IMergeTreeIndexCondition
{
public:
    MergeTreeConditionBloomFilterText(
            const ActionsDAG::Node * predicate,
            ContextPtr context,
            const Block & index_sample_block,
            const BloomFilterParameters & params_,
            TokenizerPtr token_extactor_,
            IsShadowingColumn is_column_shadowing_map_subcolumn_,
            JSONIndexArgumentTypes json_argument_types_);

    ~MergeTreeConditionBloomFilterText() override = default;

    [[nodiscard]] bool alwaysUnknownOrTrue() const override;
    [[nodiscard]] bool mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const override;
    [[nodiscard]] std::string getDescription() const override { return ""; }

private:
    struct KeyTuplePositionMapping
    {
        KeyTuplePositionMapping(size_t tuple_index_, size_t key_index_) : tuple_index(tuple_index_), key_index(key_index_) {}

        size_t tuple_index;
        size_t key_index;
    };

    /// Strings whose tokens are looked up in the filter of a granule, such as the elements of an `IN` set.
    /// The hashes of a few tokens take much less memory than a Bloom filter and are faster to look up,
    /// so only a needle with many tokens is stored as a filter.
    class TokenizedNeedles
    {
    public:
        explicit TokenizedNeedles(const BloomFilterParameters & params_);

        /// The tokens added since the previous `finishNeedle` belong to the needle that the next `finishNeedle` completes.
        void addToken(const char * data, size_t length);
        void finishNeedle();
        void addNeedle(const VectorWithMemoryTracking<String> & tokens);

        auto indices() const { return std::views::iota(size_t(0), offsets.size()); }

        /// A needle without tokens is contained in every filter.
        bool hasTokens(size_t needle) const { return beginOf(needle) != offsets[needle]; }
        bool isContainedIn(BloomFilter & granule_filter, size_t needle) const;

    private:
        size_t beginOf(size_t needle) const { return needle == 0 ? 0 : offsets[needle - 1]; }

        BloomFilterParameters params;
        /// A needle is a list of hash pairs, two words each. An odd number of words means that the needle is stored as a filter:
        /// the last word is its position in `filters`, and the pair before it is of the first token, which is enough to reject most granules.
        PODArray<UInt64> words;
        /// The end of every needle in `words`.
        PODArray<UInt64> offsets;
        VectorWithMemoryTracking<BloomFilter> filters;
    };

    /// Uses RPN like KeyCondition
    struct RPNElement
    {
        enum Function
        {
            /// Atoms of a Boolean expression.
            FUNCTION_EQUALS,
            FUNCTION_NOT_EQUALS,
            FUNCTION_HAS,
            FUNCTION_IN,
            FUNCTION_MATCH,
            FUNCTION_NOT_IN,
            FUNCTION_MULTI_SEARCH,
            FUNCTION_HAS_ANY,
            FUNCTION_HAS_ALL,
            FUNCTION_UNKNOWN, /// Can take any value.
            /// Operators of the logical expression.
            FUNCTION_NOT,
            FUNCTION_AND,
            FUNCTION_OR,
            /// Constants
            ALWAYS_FALSE,
            ALWAYS_TRUE,
        };

        RPNElement( /// NOLINT
                Function function_ = FUNCTION_UNKNOWN, size_t key_column_ = 0, std::unique_ptr<BloomFilter> && const_bloom_filter_ = nullptr)
                : function(function_), key_column(key_column_), bloom_filter(std::move(const_bloom_filter_)) {}

        Function function = FUNCTION_UNKNOWN;
        /// For FUNCTION_EQUALS, FUNCTION_NOT_EQUALS, FUNCTION_MULTI_SEARCH and FUNCTION_HAS_ANY
        size_t key_column;

        /// For FUNCTION_EQUALS, FUNCTION_NOT_EQUALS
        std::unique_ptr<BloomFilter> bloom_filter;

        /// For FUNCTION_IN, FUNCTION_NOT_IN (one per key column), FUNCTION_MULTI_SEARCH, FUNCTION_HAS_ANY, FUNCTION_HAS_ALL
        /// and FUNCTION_MATCH with alternatives (exactly one)
        VectorWithMemoryTracking<TokenizedNeedles> set_needles;

        /// For FUNCTION_IN and FUNCTION_NOT_IN
        std::vector<size_t> set_key_position;

        /// The element is may-be-true for every granule: no granule filter can fail to contain its filters,
        /// or it is a `NOT IN`, which a granule filter cannot refute.
        bool cannot_reject_granule = false;
    };

    using RPN = std::vector<RPNElement>;

    bool extractAtomFromTree(const RPNBuilderTreeNode & node, RPNElement & out);

    static bool canRejectSomeGranule(const RPNElement & element);

    /// Turns off the evaluation of the `NOT IN` elements that cannot affect the result.
    static void disableUselessNotIn(RPN & rpn);

    bool traverseTreeEquals(
        const String & function_name,
        const RPNBuilderTreeNode & wrapped_key_node,
        const DataTypePtr & value_type,
        const Field & value_field,
        RPNElement & out);

    std::optional<size_t> getKeyIndex(const std::string & key_column_name);
    bool tryPrepareSetBloomFilter(const RPNBuilderTreeNode & left_argument, const RPNBuilderTreeNode & right_argument, RPNElement & out);

    static bool createFunctionEqualsCondition(
        RPNElement & out, const Field & value, const BloomFilterParameters & params, TokenizerPtr tokenizer);

    Names index_columns;
    /// Argument types of the JSON index functions of this index, by position in `index_columns`.
    JSONIndexArgumentTypes json_argument_types;
    DataTypes index_data_types;
    BloomFilterParameters params;

    std::unique_ptr<ITokenizer> owned_tokenizer;
    TokenizerPtr tokenizer;
    IsShadowingColumn is_column_shadowing_map_subcolumn;

    RPN rpn;
};

class MergeTreeIndexBloomFilterText final : public IMergeTreeIndex
{
public:
    MergeTreeIndexBloomFilterText(
        StorageMetadataPtr metadata_snapshot_,
        const IndexDescription & index_,
        const BloomFilterParameters & params_,
        std::unique_ptr<ITokenizer> && tokenizer_)
        : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
        , params(params_)
        , tokenizer(std::move(tokenizer_)) {}

    ~MergeTreeIndexBloomFilterText() override = default;

    [[nodiscard]] MergeTreeIndexGranulePtr createIndexGranule() const override;
    [[nodiscard]] MergeTreeIndexAggregatorPtr createIndexAggregator() const override;

    MergeTreeIndexConditionPtr createIndexCondition(
            const ActionsDAG::Node * predicate, ContextPtr context) const override;

    BloomFilterParameters params;
    /// Function for selecting next token.
    std::unique_ptr<ITokenizer> tokenizer;
};

}

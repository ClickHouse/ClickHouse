#pragma once
#include "config.h"

#include <Common/Documentation.h>
#include <Core/Defines.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <Storages/IndicesDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/ConditionTemplate.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Storages/MergeTree/VectorSearchUtils.h>

#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace DB
{

class IDataPartStorage;
struct MergeTreeDataPartChecksum;
class IMergeTreeDataPart;
class IMergeTreeDataPartInfoForReader;

namespace Internal
{

enum class RPNEvaluationIndexUsefulnessState : uint8_t
{
    // the following states indicate if the index might be useful
    TRUE,
    FALSE,
    // the following states indicate RPN always evaluates to TRUE or FALSE, they are used for short-circuit.
    ALWAYS_TRUE,
    ALWAYS_FALSE
};

[[nodiscard]] inline RPNEvaluationIndexUsefulnessState
evalAndRpnIndexStates(RPNEvaluationIndexUsefulnessState lhs, RPNEvaluationIndexUsefulnessState rhs)
{
    if (lhs == RPNEvaluationIndexUsefulnessState::ALWAYS_FALSE || rhs == RPNEvaluationIndexUsefulnessState::ALWAYS_FALSE)
    {
        // short circuit
        return RPNEvaluationIndexUsefulnessState::ALWAYS_FALSE;
    }
    else if (lhs == RPNEvaluationIndexUsefulnessState::TRUE || rhs == RPNEvaluationIndexUsefulnessState::TRUE)
    {
        return RPNEvaluationIndexUsefulnessState::TRUE;
    }
    else if (lhs == RPNEvaluationIndexUsefulnessState::FALSE || rhs == RPNEvaluationIndexUsefulnessState::FALSE)
    {
        return RPNEvaluationIndexUsefulnessState::FALSE;
    }
    chassert(lhs == RPNEvaluationIndexUsefulnessState::ALWAYS_TRUE && rhs == RPNEvaluationIndexUsefulnessState::ALWAYS_TRUE);
    return RPNEvaluationIndexUsefulnessState::ALWAYS_TRUE;
}

[[nodiscard]] inline RPNEvaluationIndexUsefulnessState
evalOrRpnIndexStates(RPNEvaluationIndexUsefulnessState lhs, RPNEvaluationIndexUsefulnessState rhs)
{
    if (lhs == RPNEvaluationIndexUsefulnessState::ALWAYS_TRUE || rhs == RPNEvaluationIndexUsefulnessState::ALWAYS_TRUE)
    {
        // short circuit
        return RPNEvaluationIndexUsefulnessState::ALWAYS_TRUE;
    }
    else if (lhs == RPNEvaluationIndexUsefulnessState::TRUE || rhs == RPNEvaluationIndexUsefulnessState::TRUE)
    {
        return RPNEvaluationIndexUsefulnessState::TRUE;
    }
    else if (lhs == RPNEvaluationIndexUsefulnessState::FALSE || rhs == RPNEvaluationIndexUsefulnessState::FALSE)
    {
        return RPNEvaluationIndexUsefulnessState::FALSE;
    }
    chassert(lhs == RPNEvaluationIndexUsefulnessState::ALWAYS_FALSE && rhs == RPNEvaluationIndexUsefulnessState::ALWAYS_FALSE);
    return RPNEvaluationIndexUsefulnessState::ALWAYS_FALSE;
}
}

class ActionsDAG;
class Block;
struct MergeTreeWriterSettings;
struct MergeTreeDataPartChecksums;

/// Is a value written with @from decoded identically when read back as @to? Used for the skip index
/// granules and the column statistics of a part that stores a column with a type different from the
/// current metadata (e.g. after extending an `Enum`). Fail-closed: a conversion not known to keep the
/// representation is treated as incompatible.
bool isRepresentationPreservingConversion(const IDataType * from, const IDataType * to);

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

/// Stores some info about a single block of data.
struct IMergeTreeIndexGranule
{
    virtual ~IMergeTreeIndexGranule() = default;

    /// Serialize always last version.
    virtual void serializeBinary(WriteBuffer & ostr) const = 0;

    /// Serialize with multiple streams.
    /// By analogy with ISerialization::serializeBinaryBulkWithMultipleStreams.
    virtual void serializeBinaryWithMultipleStreams(MergeTreeIndexOutputStreams & streams, const MergeTreeIndexSerializationState & state) const;

    /// Version of the index to deserialize:
    ///
    /// - 2 -- minmax index for proper Nullable support,
    /// - 1 -- everything else.
    ///
    /// Implementation is responsible for version check,
    /// and throws LOGICAL_ERROR in case of unsupported version.
    ///
    /// See also:
    /// - IMergeTreeIndex::getSubstreams()
    /// - IMergeTreeIndex::getPhysicalFormat()
    /// - MergeTreeDataMergerMutator::collectFilesToSkip()
    /// - MergeTreeDataMergerMutator::collectFilesForRenames()
    virtual void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) = 0;

    /// Deserialize with multiple streams.
    /// By analogy with ISerialization::deserializeBinaryBulkWithMultipleStreams.
    virtual void deserializeBinaryWithMultipleStreams(MergeTreeIndexInputStreams & streams, MergeTreeIndexDeserializationState & state);

    [[nodiscard]] virtual bool empty() const = 0;

    /// The in-memory size of the granule. Not expected to be 100% accurate.
    [[nodiscard]] virtual size_t memoryUsageBytes() const = 0;
};

using MergeTreeIndexGranulePtr = std::shared_ptr<IMergeTreeIndexGranule>;
using MergeTreeIndexGranules = std::vector<MergeTreeIndexGranulePtr>;


/// Stores many granules at once in a more optimal form, allowing bulk filtering.
struct IMergeTreeIndexBulkGranules
{
    virtual ~IMergeTreeIndexBulkGranules() = default;

    /// `granule_num` is the number the caller assigns to the granule; it does not have to be the index mark.
    /// The numbers must ascend, and `IMergeTreeIndexCondition::getPossibleGranules` returns the same numbers.
    virtual void deserializeBinary(size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion version) = 0;
    /// Number of index values read so far.
    [[nodiscard]] virtual size_t numValues() const = 0;

    /// Read up to `count` consecutive granules starting from `first_granule_num` from `istr` in one call.
    /// Returns the number of granules read, which is at least one when `count` is not zero.
    ///
    /// A granule of an index like `set` stores a variable number of values, so the default implementation
    /// loops over the per-granule API and stops once at least `DEFAULT_BLOCK_SIZE` values are read: the
    /// batch stays bounded by the number of values rather than by the number of granules. Implementations
    /// such as `minmax` can override it to read fixed-width values in bulk or stop at a byte limit.
    /// Used by `MergeTreeIndexReader::readRange`.
    [[nodiscard]] virtual size_t deserializeBinaryBulk(size_t first_granule_num, size_t count, ReadBuffer & istr, MergeTreeIndexVersion version)
    {
        size_t granules_read = 0;
        while (granules_read < count)
        {
            deserializeBinary(first_granule_num + granules_read, istr, version);
            ++granules_read;
            if (numValues() >= DEFAULT_BLOCK_SIZE)
                break;
        }
        return granules_read;
    }

    /// How many more granules can be added before the batch has to be evaluated. Zero means the batch is full.
    /// `max_granules` limits a batch of an index with a fixed number of values per granule (e.g. `minmax`). The
    /// default is for indexes like `set`: the batch is bounded only by the number of values, the same way as
    /// in the default `deserializeBinaryBulk`, so that a small `max_granules` does not split it.
    [[nodiscard]] virtual size_t batchCapacity(size_t /*max_granules*/) const
    {
        return numValues() >= DEFAULT_BLOCK_SIZE ? 0 : std::numeric_limits<size_t>::max();
    }
};

using MergeTreeIndexBulkGranulesPtr = std::shared_ptr<IMergeTreeIndexBulkGranules>;


/// Aggregates info about a single block of data.
struct IMergeTreeIndexAggregator
{
    virtual ~IMergeTreeIndexAggregator() = default;

    [[nodiscard]] virtual bool empty() const = 0;
    virtual MergeTreeIndexGranulePtr getGranuleAndReset() = 0;

    /// Updates the stored info using rows of the specified block.
    /// Reads no more than `limit` rows.
    /// After finishing updating `pos` will store the position of the first row which was not read.
    virtual void update(const Block & block, size_t * pos, size_t limit) = 0;
};

using MergeTreeIndexAggregatorPtr = std::shared_ptr<IMergeTreeIndexAggregator>;
using MergeTreeIndexAggregators = std::vector<MergeTreeIndexAggregatorPtr>;


/// Condition on the index.
class IMergeTreeIndexCondition
{
public:
    virtual ~IMergeTreeIndexCondition() = default;
    /// Checks if this index is useful for query.
    [[nodiscard]] virtual bool alwaysUnknownOrTrue() const = 0;

    using UpdatePartialDisjunctionResultFn = KeyCondition::UpdatePartialDisjunctionResultFn;
    [[nodiscard]] virtual bool mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const = 0;

    using FilteredGranules = std::vector<size_t>;
    [[nodiscard]] virtual FilteredGranules getPossibleGranules(const MergeTreeIndexBulkGranulesPtr &) const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Index does not support filtering in bulk");
    }

    /// Whether `getPossibleGranules` can evaluate this condition, given that the index `supportsBulkFiltering`.
    [[nodiscard]] virtual bool supportsBulkFiltering() const { return true; }

    /// Whether to evaluate the granules of a part with `getPossibleGranules`, given the number of granules of the index in
    /// the part. A condition whose bulk evaluation has a fixed cost may prefer `mayBeTrueOnGranule` for a small part.
    [[nodiscard]] virtual bool useBulkFilteringForPart(size_t /*num_index_granules*/) const { return supportsBulkFiltering(); }

    /// Whether bulk filtering stays as precise as `mayBeTrueOnGranule` with `use_skip_indexes_for_disjunctions`.
    /// `getPossibleGranules` does not report the partial results of the atoms, so a rejected granule is recorded
    /// with `reportBulkRejectedGranule` instead.
    [[nodiscard]] virtual bool bulkFilteringPreservesPartialDisjunctions() const { return false; }

    /// Record into the partial-disjunction bitset that `getPossibleGranules` rejected a granule, so that
    /// `mergePartialResultsForDisjunctions` excludes its marks even when a later index restores them.
    /// Called only when `bulkFilteringPreservesPartialDisjunctions`.
    virtual void reportBulkRejectedGranule(const UpdatePartialDisjunctionResultFn & /*update_partial_disjunction_result_fn*/) const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Index does not support partial disjunction results in bulk filtering");
    }

    /// Special method for vector similarity indexes:
    /// Returns the N nearest neighbors of a reference vector in the index granule.
    /// The nearest neighbors are returned as row positions.
    /// If VectorSearchParameters::return_distances = true, then the distances are returned as well.
    [[nodiscard]] virtual NearestNeighbours calculateApproximateNearestNeighbors(MergeTreeIndexGranulePtr /*granule*/) const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "calculateApproximateNearestNeighbors is not implemented for non-vector-similarity indexes");
    }

    template <typename RPNElement>
    [[nodiscard]] bool rpnEvaluatesAlwaysUnknownOrTrue(
        const std::vector<RPNElement> & rpn, const std::unordered_set<typename RPNElement::Function> & matchingFunctions) const
    {
        std::vector<Internal::RPNEvaluationIndexUsefulnessState> rpn_stack;
        rpn_stack.reserve(rpn.size() - 1);

        for (const auto & element : rpn)
        {
            if (element.function == RPNElement::ALWAYS_TRUE)
            {
                rpn_stack.emplace_back(Internal::RPNEvaluationIndexUsefulnessState::ALWAYS_TRUE);
            }
            else if (element.function == RPNElement::ALWAYS_FALSE)
            {
                rpn_stack.emplace_back(Internal::RPNEvaluationIndexUsefulnessState::ALWAYS_FALSE);
            }
            else if (element.function == RPNElement::FUNCTION_UNKNOWN)
            {
                rpn_stack.emplace_back(Internal::RPNEvaluationIndexUsefulnessState::FALSE);
            }
            else if (matchingFunctions.contains(element.function))
            {
                rpn_stack.push_back(Internal::RPNEvaluationIndexUsefulnessState::TRUE);
            }
            else if (element.function == RPNElement::FUNCTION_NOT)
            {
                // do nothing
            }
            else if (element.function == RPNElement::FUNCTION_AND)
            {
                auto lhs = rpn_stack.back();
                rpn_stack.pop_back();
                auto rhs = rpn_stack.back();
                rpn_stack.back() = evalAndRpnIndexStates(lhs, rhs);
            }
            else if (element.function == RPNElement::FUNCTION_OR)
            {
                auto lhs = rpn_stack.back();
                rpn_stack.pop_back();
                auto rhs = rpn_stack.back();
                rpn_stack.back() = evalOrRpnIndexStates(lhs, rhs);
            }
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function type in RPNElement");
        }

        chassert(rpn_stack.size() == 1);
        /*
         * In case the result is `ALWAYS_TRUE`, it means we don't need any indices at all, it might be a constant result.
         * Thus, we only check against the `TRUE` to determine the usefulness of the index condition.
         */
        return rpn_stack.front() != Internal::RPNEvaluationIndexUsefulnessState::TRUE;
    }

    [[nodiscard]] virtual std::string getDescription() const = 0;
};

using MergeTreeIndexConditionPtr = std::shared_ptr<IMergeTreeIndexCondition>;

struct IMergeTreeIndex;
using MergeTreeIndexPtr = std::shared_ptr<const IMergeTreeIndex>;


struct IMergeTreeIndex
{
    IMergeTreeIndex(StorageMetadataPtr metadata_snapshot_, const IndexDescription & index_)
        : metadata_snapshot(std::move(metadata_snapshot_))
        , index(index_)
    {
    }

    virtual ~IMergeTreeIndex() = default;

    /// Returns the filename without extension. If escape_filenames is set (default since 26.1), the name is escaped.
    [[nodiscard]] String getFileName() const;
    [[nodiscard]] size_t getGranularity() const { return index.granularity; }

    /// Returns substreams for serialization.
    /// Reimplement if you want new index format.
    ///
    /// NOTE: In case getSubstreams() is reimplemented,
    /// `getPhysicalFormat` should be reimplemented and `MergeTreeIndexFactory::registerPotentialSubstreams` called too,
    /// and check all previous extensions for substreams too
    /// (to avoid breaking backward compatibility).
    ///
    /// A partial index (with `WHERE`) prefixes every granule with a has_rows flag, so it is written to its own
    /// `.idxp` file: a file of the other layout under the same name is then never decoded by mistake.
    [[nodiscard]] virtual MergeTreeIndexSubstreams getSubstreams() const
    {
        return {{MergeTreeIndexSubstream::Type::Regular, "", index.where_expression ? ".idxp" : ".idx"}};
    }

    /// Two distinct questions are asked about a part's copy of an index, and they must not be conflated:
    ///
    /// - getPhysicalFormat(): what is ON DISK? Discovers the substreams and format version actually
    ///   present in the part, including legacy layouts. Callers that manipulate the files need this,
    ///   even for an index we refuse to read. It probes the part's storage, so it must not be called
    ///   while destroying a part: use `getPotentialSubstreams` there.
    /// - getDeserializedFormat(): may this part's copy of the index be DESERIALIZED? Physical
    ///   discovery plus usability checks. Every read path must use this one.
    ///
    /// Mutate decides whether to carry a part's existing index files forward from file existence
    /// (IMergeTreeDataPart::hasSecondaryIndex), not from this verdict. Merge's two text-index sites
    /// (MergeTask::MergeTextIndexStage::prepare and MergeTask::addBuildTextIndexesStep) do consult
    /// it, so a part's stale text index is rebuilt during the merge rather than carried forward.
    ///
    /// @part's storage is consulted so that packed substreams (whose virtual filenames are not in
    /// checksums.txt) can still be discovered via the skp_idx.packed overlay.
    ///
    /// The physical question needs only the checksums and the storage, so it is answered without a part.
    [[nodiscard]] virtual MergeTreeIndexFormat getPhysicalFormat(
        const MergeTreeDataPartChecksums & checksums,
        const IDataPartStorage & storage,
        const std::string & relative_path_prefix) const;
    [[nodiscard]] MergeTreeIndexFormat getPhysicalFormat(const IMergeTreeDataPart & part, const std::string & relative_path_prefix) const;
    [[nodiscard]] MergeTreeIndexFormat getPhysicalFormat(const IMergeTreeDataPartInfoForReader & part_info, const std::string & relative_path_prefix) const;

    /// Deliberately NON-virtual: the usability checks below must not be bypassable by a format
    /// override. Reimplement getPhysicalFormat() instead.
    [[nodiscard]] MergeTreeIndexFormat getDeserializedFormat(const IMergeTreeDataPartInfoForReader & part_info, const std::string & relative_path_prefix) const;
    [[nodiscard]] MergeTreeIndexFormat getDeserializedFormat(const IMergeTreeDataPart & part, const std::string & relative_path_prefix) const;

    /// True when @part's recorded physical types for the columns this index requires are
    /// representation-compatible with the types the current metadata snapshot declares, i.e. when
    /// the granules on disk decode identically under the new types AND still mean the same thing:
    /// for an expression index a timezone change, or UInt8 -> Bool, leaves the bytes alone but alters
    /// what the expression computes from them. The part-side types come from the part's own column
    /// list rather than from its interned ColumnsDescription, whose key equality is
    /// IDataType::equals() and therefore erases exactly those attributes. Ask this only about a part
    /// that HAS the index on disk: a required column whose type the part does not record is refused,
    /// because such a part can still carry the index's granules.
    [[nodiscard]] bool isPartTypeCompatible(const IMergeTreeDataPartInfoForReader & part_info) const;
    [[nodiscard]] bool isPartTypeCompatible(const IMergeTreeDataPart & part) const;

    /// Union of every checksummed or packed on-disk version present (unlike
    /// `getDeserializedFormat`, which returns only the preferred readable layout and reports
    /// nothing once a required system column is invalidated). Mutation cleanup uses this so a
    /// stale legacy substream on a mixed-format part is skipped/stripped, not hardlinked forward.
    /// Probes `getPotentialSubstreams`, so register another version there.
    MergeTreeIndexSubstreams getAllSubstreamsInPart(
        const MergeTreeDataPartChecksums & checksums,
        const std::string & relative_path_prefix,
        const IDataPartStorage * storage) const;

    /// Superset: every substream any version of this index could have written, whatever a given
    /// part holds. Takes no part and must do no I/O, so it is safe during part destruction.
    /// A property of the index type, see `MergeTreeIndexFactory::getPotentialSubstreams`.
    [[nodiscard]] MergeTreeIndexSubstreams getPotentialSubstreams() const;

    /// A partial index (with `WHERE`) stores, next to its granules, a marker file with the signature of the
    /// predicate that decided which rows were indexed: the identity of the condition, plus whatever the
    /// condition reads when it is evaluated and is not part of the metadata (the session time zone). A part is
    /// readable only if the marker equals what the current definition and the reading query would have written.
    /// The signature is validated against `checksums.txt`, so reading it costs no I/O.
    static constexpr const char * PARTIAL_INDEX_MARKER_EXTENSION = ".idxs";
    [[nodiscard]] String getPartialIndexSignature() const { return getPartialIndexSignature(index); }
    static String getPartialIndexSignature(const IndexDescription & index_description);
    static MergeTreeDataPartChecksum getPartialIndexMarkerChecksum(const String & signature);

    [[nodiscard]] virtual MergeTreeIndexGranulePtr createIndexGranule() const = 0;

    /// A more optimal filtering method
    [[nodiscard]] virtual bool supportsBulkFiltering() const { return false; }

    [[nodiscard]] virtual MergeTreeIndexBulkGranulesPtr createIndexBulkGranules() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Index does not support filtering in bulk");
    }

    [[nodiscard]] virtual MergeTreeIndexAggregatorPtr createIndexAggregator() const = 0;

    virtual MergeTreeIndexConditionPtr createIndexCondition(
        const ActionsDAG::Node * predicate, ContextPtr context) const = 0;

    /// The vector similarity index overrides this method
    virtual MergeTreeIndexConditionPtr createIndexCondition(
        const ActionsDAG::Node * /*predicate*/, ContextPtr /*context*/,
        const std::optional<VectorSearchParameters> & /*parameters*/) const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "createIndexCondition with vector search parameters is not implemented for index of type {}", index.type);
    }

    [[nodiscard]] virtual bool isVectorSimilarityIndex() const { return false; }
    [[nodiscard]] virtual bool isTextIndex() const { return false; }

    /// An inert index holds no on-disk data and cannot be (re)computed. It exists only so old
    /// tables that still reference a removed index type stay attachable. Merge and mutation must
    /// never schedule it for recalculation, otherwise those operations get wedged.
    [[nodiscard]] virtual bool isInert() const { return false; }

    /// Whether the condition of this index can be useful for a filter whose leaf nodes (inputs, constants,
    /// placeholders) have these result names, decided without building it. Conservative: true if unsure.
    [[nodiscard]] virtual bool mayBeUsefulForFilter(const NameSet & /*filter_leaf_names*/) const { return true; }

    /// False when the index data usually does not compress (e.g. bloom filter bits), so a generic codec only
    /// slows down reading it. The blocks of such an index that the part's codec does not compress well
    /// are written with codec `NONE`.
    [[nodiscard]] virtual bool isCompressible() const { return true; }

    [[nodiscard]] Names getColumnsRequiredForIndexCalc() const;
    [[nodiscard]] NamesAndTypesList getColumnsWithTypesRequiredForIndexCalc() const;

    /// Tells whether a name shaped like a Map key subcolumn `<map>.key_<k>` belongs to a column or a
    /// subcolumn of the table instead. It looks the name up in the metadata snapshot on demand rather
    /// than collecting such names: an index condition is built per query (and per partition), and
    /// the table may have thousands of columns.
    [[nodiscard]] IsShadowingColumn getMapSubcolumnShadowingCheck() const;

    /// Tells whether a name that looks like a subcolumn of a `JSON` column can belong to another column.
    [[nodiscard]] IsShadowingJSONSubcolumn getJSONSubcolumnShadowingCheck() const;

    StorageMetadataPtr metadata_snapshot;
    const IndexDescription & index;
};

using MergeTreeIndexPtr = std::shared_ptr<const IMergeTreeIndex>;
using MergeTreeIndices = std::vector<MergeTreeIndexPtr>;

struct MergeTreeIndexWithCondition
{
    MergeTreeIndexPtr index;
    ConditionTemplate<MergeTreeIndexConditionPtr>::Ptr condition_template;

    MergeTreeIndexWithCondition(
        MergeTreeIndexPtr index_,
        ConditionTemplate<MergeTreeIndexConditionPtr>::Ptr condition_template_)
        : index(std::move(index_)), condition_template(std::move(condition_template_))
    {
    }

    MergeTreeIndexWithCondition() = default;
};

struct MergeTreeSettings;

class MergeTreeIndexFactory : private boost::noncopyable
{
public:
    static MergeTreeIndexFactory & instance();

    using Validator = std::function<void(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings)>;
    void validate(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings) const;

    using Creator = std::function<MergeTreeIndexPtr(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings)>;
    [[nodiscard]] MergeTreeIndexPtr get(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings) const;
    [[nodiscard]] MergeTreeIndices getMany(StorageMetadataPtr metadata_snapshot, const std::vector<IndexDescription> & indices, const MergeTreeSettings & settings) const;

    /// Every substream an index of this type could have written, `.idx` unless registered. Builds no index.
    [[nodiscard]] MergeTreeIndexSubstreams getPotentialSubstreams(const std::string & index_type) const;

    void registerCreator(const std::string & index_type, Creator creator, Documentation documentation = {});
    void registerValidator(const std::string & index_type, Validator validator);
    void registerPotentialSubstreams(const std::string & index_type, MergeTreeIndexSubstreams substreams);

    [[nodiscard]] std::vector<String> getAllRegisteredNames() const;

    /// Returns the embedded documentation for a data skipping index type (empty if none was registered).
    [[nodiscard]] Documentation getDocumentation(const std::string & index_type) const;

protected:
    MergeTreeIndexFactory();

private:
    using Creators = std::unordered_map<std::string, Creator>;
    using Validators = std::unordered_map<std::string, Validator>;
    using Documentations = std::unordered_map<std::string, Documentation>;
    using PotentialSubstreams = std::unordered_map<std::string, MergeTreeIndexSubstreams>;
    Creators creators;
    Validators validators;
    Documentations documentations;
    PotentialSubstreams potential_substreams;
};

MergeTreeIndexPtr minmaxIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void minmaxIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings);
MergeTreeIndexSubstreams minmaxIndexPotentialSubstreams();

MergeTreeIndexPtr setIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void setIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings);

MergeTreeIndexPtr bloomFilterIndexTextCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void bloomFilterIndexTextValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings);
/// Every granule of a text bloom filter index eagerly allocates one filter per indexed column, so the total size of the filters
/// (not only the size of a single filter) is limited. The check is done only for indexes being declared or changed, not on `ATTACH`
/// and not for indexes inherited unchanged from `old_index`, so that tables created before the check still load and can be altered.
/// Does nothing for other index types.
void bloomFilterIndexTextCheckTotalSize(const IndexDescription & index, const IndexDescription * old_index);

MergeTreeIndexPtr bloomFilterIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void bloomFilterIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings);

#if USE_USEARCH
MergeTreeIndexPtr vectorSimilarityIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void vectorSimilarityIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings);
#endif

MergeTreeIndexPtr ginIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void ginIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings);

MergeTreeIndexPtr textIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void textIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings);
/// Checks the properties of a text index that depend on the table settings.
/// Properties inherited from `old_index` are accepted, so that existing tables can still be altered.
void textIndexCheckProperties(
    const IndexDescription & index, const MergeTreeSettings & settings, const IndexDescription * old_index, const MergeTreeSettings & old_settings);
MergeTreeIndexSubstreams textIndexPotentialSubstreams();

String getIndexFileName(const String & index_name, bool escape_filename);

/// Check if an index substream file exists for the part. Returns true if the file is listed
/// directly in checksums.txt (original or hashed name) OR if it's a virtual file inside
/// skp_idx.packed. Standalone files are always in checksums, so the archive check looks only at
/// the archive index of @storage and never asks the disk about the file. Passing a null @storage
/// skips the archive check, which is fine for callers that only see standalone per-file layouts.
bool indexFileExistsInChecksums(
    const MergeTreeDataPartChecksums & checksums,
    const std::string & path_prefix,
    const std::string & extension,
    const IDataPartStorage * storage = nullptr);
}

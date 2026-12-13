#pragma once

#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/ISource.h>
#include <Common/Logger.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <functional>

namespace DB
{

class BufferingFromFileSource;
class BufferingToFileSink;

/// Merges sorted temporary files, reading at most `max_fan_in` of them at once. When there are more files, it first runs
/// intermediate merges, one at a time, each combining some files of one group into a new file of that group, until the
/// final merge can read every file. An optional in-memory tail joins only the final merge and does not count toward the
/// limit. A zero limit sends every file directly to the final merge.
///
/// The merges read the files in no particular order, so a caller that needs equal rows in a definite order compares
/// what orders them in the rows rather than relying on the order of the files.
class ExternalMergeSource final : public IProcessor
{
    /// A finished file and its compressed size, which ranks it for intermediate merges.
    struct Run
    {
        explicit Run(TemporaryBlockStreamHolder file_);

        TemporaryBlockStreamHolder file;
        size_t compressed_size;
    };
    using Runs = VectorWithMemoryTracking<Run>;

public:
    using Files = VectorWithMemoryTracking<TemporaryBlockStreamHolder>;

    /// Creates a merge of inputs with the given headers: a processor with one input per header, in their order, and
    /// one output.
    using MergeFactory = std::function<ProcessorPtr(const SharedHeaders &)>;

    /// Finished files with a common layout and order, and the merge that combines some of them into a new file of the
    /// group. That file joins the group and can be merged again, so the merge keeps the layout and the order of its
    /// inputs and every row that the final merge could still return from them: merging the new file with the other files
    /// gives the same result as merging the original ones. For example, a merge of sorted runs under a row limit keeps
    /// the first `limit` rows.
    class Group
    {
    public:
        Group(Files files, MergeFactory merge_);

    private:
        friend class ExternalMergeSource;
        Runs runs;
        MergeFactory merge;
    };
    using Groups = VectorWithMemoryTracking<Group>;

    /// The caller guarantees that the groups hold at least one file, and that a nonzero `max_fan_in_` is at least 2
    /// and at least the number of groups, because intermediate merges never combine groups. `final_merge_` reads the
    /// files of every group and then `tail_`, if there is one, and outputs `header`. The source takes the files.
    ExternalMergeSource(
        SharedHeader header, Groups groups_, SourcePtr tail_, MergeFactory final_merge_, size_t max_fan_in_,
        TemporaryDataOnDiskScopePtr tmp_data_, size_t min_free_disk_space_, LoggerPtr log_);

    /// Estimates the memory that temporary files take while `num_files` files are merged under `max_fan_in`. Without
    /// intermediate merges, the final merge reads every file at once: `files_read_memory`, the sum of the readers of
    /// the files. Otherwise the merges run one at a time, each reading at most `max_fan_in` files, and an intermediate
    /// merge also holds `write_memory`, the writer of its new file. `max_file_read_memory` is the largest reader of a
    /// file, and `intermediate_file_read_memory` the reader of a file that an intermediate merge writes.
    static size_t estimateFileMemory(
        size_t num_files, size_t max_fan_in, size_t files_read_memory, size_t max_file_read_memory,
        size_t intermediate_file_read_memory, size_t write_memory);

    /// Whether `num_files` exceeds a nonzero `max_fan_in`, so that intermediate merges must reduce them before the final
    /// merge.
    static bool needsIntermediateMerges(size_t num_files, size_t max_fan_in) { return max_fan_in && num_files > max_fan_in; }

    /// Returns how many files an intermediate merge takes when `num_files` files exceed `max_fan_in`. Merging
    /// several files into one reduces the file count by one less than the input count, so a merge takes only
    /// enough files to reach the cap, and at most `max_fan_in`. For example, 65 files at a cap of 64 need
    /// only a two-input merge.
    static size_t countIntermediateMergeInputs(size_t num_files, size_t max_fan_in)
    {
        return std::min(max_fan_in, num_files - max_fan_in + 1);
    }

    [[nodiscard]] String getName() const override { return "ExternalMergeSource"; }
    Status prepare() override;
    void work() override;
    void updatePipeline(PipelineUpdate & update) override;

private:
    enum class Stage
    {
        Preparing,
        Connecting,
        Writing,
        Removing,
        Reading,
    };

    /// The group of the next intermediate merge, and the number of its smallest files that the merge combines.
    struct MergeSelection
    {
        size_t group = 0;
        size_t num_inputs = 0;
    };

    [[nodiscard]] MergeSelection selectMergeGroup() const;
    void prepareIntermediateMerge();
    void prepareFinalMerge();
    void finishIntermediateMerge();
    /// Creates the reader of the file of `run`, the next input of the merge, and appends its header to `headers`.
    void openFile(Run run, SharedHeaders & headers);

    Groups groups;
    SourcePtr tail;
    MergeFactory final_merge;
    const size_t max_fan_in;
    TemporaryDataOnDiskScopePtr tmp_data;
    const size_t min_free_disk_space;
    LoggerPtr log;
    /// The files of all groups, counting the file that the running intermediate merge writes as one of them.
    size_t num_files = 0;
    Stage stage = Stage::Preparing;

    /// The merge that runs: the selection of an intermediate merge, the readers of its files, the merge itself and the
    /// writer of the new file of an intermediate merge, which is null for the final merge. `processors` holds all of them
    /// and the tail of the final merge, until an intermediate merge has finished.
    MergeSelection selection;
    VectorWithMemoryTracking<std::shared_ptr<BufferingFromFileSource>> file_readers;
    ProcessorPtr merger;
    std::shared_ptr<BufferingToFileSink> sink;
    Processors processors;
};

}

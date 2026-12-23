#include <ReplayCodec.h>
#include <ReplayStreams.h>

#include <IO/MMapReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <fmt/format.h>
#include <ranges>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace DB::StringGranules
{
namespace
{

void readGranules(MMapReadBufferFromFile & in, auto && consume)
{
    VectorWithMemoryTracking<std::string_view> rows;
    size_t mark = 0;
    while (!in.eof())
    {
        UInt64 number = 0;
        readBinaryLittleEndian(number, in);
        if (number != mark)
        {
            if (rows.empty() || number != mark + 1)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected granule {} at byte {}", number, in.count());
            consume(mark++, Rows(rows));
            rows.clear();
        }
        UInt64 length = 0;
        readVarUInt(length, in);
        if (length > in.available())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Truncated string at byte {}", in.count());
        rows.emplace_back(in.position(), length);
        in.position() += length;
    }
    if (!rows.empty())
        consume(mark, Rows(rows));
}

void report(std::string_view stream, StreamSize bytes)
{
    fmt::print("{}\t{}\t{}\t{}\n", stream, bytes.raw, bytes.lz4, bytes.zstd);
}

void baseline(const String & file)
{
    ReplayStream sizes;
    ReplayStream data;
    MMapReadBufferFromFile input(file, 0);
    readGranules(input, [&](size_t mark, Rows rows)
    {
        fmt::print("mark\t{}\t{}\n", mark, rows.size());
        sizes.mark(rows.size());
        data.mark(rows.size());
        PaddedPODArray<char> lengths;
        WriteBufferFromVector<PaddedPODArray<char>> out(lengths);
        for (auto row : rows)
        {
            writeBinaryLittleEndian<UInt64>(row.size(), out);
            data.append(row);
        }
        out.finalize();
        sizes.append({lengths.data(), lengths.size()});
    });
    report("sizes", sizes.finish());
    report("data", data.finish());
}

constexpr std::array forms{"plain", "fixed", "constant", "fresh", "shared", "translated", "offset"};
constexpr std::array selections{"dense", "bitmap", "positions"};
constexpr std::array reasons{"complete", "sample", "key_limit", "byte_limit"};
constexpr std::array reuse_reasons{"none", "no_hits", "key_limit", "byte_limit", "growth", "incoming", "eligible"};

void append(ReplayStream & stream, const PaddedPODArray<char> & bytes)
{
    stream.append({bytes.data(), bytes.size()});
}

void verifyAlternatives(Rows rows, const Granule & granule, const Dictionary & active)
{
    for (const auto & choice : granule.choices)
    {
        Record record;
        record.encode(rows, granule, choice);
        VectorWithMemoryTracking<std::string_view> values;
        if (choice.reusesDictionary())
            values.assign(active.values().begin(), active.values().end());
        if (choice.usesDictionary())
        {
            size_t previous = values.size();
            for (const auto & key : granule.keys)
                if (key.shared_id >= previous)
                    values.push_back(key.value);
        }
        record.verify(rows, values);
    }
}

void replay(const String & file, const Policy & policy, bool audit)
{
    struct Pending
    {
        Record record;
        VectorWithMemoryTracking<std::string_view> rows;
    };
    VectorWithMemoryTracking<Pending> pending;
    ReplayStream layout;
    ReplayStream sizes;
    ReplayStream data;
    Dictionary active;
    Granule granule;
    size_t group_payload = 0;
    size_t peak_allocation = 0;
    size_t peak_scratch = 0;
    auto flush = [&]
    {
        if (!active.granules)
            return;
        Payload payload;
        payload.encodeDictionary(active);
        auto decoded = payload.decodeDictionary();
        if (!std::ranges::equal(decoded, active.values()) || group_payload != payload.data.size() + payload.sizes.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect dictionary payload");
        for (const auto & [record, rows] : pending | std::views::reverse)
            record.verify(rows, decoded);
        pending.clear();
        append(sizes, payload.sizes);
        append(data, payload.data);
        group_payload = 0;
    };

    fmt::print("fields\tmark\trows\tform\tselection\tstop\thashed\tkeys\thits\tbits\ttranslation_bits\tadded\tprior_marks"
               "\tdictionary_bytes\tcost\tstandalone\treuse\tdirect_cost\tfresh_cost\tshared_cost\ttranslated_cost\toffset_cost\tlookups\n");
    MMapReadBufferFromFile input(file, 0);
    readGranules(input, [&](size_t mark, Rows rows)
    {
        granule.analyze(rows, active, policy);
        if (audit)
            verifyAlternatives(rows, granule, active);
        const auto & choice = granule.best();
        if (!choice.reusesDictionary())
            flush();

        layout.mark(rows.size());
        sizes.mark(rows.size());
        data.mark(rows.size());
        Record record;
        record.encode(rows, granule, choice);
        size_t previous = choice.reusesDictionary() ? active.granules : 0;
        size_t added = choice.reusesDictionary() ? granule.new_bytes : choice.usesDictionary() ? granule.all_bytes : 0;
        active.commit(granule, choice);
        record.verify(rows, active.values());
        append(layout, record.layout);
        if (choice.usesDictionary())
        {
            group_payload += choice.payload_bytes;
            if (audit)
                pending.push_back({std::move(record), {rows.begin(), rows.end()}});
        }
        else
        {
            append(sizes, record.payload.sizes);
            append(data, record.payload.data);
        }
        peak_allocation = std::max(peak_allocation, active.allocatedBytes());
        peak_scratch = std::max(peak_scratch, granule.allocatedBytes());
        std::array<size_t, 5> costs{};
        for (const auto & alternative : granule.choices)
        {
            auto & cost = costs[alternative.usesDictionary() ? static_cast<size_t>(alternative.form) - 2 : 0];
            if (!cost || alternative.cost() < cost)
                cost = alternative.cost();
        }
        fmt::print("mark\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
            mark, rows.size(), forms[static_cast<size_t>(choice.form)], selections[static_cast<size_t>(choice.selection)],
            reasons[static_cast<size_t>(granule.stop)], granule.hashed, granule.keys.size(), granule.hits,
            unsigned(choice.width), unsigned(choice.translation_width), added, previous, active.bytes, choice.cost(), granule.standalone,
            reuse_reasons[static_cast<size_t>(granule.reuse)], costs[0], costs[1], costs[2], costs[3], costs[4], granule.lookups);
    });
    flush();
    fmt::print("peak_scratch\t{}\n", peak_scratch);
    fmt::print("peak_dictionary_allocation\t{}\n", peak_allocation);
    report("layout", layout.finish());
    report("sizes", sizes.finish());
    report("data", data.finish());
}

using Window = VectorWithMemoryTracking<VectorWithMemoryTracking<std::string_view>>;

/// Enumerates all group boundaries. Once a group starts, its keys depend only on the input, so the
/// cheapest row representation for each extension also gives the cheapest encoding of that group.
void compareSequences(const Window & rows, const Policy & policy)
{
    VectorWithMemoryTracking<size_t> costs(rows.size() + 1, std::numeric_limits<size_t>::max());
    costs[0] = 0;
    Granule granule;
    Dictionary greedy;
    size_t chosen = 0;
    for (size_t first = 0; first < rows.size(); ++first)
    {
        granule.analyze(Rows(rows[first]), greedy, policy);
        chosen += granule.best().cost();
        greedy.commit(granule, granule.best());

        Dictionary group;
        size_t cost = costs[first];
        for (size_t end = first; end < rows.size(); ++end)
        {
            granule.analyze(Rows(rows[end]), group, policy);
            const Choice * best = nullptr;
            for (const auto & choice : granule.choices)
            {
                if (!choice.usesDictionary())
                {
                    if (first == end)
                        costs[end + 1] = std::min(costs[end + 1], cost + choice.cost());
                    continue;
                }
                if (choice.reusesDictionary() == (end > first) && (!best || choice.cost() < best->cost()))
                    best = &choice;
            }
            if (!best)
                break;
            group.commit(granule, *best);
            cost += best->cost();
            costs[end + 1] = std::min(costs[end + 1], cost);
        }
    }
    if (costs.back() > chosen)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Greedy cost below minimum");
    fmt::print("window\t{}\t{}\t{}\n", rows.size(), chosen, costs.back());
}

void search(const String & file, const Policy & policy)
{
    MMapReadBufferFromFile input(file, 0);
    Window window;
    readGranules(input, [&](size_t, Rows rows)
    {
        window.emplace_back(rows.begin(), rows.end());
        if (window.size() == 8)
        {
            compareSequences(window, policy);
            window.clear();
        }
    });
    if (!window.empty())
        compareSequences(window, policy);
}

void measure(const String & file, const Policy & policy)
{
    for (size_t run = 1; run <= 5; ++run)
    {
        Dictionary active;
        Granule granule;
        UInt64 ns = 0;
        size_t bytes = 0;
        size_t hashed = 0;
        size_t count = 0;
        MMapReadBufferFromFile input(file, 0);
        readGranules(input, [&](size_t, Rows rows)
        {
            Stopwatch timer(CLOCK_THREAD_CPUTIME_ID);
            granule.analyze(rows, active, policy);
            const auto & choice = granule.best();
            if (policy.share)
                active.commit(granule, choice);
            ns += timer.elapsedNanoseconds();
            count += rows.size();
            hashed += granule.hashed;
            bytes += choice.cost();
        });
        fmt::print("run\t{}\t{}\t{}\t{}\t{}\n", run, count, ns, bytes, hashed);
        fflush(stdout);
    }
}
}
}

int main(int argc, char ** argv)
{
    using namespace DB::StringGranules;
    try
    {
        Policy policy;
        std::string_view mode;
        if (argc < 2 || std::string_view(argv[1]) == "--help")
        {
            fmt::print(
                "Usage: {} FILE [MODE] [OPTIONS]\n"
                "FILE contains RowBinary (UInt64 mark, String value) in physical order for one part.\n"
                "Marks start at zero. The default verifies each chosen encoding and prints TSV decisions,\n"
                "then raw, LZ4 and ZSTD(1) byte counts for each stream including adaptive marks.\n"
                "Modes\n"
                "  --baseline     Write separate UInt64 lengths and string bytes.\n"
                "  --time         Time analysis and dictionary updates over five passes in CPU nanoseconds.\n"
                "  --audit        Check all candidates and reread each sealed group in reverse order.\n"
                "  --search       Compare greedy and minimum raw bytes in windows of eight granules.\n"
                "Options\n"
                "  --local        Start a new dictionary for each encoded granule.\n"
                "  --direct-ids   Disable the local-to-shared ID translation.\n"
                "  --exact        Disable early rejection by sampling.\n"
                "  --prefix-only  Sample the prefix without probing later rows.\n"
                "  --growth-only  Limit growth for previous granules only.\n",
                argv[0]);
            return argc < 2 ? 1 : 0;
        }
        for (int i = 2; i < argc; ++i)
        {
            std::string_view arg(argv[i]);
            if (arg == "--local")
                policy.share = false;
            else if (arg == "--exact")
                policy.sample = 0;
            else if (arg == "--growth-only")
                policy.protect_incoming = false;
            else if (arg == "--prefix-only")
                policy.probe_tail = false;
            else if (arg == "--direct-ids")
                policy.translate = false;
            else if (arg == "--search" || arg == "--time" || arg == "--audit" || arg == "--baseline")
            {
                if (!mode.empty())
                    throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Choose one replay mode");
                mode = arg;
            }
            else
                throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Unknown option {}", arg);
        }

        if (mode == "--baseline")
            baseline(argv[1]);
        else if (mode == "--search")
            search(argv[1], policy);
        else if (mode == "--time")
            measure(argv[1], policy);
        else
            replay(argv[1], policy, mode == "--audit");
        return 0;
    }
    catch (...)
    {
        fmt::print(stderr, "{}\n", DB::getCurrentExceptionMessage(true));
        return 1;
    }
}

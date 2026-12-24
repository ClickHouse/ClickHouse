#include <DataTypes/Serializations/StringGranule.h>

#include <Common/HashTable/HashSet.h>
#include <Compression/PFor/bitpack.h>
#include <IO/WriteHelpers.h>
#include <IO/VarInt.h>

#include <base/constexpr_helpers.h>
#include <base/unaligned.h>
#include <bit>
#include <bitset>

namespace DB::StringGranules
{
using PFor::detail::packedBytes;

namespace
{
/// The first eight bytes already compare equal, including zero padding. Sequential identifiers
/// often differ in the next word. Compare it directly before looking at any remaining bytes.
bool lessAfterFirstWord(std::string_view lhs, std::string_view rhs)
{
    constexpr size_t word = sizeof(UInt64);
    const size_t common = std::min(lhs.size(), rhs.size());
    if (common <= word)
        return lhs.size() < rhs.size();
    size_t start = word;
    if (common >= 2 * word)
    {
        const UInt64 left = unalignedLoadBigEndian<UInt64>(lhs.data() + word);
        const UInt64 right = unalignedLoadBigEndian<UInt64>(rhs.data() + word);
        if (left != right)
            return left < right;
        start += word;
    }

    /// An exact 64-byte value precedes a longer string with the same prefix. Two truncated
    /// bounds never need their suffixes.
    int order = lhs.substr(start, Statistics::prefix - start).compare(rhs.substr(start, Statistics::prefix - start));
    return order < 0 || (order == 0 && lhs.size() <= Statistics::prefix && rhs.size() > Statistics::prefix);
}
}

void Statistics::observe(std::string_view value)
{
    if (value.empty())
        return;
    longest = std::max(longest, value.size());

    /// A big-endian word compares in byte order. On a tie, even a shorter string ending in
    /// zero bytes must be distinguished from the same prefix followed by additional zeros.
    UInt64 head = 0;
    if (value.size() >= sizeof(head))
        head = unalignedLoadBigEndian<UInt64>(value.data());
    else
    {
        memcpy(&head, value.data(), value.size());
        if constexpr (std::endian::native == std::endian::little)
            head = std::byteswap(head);
    }
    if (minimum.empty())
    {
        minimum = maximum = value;
        low_prefix = high_prefix = head;
        return;
    }
    equal_width &= value.size() == minimum.size();
    observeBounds(value, head);
}

void Statistics::observeBounds(std::string_view value, UInt64 head)
{
    if (head < low_prefix || (head == low_prefix && lessAfterFirstWord(value, minimum)))
    {
        minimum = value;
        low_prefix = head;
    }
    else if (head > high_prefix || (head == high_prefix && lessAfterFirstWord(maximum, value)))
    {
        maximum = value;
        high_prefix = head;
    }
}

size_t Statistics::headerBytes() const
{
    size_t bytes_for_bounds = empty == rows ? 0 : 2 + std::min(minimum.size(), prefix) + std::min(maximum.size(), prefix);
    return 1 + getLengthOfVarUInt(rows) + getLengthOfVarUInt(empty) + bytes_for_bounds;
}

std::optional<UInt32> Dictionary::find(std::string_view value, size_t hash) const
{
    if (const auto * it = positions.find(value, hash))
        return it->getMapped();
    return {};
}

size_t Dictionary::allocatedBytes() const
{
    return positions.getBufferSizeInBytes() + ordered.capacity() * sizeof(std::string_view) + (arena ? arena->allocatedBytes() : 0);
}

void Dictionary::clear()
{
    positions.clear();
    ordered.clear();
    arena.reset();
    bytes = granules = longest = key_width = 0;
    empty_id = max_keys;
    smallest = std::numeric_limits<size_t>::max();
}

UInt32 Dictionary::widthAfter(const Statistics & stats) const
{
    if (stats.empty == stats.rows)
        return key_width;
    if (!stats.equal_width || (longest && key_width != stats.minimum.size()))
        return 0;
    return static_cast<UInt32>(stats.minimum.size());
}

void Dictionary::borrowKeys(const Granule & granule)
{
    chassert(ordered.empty());
    key_width = widthAfter(granule.stats);
    longest = granule.stats.longest;
    bytes = granule.all_bytes;
    ordered.reserve(granule.keys.size());
    for (const auto & key : granule.keys)
    {
        if (key.value.empty())
            empty_id = static_cast<UInt32>(ordered.size());
        ordered.push_back(key.value);
    }
}

void Dictionary::commit(const Granule & granule, const Choice & choice)
{
    chassert(choice.usesDictionary());
    if (choice.form == Form::Fresh)
    {
        if (!ordered.empty())
            clear();
        arena.emplace(4096, 2, 65536);
    }

    key_width = widthAfter(granule.stats);
    longest = std::max(longest, granule.stats.longest);
    size_t previous_size = ordered.size();
    size_t additions = granule.keys.size() - (choice.reusesDictionary() ? granule.hits : 0);
    if (additions)
    {
        positions.reserve(previous_size + additions);
        if (!previous_size)
            ordered.reserve(additions);
        for (const auto & key : granule.keys)
        {
            if (key.shared_id < previous_size)
                continue;
            auto value = key.value;
            if (!value.empty())
                value = {arena->insert(value.data(), value.size()), value.size()};
            else
            {
                empty_id = static_cast<UInt32>(ordered.size());
                value = "";
            }
            positions.insertIfNotPresent(value, key.hash, static_cast<UInt32>(ordered.size()));
            ordered.push_back(value);
        }
    }
    bytes += previous_size ? granule.new_bytes : granule.all_bytes;
    smallest = std::min(smallest, granule.standalone);
    ++granules;
}

size_t Granule::allocatedBytes() const
{
    return positions.getBufferSizeInBytes() + keys.capacity() * sizeof(Key) + choices.capacity() * sizeof(Choice)
        + ids.allocated_bytes() + source_ids.allocated_bytes() + lengths.allocated_bytes();
}

namespace
{
constexpr size_t tail_probes = 64;

bool probeTail(auto tail, auto seen)
{
    /// A unique prefix can be followed by a short cycle of other keys. Sampling at a fixed stride
    /// can visit a different key on every probe, even in a cycle of just 65 keys. Vary the position
    /// within each window deterministically so replicas make the same choice.
    size_t evidence = 0;
    size_t stride = (tail.size() + tail_probes - 1) / tail_probes;
    size_t mask = std::bit_floor(stride) - 1;
    for (size_t start = 0; start < tail.size(); start += stride)
    {
        size_t end = std::min(tail.size(), start + stride);
        size_t i = start + (intHash64(start) & mask);
        while (i < end && tail[i].empty())
            ++i;
        if (i >= end)
            continue;
        auto value = tail[i];
        if (((i && value == tail[i - 1]) || seen(value)) && ++evidence > 2)
            return true;
    }
    return false;
}

/// The caller supplies at least eight bytes. URLs often share the first word, so mix in the
/// last one. Rotating it prevents the two words from cancelling for eight-byte keys.
UInt64 hashEnds(std::string_view value)
{
    UInt64 first = unalignedLoad<UInt64>(value.data());
    UInt64 last = unalignedLoad<UInt64>(value.data() + value.size() - sizeof(UInt64));
    return intHashCRC32(first ^ std::rotl(last, 23));
}

/// With no open dictionary, a sample with at most two repeats and no evidence in the tail
/// needs no map. Equal strings set the same bit. Collisions can only send a granule to the
/// exact builder, so the decision is independent of the hash and the source representation.
bool rejectsDictionary(ColumnSlice rows, const Policy & policy)
{
    const size_t sample = policy.sample;
    if (!sample || sample >= rows.size() || rows.offsets[sample] - rows.offsets.front() + sample * sizeof(UInt64) > max_bytes)
        return false;

    std::bitset<1 << 16> seen;
    auto seen_before = [&](std::string_view value)
    {
        auto bit = static_cast<UInt16>(hashEnds(value));
        bool previous = seen[bit];
        seen[bit] = true;
        return previous;
    };
    size_t repeats = 0;
    for (size_t i = 0; i < sample; ++i)
    {
        auto value = rows[i];
        if (value.size() < sizeof(UInt64))
            return false;
        if (seen_before(value) && ++repeats > 2)
            return false;
    }

    return !policy.probe_tail || !probeTail(rows.subspan(sample), [&](std::string_view value)
    {
        return value.size() < sizeof(UInt64) || seen_before(value);
    });
}
}

bool Granule::tailHasRepeats(auto tail, const Dictionary * active)
{
    /// A tail like [X, Y, X, Y, ...] may contain only keys absent from the sample. Keep its probes
    /// separate so that the first occurrence of each key in row order still assigns its ID.
    HashSetWithStackMemory<std::string_view, StringViewHash, std::bit_width(tail_probes)> probes;
    return probeTail(tail, [&](std::string_view key)
    {
        ++hashed;
        size_t hash = positions.hash(key);
        if (positions.find(key, hash) || (active && active->find(key, hash)))
            return true;
        decltype(probes)::LookupResult it = nullptr;
        bool inserted = false;
        probes.emplace(key, it, inserted, hash);
        return !inserted;
    });
}

UInt32 Granule::findOrAdd(std::string_view value)
{
    UInt32 id = 0;
    auto hash = positions.hash(value);
    ++hashed;
    Positions::LookupResult it = nullptr;
    bool inserted = false;
    positions.emplace(value, it, inserted, hash);
    if (inserted)
    {
        stats.observe(value);
        size_t owned = value.size() + sizeof(UInt64);
        all_bytes += owned;
        if (keys.size() == max_keys || all_bytes > max_bytes)
        {
            stop = keys.size() == max_keys ? Stop::KeyLimit : Stop::ByteLimit;
            return 0;
        }
        id = static_cast<UInt32>(keys.size());
        it->getMapped() = id;
        keys.push_back({value, hash, id});
        if (value.empty())
            empty_id = id;
    }
    else
        id = it->getMapped();
    return id;
}

namespace
{
/// The caller initializes both bounds and guarantees that the bounds and remaining strings
/// have at least `shortest` bytes. This minimum is at least eight, so we can load a full word.
void scanBounds(Statistics & stats, ColumnSlice rows, size_t first, size_t shortest)
{
    /// Paths can differ only beyond the stored prefix. Compare it just once per row while both
    /// bounds are identical and truncated. An exact 64-byte string must still sort before them.
    constexpr size_t prefix = Statistics::prefix;
    if (shortest > prefix && !memcmp(stats.minimum.data(), stats.maximum.data(), prefix))
    {
        while (first < rows.size() && !memcmp(stats.minimum.data(), rows.chars + rows.offsets[first], prefix))
            ++first;
    }

    /// For sequential IDs such as "8000000000000001" and "8000000000000002", the first word
    /// is the same. Keep the second words of the two bounds until the first word changes.
    if (shortest >= 16 && stats.low_prefix == stats.high_prefix)
    {
        UInt64 low = unalignedLoadBigEndian<UInt64>(stats.minimum.data() + 8);
        UInt64 high = unalignedLoadBigEndian<UInt64>(stats.maximum.data() + 8);
        for (; first < rows.size(); ++first)
        {
            auto value = rows[first];
            if (unalignedLoadBigEndian<UInt64>(value.data()) != stats.low_prefix)
                break;
            UInt64 next = unalignedLoadBigEndian<UInt64>(value.data() + 8);
            if (next < low || (next == low && lessAfterFirstWord(value, stats.minimum)))
            {
                low = next;
                stats.minimum = value;
            }
            else if (next > high || (next == high && lessAfterFirstWord(stats.maximum, value)))
            {
                high = next;
                stats.maximum = value;
            }
        }
    }

    for (size_t i = first; i < rows.size(); ++i)
    {
        UInt64 head = unalignedLoadBigEndian<UInt64>(rows.chars + rows.offsets[i]);
        if (head <= stats.low_prefix || head >= stats.high_prefix)
            stats.observeBounds(rows[i], head);
    }
}
}

/// The sample already decided against a dictionary. Prepare plain lengths and check their
/// range in one pass over the offsets.
void Granule::collectDirect(ColumnSlice rows, size_t first)
{
    /// A fixed width lets the writer skip the lengths buffer.
    const size_t width = stats.minimum.size();
    if (stats.equal_width && !stats.empty && width >= sizeof(UInt64) && stats.bytes == width * rows.size())
    {
        UInt64 different = 0;
        for (size_t i = first; i < rows.size(); ++i)
            different |= (rows.offsets[i + 1] - rows.offsets[i]) ^ width;

        if (!different)
        {
            scanBounds(stats, rows, first, width);
            return;
        }
    }

    /// The sample may contain short tags followed by thousands of long paths. Only the
    /// remaining rows need bounds, so use their lengths to choose how to compare them.
    lengths.resize(rows.size());
    for (size_t i = 0; i < first; ++i)
        lengths[i] = rows.offsets[i + 1] - rows.offsets[i];
    if (first == rows.size())
        return;

    UInt64 shortest = std::numeric_limits<UInt64>::max();
    UInt64 longest = 0;
    for (size_t i = first; i < rows.size(); ++i)
    {
        UInt64 length = rows.offsets[i + 1] - rows.offsets[i];
        lengths[i] = length;
        shortest = std::min(shortest, length);
        longest = std::max(longest, length);
    }
    stats.longest = std::max(stats.longest, static_cast<size_t>(longest));
    if (shortest >= sizeof(UInt64))
    {
        stats.equal_width &= shortest == longest && shortest == width;
        Statistics tail;
        tail.observe(rows[first]);
        scanBounds(tail, rows, first + 1, shortest);
        stats.observeBounds(tail.minimum, tail.low_prefix);
        stats.observeBounds(tail.maximum, tail.high_prefix);
    }
    else
    {
        for (size_t i = first; i < rows.size(); ++i)
        {
            stats.empty += !lengths[i];
            stats.observe(rows[i]);
        }
    }
}

/// A granule can start with 256 distinct IDs and then alternate between "Paris" and "Rome".
/// On a miss, the ordinary map supplies the ID and the cache learns it. Two candidates per
/// slot let both cities stay in the cache even if their hashes collide.
void Granule::collectRepeatedKeys(ColumnSlice rows, size_t & index)
{
    if (stats.empty)
        return;

    static_assert(max_keys <= UINT16_MAX);
    struct Candidates
    {
        UInt16 first;
        UInt16 second;
    };

    auto slot = [](std::string_view value)
    {
        if (value.size() >= sizeof(UInt64))
            return hashEnds(value) % 1024;

        /// Include the length so that "tag-10" and "tag-110" do not always collide.
        return intHashCRC32((value.size() << 16) | unalignedLoad<UInt16>(value.data() + value.size() - 2)) % 1024;
    };
    Candidates candidates[1024]{};
    for (size_t i = 0; i < keys.size(); ++i)
    {
        auto value = keys[i].value;
        if (value.size() < 2)
            return;
        auto & pair = candidates[slot(value)];
        pair = {static_cast<UInt16>(i), pair.first};
    }

    ids.resize(rows.size());
    size_t misses = 0;
    for (; index < rows.size(); ++index)
    {
        auto value = rows[index];
        if (value.size() < 2)
            break;

        /// A slot is only a hint. Compare every byte, using two overlapping loads for short tags.
        auto matches = [&](UInt16 id)
        {
            auto key = keys[id].value;
            if (key.size() != value.size())
                return false;
            if (value.size() >= 4 && value.size() <= 8)
                return unalignedLoad<UInt32>(key.data()) == unalignedLoad<UInt32>(value.data())
                    && unalignedLoad<UInt32>(key.data() + key.size() - 4) == unalignedLoad<UInt32>(value.data() + value.size() - 4);
            if (value.size() == 16)
                return !memcmp(key.data(), value.data(), 16);
            return key == value;
        };

        auto & pair = candidates[slot(value)];
        if (matches(pair.first))
            ids[index] = pair.first;
        else if (matches(pair.second))
            ids[index] = pair.second;
        else
        {
            /// Bound the extra lookups if the rest of the granule has many new keys.
            if (++misses > 128)
                break;
            UInt32 id = findOrAdd(value);
            if (stop != Stop::Complete)
            {
                /// The key that exceeded the limit already contributed to the bounds.
                ++index;
                break;
            }
            pair = {static_cast<UInt16>(id), pair.first};
            ids[index] = id;
        }
    }
    ids.resize(index);
}

/// The caller has ruled out a tail probe after a repetitive sample. If there are too few
/// positions to fail the initial sample, translate them just once. For ["A", "B", "A"] the
/// translation is [0, 1, 0], even when the equal strings came from two different parts.
bool Granule::collectIndexed(IndexedSlice rows, size_t sample)
{
    if (rows.values.size() + 2 >= sample)
        return false;
    size_t bytes = rows.values.size() * sizeof(UInt64);
    for (auto value : rows.values)
        bytes += value.size();
    if (bytes > max_bytes)
        return false;

    for (auto value : rows.values)
        source_ids.push_back(findOrAdd(value));

    ids.resize(rows.size());
    size_t total = 0;
    size_t empty = 0;
    for (size_t i = 0; i < rows.size(); ++i)
    {
        const UInt32 slot = rows.positions[i];
        ids[i] = source_ids[slot];
        total += rows.values[slot].size();
        empty += rows.values[slot].empty();
    }
    stats.bytes = total;
    stats.empty = empty;
    stats.constant = nonEmptyKeys() <= 1;
    return true;
}

void Granule::collect(auto rows, const Dictionary & dictionary, const Policy & policy)
{
    positions.clear();
    ids.clear();
    keys.clear();
    source_ids.clear();
    lengths.clear();
    stats = {};
    stats.rows = rows.size();
    stop = Stop::Complete;
    empty_id = highest_shared = 0;
    lowest_shared = max_keys;
    hashed = hits = lookups = 0;
    new_bytes = all_bytes = new_payload = all_payload = 0;
    ids.reserve(std::min(rows.size(), policy.sample ? policy.sample : rows.size()));

    const auto * active = policy.share && dictionary.granules ? &dictionary : nullptr;
    reuse = active ? Reuse::Eligible : Reuse::None;
    size_t sample = policy.sample;

    /// A repetitive sample can hide a long, distinct tail. With at least four sample lengths
    /// left, probe the same rows for every input representation so merges write identical layouts.
    /// Even a small dictionary can hold 256 alternating tags followed by 1,024 empty strings.
    const bool recheck_repetitive_sample = policy.probe_tail && !active && sample && rows.size() / 5 >= sample;
    if constexpr (std::is_same_v<decltype(rows), IndexedSlice>)
        if (!recheck_repetitive_sample && collectIndexed(rows, sample))
            return;

    if constexpr (std::is_same_v<decltype(rows), ColumnSlice>)
    {
        stats.bytes = rows.offsets.back() - rows.offsets.front();
        if (!active && rejectsDictionary(rows, policy))
        {
            stats.observe(rows[0]);
            stop = Stop::Sample;
            collectDirect(rows, 1);
            return;
        }
    }
    size_t index = 0;
    while (index < rows.size())
    {
        auto value = rows[index++];
        if constexpr (!std::is_same_v<decltype(rows), ColumnSlice>)
            stats.bytes += value.size();
        stats.empty += value.empty();
        UInt32 id = 0;
        if constexpr (std::is_same_v<decltype(rows), IndexedSlice>)
        {
            const UInt32 slot = rows.positions[index - 1];
            if (slot < source_ids.size())
                id = source_ids[slot];
            else
                id = findOrAdd(value);
            if (stop != Stop::Complete)
                break;
            if (slot == source_ids.size())
                source_ids.push_back(id);
        }
        else if (!ids.empty() && keys[ids.back()].value == value)
            id = ids.back();
        else if (value.empty() && stats.empty > 1)
            id = empty_id;
        else
        {
            id = findOrAdd(value);
            if (stop != Stop::Complete)
                break;
        }
        if constexpr (std::is_same_v<decltype(rows), ColumnSlice>)
        {
            /// Empty strings have identical consecutive offsets. Fill a whole run with the
            /// empty ID at once. None of these rows count towards the non-empty sample.
            if (value.empty())
            {
                const size_t start = index;
                while (index < rows.size() && rows.offsets[index + 1] == rows.offsets[start])
                    ++index;
                stats.empty += index - start;
                ids.resize_fill(index, id);
                continue;
            }
        }
        ids.push_back(id);

        /// Empty rows can make a granule look repetitive even when every non-empty value is new.
        if (sample && index - stats.empty == sample && index < rows.size())
        {
            size_t repeats = sample - nonEmptyKeys();
            sample = 0;
            if (repeats <= 2)
            {
                mapKeys(dictionary, policy);
                if (nonEmptyHits(dictionary) <= 2 && (!policy.probe_tail || !tailHasRepeats(rows.subspan(index), active)))
                {
                    stop = Stop::Sample;
                    break;
                }
            }
            else if (recheck_repetitive_sample && !stats.empty && !tailHasRepeats(rows.subspan(index), active))
            {
                stop = Stop::Sample;
                break;
            }

            if constexpr (std::is_same_v<decltype(rows), ColumnSlice>)
                collectRepeatedKeys(rows, index);
            if (stop != Stop::Complete)
                break;
        }
    }

    if (stop == Stop::Complete)
    {
        stats.constant = nonEmptyKeys() <= 1;
        return;
    }

    if constexpr (std::is_same_v<decltype(rows), ColumnSlice>)
        collectDirect(rows, index);
    else
    {
        while (index < rows.size())
        {
            auto value = rows[index++];
            stats.bytes += value.size();
            stats.empty += value.empty();
            stats.observe(value);
        }
    }

    /// A single key may exceed the dictionary byte limit. Prefix equality cannot prove that
    /// a granule of long strings is constant, so verify that exceptional case by value.
    if (stop == Stop::ByteLimit && keys.size() <= 1 && stats.equal_width)
    {
        stats.constant = true;
        for (size_t i = 0; i < rows.size(); ++i)
            if (!rows[i].empty() && rows[i] != stats.minimum)
            {
                stats.constant = false;
                break;
            }
    }
}

size_t Granule::nonEmptyHits(const Dictionary & dictionary) const
{
    bool empty_hit = stats.empty && empty_id < lookups && keys[empty_id].shared_id < dictionary.values().size();
    return hits - empty_hit;
}

void Granule::mapKeys(const Dictionary & dictionary, const Policy & policy)
{
    if (reuse != Reuse::Eligible)
        return;

    /// Once a missing key exceeds a limit, later hits cannot make the group fit again. Continue
    /// building the local dictionary, but skip the rest of the probes into the active dictionary.
    size_t previous = dictionary.values().size();
    size_t growth_limit = policy.growth_allowance + 2 * dictionary.smallest;
    while (lookups < keys.size())
    {
        auto & key = keys[lookups++];
        if (auto existing = dictionary.find(key.value, key.hash))
        {
            key.shared_id = *existing;
            ++hits;
        }
        else
        {
            key.shared_id = static_cast<UInt32>(previous + lookups - hits - 1);
            new_bytes += key.value.size() + sizeof(UInt64);
            if (key.shared_id >= max_keys)
                reuse = Reuse::KeyLimit;
            else if (dictionary.bytes + new_bytes > max_bytes)
                reuse = Reuse::ByteLimit;
            else if (dictionary.bytes + new_bytes > growth_limit)
                reuse = Reuse::Growth;
            if (reuse != Reuse::Eligible)
                return;
        }
        if (!key.value.empty())
        {
            lowest_shared = std::min(lowest_shared, key.shared_id);
            highest_shared = std::max(highest_shared, key.shared_id);
        }
    }
}

void Granule::price(Selection selection, size_t position_bytes, bool translate)
{
    bool sparse = selection != Selection::Dense;
    size_t count = stats.rows - (sparse ? stats.empty : 0);
    size_t layout = stats.headerBytes() + position_bytes;
    bool uniform = sparse || !stats.empty || stats.empty == stats.rows;
    bool constant = uniform && stats.constant;
    bool fixed = uniform && stats.equal_width;
    Choice direct{constant ? Form::Constant : fixed ? Form::Fixed : Form::Plain, selection};
    direct.length_width = fixed ? 0 : lengthWidth(stats.longest);
    direct.layout_bytes = layout + getLengthOfVarUInt(fixed ? stats.minimum.size() : stats.bytes) + !fixed;
    direct.payload_bytes = constant ? stats.minimum.size() : stats.bytes + count * direct.length_width;
    choices.push_back(direct);
    standalone = std::min(standalone, direct.cost());
    if (stop != Stop::Complete)
        return;

    size_t count_keys = keys.size() - sparse;
    size_t base = layout + getLengthOfVarUInt(count_keys) + getLengthOfVarUInt(stats.bytes) + 1;
    auto add = [&](Form form, UInt32 highest_id, size_t payload, UInt32 base_id = 0)
    {
        Choice choice{form, selection};
        choice.empty_id = sparse ? (form == Form::Fresh ? empty_id : keys[empty_id].shared_id) : 0;
        choice.layout_bytes = base + (sparse ? getLengthOfVarUInt(choice.empty_id) : 0);
        choice.width = static_cast<UInt8>(std::bit_width(highest_id - base_id));
        if (form == Form::Offset)
        {
            choice.base_id = base_id;
            choice.layout_bytes += getLengthOfVarUInt(base_id);
        }
        if (count_keys == 1)
        {
            choice.width = 0;
            if (form == Form::Shared)
            {
                choice.base_id = highest_id;
                choice.layout_bytes += getLengthOfVarUInt(highest_id);
            }
        }
        if (form == Form::Translated)
        {
            choice.translation_width = choice.width;
            choice.width = static_cast<UInt8>(std::bit_width(count_keys - 1));
            choice.layout_bytes += packedBytes(count_keys, choice.translation_width);
        }
        choice.layout_bytes += packedBytes(count, choice.width);
        choice.payload_bytes = payload;
        choices.push_back(choice);
        if (form == Form::Fresh)
            standalone = std::min(standalone, choice.cost());
    };

    /// The first granule can seed a small dictionary even if every string is unique. Otherwise
    /// a fresh dictionary needs repetitions to pay for its IDs. An existing dictionary can save
    /// the strings themselves even when each occurs just once in this granule.
    if (fits_small_dictionary || nonEmptyKeys() < stats.rows - stats.empty || (stats.constant && stats.rows > 1))
    {
        UInt32 last_id = static_cast<UInt32>(keys.size() - 1);
        add(Form::Fresh, last_id - (sparse && empty_id == last_id), sizeof(UInt32) + all_payload);
    }

    if (reuse != Reuse::Eligible)
        return;

    UInt32 lowest = lowest_shared;
    UInt32 highest = highest_shared;
    if (!sparse && stats.empty)
    {
        lowest = std::min(lowest, keys[empty_id].shared_id);
        highest = std::max(highest, keys[empty_id].shared_id);
    }
    add(Form::Shared, highest, new_payload);
    if (count_keys > 1 && std::bit_width(highest - lowest) < std::bit_width(highest))
        add(Form::Offset, highest, new_payload, lowest);
    if (translate && count_keys > 1)
        add(Form::Translated, highest, new_payload);
}

bool Granule::trySmallDictionary(auto rows, const Dictionary & dictionary, const Policy & policy)
{
    auto fits = [&]
    {
        if (!dictionary.granules)
            return keys.size() <= Policy::small_dictionary_max_keys && all_bytes <= policy.growth_allowance;

        const size_t total_keys = dictionary.values().size() + keys.size() - hits;
        return reuse == Reuse::Eligible && total_keys <= Policy::small_dictionary_max_keys
            && dictionary.bytes + new_bytes <= policy.growth_allowance;
    };
    if (!fits())
        return false;
    if (stop == Stop::Complete)
        return true;

    chassert(stop == Stop::Sample);

    /// A distinct sample can be followed by repetitions of just those keys. Complete the
    /// missing IDs only while the part can still fit in one small dictionary.
    stop = Stop::Complete;
    for (size_t i = ids.size(); i < rows.size(); ++i)
    {
        const size_t before = keys.size();
        const auto value = rows[i];
        const UInt32 id = !ids.empty() && keys[ids.back()].value == value ? ids.back() : findOrAdd(value);
        if (stop != Stop::Complete)
            return false;
        if (keys.size() != before)
        {
            mapKeys(dictionary, policy);
            if (!fits())
            {
                stop = Stop::Sample;
                return false;
            }
        }
        ids.push_back(id);
    }

    stats.constant = nonEmptyKeys() <= 1;
    return true;
}

void Granule::analyze(auto rows, const Dictionary & dictionary, const Policy & policy)
{
    collect(rows, dictionary, policy);
    fits_small_dictionary = false;
    if (stop == Stop::Complete || (policy.keep_small_dictionary && stop == Stop::Sample))
    {
        mapKeys(dictionary, policy);
        fits_small_dictionary = policy.keep_small_dictionary && trySmallDictionary(rows, dictionary, policy);
    }

    if (stop == Stop::Complete)
    {
        if (!fits_small_dictionary && reuse == Reuse::Eligible && !stats.constant
            && dictionary.values().size() > 1 && !nonEmptyHits(dictionary))
            reuse = Reuse::NoHits;

        /// Appending a 256-byte key to ["A", "BC"] widens all three lengths. Charge the
        /// new granule for the two extra bytes of the earlier keys as well.
        auto length_bytes = [](size_t count, size_t longest, size_t fixed_width)
        {
            return fixed_width ? getLengthOfVarUInt(fixed_width) : count * lengthWidth(longest);
        };
        all_payload = all_bytes - keys.size() * sizeof(UInt64)
            + length_bytes(keys.size(), stats.longest, stats.equal_width ? stats.minimum.size() : 0);
        if (reuse == Reuse::Eligible)
        {
            const size_t previous = dictionary.values().size();
            const size_t added = keys.size() - hits;
            new_payload = new_bytes - added * sizeof(UInt64)
                + length_bytes(previous + added, std::max(dictionary.longest, stats.longest), dictionary.widthAfter(stats))
                - length_bytes(previous, dictionary.longest, dictionary.key_width);
        }
    }
    else
        reuse = Reuse::None;

    choices.clear();
    standalone = std::numeric_limits<size_t>::max();
    price(Selection::Dense, 0, policy.translate);
    if (stats.empty && stats.empty < rows.size())
    {
        size_t bitmap = packedBytes(rows.size(), 1);
        size_t positions_bytes = packedBytes(rows.size() - stats.empty, std::bit_width(rows.size() - 1));
        if (positions_bytes < bitmap)
            price(Selection::Positions, positions_bytes, policy.translate);
        else
            price(Selection::Bitmap, bitmap, policy.translate);
    }

    if (fits_small_dictionary)
    {
        std::erase_if(choices, [&](const Choice & choice)
        {
            return dictionary.granules ? !choice.reusesDictionary() : choice.form != Form::Fresh;
        });
        return;
    }

    /// A narrow granule may find all its keys in a large dictionary. A cold read would still load it all.
    if (policy.protect_incoming && reuse == Reuse::Eligible && dictionary.bytes + new_bytes > policy.growth_allowance + 2 * standalone)
    {
        reuse = Reuse::Incoming;
        std::erase_if(choices, [](const Choice & choice) { return choice.reusesDictionary(); });
    }

    /// A constant can start a dictionary at ID zero or name a single shared ID. Both take
    /// zero bits per row. Spending a few header bytes keeps a run such as [A,B], [A], [B,A]
    /// in one dictionary. Large standalone constants and compact parts do not need a group.
    if (policy.share && stats.constant && stop == Stop::Complete && (stats.rows > 1 || reuse == Reuse::Eligible)
        && all_bytes <= policy.growth_allowance)
    {
        /// Adding "region-10" after "region-0" through "region-9" requires lengths for all
        /// earlier keys. Pay that one-time cost while the whole dictionary fits in the allowance.
        const bool extend = reuse == Reuse::Eligible && dictionary.bytes + new_bytes <= policy.growth_allowance;
        std::erase_if(choices, [extend](const Choice & choice)
        {
            return choice.form == Form::Constant || (extend && choice.form == Form::Fresh);
        });
    }
}

const Choice & Granule::best() const
{
    return *std::min_element(choices.begin(), choices.end(), [](const Choice & a, const Choice & b)
    {
        return a.cost() < b.cost();
    });
}

namespace
{
using Codes = PaddedPODArray<UInt32>;

/// Dictionary IDs need at most 14 bits. A fixed width lets the compiler unroll packing in
/// groups of eight. Sparse positions can require the full width of a row number.
void packCodes(const Codes & codes, UInt8 width, uint8_t * out)
{
    bool packed = static_for<size_t{1}, std::bit_width(max_keys - 1) + 1>([&](auto bits)
    {
        if (width != bits)
            return false;

        /// Eight IDs occupy exactly `bits` bytes. Build the two halves independently so the
        /// next code need not wait for each output byte. Four 14-bit IDs fit in one word.
        size_t i = 0;
        for (; i + 8 <= codes.size(); i += 8)
        {
            UInt64 low = 0;
            UInt64 high = 0;
            for (size_t j = 0; j < 4; ++j)
            {
                low |= static_cast<UInt64>(codes[i + j]) << (j * bits);
                high |= static_cast<UInt64>(codes[i + j + 4]) << (j * bits);
            }
            low |= high << (4 * bits);
            unalignedStoreLittleEndian<UInt64>(out, low, std::min<size_t>(bits, 8));
            if constexpr (bits > 8)
                unalignedStoreLittleEndian<UInt64>(out + 8, high >> (64 - 4 * bits), bits - 8);
            out += bits;
        }
        PFor::detail::packBits(codes.data() + i, codes.size() - i, bits, out);
        return true;
    });
    if (!packed)
        PFor::detail::packBits(codes.data(), codes.size(), width, out);
}

void pack(WriteBuffer & out, const Codes & codes, UInt8 width)
{
    size_t bytes = packedBytes(codes.size(), width);
    if (bytes == 0)
        return;

    if (out.available() >= bytes)
    {
        packCodes(codes, width, reinterpret_cast<uint8_t *>(out.position()));
        out.position() += bytes;
    }
    else
    {
        PaddedPODArray<char> buffer(bytes);
        packCodes(codes, width, reinterpret_cast<uint8_t *>(buffer.data()));
        out.write(buffer.data(), bytes);
    }
}

bool canPackLocalIds(const Granule & granule, const Choice & choice)
{
    if (choice.form == Form::Fresh || choice.form == Form::Translated)
        return true;

    /// Sorted keys [C, D] appended after [A, B] have shared IDs [2, 3]. With base 2, the
    /// local IDs [0, 1] already match the stored codes, so no row needs a lookup.
    for (size_t i = 0; i < granule.keys.size(); ++i)
        if (granule.keys[i].shared_id != choice.base_id + i)
            return false;
    return true;
}

void writeHeader(WriteBuffer & out, const Granule & granule, const Choice & choice)
{
    const auto & stats = granule.stats;
    auto flags = static_cast<UInt8>(choice.form) | (static_cast<UInt8>(choice.selection) << 3)
        | ((stats.minimum_truncated || stats.minimum.size() > Statistics::prefix) << 5)
        | ((stats.maximum_truncated || stats.maximum.size() > Statistics::prefix) << 6)
        | (choice.usesDictionary() << 7);
    writeBinary(static_cast<UInt8>(flags), out);
    writeVarUInt(stats.rows, out);
    writeVarUInt(stats.empty, out);
    if (stats.empty != stats.rows)
    {
        for (auto bound : {stats.minimum, stats.maximum})
        {
            auto prefix = bound.substr(0, Statistics::prefix);
            writeBinary(static_cast<UInt8>(prefix.size()), out);
            out.write(prefix.data(), prefix.size());
        }
    }

    if (choice.usesDictionary())
    {
        /// The logical byte count includes every occurrence. For ["ab", "ab", "x"] it is
        /// five, even though the dictionary stores only three character bytes.
        writeVarUInt(granule.keys.size() - choice.sparse(), out);
        writeVarUInt(stats.bytes, out);
        writeBinary(choice.form == Form::Translated ? choice.translation_width : choice.width, out);
        if (choice.sparse())
            writeVarUInt(choice.empty_id, out);
        if (choice.form == Form::Offset || (choice.form == Form::Shared && granule.keys.size() - choice.sparse() == 1))
            writeVarUInt(choice.base_id, out);
    }
    else
    {
        size_t parameter = stats.bytes;
        if (choice.form != Form::Plain && stats.rows != stats.empty)
            parameter /= stats.rows - stats.empty;
        writeVarUInt(parameter, out);
        if (choice.form == Form::Plain)
            writeBinary(choice.length_width, out);
    }
}

/// Narrow a whole run directly into the output buffer. Only a length crossing the buffer
/// boundary needs the scalar writer.
void writeLengthRange(WriteBuffer & out, UInt8 width, size_t count, auto length_at)
{
    withLengthType(width, [&]<typename T>
    {
        size_t i = 0;
        while (i < count)
        {
            const size_t batch = std::min(count - i, out.available() / sizeof(T));
            if (!batch)
            {
                writeBinaryLittleEndian(static_cast<T>(length_at(i++)), out);
                continue;
            }
            char * dest = out.position();
            for (size_t j = 0; j < batch; ++j)
                unalignedStoreLittleEndian<T>(dest + j * sizeof(T), static_cast<T>(length_at(i + j)));
            out.position() += batch * sizeof(T);
            i += batch;
        }
    });
}
}

void writeLengths(WriteBuffer & out, UInt8 width, std::span<const UInt64> lengths)
{
    writeLengthRange(out, width, lengths.size(), [&](size_t i) { return lengths[i]; });
}

void writeDictionaryLengths(WriteBuffer & lengths, const Dictionary & dictionary)
{
    UInt32 count = static_cast<UInt32>(dictionary.values().size());
    if (dictionary.key_width)
    {
        UInt32 empty_slot = dictionary.empty_id == max_keys ? 0 : dictionary.empty_id + 1;
        writeBinaryLittleEndian(fixed_dictionary | (empty_slot << 16) | count, lengths);
        writeVarUInt(dictionary.key_width, lengths);
    }
    else
    {
        const UInt8 width = lengthWidth(dictionary.longest);
        writeBinaryLittleEndian((UInt32{width} << 16) | count, lengths);
        const auto values = dictionary.values();
        writeLengthRange(lengths, width, count, [&](size_t i) { return values[i].size(); });
    }
}

void writeDictionaryStrings(WriteBuffer & strings, const Dictionary & dictionary)
{
    for (auto value : dictionary.values())
        strings.write(value.data(), value.size());
}

void writeDictionary(WriteBuffer & lengths, WriteBuffer & strings, const Dictionary & dictionary)
{
    writeDictionaryLengths(lengths, dictionary);
    writeDictionaryStrings(strings, dictionary);
}

void selectNonEmpty(auto rows, PaddedPODArray<UInt32> & selected)
{
    selected.clear();
    for (size_t i = 0; i < rows.size(); ++i)
        if (!rows[i].empty())
            selected.push_back(static_cast<UInt32>(i));
}

void writeLayout(WriteBuffer & layout, const Granule & granule, const Choice & choice, const Codes & selected)
{
    writeHeader(layout, granule, choice);
    if (choice.selection == Selection::Positions)
        pack(layout, selected, static_cast<UInt8>(std::bit_width(granule.stats.rows - 1)));
    else if (choice.selection == Selection::Bitmap)
    {
        PaddedPODArray<UInt8> bitmap(packedBytes(granule.stats.rows, 1), 0);
        for (auto row : selected)
            bitmap[row / 8] |= 1U << (row % 8);
        layout.write(reinterpret_cast<const char *>(bitmap.data()), bitmap.size());
    }

    if (choice.usesDictionary())
    {
        Codes remap;
        if (choice.form == Form::Translated)
        {
            Codes translation;
            for (const auto & key : granule.keys)
            {
                remap.push_back(static_cast<UInt32>(translation.size()));
                if (!choice.sparse() || !key.value.empty())
                    translation.push_back(key.shared_id);
            }
            pack(layout, translation, choice.translation_width);
        }

        if (choice.width == 0)
            return;
        if (!choice.sparse() && canPackLocalIds(granule, choice))
        {
            pack(layout, granule.ids, choice.width);
            return;
        }
        Codes codes;
        if (!choice.sparse())
        {
            codes.resize(granule.ids.size());
            for (size_t i = 0; i < granule.ids.size(); ++i)
                codes[i] = granule.keys[granule.ids[i]].shared_id - choice.base_id;
            pack(layout, codes, choice.width);
            return;
        }
        codes.reserve(selected.size());
        for (UInt32 row : selected)
        {
            UInt32 id = granule.ids[row];
            if (choice.form == Form::Shared || choice.form == Form::Offset)
                codes.push_back(granule.keys[id].shared_id - choice.base_id);
            else if (choice.form == Form::Translated)
                codes.push_back(remap[id]);
            else
                codes.push_back(id);
        }
        pack(layout, codes, choice.width);
    }
}

template void Granule::analyze(IndexedSlice, const Dictionary &, const Policy &);
template void selectNonEmpty(IndexedSlice, PaddedPODArray<UInt32> &);
template void Granule::analyze(ColumnSlice, const Dictionary &, const Policy &);
template void Granule::analyze(Rows, const Dictionary &, const Policy &);
template void selectNonEmpty(ColumnSlice, PaddedPODArray<UInt32> &);
template void selectNonEmpty(Rows, PaddedPODArray<UInt32> &);

}

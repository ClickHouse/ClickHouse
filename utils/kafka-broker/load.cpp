/// Kafka load generator with a correctness oracle. One epoll loop per thread, no client library.
///
/// `build_load` of `cluster.py` builds it, with LZ4 from `contrib` and zstd from the system.
///
/// Producers record each acknowledged batch (partition, base offset, count, producer, first sequence) and append it to `--log`.
/// Consumers verify the CRC of every batch and compare what they received with that log: every acknowledged record at its
/// offset, in order, once. A record that was never acknowledged is legal only if its producer saw an error for it (`--faults`).
/// With `--idempotent`, producers behave like stock clients: they retry a batch with the same sequence until it is confirmed, on the
/// next host of `--produce-to` after a lost connection or `--timeout`. Then each record must be consumed exactly once, in order.
/// Producers have up to `--in-flight` requests on their connection. After an error they wait for the other answers, then they repeat
/// everything that is not confirmed, in order.
/// Prints one JSON object. Exits with 1 on any violation.
#include <lz4frame.h>
#include <zstd.h>
#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/tcp.h>
#include <nmmintrin.h>
#include <set>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <thread>
#include <time.h>
#include <unistd.h>
#include <vector>

using i16 = int16_t; using i32 = int32_t; using i64 = int64_t; using u32 = uint32_t; using u64 = uint64_t; using u8 = uint8_t;
using Str = std::string;

static i64 now() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1'000'000'000LL + t.tv_nsec; }
[[noreturn]] static void die(const Str & s) { fprintf(stderr, "%s\n", s.c_str()); exit(2); }

struct Options
{
    std::vector<Str> produce_to, consume_from;
    Str topic = "orders", log, mode = "tail";
    int port = 19092, producers = 0, consumers = 0, partitions = 1, threads = 16, batch = 10, value = 128, per_request = 1, per_fetch = 1;
    int in_flight = 1, max_wait = 500, fetch_bytes = 1 << 20, http_port = 0;
    double seconds = 3, rate = 0, drain = 20;
    i64 records = 0;
    bool faults = false, idempotent = false;
    /// A negative control: repeat batches like an idempotent producer, but do not tell the broker.
    bool hide_ids = false;
    int acks = 1; double timeout = 30;
    /// Of the producers: 0, 3 is LZ4, 4 is zstd. Consumers read all of these.
    int codec = 0;
    /// Values like JSON events instead of random bytes. A version of `Fetch` from 10 on is needed for zstd.
    bool text = false; int fetch_version = 6;
} opt;

/// Exponential buckets of 2%.
struct Histogram
{
    std::vector<u64> buckets = std::vector<u64>(1500);
    u64 count = 0; double max = 0;
    void add(double us, u64 n = 1) { buckets[std::min<size_t>(1499, us <= 1 ? 0 : size_t(std::log(us) / std::log(1.02)))] += n; count += n; max = std::max(max, us); }
    void merge(const Histogram & o) { for (size_t i = 0; i < 1500; ++i) buckets[i] += o.buckets[i]; count += o.count; max = std::max(max, o.max); }
    double at(double q) const { u64 seen = 0; for (size_t i = 0; i < 1500; ++i) if ((seen += buckets[i]) >= q * count) return std::min(max, std::pow(1.02, i + 1)) / 1000; return 0; }
    Str json() const { if (!count) return "null"; char b[128]; snprintf(b, 128, "[%.2f, %.2f, %.2f]", at(0.5), at(0.99), max / 1000); return b; }
};

static u32 crc32c(const char * p, size_t n)
{
    u64 c = 0xffffffff;
    for (; n >= 8; p += 8, n -= 8) { u64 v; memcpy(&v, p, 8); c = _mm_crc32_u64(c, v); }
    for (; n; ++p, --n) c = _mm_crc32_u8(u32(c), u8(*p));
    return ~u32(c);
}

struct Out
{
    Str s;
    template <typename T> void be(T v) { for (int i = sizeof(T) - 1; i >= 0; --i) s.push_back(char(u64(v) >> (8 * i))); }
    void str(const Str & v) { be<i16>(v.size()); s += v; }
    void varint(i64 v) { u64 z = (u64(v) << 1) ^ u64(v >> 63); while (z >= 128) { s.push_back(char(z | 128)); z >>= 7; } s.push_back(char(z)); }
    template <typename T> void put(size_t at, T v) { for (int i = sizeof(T) - 1; i >= 0; --i) s[at++] = char(u64(v) >> (8 * i)); }
};
struct In
{
    const char * p, * end;
    void need(size_t n) const { if (size_t(end - p) < n) die("Truncated response"); }
    template <typename T> T be() { need(sizeof(T)); u64 v = 0; for (size_t i = 0; i < sizeof(T); ++i) v = v << 8 | u8(*p++); return T(v); }
    void skip(size_t n) { need(n); p += n; }
    i64 varint() { u64 v = 0; for (int shift = 0;; shift += 7) { need(1); u8 b = *p++; v |= u64(b & 127) << shift; if (b < 128) return i64(v >> 1) ^ -i64(v & 1); } }
};

static Str compress(int codec, const Str & data)
{
    Str out(codec == 3 ? LZ4F_compressFrameBound(data.size(), nullptr) : ZSTD_compressBound(data.size()), 0);
    size_t n = codec == 3 ? LZ4F_compressFrame(out.data(), out.size(), data.data(), data.size(), nullptr) : ZSTD_compress(out.data(), out.size(), data.data(), data.size(), 3);
    if (codec == 3 ? LZ4F_isError(n) : ZSTD_isError(n)) die("Cannot compress");
    out.resize(n); return out;
}
static void decompress(int codec, const char * p, size_t n, Str & out)
{
    out.resize(std::max<size_t>(out.capacity(), 1 << 20));
    if (codec == 4) { n = ZSTD_decompress(out.data(), out.size(), p, n); if (ZSTD_isError(n)) die("Bad zstd data"); out.resize(n); return; }
    if (codec != 3) die("Unexpected codec");
    static thread_local LZ4F_dctx * context = [] { LZ4F_dctx * c; LZ4F_createDecompressionContext(&c, LZ4F_VERSION); return c; }();
    size_t done = 0, left = 1;
    while (left) { size_t to = out.size() - done, from = n; left = LZ4F_decompress(context, out.data() + done, &to, p, &from, nullptr); if (LZ4F_isError(left) || (!to && !from)) die("Bad LZ4 data"); done += to; p += from; n -= from; }
    out.resize(done);
}

static u64 mix(u64 x) { x ^= x >> 33; x *= 0xff51afd7ed558ccdULL; x ^= x >> 33; x *= 0xc4ceb9fe1a85ec53ULL; return x ^ x >> 33; }
constexpr u64 K = 0x9e3779b97f4a7c15ULL;
static u64 recordHash(i64 offset, u64 producer, u64 seq) { return mix(offset * 3 + mix(producer * 5 + mix(seq))); }

struct Ack { i32 partition; i64 base; i32 count; u64 producer; u64 first; };
struct Record { i64 offset; u64 producer, seq; };
/// The acknowledged log of one partition, as prefix hashes, to compare any range in O(log n).
struct Truth
{
    std::vector<Ack> acks;
    std::vector<i64> offsets; std::vector<u64> prefix{0}, powers{1};
    void build()
    {
        std::sort(acks.begin(), acks.end(), [](auto & a, auto & b) { return a.base < b.base; });
        offsets.clear(); prefix.assign(1, 0); powers.assign(1, 1);
        for (auto & a : acks)
            for (i32 i = 0; i < a.count; ++i)
            {
                if (!offsets.empty() && offsets.back() >= a.base + i) die("Two acknowledged records share an offset");
                offsets.push_back(a.base + i);
                prefix.push_back(prefix.back() * K + recordHash(a.base + i, a.producer, a.first + i));
                powers.push_back(powers.back() * K);
            }
    }
    size_t index(i64 offset) const { return std::lower_bound(offsets.begin(), offsets.end(), offset) - offsets.begin(); }
    u64 range(size_t from, size_t to) const { return prefix[to] - prefix[from] * powers[to - from]; }
};

static std::vector<Truth> truth;
static std::vector<std::unique_ptr<std::atomic<i64>>> acked_end; /// Exclusive, per partition.
static std::vector<std::unique_ptr<std::atomic<u64>>> confirmed; /// Records of idempotent producers, per partition.
static std::atomic<bool> stop_producing{false}, stop_consuming{false};
static std::atomic<int> producers_left{0}, consumers_left{0};
static std::atomic<u64> violations{0};
static std::mutex report_mutex;
static void violation(const Str & s) { if (violations++ < 5) { std::lock_guard l(report_mutex); fprintf(stderr, "VIOLATION %s\n", s.c_str()); } }
static u64 run_id;
static volatile sig_atomic_t interrupted = 0; /// `SIGINT` ends production early. The check still runs.

struct Segment { i32 partition; i64 begin, last = -1; u64 hash = 0, count = 0; std::vector<Record> records; };
struct Cursor { i32 partition; i64 offset; Segment segment; };
/// A request that is not confirmed yet, in these partitions.
struct Flight { u64 first; i64 sent; std::vector<i32> parts; };
struct Connection
{
    int fd = -1; bool producer = false; int id = 0; Str host;
    Str out; size_t written = 0; std::vector<char> in; size_t have = 0;
    bool busy = false, done = false; i64 sent = 0, wake = 0, next = 0; int phase = 0;
    std::vector<i32> parts; std::vector<Cursor> cursors; u64 sequence = 0;
    i64 producer_id = -1; i16 epoch = -1; size_t host_index = 0;
    /// Oldest first. The first `on_wire` are sent, and the first `answered` of these have failed or wait for one that has.
    std::deque<Flight> flights; size_t on_wire = 0, answered = 0; bool failed = false;
};
struct Stats { Histogram ack, fetch, e2e; u64 produced = 0, consumed = 0, bytes = 0, fetches = 0, empty = 0, errors = 0, reconnects = 0, duplicates = 0; std::map<int, u64> codes; };

struct Worker
{
    int ep = epoll_create1(0);
    std::vector<std::unique_ptr<Connection>> connections;
    Stats stats; std::vector<Ack> acks, maybe; std::vector<Segment> segments; Str pool; i64 begin = 0;

    bool open(Connection & c)
    {
        c.fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(opt.port); inet_pton(AF_INET, c.host.c_str(), &a.sin_addr);
        if (connect(c.fd, reinterpret_cast<sockaddr *>(&a), sizeof(a))) { close(c.fd); c.fd = -1; return false; }
        int one = 1; setsockopt(c.fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        fcntl(c.fd, F_SETFL, O_NONBLOCK);
        epoll_event e{EPOLLIN, {.ptr = &c}}; epoll_ctl(ep, EPOLL_CTL_ADD, c.fd, &e);
        c.busy = false; c.have = 0; c.out.clear(); c.written = 0;
        return true;
    }
    void nextHost(Connection & c) { auto & hosts = c.producer ? opt.produce_to : opt.consume_from; c.host = hosts[++c.host_index % hosts.size()]; }
    void lost(Connection & c, const char * why)
    {
        if (!opt.faults) die(Str("Connection lost: ") + why);
        if (c.producer) rewind(c);
        nextHost(c);
        close(c.fd); c.fd = -1; c.busy = false; c.wake = now() + 20'000'000; ++stats.reconnects;
    }
    /// The next request is the oldest one that is not confirmed. Without sequences a batch is not repeated: it may be stored already.
    void rewind(Connection & c)
    {
        if (!opt.idempotent) for (auto & f : c.flights) { if (!f.parts.empty()) unknown(c, f, f.parts); f.parts.clear(); }
        std::erase_if(c.flights, [](auto & f) { return f.parts.empty(); });
        c.on_wire = c.answered = 0; c.failed = false;
    }
    void unknown(Connection & c, const Flight & f, const std::vector<i32> & parts) { for (i32 p : parts) maybe.push_back({p, 0, opt.batch, run_id << 32 | u64(c.id), f.first}); }

    void send(Connection & c, Out & body)
    {
        Out frame; frame.be<i32>(body.s.size()); c.out.erase(0, c.written); c.out += frame.s; c.out += body.s; c.written = 0; c.busy = true; c.sent = now(); flush(c);
    }
    void flush(Connection & c)
    {
        while (c.written < c.out.size())
        {
            ssize_t n = ::send(c.fd, c.out.data() + c.written, c.out.size() - c.written, MSG_NOSIGNAL);
            if (n < 0 && errno == EAGAIN) { epoll_event e{EPOLLIN | EPOLLOUT, {.ptr = &c}}; epoll_ctl(ep, EPOLL_CTL_MOD, c.fd, &e); return; }
            if (n <= 0) return lost(c, "send");
            c.written += n;
        }
        epoll_event e{EPOLLIN, {.ptr = &c}}; epoll_ctl(ep, EPOLL_CTL_MOD, c.fd, &e);
    }
    Out header(i16 key, i16 version, i32 id = 1) { Out o; o.be<i16>(key); o.be<i16>(version); o.be<i32>(id); o.str("load"); return o; }

    void produce(Connection & c)
    {
        if (opt.idempotent && c.producer_id < 0) { Out init = header(22, 0); init.be<i16>(-1); init.be<i32>(30000); send(c, init); return; }
        if (c.on_wire == c.flights.size()) { c.flights.push_back({c.sequence, 0, c.parts}); c.sequence += opt.batch; }
        auto & f = c.flights[c.on_wire++];
        Out o = header(0, opt.codec == 4 ? 7 : 3, i32(f.first)); o.be<i16>(-1); o.be<i16>(opt.acks); o.be<i32>(i32(opt.timeout * 1000)); o.be<i32>(1); o.str(opt.topic); o.be<i32>(f.parts.size());
        const i64 t = f.sent = now();
        for (i32 p : f.parts)
        {
            o.be<i32>(p); size_t size_at = o.s.size(); o.be<i32>(0); size_t start = o.s.size();
            o.be<i64>(0); o.be<i32>(0); o.be<i32>(-1); o.s.push_back(2); size_t crc_at = o.s.size(); o.be<u32>(0); size_t body = o.s.size();
            o.be<i16>(opt.codec); o.be<i32>(opt.batch - 1); timespec w; clock_gettime(CLOCK_REALTIME, &w); i64 ms = w.tv_sec * 1000 + w.tv_nsec / 1000000;
            o.be<i64>(ms); o.be<i64>(ms); o.be<i64>(opt.hide_ids ? -1 : c.producer_id); o.be<i16>(opt.hide_ids ? -1 : c.epoch); o.be<i32>(opt.idempotent && !opt.hide_ids ? i32(f.first) : -1); o.be<i32>(opt.batch);
            Out plain; Out & to = opt.codec ? plain : o;
            for (int i = 0; i < opt.batch; ++i)
            {
                Out r; r.s.push_back(0); r.varint(0); r.varint(i); r.varint(-1); r.varint(opt.value);
                r.be<u64>(run_id << 32 | u64(c.id)); r.be<u64>(f.first + i); r.be<i64>(t);
                r.s.append(pool, mix(f.first + i) % (pool.size() - opt.value), opt.value - 24); r.varint(0);
                to.varint(r.s.size()); to.s += r.s;
            }
            if (opt.codec) o.s += compress(opt.codec, plain.s);
            o.put<i32>(start + 8, o.s.size() - start - 12); o.put<u32>(crc_at, crc32c(o.s.data() + body, o.s.size() - body));
            o.put<i32>(size_at, o.s.size() - start);
        }
        send(c, o);
    }
    void produced(Connection & c, In in)
    {
        if (opt.idempotent && c.producer_id < 0)
        {
            in.skip(8); i16 error = in.be<i16>(); if (error) { ++stats.errors; ++stats.codes[error]; if (!opt.faults) violation("InitProducerId error " + std::to_string(error)); c.wake = now() + 20'000'000; return; }
            c.producer_id = in.be<i64>(); c.epoch = in.be<i16>(); return;
        }
        if (!c.on_wire) die("An answer without a request");
        auto & f = c.flights[c.answered++]; const bool is_behind = c.failed;
        if (in.be<i32>() != i32(f.first)) violation("answers are not in the order of the requests");
        bool failed = false; in.be<i32>(); in.skip(in.be<i16>()); std::vector<i32> retry;
        for (i32 n = in.be<i32>(); n; --n)
        {
            i32 p = in.be<i32>(); i16 error = in.be<i16>(); i64 base = in.be<i64>(); in.be<i64>(); if (opt.codec == 4) in.be<i64>();
            if (opt.idempotent && (!error || error == 46))
            {
                *confirmed[p] += opt.batch; stats.produced += opt.batch;
                /// The broker knows that the batch is stored, but not where.
                if (error || base < 0) { ++stats.duplicates; maybe.push_back({p, 0, opt.batch, run_id << 32 | u64(c.id), f.first}); continue; }
            }
            if (error)
            {
                ++stats.errors; ++stats.codes[error]; failed = true;
                if (opt.idempotent) { retry.push_back(p); /* The ones after a failed batch are out of order. */ if (error == 45 && is_behind) continue; if (error != 56 && error != 20 && error != 19 && error != 7 && error != 6) violation("fatal produce error " + std::to_string(error)); continue; }
                if (!opt.faults) violation("produce error " + std::to_string(error));
                maybe.push_back({p, 0, opt.batch, run_id << 32 | u64(c.id), f.first});
                continue;
            }
            acks.push_back({p, base, opt.batch, run_id << 32 | u64(c.id), f.first}); if (!opt.idempotent) stats.produced += opt.batch;
            auto & end = *acked_end[p]; i64 e = base + opt.batch, old = end.load(); while (old < e && !end.compare_exchange_weak(old, e)) {}
        }
        stats.ack.add((now() - f.sent) / 1e3);
        f.parts = std::move(retry); if (failed) { c.wake = now() + 20'000'000; c.failed |= opt.idempotent; }
        if (!c.failed) { c.flights.pop_front(); --c.on_wire; --c.answered; }
        else if (c.answered == c.on_wire) rewind(c);
    }

    void listOffsets(Connection & c)
    {
        Out o = header(2, 1); o.be<i32>(-1); o.be<i32>(1); o.str(opt.topic); o.be<i32>(c.parts.size());
        for (i32 p : c.parts) { o.be<i32>(p); o.be<i64>(-1); }
        send(c, o);
    }
    void startAt(Connection & c, i32 p, i64 offset) { c.cursors.push_back({p, offset, {p, offset, -1, 0, 0, {}}}); }
    void listed(Connection & c, In in)
    {
        in.skip(4); in.be<i32>(); in.skip(in.be<i16>()); std::vector<std::pair<i32, i64>> found;
        for (i32 n = in.be<i32>(); n; --n)
        {
            i32 p = in.be<i32>(); i16 error = in.be<i16>(); in.be<i64>(); i64 offset = in.be<i64>();
            if (error) { ++stats.errors; c.wake = now() + 20'000'000; return; }
            found.emplace_back(p, offset);
        }
        for (auto [p, offset] : found) startAt(c, p, offset);
        c.phase = 1; --consumers_left;
    }
    void fetch(Connection & c)
    {
        Out o = header(1, i16(opt.fetch_version)); o.be<i32>(-1); o.be<i32>(opt.max_wait); o.be<i32>(1); o.be<i32>(opt.fetch_bytes); o.s.push_back(0);
        if (opt.fetch_version >= 7) { o.be<i32>(0); o.be<i32>(-1); }
        o.be<i32>(1); o.str(opt.topic); o.be<i32>(c.cursors.size());
        for (auto & k : c.cursors) { o.be<i32>(k.partition); if (opt.fetch_version >= 9) o.be<i32>(-1); o.be<i64>(k.offset); o.be<i64>(-1); o.be<i32>(opt.fetch_bytes); }
        if (opt.fetch_version >= 7) o.be<i32>(0);
        send(c, o);
    }
    void fetched(Connection & c, In in)
    {
        const i64 t = now(); stats.bytes += in.end - in.p; ++stats.fetches; bool any = false;
        in.skip(8); if (opt.fetch_version >= 7) in.skip(6);
        in.be<i32>(); in.skip(in.be<i16>());
        for (i32 n = in.be<i32>(); n; --n)
        {
            i32 p = in.be<i32>(); i16 error = in.be<i16>(); in.skip(24); in.skip(std::max(0, in.be<i32>()) * 16); i32 size = in.be<i32>();
            auto k = std::find_if(c.cursors.begin(), c.cursors.end(), [&](auto & x) { return x.partition == p; });
            if (error) { ++stats.errors; ++stats.codes[error]; if (!opt.faults || error == 1) violation("fetch error " + std::to_string(error)); c.wake = t + 10'000'000; }
            if (size <= 0) continue;
            any = true; In r{in.p, in.p + size}; in.skip(size); auto & s = k->segment;
            while (r.p < r.end)
            {
                i64 base = r.be<i64>(); i32 length = r.be<i32>(); r.need(length); In b{r.p, r.p + length}; r.skip(length);
                b.skip(5); u32 crc = b.be<u32>(); if (crc32c(b.p, b.end - b.p) != crc) violation("bad CRC");
                const int codec = b.be<i16>() & 7; b.skip(4 + 8 + 8 + 8 + 2 + 4); u64 fresh = 0; i64 sent = 0; i32 count = b.be<i32>();
                static thread_local Str plain; if (codec) { decompress(codec, b.p, b.end - b.p, plain); b = {plain.data(), plain.data() + plain.size()}; }
                for (; count; --count)
                {
                    i64 len = b.varint(); In v{b.p, b.p + len}; b.skip(len); v.skip(1); v.varint(); i64 offset = base + v.varint();
                    i64 key = v.varint(); v.skip(std::max<i64>(0, key)); v.varint(); u64 who = v.be<u64>(), seq = v.be<u64>(); sent = v.be<i64>();
                    if (offset < k->offset) continue; /// A broker may return a whole batch.
                    if (offset <= s.last) violation("offset went back");
                    s.last = offset; ++s.count; ++fresh; k->offset = offset + 1;
                    if (opt.faults || opt.idempotent) s.records.push_back({offset, who, seq}); else s.hash = s.hash * K + recordHash(offset, who, seq);
                }
                stats.consumed += fresh; if (fresh && opt.mode == "tail") stats.e2e.add((t - sent) / 1e3, fresh);
            }
            if (opt.mode == "replay" && k->offset >= acked_end[p]->load()) { segments.push_back(std::move(s)); k->offset = truth[p].offsets[0]; k->segment = {p, k->offset, -1, 0, 0, {}}; }
        }
        if (any) stats.fetch.add((t - c.sent) / 1e3); else ++stats.empty;
    }

    void step(Connection & c)
    {
        if (c.done) return;
        const i64 t = now();
        if (c.on_wire && t - c.flights[c.answered].sent > i64(opt.timeout * 1e9)) { lost(c, "timeout"); return; }
        if (c.busy) { if (t - c.sent > i64((opt.timeout + (c.producer ? 0 : 10)) * 1e9)) lost(c, "timeout"); return; }
        if (c.wake > t) return;
        if (c.fd < 0) { if (!c.producer && stop_consuming) { finish(c); return; } if (c.producer && stop_producing && c.flights.empty()) { c.done = true; --producers_left; return; } if (!open(c)) { nextHost(c); c.wake = t + 20'000'000; return; } }
        if (c.producer)
        {
            if (c.flights.empty() && (stop_producing || (opt.records && c.sequence >= u64(opt.records)))) { c.done = true; --producers_left; return; }
            if (c.failed || c.on_wire == size_t(opt.in_flight) || c.written < c.out.size()) return;
            const bool is_new = c.on_wire == c.flights.size();
            if (is_new && (stop_producing || (opt.records && c.sequence >= u64(opt.records)))) return;
            if (opt.rate > 0 && is_new) { if (c.next > t) { c.wake = c.next; return; } c.next = std::max(c.next + i64(1e9 / opt.rate), t - 1'000'000'000); }
            produce(c); if (c.fd >= 0 && c.producer_id >= 0 == opt.idempotent) c.busy = false;
            if (c.on_wire < size_t(opt.in_flight) && !c.busy) step(c);
            return;
        }
        if (stop_consuming) { finish(c); return; }
        if (c.phase == 0) listOffsets(c); else fetch(c);
    }
    void finish(Connection & c) { for (auto & k : c.cursors) segments.push_back(std::move(k.segment)); c.cursors.clear(); c.done = true; }
    void readable(Connection & c)
    {
        while (true)
        {
            size_t want = 4; if (c.have >= 4) want = 4 + ntohl(*reinterpret_cast<u32 *>(c.in.data()));
            if (c.have >= 4 && c.have == want)
            {
                In in{c.in.data() + 4, c.in.data() + want}; c.have = 0; c.busy = false;
                if (c.producer) produced(c, in); else if (c.phase == 0) listed(c, in); else fetched(c, in);
                return step(c);
            }
            if (c.in.size() < want) c.in.resize(std::max(want, size_t(4096)));
            ssize_t n = recv(c.fd, c.in.data() + c.have, want - c.have, 0);
            if (n < 0 && errno == EAGAIN) return;
            if (n <= 0) return lost(c, "receive");
            c.have += n;
        }
    }
    void run()
    {
        u64 r = 1; pool.resize(1 << 20); for (auto & ch : pool) ch = char(r = mix(r + 1));
        if (opt.text)
        {
            const char * events[] = {"page_view", "add_to_cart", "checkout", "login", "search"}, * places[] = {"DE", "US", "TW", "SE", "BR", "IN"};
            pool.clear();
            while (pool.size() < 1 << 20) { char b[256]; r = mix(r + 1); snprintf(b, 256, R"({"user_id":%llu,"event":"%s","country":"%s","url":"/products/%llu","duration_ms":%llu})", (unsigned long long)(r % 1000000), events[r / 7 % 5], places[r / 11 % 6], (unsigned long long)(r / 13 % 5000), (unsigned long long)(r / 17 % 3000)); pool += b; }
        }
        epoll_event events[256];
        while (true)
        {
            bool all_done = true; for (auto & c : connections) { step(*c); all_done &= c->done; }
            if (all_done) break;
            /// Sweep for timers every millisecond. Everything else is driven by responses.
            i64 until = now() + 1'000'000;
            do { int n = epoll_wait(ep, events, 256, 1); for (int i = 0; i < n; ++i) { auto & c = *static_cast<Connection *>(events[i].data.ptr); if (c.fd < 0) continue; if (events[i].events & EPOLLOUT) flush(c); if (c.fd >= 0 && (events[i].events & (EPOLLIN | EPOLLHUP | EPOLLERR))) readable(c); } } while (now() < until);
        }
    }
};

/// A dashboard query twenty times a second, over a new HTTP connection.
static void dashboard(Histogram & h)
{
    while (!stop_producing)
    {
        i64 t = now(); int fd = socket(AF_INET, SOCK_STREAM, 0); sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(opt.http_port); inet_pton(AF_INET, opt.produce_to[0].c_str(), &a.sin_addr);
        Str q = "SELECT count(), max(timestamp_ms) FROM kafka_log WHERE topic = 'orders' AND partition_id = 0", s = "POST / HTTP/1.0\r\nContent-Length: " + std::to_string(q.size()) + "\r\n\r\n" + q; char b[4096]; Str r;
        if (!connect(fd, reinterpret_cast<sockaddr *>(&a), sizeof(a)) && ::send(fd, s.data(), s.size(), MSG_NOSIGNAL) > 0) { ssize_t n; while ((n = recv(fd, b, sizeof(b), 0)) > 0) r.append(b, n); if (r.find(" 200 ") != Str::npos) h.add((now() - t) / 1e3); else if (!opt.faults) violation("dashboard: " + r.substr(0, 200)); }
        close(fd); usleep(50000);
    }
}

static void verify(const std::vector<Segment> & segments, const std::vector<Ack> & maybe)
{
    std::map<std::pair<i32, u64>, std::set<u64>> unknown; for (auto & m : maybe) unknown[{m.partition, m.producer}].insert(m.first);
    if (opt.mode == "replay" && std::ranges::none_of(segments, [](auto & x) { return x.count > 0; })) violation("replay consumed nothing");
    for (auto & s : segments)
    {
        auto & t = truth[s.partition]; size_t from = t.index(s.begin), to = s.last < 0 ? from : t.index(s.last + 1);
        /// A tail consumer must have drained everything acknowledged.
        if (opt.mode == "tail" && to != t.offsets.size()) violation("partition " + std::to_string(s.partition) + ": consumer from " + std::to_string(s.begin) + " stopped at " + std::to_string(s.last) + ", missing " + std::to_string(t.offsets.size() - to));
        if (!opt.faults && !opt.idempotent) { if (s.count != to - from || s.hash != t.range(from, to)) violation("partition " + std::to_string(s.partition) + ": got " + std::to_string(s.count) + " records, expected " + std::to_string(to - from) + (s.count == to - from ? " (content differs)" : "")); continue; }
        if (opt.idempotent)
        {
            std::map<u64, u64> next;
            for (auto & r : s.records) if (r.seq != next[r.producer]++) { violation("producer " + std::to_string(r.producer & 0xffffffff) + ": record " + std::to_string(r.seq) + " consumed where " + std::to_string(next[r.producer] - 1) + " was due"); next[r.producer] = r.seq + 1; }
            if (s.records.size() != confirmed[s.partition]->load()) violation("partition " + std::to_string(s.partition) + ": consumed " + std::to_string(s.records.size()) + " records, confirmed " + std::to_string(confirmed[s.partition]->load()));
        }
        size_t i = from;
        for (auto & r : s.records)
        {
            if (i < to && r.offset == t.offsets[i]) { if (t.prefix[i + 1] != t.prefix[i] * K + recordHash(r.offset, r.producer, r.seq)) violation("content differs at an acknowledged offset"); ++i; continue; }
            if (i < to && r.offset > t.offsets[i]) { violation("skipped acknowledged offset " + std::to_string(t.offsets[i]) + " in partition " + std::to_string(s.partition)); while (i < to && t.offsets[i] < r.offset) ++i; continue; }
            auto u = unknown.find({s.partition, r.producer}); if (u == unknown.end() || !u->second.contains(r.seq - r.seq % opt.batch)) violation("unexpected record at " + std::to_string(r.offset));
        }
        if (i != to) violation("skipped " + std::to_string(to - i) + " acknowledged records");
    }
}

int main(int argc, char ** argv)
{
    signal(SIGINT, [](int) { interrupted = 1; });
    auto split = [](Str s) { std::vector<Str> v; size_t i; while ((i = s.find(',')) != Str::npos) { v.push_back(s.substr(0, i)); s = s.substr(i + 1); } v.push_back(s); return v; };
    for (int i = 1; i < argc; ++i)
    {
        Str a = argv[i]; if (a == "--faults") { opt.faults = true; continue; } if (a == "--idempotent") { opt.idempotent = true; continue; } if (a == "--hide-ids") { opt.hide_ids = true; continue; } if (a == "--text") { opt.text = true; continue; } if (i + 1 >= argc) die("No value for " + a); Str v = argv[++i];
        if (a == "--produce-to") opt.produce_to = split(v); else if (a == "--consume-from") opt.consume_from = split(v); else if (a == "--topic") opt.topic = v; else if (a == "--log") opt.log = v; else if (a == "--mode") opt.mode = v;
        else if (a == "--producers") opt.producers = stoi(v); else if (a == "--consumers") opt.consumers = stoi(v); else if (a == "--partitions") opt.partitions = stoi(v); else if (a == "--codec") opt.codec = stoi(v); else if (a == "--fetch-version") opt.fetch_version = stoi(v); else if (a == "--in-flight") opt.in_flight = stoi(v); else if (a == "--threads") opt.threads = stoi(v);
        else if (a == "--batch") opt.batch = stoi(v); else if (a == "--value") opt.value = stoi(v); else if (a == "--per-request") opt.per_request = stoi(v); else if (a == "--per-fetch") opt.per_fetch = stoi(v); else if (a == "--max-wait") opt.max_wait = stoi(v);
        else if (a == "--fetch-bytes") opt.fetch_bytes = stoi(v); else if (a == "--http-port") opt.http_port = stoi(v); else if (a == "--seconds") opt.seconds = stod(v); else if (a == "--rate") opt.rate = stod(v); else if (a == "--drain") opt.drain = stod(v); else if (a == "--records") opt.records = stoll(v); else if (a == "--acks") opt.acks = stoi(v); else if (a == "--timeout") opt.timeout = stod(v); else if (a == "--port") opt.port = stoi(v); else die("Unknown option " + a);
    }
    run_id = u64(time(nullptr)) << 8 & 0xffffffff | (getpid() & 255);
    truth.resize(opt.partitions); for (int i = 0; i < opt.partitions; ++i) { acked_end.push_back(std::make_unique<std::atomic<i64>>(0)); confirmed.push_back(std::make_unique<std::atomic<u64>>(0)); }
    auto keep = [](const Ack & a) { truth[a.partition].acks.push_back(a); auto & e = *acked_end[a.partition]; e = std::max(e.load(), a.base + a.count); };
    if (!opt.log.empty()) if (FILE * f = fopen(opt.log.c_str(), "rb")) { Ack a; while (fread(&a, sizeof(a), 1, f) == 1) if (a.partition < opt.partitions) keep(a); fclose(f); }
    for (auto & t : truth) t.build();

    std::vector<Worker> workers(opt.threads); producers_left = opt.producers;
    for (int i = 0; i < opt.producers + opt.consumers; ++i)
    {
        auto c = std::make_unique<Connection>(); c->producer = i < opt.producers; c->id = c->producer ? i : i - opt.producers;
        auto & hosts = c->producer ? opt.produce_to : opt.consume_from; c->host = hosts[c->id % hosts.size()]; c->host_index = c->id;
        int each = c->producer ? opt.per_request : opt.per_fetch; for (int k = 0; k < std::min(each, opt.partitions); ++k) c->parts.push_back((i64(c->id) * each + k) % opt.partitions);
        auto & w = workers[i % opt.threads];
        if (!c->producer && opt.mode == "replay")
        {
            for (i32 p : c->parts) { auto & o = truth[p].offsets; if (o.empty()) die("Nothing to replay"); w.startAt(*c, p, o[mix(c->id + 1) % (o.size() * 3 / 4 + 1)]); }
            c->phase = 1;
        }
        else if (!c->producer) ++consumers_left;
        c->wake = c->producer ? INT64_MAX : 0; c->next = 0;
        w.connections.push_back(std::move(c));
    }
    for (auto & w : workers) for (auto & c : w.connections) if (!w.open(*c) && !opt.faults) die("Cannot connect to " + c->host);
    std::vector<std::thread> threads; for (auto & w : workers) threads.emplace_back([&w] { w.run(); });
    /// Tail consumers must know their start before the first record is produced.
    for (i64 t = now(); consumers_left > 0;) { usleep(500); if (now() - t > 90'000'000'000) die("Consumers did not start"); }
    const i64 begin = now(); for (auto & w : workers) for (auto & c : w.connections) if (c->producer) { c->next = begin + (opt.rate > 0 ? i64(mix(c->id) % u64(1e9 / opt.rate)) : 0); __atomic_store_n(&c->wake, i64(0), __ATOMIC_RELEASE); }
    Histogram sql; std::thread board; if (opt.http_port) board = std::thread([&] { dashboard(sql); });
    if (opt.records) while (producers_left > 0) usleep(1000); else for (const i64 end = begin + i64(opt.seconds * 1e9); !interrupted && now() < end;) usleep(1000);
    stop_producing = true; const double produce_s = (now() - begin) / 1e9;
    for (i64 t = now(); producers_left > 0;) { usleep(200); if (now() - t > i64(opt.drain * 1e9)) die("Producers could not confirm their batches"); }
    if (opt.mode == "tail" && opt.consumers && opt.producers) /// Wait until nobody receives anything new.
    {
        for (i64 t = now(); now() - t < i64(opt.drain * 1e9);)
        {
            usleep(20000); bool drained = true;
            for (auto & w : workers) for (auto & c : w.connections) for (auto & k : c->cursors) drained &= opt.idempotent ? __atomic_load_n(&k.segment.count, __ATOMIC_RELAXED) >= confirmed[k.partition]->load() : __atomic_load_n(&k.offset, __ATOMIC_RELAXED) >= acked_end[k.partition]->load();
            if (drained) break;
        }
    }
    stop_consuming = true; const double consume_s = (now() - begin) / 1e9; for (auto & t : threads) t.join(); if (board.joinable()) board.join();

    Stats s; std::vector<Ack> acks, maybe; std::vector<Segment> segments;
    for (auto & w : workers)
    {
        s.ack.merge(w.stats.ack); s.fetch.merge(w.stats.fetch); s.e2e.merge(w.stats.e2e); s.produced += w.stats.produced; s.consumed += w.stats.consumed; s.bytes += w.stats.bytes; s.fetches += w.stats.fetches; s.empty += w.stats.empty; s.errors += w.stats.errors; s.reconnects += w.stats.reconnects; s.duplicates += w.stats.duplicates; for (auto & [code, n] : w.stats.codes) s.codes[code] += n;
        acks.insert(acks.end(), w.acks.begin(), w.acks.end()); maybe.insert(maybe.end(), w.maybe.begin(), w.maybe.end()); std::move(w.segments.begin(), w.segments.end(), std::back_inserter(segments));
    }
    for (auto & a : acks) keep(a);
    if (!opt.log.empty()) { FILE * f = fopen(opt.log.c_str(), "ab"); fwrite(acks.data(), sizeof(Ack), acks.size(), f); fclose(f); }
    for (auto & t : truth) t.build();
    verify(segments, maybe);
    Str codes; for (auto & [code, n] : s.codes) codes += (codes.empty() ? "\"" : ", \"") + std::to_string(code) + "\": " + std::to_string(n);
    printf("{\"produced_s\": %.0f, \"consumed_s\": %.0f, \"mb_s\": %.0f, \"fetches_s\": %.0f, \"empty_fetches\": %.2f, \"ack_ms\": %s, \"fetch_ms\": %s, \"e2e_ms\": %s, \"sql_ms\": %s, \"produced\": %lu, \"consumed\": %lu, \"errors\": %lu, \"reconnects\": %lu, \"unknown_batches\": %zu, \"duplicates\": %lu, \"error_codes\": {%s}, \"violations\": %lu, \"seconds\": %.2f}\n",
        s.produced / produce_s, s.consumed / consume_s, s.bytes / consume_s / 1e6, s.fetches / consume_s, s.fetches ? double(s.empty) / s.fetches : 0, s.ack.json().c_str(), s.fetch.json().c_str(), s.e2e.json().c_str(), sql.json().c_str(), s.produced, s.consumed, s.errors, s.reconnects, maybe.size(), s.duplicates, codes.c_str(), violations.load(), consume_s);
    return violations ? 1 : 0;
}

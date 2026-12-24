/// A chat system on the Kafka protocol: guilds are topics, and their channels are partitions. Senders post single messages, most of
/// them to a few busy channels. A gateway follows many channels for the users that are connected to it, some of each guild.
///
/// chat ROLE HOST KEY=VALUE...: `send` or `follow`. Prints one line of JSON.
#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <map>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <nmmintrin.h>
#include <sys/socket.h>
#include <unistd.h>

using i16 = int16_t; using i32 = int32_t; using i64 = int64_t; using u32 = uint32_t; using u64 = uint64_t; using u8 = uint8_t;
using Str = std::string;

static i64 now() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1'000'000'000LL + t.tv_nsec; }
[[noreturn]] static void die(const Str & s) { fprintf(stderr, "%s\n", s.c_str()); exit(2); }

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
    template <typename T> T be() { if (end - p < i64(sizeof(T))) die("Truncated"); u64 v = 0; for (size_t i = 0; i < sizeof(T); ++i) v = v << 8 | u8(*p++); return T(v); }
    void skip(i64 n) { if (end - p < n) die("Truncated"); p += n; }
    i64 varint() { u64 v = 0; for (int shift = 0;; shift += 7) { u8 b = u8(*p++); v |= u64(b & 127) << shift; if (b < 128) return i64(v >> 1) ^ -i64(v & 1); } }
};
static u32 crc32c(const char * p, size_t n) { u32 c = ~0U; for (; n; ++p, --n) c = _mm_crc32_u8(c, u8(*p)); return ~c; }

struct Connection
{
    int fd;
    explicit Connection(const Str & host)
    {
        fd = socket(AF_INET, SOCK_STREAM, 0); sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(19092); inet_pton(AF_INET, host.c_str(), &a.sin_addr);
        if (connect(fd, reinterpret_cast<sockaddr *>(&a), sizeof(a))) die("Cannot connect to " + host);
        int on = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
    }
    static Out header(i16 key, i16 version) { Out o; o.be<i32>(0); o.be<i16>(key); o.be<i16>(version); o.be<i32>(1); o.str("orders"); return o; }
    void send(Out & o) const
    {
        o.put<i32>(0, i32(o.s.size() - 4));
        for (size_t done = 0; done < o.s.size();) { ssize_t n = ::send(fd, o.s.data() + done, o.s.size() - done, MSG_NOSIGNAL); if (n <= 0) die("Cannot send"); done += n; }
    }
    void read(char * p, size_t n) const { while (n) { ssize_t k = recv(fd, p, n, 0); if (k <= 0) die("The server closed the connection"); p += k; n -= k; } }
    In receive(Str & b) const { b.resize(4); read(b.data(), 4); i32 n = In{b.data(), b.data() + 4}.be<i32>(); b.resize(n); read(b.data(), n); return {b.data() + 4, b.data() + n}; }
};

struct Options { i64 channels = 100000000, per_guild = 1000, follow = 1000, follow_per_guild = 10, back = 0, warm = 0, connections = 32, in_flight = 20, seed = 1, session = 1, wait = 500; double rate = 1000, seconds = 5, skew = 0.99; } opt;

struct Random { u64 x; u64 next() { x ^= x << 13; x ^= x >> 7; x ^= x << 17; return x; } double real() { return double(next() >> 11) / double(1ULL << 53); } };
/// About a Zipf distribution. The multiplication spreads busy channels over all numbers.
static i64 pick(Random & r) { double u = r.real(), a = 1 - opt.skew; i64 rank = i64(std::pow(u * (std::pow(double(opt.channels), a) - 1) + 1, 1 / a)) - 1; return i64(u64(std::clamp<i64>(rank, 0, opt.channels - 1)) * 38195797 % u64(opt.channels)); }
static Str guild(i64 channel) { return "guild-" + std::to_string(channel / opt.per_guild); }
/// Writes the array of topics. `write` adds a channel.
template <typename F> static void topics(Out & o, const std::vector<i64> & channels, F && write)
{
    const size_t start = o.s.size(); i32 count = 0; o.be<i32>(0);
    for (size_t i = 0; i < channels.size();)
    {
        size_t j = i; while (j < channels.size() && channels[j] / opt.per_guild == channels[i] / opt.per_guild) ++j;
        ++count; o.str(guild(channels[i])); o.be<i32>(i32(j - i)); for (; i < j; ++i) { o.be<i32>(i32(channels[i] % opt.per_guild)); write(channels[i]); }
    }
    o.put<i32>(start, count);
}
static i64 firstChannel(In & in) { const i16 n = in.be<i16>(); const i64 number = atoll(Str(in.p + 6, n - 6).c_str()); in.skip(n); return number * opt.per_guild; }

static Str quantiles(std::vector<float> & v)
{
    if (v.empty()) return "null";
    std::ranges::sort(v); char b[100]; auto at = [&](double q) { return v[size_t(q * double(v.size() - 1))]; };
    snprintf(b, 100, "[%.1f, %.1f, %.1f]", at(0.5), at(0.99), at(1)); return b;
}

static void appendBatch(Out & o, i64 t)
{
    Out record; record.s.push_back(0); record.varint(0); record.varint(0); record.varint(-1); record.varint(100); record.be<i64>(t); record.s.append(92, 'm'); record.varint(0);
    const size_t start = o.s.size(); o.be<i64>(0); o.be<i32>(0); o.be<i32>(0); o.s.push_back(2); const size_t crc = o.s.size(); o.be<i32>(0);
    timespec w; clock_gettime(CLOCK_REALTIME, &w); i64 ms = w.tv_sec * 1000 + w.tv_nsec / 1000000;
    o.be<i16>(0); o.be<i32>(0); o.be<i64>(ms); o.be<i64>(ms); o.be<i64>(-1); o.be<i16>(-1); o.be<i32>(-1); o.be<i32>(1); o.varint(i64(record.s.size())); o.s += record.s;
    o.put<i32>(start + 8, i32(o.s.size() - start - 12)); o.put<u32>(crc, crc32c(o.s.data() + crc + 4, o.s.size() - crc - 4));
}

static void sender(const Str & host)
{
    std::vector<std::thread> threads; std::vector<std::vector<float>> acks(opt.connections); std::atomic<i64> sent = 0, errors = 0;
    const i64 start = now(), end = start + i64(opt.seconds * 1e9);
    for (i64 i = 0; i < opt.connections; ++i)
        threads.emplace_back([&, i]
        {
            Connection c(host); Random r{u64(opt.seed * 1000 + i + 1) * 0x9e3779b97f4a7c15ULL}; Str buffer;
            std::vector<i64> times(opt.in_flight); i64 head = 0, tail = 0; const double interval = 1e9 * double(opt.connections) / opt.rate;
            while (true)
            {
                const i64 due = start + i64(interval * (double(head) + double(i) / double(opt.connections)));
                const bool more = due < end;
                if (!more && head == tail) break;
                /// Receives if it must, or if something is there while it waits for the next message.
                if (head > tail && (!more || head - tail >= opt.in_flight || now() < due))
                {
                    i64 left = more && head - tail < opt.in_flight ? std::max<i64>(1000, due - now()) : i64(1e10);
                    timeval tv{left / 1000000000, left % 1000000000 / 1000}; setsockopt(c.fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)); char x;
                    if (recv(c.fd, &x, 1, MSG_PEEK) >= 0) /// If the server has closed the connection, `receive` reports it.
                    {
                        timeval none{}; setsockopt(c.fd, SOL_SOCKET, SO_RCVTIMEO, &none, sizeof(none));
                        In in = c.receive(buffer); in.be<i32>(); in.skip(in.be<i16>()); in.be<i32>(); in.be<i32>(); if (in.be<i16>()) ++errors;
                        acks[i].push_back(float(double(now() - times[tail++ % opt.in_flight]) / 1e6)); continue;
                    }
                    if (now() < due || head - tail >= opt.in_flight || !more) continue;
                }
                if (i64 left = due - now(); left > 0) { timespec t{left / 1000000000, left % 1000000000}; nanosleep(&t, nullptr); }
                Out o = Connection::header(0, 3); o.be<i16>(-1); o.be<i16>(1); o.be<i32>(10000); const i64 t = now();
                topics(o, {pick(r)}, [&](i64) { const size_t size = o.s.size(); o.be<i32>(0); appendBatch(o, t); o.put<i32>(size, i32(o.s.size() - size - 4)); });
                c.send(o); times[head++ % opt.in_flight] = t; ++sent;
            }
        });
    for (auto & t : threads) t.join();
    std::vector<float> all; for (auto & a : acks) all.insert(all.end(), a.begin(), a.end());
    printf("{\"sent_per_second\": %.0f, \"errors\": %ld, \"ack_ms\": %s}\n", double(sent) / (double(now() - start) / 1e9), long(errors), quantiles(all).c_str());
}

static void follower(const Str & host)
{
    Connection c(host); Str buffer; Random r{u64(opt.seed) * 0x9e3779b97f4a7c15ULL};
    std::unordered_map<i64, i64> position; std::vector<i64> channels;
    /// The guilds of its users, more often the busy ones.
    while (i64(channels.size()) < opt.follow)
        for (i64 busy = pick(r), i = 0; i < opt.follow_per_guild && i64(channels.size()) < opt.follow; ++i)
            if (const i64 id = busy / opt.per_guild * opt.per_guild + (busy + i) % opt.per_guild; position.emplace(id, 0).second) channels.push_back(id);
    std::ranges::sort(channels);
    i64 t = now();
    {
        Out o = Connection::header(2, 1); o.be<i32>(-1); topics(o, channels, [&](i64) { o.be<i64>(-1); });
        c.send(o); In in = c.receive(buffer);
        for (i32 count = in.be<i32>(); count; --count)
        {
            const i64 first = firstChannel(in);
            /// `back`: like a gateway that was away while so many blocks were written.
            for (i32 n = in.be<i32>(); n; --n) { i64 p = first + in.be<i32>(); if (i16 e = in.be<i16>()) die("ListOffsets: error " + std::to_string(e)); in.be<i64>(); position[p] = in.be<i64>() - (opt.back << 20); }
        }
    }
    const double offsets_ms = double(now() - t) / 1e6; double first_ms = 0;
    std::vector<float> latency; std::vector<i64> changed; i64 requests = 0, received = 0, request_bytes = 0, response_bytes = 0; i32 session = 0, epoch = 0; i64 caught_up = 0;
    const i64 begin = now(), end = begin + i64(opt.seconds * 1e9);
    while (now() < end)
    {
        const bool full = !opt.session || !session; const auto & list = full ? channels : changed;
        Out o = Connection::header(1, 10); o.be<i32>(-1); o.be<i32>(i32(opt.wait)); o.be<i32>(1); o.be<i32>(8 << 20); o.s.push_back(0);
        o.be<i32>(opt.session ? session : 0); o.be<i32>(opt.session ? epoch : -1);
        topics(o, list, [&](i64 p) { o.be<i32>(-1); o.be<i64>(position[p]); o.be<i64>(-1); o.be<i32>(1 << 20); });
        o.be<i32>(0); t = now(); request_bytes += i64(o.s.size()); c.send(o); In in = c.receive(buffer); const i64 arrived = now(); response_bytes += i64(buffer.size()); ++requests;
        if (requests == 1) { first_ms = double(arrived - t) / 1e6; request_bytes = response_bytes = 0; }
        in.be<i32>(); if (i16 e = in.be<i16>()) die("Fetch: error " + std::to_string(e)); const i32 id = in.be<i32>(); changed.clear();
        if (opt.session) { if (!id) die("There are no sessions"); session = id; ++epoch; }
        for (i32 count = in.be<i32>(); count; --count)
        {
            const i64 first = firstChannel(in);
            for (i32 n = in.be<i32>(); n; --n)
            {
                i64 p = first + in.be<i32>(); if (i16 e = in.be<i16>()) die("Fetch: error " + std::to_string(e) + " for " + std::to_string(p)); in.skip(24); in.skip(std::max(0, in.be<i32>()) * 16); i32 size = in.be<i32>();
                if (size <= 0) continue;
                In b{in.p, in.p + size}; in.skip(size); i64 & next = position[p]; changed.push_back(p);
                while (b.p < b.end)
                {
                    const i64 base = b.be<i64>(); i32 length = b.be<i32>(); In v{b.p, b.p + length}; b.skip(length); v.skip(45);
                    for (i32 k = v.be<i32>(); k; --k) { v.varint(); v.skip(1); v.varint(); i64 offset = base + v.varint(); v.skip(std::max<i64>(0, v.varint())); i64 len = v.varint(); In m = v; v.skip(len); v.varint();
                        if (offset < next) continue;
                        const i64 created = m.be<i64>(); next = offset + 1; ++received;
                        if (created < begin) caught_up = arrived;
                        if (arrived - begin >= opt.warm * 1'000'000'000) latency.push_back(float(double(arrived - created) / 1e6)); }
                }
            }
        }
    }
    const double requests_later = double(std::max<i64>(1, requests - 1));
    printf("{\"channels\": %zu, \"offsets_ms\": %.0f, \"first_fetch_ms\": %.0f, \"caught_up_ms\": %.0f, \"fetches\": %ld, \"received\": %ld, \"e2e_ms\": %s, \"request_kb\": %.1f, \"response_kb\": %.1f}\n",
        channels.size(), offsets_ms, first_ms, caught_up ? double(caught_up - begin) / 1e6 : 0, long(requests), long(received), quantiles(latency).c_str(), double(request_bytes) / requests_later / 1e3, double(response_bytes) / requests_later / 1e3);
}

int main(int argc, char ** argv)
{
    if (argc < 3) die("chat send|follow HOST KEY=VALUE...");
    std::map<Str, i64 *> integers{{"channels", &opt.channels}, {"per_guild", &opt.per_guild}, {"follow_per_guild", &opt.follow_per_guild}, {"back", &opt.back}, {"warm", &opt.warm}, {"follow", &opt.follow}, {"connections", &opt.connections}, {"in_flight", &opt.in_flight}, {"seed", &opt.seed}, {"session", &opt.session}, {"wait", &opt.wait}};
    std::map<Str, double *> reals{{"rate", &opt.rate}, {"seconds", &opt.seconds}, {"skew", &opt.skew}};
    for (int i = 3; i < argc; ++i)
    {
        Str a = argv[i]; const size_t at = a.find('='); const Str k = a.substr(0, at), v = at == Str::npos ? "" : a.substr(at + 1);
        if (integers.contains(k)) *integers[k] = atoll(v.c_str()); else if (reals.contains(k)) *reals[k] = atof(v.c_str()); else die("Unknown option " + k);
    }
    if (Str(argv[1]) == "send") sender(argv[2]); else follower(argv[2]);
}

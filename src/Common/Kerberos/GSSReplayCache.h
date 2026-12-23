#pragma once

#include <Common/Kerberos/Types.h>

#include <base/types.h>

#include <memory>
#include <string_view>

namespace DB::Kerberos
{

class Config;

/// The replay cache of acceptors (RFC 4120, section 3.2.3) in the on-disk format of MIT krb5 (`file2`, the format of
/// the default replay cache since MIT 1.18), so that MIT processes and we share one file: records written before an
/// upgrade from (or a downgrade to) a build linked with MIT are honoured, and every process of one user on a host with
/// the same default cache sees the authenticators of the others, as MIT processes do.
///
/// The file is a 16 byte seed and hash tables of 1023, 2048, 4096, ... records of 16 bytes: a 12 byte tag and the
/// time of the store (big endian 32 bit seconds). A tag is placed in one of two adjacent slots selected by the SipHash-2-4
/// of the tag, keyed by the seed with its first byte incremented once per table. As in MIT, the file is opened, locked,
/// probed and written for every authenticator; unlike MIT, the record is synced before the authenticator is accepted,
/// and a file whose length is not a seed and whole records is refused. Every failure refuses the authenticator.
/// Thread safe.
class GSSReplayCache
{
public:
    enum class Type : uint8_t
    {
        /// MIT `dfl`: `krb5_<euid>.rcache2` in `KRB5RCACHEDIR`, else `TMPDIR`, else `/var/tmp`, opened without following a
        /// link and required to belong to the effective user.
        Default,
        /// MIT `file2:<path>`.
        File,
    };

    /// MIT `dfl`.
    GSSReplayCache();
    /// MIT `file2:<path>`.
    explicit GSSReplayCache(String path_);

    /// Resolves a name as MIT `k5_rc_resolve` does: `dfl:` (the residual is ignored) or `file2:<path>`. `none` is refused,
    /// because it disables replay detection, and so is any other type. `setting` names the origin in error messages.
    static std::shared_ptr<GSSReplayCache> resolve(std::string_view name, std::string_view setting);

    /// The default replay cache of MIT `k5_rc_default`: `KRB5RCACHENAME`, else `KRB5RCACHETYPE` with an empty residual,
    /// else `[libdefaults] default_rcache_name` with path tokens expanded, else `dfl:`.
    static std::shared_ptr<GSSReplayCache> resolveDefault(const Config & config);

    /// Stores the tag of the authenticator: the last checksum size bytes of its ciphertext (MIT
    /// `k5_rc_tag_from_ciphertext`). Throws `Request is a replay` if the tag is already in the file. Under the lock the
    /// clock is read again (`currentTime`) and an authenticator time further than `clock_skew` from it is refused, so
    /// that a wait for the lock cannot outlast the record of the original. Syncs the record and the directory.
    void record(Int32 encryption_type, std::string_view authenticator_ciphertext, Int64 authenticator_time, UInt32 clock_skew) const;

    /// The file that `record` opens.
    String getPath() const;

    Type getType() const { return type; }

    /// The algorithm of MIT `k5_rcfile2_store` on an open file: `tag` is padded with zeros or truncated to 12 bytes,
    /// a slot whose record is older than `reuse_after` seconds before `now` may be overwritten. Takes the `fcntl` lock;
    /// without open file description locks the caller holds `InProcessFileLock` until it closes `fd`.
    /// Throws `Request is a replay` if the tag is there. Syncs the record, not the directory. Public for the tests and
    /// the fuzzer.
    static void store(int fd, const String & path, std::string_view tag, UInt32 now, UInt32 reuse_after);

    /// The SipHash-2-4 of MIT `k5_siphash24` with a 16 byte key. Public for the tests.
    static UInt64 sipHash(std::string_view data, const UInt8 * seed);

private:
    /// `store` with the `fcntl` lock already held.
    static void storeLocked(int fd, const String & path, std::string_view tag, UInt32 now, UInt32 reuse_after);

    Type type;
    /// The path of a `file2` cache, empty for `dfl`.
    String path;
};

}

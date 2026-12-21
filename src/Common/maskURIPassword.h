#pragma once

#include <Core/Types.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace DB
{

/** Hides the secrets of an Azure connection string as the Azure SDK reads it (`Azure::Storage::_internal::ParseConnectionString`,
  * `contrib/azure/sdk/storage/azure-storage-common/src/storage_credential.cpp`): a key runs to '=' and its value to ';', keys
  * match exactly, and the last copy of a repeated key wins. Splitting at every ';' first can only hide more than the SDK reads.
  *   - secret keys:   `AccountName=a;AccountKey=K;SharedAccessSignature=S` -> `AccountName=a;AccountKey=[HIDDEN];SharedAccessSignature=[HIDDEN]`
  *   - repeated keys: `AccountKey=K1;AccountKey=K2` -> `AccountKey=[HIDDEN];AccountKey=[HIDDEN]`
  *   - an endpoint is a url, so a query in it is a SAS: `BlobEndpoint=https://h/?sig=S` or `BlobEndpoint=https://u@h/` -> `BlobEndpoint=[HIDDEN]`
  *   - the whole string is hidden when a '?', '#' or '@' is still shown, or when it has one and holds a url outside the pair
  *     values (':' or '/' in a key or in a part without '='; no key has them): `https://h/?sig=S` or `https://u:p=s@h/` -> `[HIDDEN]`
  * Returns whether anything was hidden.
  */
bool maskAzureConnectionStringSecrets(String & str);

/// Where RFC 3986, section 3.2, ends the authority of a URI. `Poco::URI` ends it there too.
inline constexpr std::string_view URI_AUTHORITY_TERMINATORS = "/?#";

/// Replace the password `findURIPasswordRange` finds with `[HIDDEN]`. Returns whether anything was masked.
bool maskURIPassword(String & uri, std::string_view authority_terminators = "/");

/// Hides the secret option values and the URI password of a MongoDB connection string or option list; returns whether any was hidden.
/// As the driver reads them, an option name is case-insensitive and not percent-decoded, and a value runs to the next '&'.
bool maskMongoDBConnectionString(String & str);

/** The offset just past the `://` of a value that starts with an RFC 3986 scheme, `npos` otherwise.
  */
size_t findURIAuthority(std::string_view uri);

/** Mask the userinfo part of a URL: `scheme://anything@rest` becomes `scheme://[HIDDEN]@rest`.
  * Returns whether anything was masked.
  *
  * This used to be the regular expression `^([a-zA-Z][a-zA-Z0-9+.-]*://)[^/?#]+@` rewritten to
  * `\1[HIDDEN]@`. Only a match at the start of the string counts, and the userinfo is taken
  * greedily up to the last '@' before the path, so a password that itself contains an at-sign is
  * masked whole. `src/Common/tests/gtest_mask_uri_password.cpp` checks this against re2.
  */
bool maskURIUserinfo(String & url);

/// Mask the values of the query parameters that carry credentials in a presigned URL, so that
/// `...?X-Amz-Signature=abc&foo=1` becomes `...?X-Amz-Signature=[HIDDEN]&foo=1`, and of the
/// `connection_string` parameter of an ODBC/JDBC bridge request. Every occurrence is masked.
/// Returns whether anything was masked.
///
/// Apart from `connection_string`, this used to be the regular expression
/// `([?&](?:AWSAccessKeyId|Signature|Expires|GoogleAccessId|sig|(?i:X-Amz-|X-Goog-)[^=?&]*)=)[^&#]*`
/// rewritten to `\1[HIDDEN]` globally; `src/Common/tests/gtest_mask_uri_password.cpp` checks this against re2.
/// A name is also matched percent-decoded, as the storage endpoint reads it: `?%73ig=` is `?sig=`.
/// `sig` is the signature of an Azure SAS.
bool maskPresignedURLParameters(String & url);

/// The credential masking of a URL, the same wherever the URL is shown: in `SHOW CREATE`, system tables,
/// logs and exception messages. Returns whether anything was masked. Masks:
///   - the userinfo (RFC 3986, section 3.2.1);
///   - the parameters of presigned or signed URLs (`maskPresignedURLParameters`);
///   - the parameters with a common credential name such as `token`, `access_token` or `api_key`
///     (`maskSensitiveQueryParametersInURI`).
/// Anything else, like a credential in a custom parameter name, in the path or in a URL that is not RFC 3986
/// valid, is not masked.
///
/// The argument must be one whole URL, not a URL embedded in a longer string: a parameter value ends at
/// `&`, at `#` or at the end of the text. For free text use `maskSecretsInText`.
bool maskURICredentials(String & url);

/// Hides credentials in free text, like an exception message or a log line, wherever the text came from:
///   - every URL in it with `maskURICredentials`. A URL starts at its scheme and ends at whitespace, a control
///     character, `"`, `` ` ``, `<`, `>` or `\`, or at `'` when it is quoted with `'`, without a trailing `)`, `,`, `;`,
///     `.`, `:` or `'`. The escapes `\'` and `\\` do not end it. A URL inside it, like a failover option, is masked too;
///   - the values of Azure `AccountKey=` and `SharedAccessSignature=`, up to `;` or the same terminators;
///   - the values the query of the current thread hides in its text (`CurrentThread::attachQuerySecrets`), where they
///     are not part of a longer word. A URL or an Azure key with its value that overlaps such a value is hidden together
///     with it.
/// Returns the masked text, or nothing when there was nothing to mask. Costs a few substring searches otherwise.
std::optional<String> maskSecretsInText(std::string_view text);
bool maskSecretsInText(String & text);

/// Hides explicit values in free text, including parts of longer words, without modifying the query's secrets.
/// Overlapping matches are covered together. A match that starts before the limit is masked before truncation.
std::optional<String> maskSecretValuesInText(
    std::string_view text, std::span<const std::string_view> secrets, size_t limit = std::string_view::npos);

/// `maskSecretsInText` without the values of the query: for a text that the formatter already masks, like the logged
/// query or the output of `EXPLAIN`, where the same value can be shown elsewhere, like as a table name.
std::optional<String> maskCredentialsInText(std::string_view text);
bool maskCredentialsInText(String & text);

/// The values the query of a thread hides in its messages (`CurrentThread::attachQuerySecrets`), found in one pass over
/// a message: there can be one for every function call of a long query.
class QuerySecrets
{
public:
    explicit QuerySecrets(Strings values_);
    ~QuerySecrets();

    [[nodiscard]] const Strings & getValues() const { return values; }

    /// Adds ranges of `text` that cover every place where a value is, not as part of a longer word. Does not allocate but
    /// in `ranges`.
    void find(std::string_view text, std::vector<std::pair<size_t, size_t>> & ranges) const;

private:
    /// Looking for the values one by one takes the size of the message times their total size.
    static constexpr size_t MAX_TOTAL_SIZE_TO_FIND_ONE_BY_ONE = 256;

    /// Sorted, without duplicates.
    Strings values;
    /// The Aho-Corasick automaton of `values`, when they are larger than `MAX_TOTAL_SIZE_TO_FIND_ONE_BY_ONE`.
    struct Automaton;
    std::unique_ptr<const Automaton> automaton;
};

/// The values that `masked` hides with `[HIDDEN]` in `unmasked`, two formats of the same query that differ only there.
/// Stops at the first other difference. Values shorter than 8 bytes are left out.
Strings collectHiddenValues(std::string_view unmasked, std::string_view masked);

}

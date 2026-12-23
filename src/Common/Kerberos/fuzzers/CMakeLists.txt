# The Kerberos code is in `clickhouse_common_io`, so the fuzzers link only with it.
foreach (name asn1 messages keytab credential_cache config gss_acceptor gss_message spnego kdc_reply replay_cache)
    clickhouse_add_executable (kerberos_${name}_fuzzer kerberos_${name}_fuzzer.cpp)
    target_link_libraries (kerberos_${name}_fuzzer PRIVATE clickhouse_common_io)
endforeach ()

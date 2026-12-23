# Development only, removed before the branch is finished.
# One small gtest binary per group of modules, so that agents working in parallel do not break each other's builds.
# A group owns the files that match its patterns: `src/Common/Kerberos/<Prefix>*.cpp` and `tests/gtest_kerberos_<prefix>*.cpp`.
set (KERBEROS_DIR "${ClickHouse_SOURCE_DIR}/src/Common/Kerberos")

function (kerberos_dev_target name)
    cmake_parse_arguments (ARG "" "" "MODULES;TESTS" ${ARGN})
    set (patterns)
    foreach (module ${ARG_MODULES})
        list (APPEND patterns "${KERBEROS_DIR}/${module}*.cpp")
    endforeach ()
    foreach (test ${ARG_TESTS})
        list (APPEND patterns "${KERBEROS_DIR}/tests/gtest_kerberos_${test}*.cpp")
    endforeach ()
    file (GLOB sources CONFIGURE_DEPENDS ${patterns})
    clickhouse_add_executable (kerberos_dev_${name} ${sources})
    target_compile_options (kerberos_dev_${name} PRIVATE $<TARGET_PROPERTY:unit_tests_dbms,COMPILE_OPTIONS>)
    target_link_libraries (kerberos_dev_${name} PRIVATE clickhouse_common_io ch_contrib::gtest ch_contrib::gmock_all OpenSSL::Crypto)
    # The linker never takes wasmtime objects for these binaries.
    set_target_properties (kerberos_dev_${name} PROPERTIES EXCLUDE_FROM_ALL TRUE CLICKHOUSE_WITHOUT_WASMTIME TRUE)
endfunction ()

# Wave 1
kerberos_dev_target (types    MODULES Types TESTS types)
kerberos_dev_target (messages MODULES Types ASN1 Messages TESTS types asn1 messages)
kerberos_dev_target (crypto   MODULES Types Crypto TESTS crypto)
kerberos_dev_target (files    MODULES Types Keytab CredentialCache TESTS keytab credential_cache)
kerberos_dev_target (config   MODULES Types Config TESTS config)
# Wave 2
kerberos_dev_target (kdc      MODULES Types ASN1 Messages Crypto Keytab CredentialCache Config KDC TESTS kdc)
kerberos_dev_target (gss      MODULES Types ASN1 Messages Crypto Keytab CredentialCache GSS TESTS gss)
kerberos_dev_target (spnego   MODULES Types ASN1 SPNEGO TESTS spnego)
# Everything together
kerberos_dev_target (all      MODULES Types ASN1 Messages Crypto Keytab CredentialCache Config KDC GSS SPNEGO
                              TESTS types asn1 messages crypto keytab credential_cache config kdc gss spnego)

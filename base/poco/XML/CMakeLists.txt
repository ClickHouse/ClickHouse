# Poco::XML
#
# The XML parser itself is not here: it is `clickhouse_xml` from `src/Common/XML`.

file (GLOB SRCS src/*.cpp)
add_library (_poco_xml ${SRCS})
add_library (Poco::XML ALIAS _poco_xml)

# TODO: remove these warning exclusions
target_compile_options (_poco_xml
    PRIVATE
        -Wno-c99-extensions
        -Wno-cast-qual
        -Wno-covered-switch-default
        -Wno-deprecated-dynamic-exception-spec
        -Wno-disabled-macro-expansion
        -Wno-implicit-fallthrough
        -Wno-missing-noreturn
        -Wno-old-style-cast
        -Wno-reserved-identifier
        -Wno-shadow
        -Wno-shorten-64-to-32
        -Wno-suggest-destructor-override
        -Wno-suggest-override
        -Wno-tautological-type-limit-compare
        -Wno-tautological-unsigned-zero-compare
        -Wno-unreachable-code
        -Wno-unreachable-code-break
        -Wno-unreachable-code-fallthrough
        -Wno-unreachable-code-return
        -Wno-unused-macros
        -Wno-unused-parameter
        -Wno-zero-as-null-pointer-constant
)
target_include_directories (_poco_xml SYSTEM PUBLIC "include")
target_link_libraries (_poco_xml PUBLIC Poco::Foundation PRIVATE clickhouse_xml)

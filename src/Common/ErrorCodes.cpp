#include <algorithm>
#include <array>
#include <chrono>
#include <iterator>
#include <map>
#include <optional>
#include <ranges>
#include <utility>
#if !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
#include <Common/CurrentThread.h>
#endif
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>

/** Previously, these constants were located in one enum.
  * But in this case there is a problem: when you add a new constant, you need to recompile
  * all translation units that use at least one constant (almost the whole project).
  * Therefore it is made so that definitions of constants are located here, in one file,
  * and their declaration are in different files, at the place of use.
  *
  * Later it was converted to the lookup table, to provide:
  * - errorCodeToName()
  * - system.errors table
  *
  * The list below is flat: every error code is written out explicitly, and the codes are not required to be
  * contiguous - the registry keeps a counter only for the codes that are actually declared. The gaps are an
  * artifact of the history of the list, they are NOT a feature to build upon: do not introduce "blocks" of
  * error codes reserved per component (`FOO_BASE + 1`, `FOO_BASE + 2`, ...). Such a design makes errors that
  * belong to several components duplicated under different names, and makes one block overflow into another.
  * A new error code should simply take the next free value.
  */

#define APPLY_FOR_BUILTIN_ERROR_CODES(M) \
    M(0, OK) \
    M(1, UNSUPPORTED_METHOD) \
    M(2, UNSUPPORTED_PARAMETER) \
    M(3, UNEXPECTED_END_OF_FILE) \
    M(4, EXPECTED_END_OF_FILE) \
    M(6, CANNOT_PARSE_TEXT) \
    M(7, INCORRECT_NUMBER_OF_COLUMNS) \
    M(8, THERE_IS_NO_COLUMN) \
    M(9, SIZES_OF_COLUMNS_DOESNT_MATCH) \
    M(10, NOT_FOUND_COLUMN_IN_BLOCK) \
    M(11, POSITION_OUT_OF_BOUND) \
    M(12, PARAMETER_OUT_OF_BOUND) \
    M(13, SIZES_OF_COLUMNS_IN_TUPLE_DOESNT_MATCH) \
    M(15, DUPLICATE_COLUMN) \
    M(16, NO_SUCH_COLUMN_IN_TABLE) \
    M(19, SIZE_OF_FIXED_STRING_DOESNT_MATCH) \
    M(20, NUMBER_OF_COLUMNS_DOESNT_MATCH) \
    M(23, CANNOT_READ_FROM_ISTREAM) \
    M(24, CANNOT_WRITE_TO_OSTREAM) \
    M(25, CANNOT_PARSE_ESCAPE_SEQUENCE) \
    M(26, CANNOT_PARSE_QUOTED_STRING) \
    M(27, CANNOT_PARSE_INPUT_ASSERTION_FAILED) \
    M(28, CANNOT_PRINT_FLOAT_OR_DOUBLE_NUMBER) \
    M(32, ATTEMPT_TO_READ_AFTER_EOF) \
    M(33, CANNOT_READ_ALL_DATA) \
    M(34, TOO_MANY_ARGUMENTS_FOR_FUNCTION) \
    M(35, TOO_FEW_ARGUMENTS_FOR_FUNCTION) \
    M(36, BAD_ARGUMENTS) \
    M(37, UNKNOWN_ELEMENT_IN_AST) \
    M(38, CANNOT_PARSE_DATE) \
    M(39, TOO_LARGE_SIZE_COMPRESSED) \
    M(40, CHECKSUM_DOESNT_MATCH) \
    M(41, CANNOT_PARSE_DATETIME) \
    M(42, NUMBER_OF_ARGUMENTS_DOESNT_MATCH) \
    M(43, ILLEGAL_TYPE_OF_ARGUMENT) \
    M(44, ILLEGAL_COLUMN) \
    M(46, UNKNOWN_FUNCTION) \
    M(47, UNKNOWN_IDENTIFIER) \
    M(48, NOT_IMPLEMENTED) \
    M(49, LOGICAL_ERROR) \
    M(50, UNKNOWN_TYPE) \
    M(51, EMPTY_LIST_OF_COLUMNS_QUERIED) \
    M(52, COLUMN_QUERIED_MORE_THAN_ONCE) \
    M(53, TYPE_MISMATCH) \
    M(55, STORAGE_REQUIRES_PARAMETER) \
    M(56, UNKNOWN_STORAGE) \
    M(57, TABLE_ALREADY_EXISTS) \
    M(58, TABLE_METADATA_ALREADY_EXISTS) \
    M(59, ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER) \
    M(60, UNKNOWN_TABLE) \
    M(62, SYNTAX_ERROR) \
    M(63, UNKNOWN_AGGREGATE_FUNCTION) \
    M(68, CANNOT_GET_SIZE_OF_FIELD) \
    M(69, ARGUMENT_OUT_OF_BOUND) \
    M(70, CANNOT_CONVERT_TYPE) \
    M(71, CANNOT_WRITE_AFTER_END_OF_BUFFER) \
    M(72, CANNOT_PARSE_NUMBER) \
    M(73, UNKNOWN_FORMAT) \
    M(74, CANNOT_READ_FROM_FILE_DESCRIPTOR) \
    M(75, CANNOT_WRITE_TO_FILE_DESCRIPTOR) \
    M(76, CANNOT_OPEN_FILE) \
    M(77, CANNOT_CLOSE_FILE) \
    M(78, UNKNOWN_TYPE_OF_QUERY) \
    M(79, INCORRECT_FILE_NAME) \
    M(80, INCORRECT_QUERY) \
    M(81, UNKNOWN_DATABASE) \
    M(82, DATABASE_ALREADY_EXISTS) \
    M(83, DIRECTORY_DOESNT_EXIST) \
    M(84, DIRECTORY_ALREADY_EXISTS) \
    M(85, FORMAT_IS_NOT_SUITABLE_FOR_INPUT) \
    M(86, RECEIVED_ERROR_FROM_REMOTE_IO_SERVER) \
    M(87, CANNOT_SEEK_THROUGH_FILE) \
    M(88, CANNOT_TRUNCATE_FILE) \
    M(89, UNKNOWN_COMPRESSION_METHOD) \
    M(90, EMPTY_LIST_OF_COLUMNS_PASSED) \
    M(91, SIZES_OF_MARKS_FILES_ARE_INCONSISTENT) \
    M(92, EMPTY_DATA_PASSED) \
    M(93, UNKNOWN_AGGREGATED_DATA_VARIANT) \
    M(94, CANNOT_MERGE_DIFFERENT_AGGREGATED_DATA_VARIANTS) \
    M(95, CANNOT_READ_FROM_SOCKET) \
    M(96, CANNOT_WRITE_TO_SOCKET) \
    M(99, UNKNOWN_PACKET_FROM_CLIENT) \
    M(100, UNKNOWN_PACKET_FROM_SERVER) \
    M(101, UNEXPECTED_PACKET_FROM_CLIENT) \
    M(102, UNEXPECTED_PACKET_FROM_SERVER) \
    M(104, TOO_SMALL_BUFFER_SIZE) \
    M(107, FILE_DOESNT_EXIST) \
    M(108, NO_DATA_TO_INSERT) \
    M(109, CANNOT_BLOCK_SIGNAL) \
    M(110, CANNOT_UNBLOCK_SIGNAL) \
    M(111, CANNOT_MANIPULATE_SIGSET) \
    M(112, CANNOT_WAIT_FOR_SIGNAL) \
    M(113, THERE_IS_NO_SESSION) \
    M(114, CANNOT_CLOCK_GETTIME) \
    M(115, UNKNOWN_SETTING) \
    M(116, THERE_IS_NO_DEFAULT_VALUE) \
    M(117, INCORRECT_DATA) \
    M(119, ENGINE_REQUIRED) \
    M(120, CANNOT_INSERT_VALUE_OF_DIFFERENT_SIZE_INTO_TUPLE) \
    M(121, UNSUPPORTED_JOIN_KEYS) \
    M(122, INCOMPATIBLE_COLUMNS) \
    M(123, UNKNOWN_TYPE_OF_AST_NODE) \
    M(124, INCORRECT_ELEMENT_OF_SET) \
    M(125, INCORRECT_RESULT_OF_SCALAR_SUBQUERY) \
    M(127, ILLEGAL_INDEX) \
    M(128, TOO_LARGE_ARRAY_SIZE) \
    M(129, FUNCTION_IS_SPECIAL) \
    M(130, CANNOT_READ_ARRAY_FROM_TEXT) \
    M(131, TOO_LARGE_STRING_SIZE) \
    M(133, AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS) \
    M(134, PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS) \
    M(135, ZERO_ARRAY_OR_TUPLE_INDEX) \
    M(137, UNKNOWN_ELEMENT_IN_CONFIG) \
    M(138, EXCESSIVE_ELEMENT_IN_CONFIG) \
    M(139, NO_ELEMENTS_IN_CONFIG) \
    M(141, SAMPLING_NOT_SUPPORTED) \
    M(142, NOT_FOUND_NODE) \
    M(145, UNKNOWN_OVERFLOW_MODE) \
    M(152, UNKNOWN_DIRECTION_OF_SORTING) \
    M(153, ILLEGAL_DIVISION) \
    M(156, DICTIONARIES_WAS_NOT_LOADED) \
    M(158, TOO_MANY_ROWS) \
    M(159, TIMEOUT_EXCEEDED) \
    M(160, TOO_SLOW) \
    M(161, TOO_MANY_COLUMNS) \
    M(162, TOO_DEEP_SUBQUERIES) \
    M(164, READONLY) \
    M(165, TOO_MANY_TEMPORARY_COLUMNS) \
    M(166, TOO_MANY_TEMPORARY_NON_CONST_COLUMNS) \
    M(167, TOO_DEEP_AST) \
    M(168, TOO_BIG_AST) \
    M(169, BAD_TYPE_OF_FIELD) \
    M(170, BAD_GET) \
    M(172, CANNOT_CREATE_DIRECTORY) \
    M(173, CANNOT_ALLOCATE_MEMORY) \
    M(174, CYCLIC_ALIASES) \
    M(179, MULTIPLE_EXPRESSIONS_FOR_ALIAS) \
    M(180, THERE_IS_NO_PROFILE) \
    M(181, ILLEGAL_FINAL) \
    M(182, ILLEGAL_PREWHERE) \
    M(183, UNEXPECTED_EXPRESSION) \
    M(184, ILLEGAL_AGGREGATION) \
    M(186, UNSUPPORTED_COLLATION_LOCALE) \
    M(187, COLLATION_COMPARISON_FAILED) \
    M(190, SIZES_OF_ARRAYS_DONT_MATCH) \
    M(191, SET_SIZE_LIMIT_EXCEEDED) \
    M(192, UNKNOWN_USER) \
    M(193, WRONG_PASSWORD) \
    M(194, REQUIRED_PASSWORD) \
    M(195, IP_ADDRESS_NOT_ALLOWED) \
    M(196, UNKNOWN_ADDRESS_PATTERN_TYPE) \
    M(198, DNS_ERROR) \
    M(199, UNKNOWN_QUOTA) \
    M(201, QUOTA_EXCEEDED) \
    M(202, TOO_MANY_SIMULTANEOUS_QUERIES) \
    M(203, NO_FREE_CONNECTION) \
    M(204, CANNOT_FSYNC) \
    M(206, ALIAS_REQUIRED) \
    M(207, AMBIGUOUS_IDENTIFIER) \
    M(208, EMPTY_NESTED_TABLE) \
    M(209, SOCKET_TIMEOUT) \
    M(210, NETWORK_ERROR) \
    M(211, EMPTY_QUERY) \
    M(212, UNKNOWN_LOAD_BALANCING) \
    M(213, UNKNOWN_TOTALS_MODE) \
    M(214, CANNOT_STATVFS) \
    M(215, NOT_AN_AGGREGATE) \
    M(216, QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING) \
    M(217, CLIENT_HAS_CONNECTED_TO_WRONG_PORT) \
    M(218, TABLE_IS_DROPPED) \
    M(219, DATABASE_NOT_EMPTY) \
    M(220, DUPLICATE_INTERSERVER_IO_ENDPOINT) \
    M(221, NO_SUCH_INTERSERVER_IO_ENDPOINT) \
    M(223, UNEXPECTED_AST_STRUCTURE) \
    M(224, REPLICA_IS_ALREADY_ACTIVE) \
    M(225, NO_ZOOKEEPER) \
    M(226, NO_FILE_IN_DATA_PART) \
    M(227, UNEXPECTED_FILE_IN_DATA_PART) \
    M(228, BAD_SIZE_OF_FILE_IN_DATA_PART) \
    M(229, QUERY_IS_TOO_LARGE) \
    M(230, NOT_FOUND_EXPECTED_DATA_PART) \
    M(231, TOO_MANY_UNEXPECTED_DATA_PARTS) \
    M(232, NO_SUCH_DATA_PART) \
    M(233, BAD_DATA_PART_NAME) \
    M(234, NO_REPLICA_HAS_PART) \
    M(235, DUPLICATE_DATA_PART) \
    M(236, ABORTED) \
    M(237, NO_REPLICA_NAME_GIVEN) \
    M(238, FORMAT_VERSION_TOO_OLD) \
    M(239, CANNOT_MUNMAP) \
    M(240, CANNOT_MREMAP) \
    M(241, MEMORY_LIMIT_EXCEEDED) \
    M(242, TABLE_IS_READ_ONLY) \
    M(243, NOT_ENOUGH_SPACE) \
    M(244, UNEXPECTED_ZOOKEEPER_ERROR) \
    M(246, CORRUPTED_DATA) \
    M(248, INVALID_PARTITION_VALUE) \
    M(251, NO_SUCH_REPLICA) \
    M(252, TOO_MANY_PARTS) \
    M(253, REPLICA_ALREADY_EXISTS) \
    M(254, NO_ACTIVE_REPLICAS) \
    M(255, TOO_MANY_RETRIES_TO_FETCH_PARTS) \
    M(256, PARTITION_ALREADY_EXISTS) \
    M(257, PARTITION_DOESNT_EXIST) \
    M(258, UNION_ALL_RESULT_STRUCTURES_MISMATCH) \
    M(260, CLIENT_OUTPUT_FORMAT_SPECIFIED) \
    M(261, UNKNOWN_BLOCK_INFO_FIELD) \
    M(262, BAD_COLLATION) \
    M(263, CANNOT_COMPILE_CODE) \
    M(264, INCOMPATIBLE_TYPE_OF_JOIN) \
    M(265, NO_AVAILABLE_REPLICA) \
    M(266, MISMATCH_REPLICAS_DATA_SOURCES) \
    M(269, INFINITE_LOOP) \
    M(270, CANNOT_COMPRESS) \
    M(271, CANNOT_DECOMPRESS) \
    M(272, CANNOT_IO_SUBMIT) \
    M(273, CANNOT_IO_GETEVENTS) \
    M(274, AIO_READ_ERROR) \
    M(275, AIO_WRITE_ERROR) \
    M(277, INDEX_NOT_USED) \
    M(279, ALL_CONNECTION_TRIES_FAILED) \
    M(280, NO_AVAILABLE_DATA) \
    M(281, DICTIONARY_IS_EMPTY) \
    M(282, INCORRECT_INDEX) \
    M(283, UNKNOWN_DISTRIBUTED_PRODUCT_MODE) \
    M(284, WRONG_GLOBAL_SUBQUERY) \
    M(285, TOO_FEW_LIVE_REPLICAS) \
    M(286, UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE) \
    M(287, UNKNOWN_FORMAT_VERSION) \
    M(288, DISTRIBUTED_IN_JOIN_SUBQUERY_DENIED) \
    M(289, REPLICA_IS_NOT_IN_QUORUM) \
    M(290, LIMIT_EXCEEDED) \
    M(291, DATABASE_ACCESS_DENIED) \
    M(293, MONGODB_CANNOT_AUTHENTICATE) \
    M(294, CANNOT_WRITE_TO_FILE) \
    M(295, RECEIVED_EMPTY_DATA) \
    M(297, SHARD_HAS_NO_CONNECTIONS) \
    M(298, CANNOT_PIPE) \
    M(299, CANNOT_FORK) \
    M(300, CANNOT_DLSYM) \
    M(301, CANNOT_CREATE_CHILD_PROCESS) \
    M(302, CHILD_WAS_NOT_EXITED_NORMALLY) \
    M(303, CANNOT_SELECT) \
    M(304, CANNOT_WAITPID) \
    M(305, TABLE_WAS_NOT_DROPPED) \
    M(306, TOO_DEEP_RECURSION) \
    M(307, TOO_MANY_BYTES) \
    M(308, UNEXPECTED_NODE_IN_ZOOKEEPER) \
    M(309, FUNCTION_CANNOT_HAVE_PARAMETERS) \
    M(318, INVALID_CONFIG_PARAMETER) \
    M(319, UNKNOWN_STATUS_OF_INSERT) \
    M(321, VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE) \
    M(336, UNKNOWN_DATABASE_ENGINE) \
    M(341, UNFINISHED) \
    M(342, METADATA_MISMATCH) \
    M(344, SUPPORT_IS_DISABLED) \
    M(345, TABLE_DIFFERS_TOO_MUCH) \
    M(346, CANNOT_CONVERT_CHARSET) \
    M(347, CANNOT_LOAD_CONFIG) \
    M(349, CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN) \
    M(352, AMBIGUOUS_COLUMN_NAME) \
    M(353, INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE) \
    M(354, ZLIB_INFLATE_FAILED) \
    M(355, ZLIB_DEFLATE_FAILED) \
    M(358, INTO_OUTFILE_NOT_ALLOWED) \
    M(359, TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT) \
    M(360, CANNOT_CREATE_CHARSET_CONVERTER) \
    M(361, SEEK_POSITION_OUT_OF_BOUND) \
    M(362, CURRENT_WRITE_BUFFER_IS_EXHAUSTED) \
    M(363, CANNOT_CREATE_IO_BUFFER) \
    M(364, RECEIVED_ERROR_TOO_MANY_REQUESTS) \
    M(366, SIZES_OF_NESTED_COLUMNS_ARE_INCONSISTENT) \
    M(369, ALL_REPLICAS_ARE_STALE) \
    M(370, DATA_TYPE_CANNOT_BE_USED_IN_TABLES) \
    M(371, INCONSISTENT_CLUSTER_DEFINITION) \
    M(372, SESSION_NOT_FOUND) \
    M(373, SESSION_IS_LOCKED) \
    M(374, INVALID_SESSION_TIMEOUT) \
    M(375, CANNOT_DLOPEN) \
    M(376, CANNOT_PARSE_UUID) \
    M(377, ILLEGAL_SYNTAX_FOR_DATA_TYPE) \
    M(378, DATA_TYPE_CANNOT_HAVE_ARGUMENTS) \
    M(380, CANNOT_KILL) \
    M(381, HTTP_LENGTH_REQUIRED) \
    M(382, CANNOT_LOAD_CATBOOST_MODEL) \
    M(383, CANNOT_APPLY_CATBOOST_MODEL) \
    M(384, PART_IS_TEMPORARILY_LOCKED) \
    M(385, MULTIPLE_STREAMS_REQUIRED) \
    M(386, NO_COMMON_TYPE) \
    M(387, DICTIONARY_ALREADY_EXISTS) \
    M(388, CANNOT_ASSIGN_OPTIMIZE) \
    M(389, INSERT_WAS_DEDUPLICATED) \
    M(390, CANNOT_GET_CREATE_TABLE_QUERY) \
    M(391, EXTERNAL_LIBRARY_ERROR) \
    M(392, QUERY_IS_PROHIBITED) \
    M(393, THERE_IS_NO_QUERY) \
    M(394, QUERY_WAS_CANCELLED) \
    M(395, FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) \
    M(396, TOO_MANY_ROWS_OR_BYTES) \
    M(397, QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW) \
    M(398, UNKNOWN_MUTATION_COMMAND) \
    M(399, FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT) \
    M(400, CANNOT_STAT) \
    M(401, FEATURE_IS_NOT_ENABLED_AT_BUILD_TIME) \
    M(402, CANNOT_IOSETUP) \
    M(403, INVALID_JOIN_ON_EXPRESSION) \
    M(404, BAD_ODBC_CONNECTION_STRING) \
    M(406, TOP_AND_LIMIT_TOGETHER) \
    M(407, DECIMAL_OVERFLOW) \
    M(408, BAD_REQUEST_PARAMETER) \
    M(410, EXTERNAL_SERVER_IS_NOT_RESPONDING) \
    M(411, PTHREAD_ERROR) \
    M(412, NETLINK_ERROR) \
    M(413, CANNOT_SET_SIGNAL_HANDLER) \
    M(415, ALL_REPLICAS_LOST) \
    M(416, REPLICA_STATUS_CHANGED) \
    M(417, EXPECTED_ALL_OR_ANY) \
    M(418, UNKNOWN_JOIN) \
    M(419, MULTIPLE_ASSIGNMENTS_TO_COLUMN) \
    M(420, CANNOT_UPDATE_COLUMN) \
    M(421, CANNOT_ADD_DIFFERENT_AGGREGATE_STATES) \
    M(422, UNSUPPORTED_URI_SCHEME) \
    M(423, CANNOT_GETTIMEOFDAY) \
    M(424, CANNOT_LINK) \
    M(425, SYSTEM_ERROR) \
    M(427, CANNOT_COMPILE_REGEXP) \
    M(429, FAILED_TO_GETPWUID) \
    M(430, MISMATCHING_USERS_FOR_PROCESS_AND_DATA) \
    M(431, ILLEGAL_SYNTAX_FOR_CODEC_TYPE) \
    M(432, UNKNOWN_CODEC) \
    M(433, ILLEGAL_CODEC_PARAMETER) \
    M(434, CANNOT_PARSE_PROTOBUF_SCHEMA) \
    M(435, NO_COLUMN_SERIALIZED_TO_REQUIRED_PROTOBUF_FIELD) \
    M(436, PROTOBUF_BAD_CAST) \
    M(437, PROTOBUF_FIELD_NOT_REPEATED) \
    M(438, DATA_TYPE_CANNOT_BE_PROMOTED) \
    M(439, CANNOT_SCHEDULE_TASK) \
    M(440, INVALID_LIMIT_EXPRESSION) \
    M(441, CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING) \
    M(442, BAD_DATABASE_FOR_TEMPORARY_TABLE) \
    M(443, NO_COLUMNS_SERIALIZED_TO_PROTOBUF_FIELDS) \
    M(444, UNKNOWN_PROTOBUF_FORMAT) \
    M(445, CANNOT_MPROTECT) \
    M(446, FUNCTION_NOT_ALLOWED) \
    M(447, HYPERSCAN_CANNOT_SCAN_TEXT) \
    M(448, BROTLI_READ_FAILED) \
    M(449, BROTLI_WRITE_FAILED) \
    M(450, BAD_TTL_EXPRESSION) \
    M(451, BAD_TTL_FILE) \
    M(452, SETTING_CONSTRAINT_VIOLATION) \
    M(453, MYSQL_CLIENT_INSUFFICIENT_CAPABILITIES) \
    M(454, OPENSSL_ERROR) \
    M(455, SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY) \
    M(456, UNKNOWN_QUERY_PARAMETER) \
    M(457, BAD_QUERY_PARAMETER) \
    M(458, CANNOT_UNLINK) \
    M(459, CANNOT_SET_THREAD_PRIORITY) \
    M(460, CANNOT_CREATE_TIMER) \
    M(461, CANNOT_SET_TIMER_PERIOD) \
    M(463, CANNOT_FCNTL) \
    M(464, CANNOT_PARSE_ELF) \
    M(465, CANNOT_PARSE_DWARF) \
    M(466, INSECURE_PATH) \
    M(467, CANNOT_PARSE_BOOL) \
    M(468, CANNOT_PTHREAD_ATTR) \
    M(469, VIOLATED_CONSTRAINT) \
    M(471, INVALID_SETTING_VALUE) \
    M(472, READONLY_SETTING) \
    M(473, DEADLOCK_AVOIDED) \
    M(474, INVALID_TEMPLATE_FORMAT) \
    M(475, INVALID_WITH_FILL_EXPRESSION) \
    M(476, WITH_TIES_WITHOUT_ORDER_BY) \
    M(477, INVALID_USAGE_OF_INPUT) \
    M(478, UNKNOWN_POLICY) \
    M(479, UNKNOWN_DISK) \
    M(480, UNKNOWN_PROTOCOL) \
    M(481, PATH_ACCESS_DENIED) \
    M(482, DICTIONARY_ACCESS_DENIED) \
    M(483, TOO_MANY_REDIRECTS) \
    M(484, INTERNAL_REDIS_ERROR) \
    M(487, CANNOT_GET_CREATE_DICTIONARY_QUERY) \
    M(489, INCORRECT_DICTIONARY_DEFINITION) \
    M(490, CANNOT_FORMAT_DATETIME) \
    M(491, UNACCEPTABLE_URL) \
    M(492, ACCESS_ENTITY_NOT_FOUND) \
    M(493, ACCESS_ENTITY_ALREADY_EXISTS) \
    M(495, ACCESS_STORAGE_READONLY) \
    M(496, QUOTA_REQUIRES_CLIENT_KEY) \
    M(497, ACCESS_DENIED) \
    M(498, LIMIT_BY_WITH_TIES_IS_NOT_SUPPORTED) \
    M(499, S3_ERROR) \
    M(500, AZURE_BLOB_STORAGE_ERROR) \
    M(501, CANNOT_CREATE_DATABASE) \
    M(502, CANNOT_SIGQUEUE) \
    M(503, AGGREGATE_FUNCTION_THROW) \
    M(504, FILE_ALREADY_EXISTS) \
    M(507, UNABLE_TO_SKIP_UNUSED_SHARDS) \
    M(508, UNKNOWN_ACCESS_TYPE) \
    M(509, INVALID_GRANT) \
    M(510, CACHE_DICTIONARY_UPDATE_FAIL) \
    M(511, UNKNOWN_ROLE) \
    M(512, SET_NON_GRANTED_ROLE) \
    M(513, UNKNOWN_PART_TYPE) \
    M(514, ACCESS_STORAGE_FOR_INSERTION_NOT_FOUND) \
    M(515, INCORRECT_ACCESS_ENTITY_DEFINITION) \
    M(516, AUTHENTICATION_FAILED) \
    M(517, CANNOT_ASSIGN_ALTER) \
    M(518, CANNOT_COMMIT_OFFSET) \
    M(519, NO_REMOTE_SHARD_AVAILABLE) \
    M(520, CANNOT_DETACH_DICTIONARY_AS_TABLE) \
    M(521, ATOMIC_RENAME_FAIL) \
    M(523, UNKNOWN_ROW_POLICY) \
    M(524, ALTER_OF_COLUMN_IS_FORBIDDEN) \
    M(525, INCORRECT_DISK_INDEX) \
    M(527, NO_SUITABLE_FUNCTION_IMPLEMENTATION) \
    M(528, CASSANDRA_INTERNAL_ERROR) \
    M(529, NOT_A_LEADER) \
    M(530, CANNOT_CONNECT_RABBITMQ) \
    M(531, CANNOT_FSTAT) \
    M(532, LDAP_ERROR) \
    M(535, UNKNOWN_RAID_TYPE) \
    M(536, CANNOT_RESTORE_FROM_FIELD_DUMP) \
    M(537, ILLEGAL_MYSQL_VARIABLE) \
    M(538, MYSQL_SYNTAX_ERROR) \
    M(539, CANNOT_BIND_RABBITMQ_EXCHANGE) \
    M(540, CANNOT_DECLARE_RABBITMQ_EXCHANGE) \
    M(541, CANNOT_CREATE_RABBITMQ_QUEUE_BINDING) \
    M(542, CANNOT_REMOVE_RABBITMQ_EXCHANGE) \
    M(543, UNKNOWN_MYSQL_DATATYPES_SUPPORT_LEVEL) \
    M(544, ROW_AND_ROWS_TOGETHER) \
    M(545, FIRST_AND_NEXT_TOGETHER) \
    M(546, NO_ROW_DELIMITER) \
    M(547, INVALID_RAID_TYPE) \
    M(548, UNKNOWN_VOLUME) \
    M(549, DATA_TYPE_CANNOT_BE_USED_IN_KEY) \
    M(552, UNRECOGNIZED_ARGUMENTS) \
    M(553, LZMA_STREAM_ENCODER_FAILED) \
    M(554, LZMA_STREAM_DECODER_FAILED) \
    M(555, ROCKSDB_ERROR) \
    M(556, SYNC_MYSQL_USER_ACCESS_ERROR) \
    M(557, UNKNOWN_UNION) \
    M(558, EXPECTED_ALL_OR_DISTINCT) \
    M(559, INVALID_GRPC_QUERY_INFO) \
    M(560, ZSTD_ENCODER_FAILED) \
    M(561, ZSTD_DECODER_FAILED) \
    M(562, TLD_LIST_NOT_FOUND) \
    M(563, CANNOT_READ_MAP_FROM_TEXT) \
    M(564, INTERSERVER_SCHEME_DOESNT_MATCH) \
    M(565, TOO_MANY_PARTITIONS) \
    M(566, CANNOT_RMDIR) \
    M(567, DUPLICATED_PART_UUIDS) \
    M(568, RAFT_ERROR) \
    M(569, MULTIPLE_COLUMNS_SERIALIZED_TO_SAME_PROTOBUF_FIELD) \
    M(570, DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD) \
    M(571, DATABASE_REPLICATION_FAILED) \
    M(572, TOO_MANY_QUERY_PLAN_OPTIMIZATIONS) \
    M(573, EPOLL_ERROR) \
    M(574, DISTRIBUTED_TOO_MANY_PENDING_BYTES) \
    M(575, UNKNOWN_SNAPSHOT) \
    M(576, KERBEROS_ERROR) \
    M(577, INVALID_SHARD_ID) \
    M(578, INVALID_FORMAT_INSERT_QUERY_WITH_DATA) \
    M(579, INCORRECT_PART_TYPE) \
    M(580, CANNOT_SET_ROUNDING_MODE) \
    M(581, TOO_LARGE_DISTRIBUTED_DEPTH) \
    M(582, NO_SUCH_PROJECTION_IN_TABLE) \
    M(583, ILLEGAL_PROJECTION) \
    M(584, PROJECTION_NOT_USED) \
    M(585, CANNOT_PARSE_YAML) \
    M(586, CANNOT_CREATE_FILE) \
    M(587, CONCURRENT_ACCESS_NOT_SUPPORTED) \
    M(588, DISTRIBUTED_BROKEN_BATCH_INFO) \
    M(589, DISTRIBUTED_BROKEN_BATCH_FILES) \
    M(590, CANNOT_SYSCONF) \
    M(591, SQLITE_ENGINE_ERROR) \
    M(592, DATA_ENCRYPTION_ERROR) \
    M(593, ZERO_COPY_REPLICATION_ERROR) \
    M(594, BZIP2_STREAM_DECODER_FAILED) \
    M(595, BZIP2_STREAM_ENCODER_FAILED) \
    M(596, INTERSECT_OR_EXCEPT_RESULT_STRUCTURES_MISMATCH) \
    M(597, NO_SUCH_ERROR_CODE) \
    M(598, BACKUP_ALREADY_EXISTS) \
    M(599, BACKUP_NOT_FOUND) \
    M(600, BACKUP_VERSION_NOT_SUPPORTED) \
    M(601, BACKUP_DAMAGED) \
    M(602, NO_BASE_BACKUP) \
    M(603, WRONG_BASE_BACKUP) \
    M(604, BACKUP_ENTRY_ALREADY_EXISTS) \
    M(605, BACKUP_ENTRY_NOT_FOUND) \
    M(606, BACKUP_IS_EMPTY) \
    M(607, CANNOT_RESTORE_DATABASE) \
    M(608, CANNOT_RESTORE_TABLE) \
    M(609, FUNCTION_ALREADY_EXISTS) \
    M(610, CANNOT_DROP_FUNCTION) \
    M(611, CANNOT_CREATE_RECURSIVE_FUNCTION) \
    M(614, POSTGRESQL_CONNECTION_FAILURE) \
    M(615, CANNOT_ADVISE) \
    M(616, UNKNOWN_READ_METHOD) \
    M(617, LZ4_ENCODER_FAILED) \
    M(618, LZ4_DECODER_FAILED) \
    M(619, POSTGRESQL_REPLICATION_INTERNAL_ERROR) \
    M(620, QUERY_NOT_ALLOWED) \
    M(621, CANNOT_NORMALIZE_STRING) \
    M(622, CANNOT_PARSE_CAPN_PROTO_SCHEMA) \
    M(623, CAPN_PROTO_BAD_CAST) \
    M(624, BAD_FILE_TYPE) \
    M(625, IO_SETUP_ERROR) \
    M(626, CANNOT_SKIP_UNKNOWN_FIELD) \
    M(627, BACKUP_ENGINE_NOT_FOUND) \
    M(628, OFFSET_FETCH_WITHOUT_ORDER_BY) \
    M(629, HTTP_RANGE_NOT_SATISFIABLE) \
    M(630, HAVE_DEPENDENT_OBJECTS) \
    M(631, UNKNOWN_FILE_SIZE) \
    M(632, UNEXPECTED_DATA_AFTER_PARSED_VALUE) \
    M(634, MONGODB_ERROR) \
    M(635, CANNOT_POLL) \
    M(636, CANNOT_EXTRACT_TABLE_STRUCTURE) \
    M(637, INVALID_TABLE_OVERRIDE) \
    M(638, SNAPPY_UNCOMPRESS_FAILED) \
    M(639, SNAPPY_COMPRESS_FAILED) \
    M(640, NO_HIVEMETASTORE) \
    M(641, CANNOT_APPEND_TO_FILE) \
    M(642, CANNOT_PACK_ARCHIVE) \
    M(643, CANNOT_UNPACK_ARCHIVE) \
    M(645, NUMBER_OF_DIMENSIONS_MISMATCHED) \
    M(647, CANNOT_BACKUP_TABLE) \
    M(648, WRONG_DDL_RENAMING_SETTINGS) \
    M(649, INVALID_TRANSACTION) \
    M(650, SERIALIZATION_ERROR) \
    M(651, CAPN_PROTO_BAD_TYPE) \
    M(652, ONLY_NULLS_WHILE_READING_SCHEMA) \
    M(653, CANNOT_PARSE_BACKUP_SETTINGS) \
    M(654, WRONG_BACKUP_SETTINGS) \
    M(655, FAILED_TO_SYNC_BACKUP_OR_RESTORE) \
    M(659, UNKNOWN_STATUS_OF_TRANSACTION) \
    M(660, HDFS_ERROR) \
    M(661, CANNOT_SEND_SIGNAL) \
    M(662, FS_METADATA_ERROR) \
    M(663, INCONSISTENT_METADATA_FOR_BACKUP) \
    M(664, ACCESS_STORAGE_DOESNT_ALLOW_BACKUP) \
    M(665, CANNOT_CONNECT_NATS) \
    M(667, NOT_INITIALIZED) \
    M(668, INVALID_STATE) \
    M(669, NAMED_COLLECTION_DOESNT_EXIST) \
    M(670, NAMED_COLLECTION_ALREADY_EXISTS) \
    M(671, NAMED_COLLECTION_IS_IMMUTABLE) \
    M(672, INVALID_SCHEDULER_NODE) \
    M(673, RESOURCE_ACCESS_DENIED) \
    M(674, RESOURCE_NOT_FOUND) \
    M(675, CANNOT_PARSE_IPV4) \
    M(676, CANNOT_PARSE_IPV6) \
    M(677, THREAD_WAS_CANCELED) \
    M(678, IO_URING_INIT_FAILED) \
    M(679, IO_URING_SUBMIT_ERROR) \
    M(690, MIXED_ACCESS_PARAMETER_TYPES) \
    M(691, UNKNOWN_ELEMENT_OF_ENUM) \
    M(692, TOO_MANY_MUTATIONS) \
    M(693, AWS_ERROR) \
    M(694, ASYNC_LOAD_CYCLE) \
    M(695, ASYNC_LOAD_FAILED) \
    M(696, ASYNC_LOAD_CANCELED) \
    M(697, CANNOT_RESTORE_TO_NONENCRYPTED_DISK) \
    M(698, INVALID_REDIS_STORAGE_TYPE) \
    M(699, INVALID_REDIS_TABLE_STRUCTURE) \
    M(700, USER_SESSION_LIMIT_EXCEEDED) \
    M(701, CLUSTER_DOESNT_EXIST) \
    M(702, CLIENT_INFO_DOES_NOT_MATCH) \
    M(703, INVALID_IDENTIFIER) \
    M(704, QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS) \
    M(705, TABLE_NOT_EMPTY) \
    M(706, LIBSSH_ERROR) \
    M(707, GCP_ERROR) \
    M(708, ILLEGAL_STATISTICS) \
    M(709, CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT) \
    M(710, FAULT_INJECTED) \
    M(711, FILECACHE_ACCESS_DENIED) \
    M(712, TOO_MANY_MATERIALIZED_VIEWS) \
    M(713, BROKEN_PROJECTION) \
    M(714, UNEXPECTED_CLUSTER) \
    M(715, CANNOT_DETECT_FORMAT) \
    M(716, CANNOT_FORGET_PARTITION) \
    M(717, EXPERIMENTAL_FEATURE_ERROR) \
    M(718, TOO_SLOW_PARSING) \
    M(719, QUERY_CACHE_USED_WITH_SYSTEM_TABLE) \
    M(720, USER_EXPIRED) \
    M(721, DEPRECATED_FUNCTION) \
    M(722, ASYNC_LOAD_WAIT_FAILED) \
    M(723, PARQUET_EXCEPTION) \
    M(724, TOO_MANY_TABLES) \
    M(725, TOO_MANY_DATABASES) \
    M(726, UNEXPECTED_HTTP_HEADERS) \
    M(727, UNEXPECTED_TABLE_ENGINE) \
    M(728, UNEXPECTED_DATA_TYPE) \
    M(729, ILLEGAL_TIME_SERIES_TAGS) \
    M(730, REFRESH_FAILED) \
    M(731, QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE) \
    M(733, TABLE_IS_BEING_RESTARTED) \
    M(734, CANNOT_WRITE_AFTER_BUFFER_CANCELED) \
    M(735, QUERY_WAS_CANCELLED_BY_CLIENT) \
    M(736, DATALAKE_DATABASE_ERROR) \
    M(737, GOOGLE_CLOUD_ERROR) \
    M(738, PART_IS_LOCKED) \
    M(739, BUZZHOUSE) \
    M(740, POTENTIALLY_BROKEN_DATA_PART) \
    M(741, TABLE_UUID_MISMATCH) \
    M(742, DELTA_KERNEL_ERROR) \
    M(743, ICEBERG_SPECIFICATION_VIOLATION) \
    M(744, SESSION_ID_EMPTY) \
    M(745, SERVER_OVERLOADED) \
    M(746, DEPENDENCIES_NOT_FOUND) \
    M(747, FILECACHE_CANNOT_WRITE_THROUGH_CACHE_WITH_CONCURRENT_READS) /* private error code */ \
    M(748, AVRO_EXCEPTION) \
    M(749, TCP_CONNECTION_LIMIT_REACHED) \
    M(750, ARROWFLIGHT_INTERNAL_ERROR) \
    M(751, ARROWFLIGHT_CONNECTION_FAILURE) \
    M(752, ARROWFLIGHT_FETCH_SCHEMA_ERROR) \
    M(753, ARROWFLIGHT_WRITE_ERROR) \
    M(754, UDF_EXECUTION_FAILED) \
    M(755, TOO_LARGE_LIGHTWEIGHT_UPDATES) \
    M(756, CANNOT_PARSE_PROMQL_QUERY) \
    M(757, CANNOT_GET_THREAD_PRIORITY) \
    M(758, TOO_MANY_NAMED_COLLECTIONS) \
    M(759, LICENSING_EXCEPTION) \
    M(760, UNICODE_ERROR) \
    M(761, ACME_ERROR) \
    M(762, HTTP_CONNECTION_LIMIT_REACHED) \
    M(763, SESSION_REFUSED) \
    M(764, DEDUPLICATION_IS_NOT_POSSIBLE) \
    M(765, UNKNOWN_MASKING_POLICY) \
    M(766, INSTRUMENTATION_ERROR) \
    M(767, REQUIRED_SECOND_FACTOR) \
    M(768, CANNOT_EXECUTE_PROMQL_QUERY) \
    M(769, NAMED_COLLECTION_IS_USED) \
    M(770, WASM_ERROR) \
    M(771, CACHE_CANNOT_WRITE_TO_CACHE_DISK) \
    M(772, INCOMPATIBLE_SCHEMA) \
    M(773, MALFORMED_AI_PROVIDER_RESPONSE) \
    M(774, TABLE_IS_PERMANENTLY_READ_ONLY) \
    M(775, STATELESS_WORKER_DISCOVERY_ERROR) \
    M(776, RESOURCE_LIMIT_EXCEEDED) \
    M(777, MEMORY_RESERVATION_KILLED) \
    M(778, MEMORY_RESERVATION_FAILED) \
    M(779, UNSUPPORTED_MEDIA_TYPE) \
    M(780, SW_SERVER_NO_WORKERS_AVAILABLE) \
    M(781, AI_PROVIDER_RESPONSE_TRUNCATED) \
    M(782, AI_PROVIDER_RESPONSE_INCOMPLETE) \
    M(783, SSH_AGENT_ERROR) \
    M(784, OBJECT_STORAGE_QUEUE_POST_PROCESSING_FAILED) \
    M(785, NOTHING_TO_KILL) \
    M(786, BAD_FUNCTION_SIGNATURE) \
    M(787, UNKNOWN_DISTRIBUTED_ASYNC_INSERT_FORMAT_VERSION) \
    M(788, CANNOT_CONNECT_PULSAR) \
    M(789, REWRITE_RULE_DOESNT_EXIST) \
    M(790, REWRITE_RULE_ALREADY_EXISTS) \
    M(791, REWRITE_RULE_REJECTION) \
    M(792, REWRITE_RULE_DUPLICATED_QUERY_PARAMETER) \
    M(793, REWRITE_RULE_UNKNOWN_QUERY_PARAMETER) \
    M(794, REWRITE_RULE_UNSUPPORTED_QUERY_PARAMETER_TYPE) \
\
    M(900, DISTRIBUTED_CACHE_ERROR) \
    M(901, CANNOT_USE_DISTRIBUTED_CACHE) \
    M(902, PROTOCOL_VERSION_MISMATCH) \
    M(903, DISTRIBUTED_CACHE_REGISTRY_SHUTDOWN) \
    M(904, TOO_MANY_UNAVAILABLE_SHARDS) \
    M(905, DISTRIBUTED_CACHE_SERVER_IN_BACKOFF) \
    M(906, AST_FUZZER_ORACLE_MISMATCH) \
    M(907, DISTRIBUTED_CACHE_UNEXPECTED_SERVER_CERTIFICATE) \
    M(908, DISTRIBUTED_CACHE_SERVER_SLOW_DOWN) \
\
    M(999, KEEPER_EXCEPTION) \
    M(1000, POCO_EXCEPTION) \
    M(1001, STD_EXCEPTION) \
    M(1002, UNKNOWN_EXCEPTION) \
    M(1003, SSH_EXCEPTION) \
    M(1004, STARTUP_SCRIPTS_ERROR) \
    M(1005, STALE_VERSION) \
    M(1006, INVALID_CURSOR_LOOKUP) \
    M(1007, ILLEGAL_STREAM) \
    M(1008, TEMPORARY_DATA_NOT_IN_CACHE) \
    M(1009, S3_OBJECT_CHANGED_DURING_READ) \
    M(1010, UNIQUE_KEY_DENSE_INDEX_UNREADABLE) \
    M(1011, HANDLER_ALREADY_EXISTS) \
    M(1012, HANDLER_DOESNT_EXIST) \
    M(1013, AMBIGUOUS_HANDLER) \
    M(1014, TRANSACTION_ROLLBACK_PARTIAL_FAILURE) \
    M(1015, FILE_CHANGED_DURING_READ) \
    M(1016, TABLE_SIZE_LIMIT_EXCEEDED) \
    M(1017, ASYNC_INSERT_FLUSH_TIMEOUT) \
    M(1018, EXCHANGE_PEER_DISCONNECTED) \
    M(1019, QUERY_SLOT_ACQUISITION_TIMEOUT) \
    M(1020, MEMORY_RESERVATION_ACQUISITION_TIMEOUT) \
    M(1021, AZURE_OBJECT_CHANGED_DURING_READ) \
    M(1022, SEMI_ANTI_JOIN_COLUMN_ACCESS_DENIED) \
    M(1023, XGBOOST_ERROR) \
    M(1024, BUZZHOUSE_ORACLE) \
    M(1025, GPU_ERROR) \
    M(1026, ICEBERG_CATALOG_CONCURRENT_UPDATE) \
    M(1027, AMBER_ERROR) \
    M(1028, ICEBERG_COMMIT_REJECTED) \
    M(1029, ICEBERG_COMMIT_STATE_UNKNOWN) \
    /* Error codes do not have to be contiguous, they only have to be unique - this is checked by a `static_assert` below. */

#ifdef APPLY_FOR_EXTERNAL_ERROR_CODES
#define APPLY_FOR_ERROR_CODES(M) APPLY_FOR_BUILTIN_ERROR_CODES(M) APPLY_FOR_EXTERNAL_ERROR_CODES(M)
#else
#define APPLY_FOR_ERROR_CODES(M) APPLY_FOR_BUILTIN_ERROR_CODES(M)
#endif

namespace DB
{
namespace ErrorCodes
{

#define M(VALUE, NAME) extern const ErrorCode NAME = VALUE;
APPLY_FOR_ERROR_CODES(M)
#undef M

ErrorValues values;

namespace
{

constexpr size_t COUNT = []
{
    size_t result = 0;
#define M(VALUE, NAME) ++result;
    APPLY_FOR_ERROR_CODES(M)
#undef M
    return result;
}();

/// Error codes in the order of their declaration.
constexpr std::array<ErrorCode, COUNT> codes{
#define M(VALUE, NAME) VALUE,
    APPLY_FOR_ERROR_CODES(M)
#undef M
};

/** The name of every declared error code, `names[i]` being the name of `codes[i]`.
  * Unlike the error counters, the names are also needed by a standalone build of the parser.
  */
constexpr std::array<std::string_view, COUNT> names{
#define M(VALUE, NAME) std::string_view{#NAME},
    APPLY_FOR_ERROR_CODES(M)
#undef M
};

/// Pairs of (error code, its position in `codes` and `names`), sorted by the error code, to look codes up.
constexpr auto sorted_codes = []
{
    std::array<std::pair<ErrorCode, size_t>, COUNT> result{};
    for (size_t i = 0; i < COUNT; ++i)
        result[i] = {codes[i], i};
    std::ranges::sort(result);
    return result;
}();

static_assert(
    std::ranges::adjacent_find(sorted_codes, {}, &std::pair<ErrorCode, size_t>::first) == sorted_codes.end(), "Error codes must be unique");
static_assert(sorted_codes.front().first >= 0, "Error codes must be non-negative");

/// The largest declared error code. Everything outside of [0, LAST] is accounted under it.
constexpr ErrorCode LAST = sorted_codes.back().first;

/// The position of `error_code` in `codes` and `names`, if it is declared.
std::optional<size_t> findIndex(ErrorCode error_code)
{
    const auto it = std::ranges::lower_bound(sorted_codes, error_code, {}, &std::pair<ErrorCode, size_t>::first);
    if (it == sorted_codes.end() || it->first != error_code)
        return {};
    return it->second;
}

/** The counters of all error codes.
  *
  * The declared error codes are not dense - there are large gaps between them - so a counter is kept only for a code
  * that actually exists, instead of an `ErrorPairHolder` per every value in the range. Custom error codes (see the
  * setting `allow_custom_error_code_in_throwif`) have no name and are not declared; they used to occupy a slot in the
  * dense array and are still counted separately, but their counters are allocated lazily, on the first occurrence.
  */
class ErrorRegistry
{
public:
    static ErrorRegistry & get()
    {
        /// Intentionally leaked: an error can be reported at any point of the shutdown, after the destructors
        /// of the objects with static storage duration have run.
        static ErrorRegistry & registry = *new ErrorRegistry;
        return registry;
    }

    ErrorPairHolder & operator[]([[maybe_unused]] ErrorCode error_code)
    {
#if defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
        /** A standalone build of the parser needs the names of error codes only, and never counts errors,
          * so it does not pay for the counters of the whole table.
          */
        static ErrorPairHolder stub;
        return stub;
#else
        if (const auto index = findIndex(error_code))
            return holders[*index];

        if (error_code >= 0 && error_code < LAST)
            return custom(error_code);

        /// For everything outside of the range of declared error codes, use the last one.
        return holders[sorted_codes.back().second];
#endif
    }

    /// All error codes that have a counter: the declared ones plus the custom ones seen so far, in ascending order.
    std::vector<ErrorCode> getCodes() const
    {
        std::vector<ErrorCode> result;
        result.reserve(COUNT);
        for (const auto & [error_code, _] : sorted_codes)
            result.push_back(error_code);

#if !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
        {
            std::lock_guard lock(custom_mutex);
            for (const auto & [error_code, _] : custom_holders)
                result.push_back(error_code);
        }
        std::ranges::sort(result);
#endif

        return result;
    }

private:
#if !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
    /// The counter of a custom error code, created on the first occurrence of that code.
    ErrorPairHolder & custom(ErrorCode error_code)
    {
        std::lock_guard lock(custom_mutex);
        /// Entries are never removed and `std::map` keeps them in place, so the reference stays valid.
        return custom_holders.try_emplace(error_code).first->second;
    }

    /** One `ErrorPairHolder` per declared error code, each holding two `Error` structs - the last message,
      * format string, query id and captured stack trace, local and remote - plus a mutex.
      */
    std::array<ErrorPairHolder, COUNT> holders{};

    std::map<ErrorCode, ErrorPairHolder> custom_holders TSA_GUARDED_BY(custom_mutex);
    mutable std::mutex custom_mutex;
#endif
};

}

ErrorPairHolder & ErrorValues::operator[](ErrorCode error_code)
{
    return ErrorRegistry::get()[error_code];
}

std::string_view getName(ErrorCode error_code)
{
    if (const auto index = findIndex(error_code))
        return names[*index];
    return {};
}

ErrorCode getErrorCodeByName(std::string_view error_name)
{
    const auto it = std::ranges::find(names, error_name);
    if (it == names.end())
        throw Exception(NO_SUCH_ERROR_CODE, "No error code with name: '{}'", error_name);
    return codes[static_cast<size_t>(std::distance(names.begin(), it))];
}

std::vector<ErrorCode> getCodes()
{
    return ErrorRegistry::get().getCodes();
}

size_t
increment(ErrorCode error_code, bool remote, const std::string & message, const std::string & format_string, const FramePointers & trace)
{
    return values[error_code].increment(remote, message, format_string, trace);
}

void extendedMessage(ErrorCode error_code, bool remote, size_t error_index, const std::string & message)
{
    values[error_code].extendedMessage(remote, error_index, message);
}

size_t ErrorPairHolder::increment(bool remote, const std::string & message, const std::string & format_string, const FramePointers & trace)
{
    size_t error_index = 0;
#if !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
    const auto now = std::chrono::system_clock::now();

    std::lock_guard lock(mutex);
    auto & error = remote ? value.remote : value.local;

    error_index = error.count++;
    error.message = message;
    error.format_string = format_string;
    error.trace = trace;
    error.error_time_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    error.query_id = CurrentThread::getQueryId();
#endif

    return error_index;
}

void ErrorPairHolder::extendedMessage(bool remote, size_t error_index, const std::string & new_message)
{
#if !defined(CLICKHOUSE_PARSER_MINIMAL_BUILD)
    std::lock_guard lock(mutex);
    auto & error = remote ? value.remote : value.local;

    /// This function is supposed to extend the current message.
    if ((error.count == error_index + 1) && new_message.starts_with(error.message))
        error.message = new_message;
#endif
}

ErrorPair ErrorPairHolder::get()
{
    std::lock_guard lock(mutex);
    return value;
}
}

}

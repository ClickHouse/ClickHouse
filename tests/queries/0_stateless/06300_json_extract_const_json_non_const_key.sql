-- Tags: no-fasttest
-- Tag no-fasttest: RapidJSON (allow_simdjson = 0) is not built in fasttest

-- A constant JSON is parsed once per block, while the key is taken from a column for every row.
-- The object is large, so that a lookup by a hash table is possible. Duplicate keys: the first one wins.

SET param_j = '{"k0":0,"k1":1,"k2":2,"k3":3,"k4":4,"k5":5,"k6":6,"k7":7,"k8":8,"k9":9,"k10":10,"k11":11,"k12":12,"k13":13,"k14":14,"k15":15,"k16":16,"k17":17,"k18":18,"k19":19,"k20":20,"k21":21,"k22":22,"k23":23,"k24":24,"k25":25,"k26":26,"k27":27,"k28":28,"k29":29,"k30":30,"k31":31,"k32":32,"k33":33,"k34":34,"k35":35,"k36":36,"k37":37,"k38":38,"k39":39,"k5":1000,"k6":"dup","":7,"esc\\\\"q":8,"nested":{"n0":0,"n1":1,"n2":2,"n3":3,"n4":4,"n5":5,"n6":6,"n7":7,"n8":8,"n9":9,"n10":10,"n11":11,"n12":12,"n13":13,"n14":14,"n15":15,"n16":16,"n17":17,"n18":18,"n19":19,"n20":20,"n21":21,"n22":22,"n23":23,"n24":24,"n25":25,"n26":26,"n27":27,"n28":28,"n29":29,"n30":30,"n31":31,"n32":32,"n33":33,"n34":34,"n35":35,"n36":36,"n37":37,"n38":38,"n39":39,"n3":3000},"objs":[{"n0":0,"n1":1,"n2":2,"n3":3,"n4":4,"n5":5,"n6":6,"n7":7,"n8":8,"n9":9,"n10":10,"n11":11,"n12":12,"n13":13,"n14":14,"n15":15,"n16":16,"n17":17,"n18":18,"n19":19,"n20":20,"n21":21,"n22":22,"n23":23,"n24":24,"n25":25,"n26":26,"n27":27,"n28":28,"n29":29,"n30":30,"n31":31,"n32":32,"n33":33,"n34":34,"n35":35,"n36":36,"n37":37,"n38":38,"n39":39},{"n0":0,"n1":1,"n2":2,"n3":3,"n4":4,"n5":5,"n6":6,"n7":7,"n8":8,"n9":9,"n10":10,"n11":11,"n12":12,"n13":13,"n14":14,"n15":15,"n16":16,"n17":17,"n18":18,"n19":19,"n20":20,"n21":21,"n22":22,"n23":23,"n24":24,"n25":25,"n26":26,"n27":27,"n28":28,"n29":29,"n30":30,"n31":31,"n32":32,"n33":33,"n34":34,"n35":35,"n36":36,"n37":37,"n38":38,"n39":39,"n3":3000}],"arr":[10,20,30],"str":"s","small":{"x":1,"y":2}}';
SET param_keys = ['k0', 'k5', 'k6', 'k39', '', 'esc"q', 'nested', 'arr', 'missing', 'K5'];
SET max_block_size = 7;

SELECT isConstant({j:String}), isValidJSON({j:String}), JSONLength({j:String});

SELECT '--allow_simdjson=1--';
SET allow_simdjson = 1;

SELECT 'key from a column';
WITH arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, k,
    JSONExtractUInt({j:String}, k), left(JSONExtractString({j:String}, k), 8), JSONHas({j:String}, k), JSONLength({j:String}, k),
    JSONType({j:String}, k), length(JSONExtractRaw({j:String}, k)), left(JSONExtract({j:String}, k, 'Nullable(String)'), 8),
    length(JSONExtractKeys({j:String}, k)), JSONKey({j:String}, k)
FROM numbers(30) ORDER BY number;

SELECT 'constant path, then a key from a column';
WITH arrayElement(['n0', 'n3', 'n39', 'missing'], number % 4 + 1) AS kn, arrayElement(['x', 'y', 'z'], number % 3 + 1) AS kx
SELECT number, kn, kx,
    JSONExtractUInt({j:String}, 'nested', kn), JSONExtractUInt({j:String}, 'objs', 1, kn),
    JSONExtractUInt({j:String}, 'objs', -1, kn), JSONExtractUInt({j:String}, 'small', kx),
    JSONExtractUInt({j:String}, 'arr', kx), JSONExtractUInt({j:String}, 'str', kx),
    JSONExtractUInt({j:String}, 'missing', kn), JSONKey({j:String}, 'nested', kn)
FROM numbers(30) ORDER BY number;

SELECT 'keys from columns at several levels';
WITH arrayElement(['nested', 'k0', 'missing'], number % 3 + 1) AS k1, arrayElement(['n3', 'n39', 'x'], number % 4 % 3 + 1) AS k2
SELECT number, k1, k2,
    JSONExtractUInt({j:String}, k1, k2), JSONExtractUInt({j:String}, k1, 'n3'), JSONExtractUInt({j:String}, 'nested', k2),
    JSONKey({j:String}, k1, k2)
FROM numbers(30) ORDER BY number;

SELECT 'indexes from columns';
WITH arrayElement([1, 2, -1, -41, 0, 100], number % 6 + 1) AS idx, arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, idx, k,
    JSONExtractRaw({j:String}, idx), JSONExtractUInt({j:String}, 'arr', idx),
    JSONExtractUInt({j:String}, 'nested', k, idx), JSONExtractUInt({j:String}, k, idx), JSONKey({j:String}, k, idx)
FROM numbers(30) ORDER BY number;

SELECT 'Nullable and LowCardinality keys';
WITH arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, k,
    JSONExtractUInt({j:String}, if(number % 3 = 0, NULL, k)), JSONExtractUInt({j:String}, toLowCardinality(k)),
    left(JSONExtractString({j:String}, toNullable(k)), 8), JSONExtractUInt({j:String}, toLowCardinality(toNullable(k)))
FROM numbers(30) ORDER BY number;

SELECT 'case insensitive';
WITH arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, k, JSONExtractUIntCaseInsensitive({j:String}, k), left(JSONExtractStringCaseInsensitive({j:String}, k), 8)
FROM numbers(30) ORDER BY number;

SELECT '--allow_simdjson=0--';
SET allow_simdjson = 0;

SELECT 'key from a column';
WITH arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, k,
    JSONExtractUInt({j:String}, k), left(JSONExtractString({j:String}, k), 8), JSONHas({j:String}, k), JSONLength({j:String}, k),
    JSONType({j:String}, k), length(JSONExtractRaw({j:String}, k)), left(JSONExtract({j:String}, k, 'Nullable(String)'), 8),
    length(JSONExtractKeys({j:String}, k)), JSONKey({j:String}, k)
FROM numbers(30) ORDER BY number;

SELECT 'constant path, then a key from a column';
WITH arrayElement(['n0', 'n3', 'n39', 'missing'], number % 4 + 1) AS kn, arrayElement(['x', 'y', 'z'], number % 3 + 1) AS kx
SELECT number, kn, kx,
    JSONExtractUInt({j:String}, 'nested', kn), JSONExtractUInt({j:String}, 'objs', 1, kn),
    JSONExtractUInt({j:String}, 'objs', -1, kn), JSONExtractUInt({j:String}, 'small', kx),
    JSONExtractUInt({j:String}, 'arr', kx), JSONExtractUInt({j:String}, 'str', kx),
    JSONExtractUInt({j:String}, 'missing', kn), JSONKey({j:String}, 'nested', kn)
FROM numbers(30) ORDER BY number;

SELECT 'keys from columns at several levels';
WITH arrayElement(['nested', 'k0', 'missing'], number % 3 + 1) AS k1, arrayElement(['n3', 'n39', 'x'], number % 4 % 3 + 1) AS k2
SELECT number, k1, k2,
    JSONExtractUInt({j:String}, k1, k2), JSONExtractUInt({j:String}, k1, 'n3'), JSONExtractUInt({j:String}, 'nested', k2),
    JSONKey({j:String}, k1, k2)
FROM numbers(30) ORDER BY number;

SELECT 'indexes from columns';
WITH arrayElement([1, 2, -1, -41, 0, 100], number % 6 + 1) AS idx, arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, idx, k,
    JSONExtractRaw({j:String}, idx), JSONExtractUInt({j:String}, 'arr', idx),
    JSONExtractUInt({j:String}, 'nested', k, idx), JSONExtractUInt({j:String}, k, idx), JSONKey({j:String}, k, idx)
FROM numbers(30) ORDER BY number;

SELECT 'Nullable and LowCardinality keys';
WITH arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, k,
    JSONExtractUInt({j:String}, if(number % 3 = 0, NULL, k)), JSONExtractUInt({j:String}, toLowCardinality(k)),
    left(JSONExtractString({j:String}, toNullable(k)), 8), JSONExtractUInt({j:String}, toLowCardinality(toNullable(k)))
FROM numbers(30) ORDER BY number;

SELECT 'case insensitive';
WITH arrayElement({keys:Array(String)}, number % 10 + 1) AS k
SELECT number, k, JSONExtractUIntCaseInsensitive({j:String}, k), left(JSONExtractStringCaseInsensitive({j:String}, k), 8)
FROM numbers(30) ORDER BY number;

-- A map in the settings of `CREATE ICEBERG WAREHOUSE` is formatted in the form that the parser reads.

SELECT formatQuerySingleLine('CREATE ICEBERG WAREHOUSE wh SETTINGS base_location = {\'a\':\'b\', \'c\':\'d\'}') AS f, formatQuerySingleLine(f) = f FORMAT TSVRaw;
SELECT formatQuerySingleLine('CREATE ICEBERG WAREHOUSE wh SETTINGS base_location = {}') AS f, formatQuerySingleLine(f) = f FORMAT TSVRaw;

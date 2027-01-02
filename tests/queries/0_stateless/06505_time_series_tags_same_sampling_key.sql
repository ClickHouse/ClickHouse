-- The two zones have the same `cityHash64`, so the two sets of tags have the same sampling key. They must be two groups.
SELECT uniqExact(timeSeriesGroupToSamplingKey(group)), uniqExact(group), arraySort(groupArray(toString(timeSeriesGroupToTags(group))))
FROM
(
    SELECT timeSeriesTagsToGroup([('az', zone), ('job', 'api')]) AS group
    FROM values('zone String', 'prod-eu-west-1-a', 'xxaz32pw1hd0w2cz')
);

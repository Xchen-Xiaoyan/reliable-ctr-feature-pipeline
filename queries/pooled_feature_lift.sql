-- Descriptive released-sample association; no causal or production CTR claim.
WITH pooled AS (
    SELECT feature, value_key, sum(impressions)::BIGINT AS impressions,
        sum(clicks)::BIGINT AS clicks FROM features GROUP BY feature, value_key
), baseline AS (SELECT sum(clicks)::DOUBLE / sum(impressions) AS rate FROM daily)
SELECT p.*, clicks::DOUBLE / impressions AS sample_ctr,
    (clicks::DOUBLE / impressions) / rate AS sample_ctr_lift
FROM pooled p CROSS JOIN baseline WHERE impressions >= 1000000
ORDER BY feature, impressions DESC;

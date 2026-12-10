-- Measure how much traffic the most common anonymous values represent.
WITH pooled AS (
    SELECT feature, value_key, sum(impressions)::BIGINT AS impressions,
        sum(clicks)::BIGINT AS clicks
    FROM features GROUP BY feature, value_key
), shares AS (
    SELECT *, impressions::DOUBLE / sum(impressions) OVER (PARTITION BY feature) AS traffic_share,
        row_number() OVER (PARTITION BY feature ORDER BY impressions DESC, value_key) AS volume_rank
    FROM pooled
)
SELECT *, sum(traffic_share) OVER (
    PARTITION BY feature ORDER BY volume_rank ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
) AS cumulative_traffic_share
FROM shares
ORDER BY feature, volume_rank;

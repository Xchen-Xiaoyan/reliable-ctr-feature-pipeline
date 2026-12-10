-- Total variation distance between consecutive day distributions (0..1).
WITH grid AS (
    SELECT d.day, k.feature, k.value_key, d.impressions AS day_n FROM daily d
    CROSS JOIN (SELECT DISTINCT feature, value_key FROM features) k
), shares AS (
    SELECT g.*, coalesce(f.impressions, 0)::DOUBLE / day_n AS share
    FROM grid g LEFT JOIN features f USING (day, feature, value_key)
), changes AS (
    SELECT *, lag(share) OVER (PARTITION BY feature, value_key ORDER BY day) AS previous_share FROM shares
)
SELECT day, feature, sum(abs(share - previous_share)) / 2 AS total_variation_distance
FROM changes GROUP BY day, feature ORDER BY day, feature;

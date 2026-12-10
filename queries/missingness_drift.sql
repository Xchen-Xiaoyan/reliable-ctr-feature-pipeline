-- Detect changes in missing-value rates on complete source dates.
WITH rates AS (
    SELECT CAST(day AS DATE) AS day, "column", missing_count, impressions,
        missing_count::DOUBLE / impressions AS missing_rate,
        lag(missing_count::DOUBLE / impressions) OVER (
            PARTITION BY "column" ORDER BY CAST(day AS DATE)
        ) AS previous_rate
    FROM missingness
)
SELECT *, missing_rate - previous_rate AS rate_change,
    dense_rank() OVER (PARTITION BY day ORDER BY abs(missing_rate - previous_rate) DESC) AS change_rank
FROM rates
ORDER BY day, change_rank, "column";

-- Weighted rolling CTR, not the unweighted mean of daily ratios.
SELECT day, impressions, clicks, clicks::DOUBLE / impressions AS sample_ctr,
    clicks::DOUBLE / impressions - lag(clicks::DOUBLE / impressions) OVER (ORDER BY day) AS ctr_change,
    sum(clicks) OVER prior7::DOUBLE / nullif(sum(impressions) OVER prior7, 0) AS prior_7_day_sample_ctr,
    sum(impressions) OVER prior7 AS prior_7_day_impressions
FROM daily
WINDOW prior7 AS (ORDER BY day ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING)
ORDER BY day;

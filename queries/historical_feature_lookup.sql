-- A date/key grid retains earlier history when a key disappears on an intervening date.
WITH grid AS (
    SELECT d.day, k.feature, k.value_key FROM daily d
    CROSS JOIN (SELECT DISTINCT feature, value_key FROM features) k
), history AS (
    SELECT g.*, sum(coalesce(f.impressions, 0)) OVER w AS prior_n,
        sum(coalesce(f.clicks, 0)) OVER w AS prior_c
    FROM grid g LEFT JOIN features f USING (day, feature, value_key)
    WINDOW w AS (PARTITION BY g.feature, g.value_key ORDER BY g.day
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
), global_history AS (
    SELECT day, coalesce(sum(clicks) OVER w::DOUBLE / nullif(sum(impressions) OVER w, 0), 0.03) AS prior_global
    FROM daily WINDOW w AS (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
)
SELECT h.*, g.prior_global,
    (coalesce(prior_c, 0) + 50 * prior_global) / (coalesce(prior_n, 0) + 50) AS smoothed_prior_sample_ctr
FROM history h JOIN global_history g USING (day)
ORDER BY day, feature, value_key;

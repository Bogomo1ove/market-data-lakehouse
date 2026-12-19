-- report_sessions includes up to 19 sessions before the selected range.
WITH aligned_quotes AS (
    SELECT
        symbols.symbol,
        sessions.session_date,
        gold.close,
        gold.daily_return,
        gold.symbol IS NULL AS missing_quote
    FROM report_symbols AS symbols
    CROSS JOIN report_sessions AS sessions
    LEFT JOIN gold_returns AS gold
        ON gold.symbol = symbols.symbol AND gold.datetime = sessions.session_date
),
rolling_metrics AS (
    SELECT
        *,
        COUNT(daily_return) OVER rolling_window AS observations_20d,
        CASE WHEN COUNT(daily_return) OVER rolling_window = 20
             THEN STDDEV_SAMP(daily_return) OVER rolling_window
        END AS volatility_20d
    FROM aligned_quotes
    WINDOW rolling_window AS (
        PARTITION BY symbol ORDER BY session_date ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    )
)
SELECT
    *,
    CASE WHEN COUNT(daily_return) OVER requested_period = COUNT(*) OVER requested_period
         THEN PRODUCT(1 + daily_return) OVER requested_period - 1
    END AS cumulative_return
FROM rolling_metrics
WHERE session_date BETWEEN ? AND ?
WINDOW requested_period AS (
    PARTITION BY symbol ORDER BY session_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
ORDER BY symbol, session_date

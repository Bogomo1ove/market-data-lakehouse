SELECT
    symbol,
    MIN(datetime) AS first_session,
    MAX(datetime) AS last_session,
    COUNT(*) AS quote_count,
    COUNT(daily_return) AS return_count,
    COUNT(*) - COUNT(daily_return) AS missing_return_count,
    LAST(close ORDER BY datetime) AS last_close,
    AVG(daily_return) AS mean_daily_return,
    STDDEV_SAMP(daily_return) AS sample_daily_volatility,
    MIN(daily_return) AS min_daily_return,
    MAX(daily_return) AS max_daily_return
FROM {{ source('gold', 'daily_returns') }}
GROUP BY symbol

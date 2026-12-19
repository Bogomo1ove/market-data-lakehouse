SELECT
    symbol,
    MIN(session_date) AS first_session,
    MAX(session_date) AS last_session,
    COUNT(*) AS expected_sessions,
    COUNT(*) FILTER (WHERE missing_quote) AS missing_quotes,
    COUNT(*) FILTER (WHERE daily_return IS NULL) AS missing_returns,
    LAST(daily_return ORDER BY session_date) AS last_daily_return,
    LAST(cumulative_return ORDER BY session_date) AS period_return,
    LAST(volatility_20d ORDER BY session_date) AS last_volatility_20d
FROM report_daily_metrics
GROUP BY symbol
ORDER BY symbol

SELECT *
FROM {{ ref('symbol_return_summary') }}
WHERE quote_count <= 0
   OR return_count < 0
   OR missing_return_count < 0
   OR quote_count <> return_count + missing_return_count
   OR first_session > last_session
   OR (return_count < 2 AND sample_daily_volatility IS NOT NULL)
   OR (return_count >= 2 AND (
       sample_daily_volatility IS NULL
       OR NOT isfinite(sample_daily_volatility)
       OR sample_daily_volatility < 0
   ))
   OR (return_count = 0 AND mean_daily_return IS NOT NULL)
   OR (return_count > 0 AND (
       mean_daily_return IS NULL
       OR NOT isfinite(mean_daily_return)
       OR mean_daily_return < min_daily_return - 1e-12
       OR mean_daily_return > max_daily_return + 1e-12
   ))

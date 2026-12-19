SELECT symbol, datetime
FROM {{ source('gold', 'daily_returns') }}
GROUP BY symbol, datetime
HAVING COUNT(*) > 1

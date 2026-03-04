WITH returns AS (
  SELECT
    Ticker,
    Date,
    Close,
    LAG(Close) OVER (PARTITION BY Ticker ORDER BY Date) AS prev_close
  FROM `commodity-trend-analytic.commodity_dataset.commodity_raw`
),

daily_returns AS (
  SELECT
    Ticker,
    (Close - prev_close) / prev_close AS daily_return
  FROM returns
  WHERE prev_close IS NOT NULL
)

SELECT
  Ticker,
  ROUND(STDDEV(daily_return) * SQRT(252), 6) AS annualized_volatility
FROM daily_returns
GROUP BY Ticker
ORDER BY annualized_volatility DESC

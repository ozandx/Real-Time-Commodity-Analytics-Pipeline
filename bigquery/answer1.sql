WITH ranked_prices AS (
  SELECT
    Ticker,
    Date,
    Close,
    ROW_NUMBER() OVER (PARTITION BY Ticker ORDER BY Date ASC) AS rn_first,
    ROW_NUMBER() OVER (PARTITION BY Ticker ORDER BY Date DESC) AS rn_last
  FROM `commodity-trend-analytic.commodity_dataset.commodity_raw`
  WHERE Date BETWEEN '2020-01-01' AND CURRENT_DATE()
)

SELECT
  f.Ticker,
  f.Close AS first_price,
  l.Close AS latest_price,
  ROUND(
    (l.Close - f.Close) / f.Close * 100,
    2
  ) AS percentage_increase
FROM ranked_prices f
JOIN ranked_prices l
  ON f.Ticker = l.Ticker
WHERE f.rn_first = 1
  AND l.rn_last = 1
ORDER BY percentage_increase DESC;


CREATE SCHEMA IF NOT EXISTS `commodity-trend-analytic.commodity_dataset`;

CREATE TABLE IF NOT EXISTS `commodity-trend-analytic.commodity_dataset.commodity_raw` (
  Ticker STRING,
  Date DATE,
  Open FLOAT64,
  High FLOAT64,
  Low FLOAT64,
  Close FLOAT64,
  Volume INT64,
  Timestamp TIMESTAMP
);
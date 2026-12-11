-- catalog-override: Use PostgreSQL rounding types and guard SQL division by zero.
WITH customer_positions AS (
  SELECT
    ft.sk_customer_id,
    ft.sk_account_id,
    ft.sk_security_id,
    s.symbol,
    COUNT(*) AS trade_count,
    SUM(CAST(ft.quantity AS BIGINT)) AS total_qty,
    SUM(CAST(ft.trade_price AS DOUBLE PRECISION) * CAST(ft.quantity AS DOUBLE PRECISION)) AS position_value,
    AVG(ft.trade_price) AS avg_trade_price,
    SUM(CAST(ft.fee AS DOUBLE PRECISION) + CAST(ft.commission AS DOUBLE PRECISION)) AS total_costs
  FROM {{ ref('fact_trade') }} AS ft
  JOIN {{ ref('dim_security') }} AS s
    ON ft.sk_security_id = s.sk_security_id
  GROUP BY
    ft.sk_customer_id,
    ft.sk_account_id,
    ft.sk_security_id,
    s.symbol
), customer_totals AS (
  SELECT
    sk_customer_id,
    COUNT(DISTINCT sk_account_id) AS num_accounts,
    COUNT(DISTINCT sk_security_id) AS num_securities,
    SUM(trade_count) AS total_trades,
    SUM(position_value) AS total_portfolio_value,
    SUM(total_costs) AS total_costs,
    MAX(position_value) AS largest_position
  FROM customer_positions
  GROUP BY
    sk_customer_id
  HAVING
    SUM(trade_count) >= 2
), unwatched_customers AS (
  SELECT
    *
  FROM customer_totals AS ct
  WHERE
    NOT EXISTS(
      SELECT
        1
      FROM {{ ref('fact_watches') }} AS fw
      WHERE
        fw.sk_customer_id = ct.sk_customer_id
    )
), global_customer AS (
  SELECT
    AVG(total_portfolio_value) AS avg_portfolio,
    STDDEV(total_portfolio_value) AS std_portfolio,
    AVG(CAST(num_securities AS DOUBLE PRECISION)) AS avg_securities,
    SUM(total_portfolio_value) AS market_total
  FROM customer_totals
), scored AS (
  SELECT
    uc.sk_customer_id,
    uc.num_accounts,
    uc.num_securities,
    uc.total_trades,
    ROUND(uc.total_portfolio_value, 6) AS total_portfolio_value,
    ROUND(uc.total_costs, 6) AS total_costs,
    ROUND(uc.largest_position, 6) AS largest_position,
    ROUND(
      CAST(uc.largest_position * 100.0 AS DOUBLE PRECISION) / NULLIF(NULLIF(uc.total_portfolio_value, 0), 0),
      4
    ) AS concentration_pct,
    ROUND(
      CAST((
        uc.total_portfolio_value - gc.avg_portfolio
      ) AS DOUBLE PRECISION) / NULLIF(NULLIF(gc.std_portfolio, 0), 0),
      4
    ) AS portfolio_z_score,
    ROUND(
      CAST(uc.total_portfolio_value * 100.0 AS DOUBLE PRECISION) / NULLIF(NULLIF(gc.market_total, 0), 0),
      4
    ) AS pct_of_market,
    DENSE_RANK() OVER (ORDER BY ROUND(uc.total_portfolio_value, 6) DESC) AS rank_by_portfolio, /* Use displayed precision for ties, not sub-precision floating-point differences. */
    DENSE_RANK() OVER (ORDER BY uc.num_securities DESC) AS rank_by_diversity
  FROM unwatched_customers AS uc
  CROSS JOIN global_customer AS gc
)
SELECT
  *
FROM scored

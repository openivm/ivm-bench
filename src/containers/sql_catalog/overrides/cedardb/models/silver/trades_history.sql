-- catalog-override: The source encodes t_is_cash as a smallint.
SELECT
  t_id AS trade_id,
  t_dts AS trade_timestamp,
  t_ca_id AS account_id,
  ts.st_name AS trade_status,
  tt_name AS trade_type,
  CASE t_is_cash WHEN 1 THEN 'Cash' WHEN 0 THEN 'Margin' END AS transaction_type,
  t_s_symb AS symbol,
  t_exec_name AS executor_name,
  t_qty AS quantity,
  t_bid_price AS bid_price,
  t_trade_price AS trade_price,
  t_chrg AS fee,
  t_comm AS commission,
  t_tax AS tax,
  us.st_name AS update_status,
  th_dts AS effective_timestamp,
  COALESCE(
    LAG(th_dts) OVER (PARTITION BY t_id ORDER BY th_dts DESC, t_dts DESC, t_st_id DESC, th_st_id DESC) - INTERVAL '1 MILLISECOND',
    CAST('9999-12-31 23:59:59.999' AS TIMESTAMPTZ)
  ) AS end_timestamp,
  CASE
    WHEN ROW_NUMBER() OVER (PARTITION BY t_id ORDER BY th_dts DESC, t_dts DESC, t_st_id DESC, th_st_id DESC) = 1
    THEN TRUE
    ELSE FALSE
  END AS is_current
FROM {{ ref('brokerage_trade') }}
JOIN {{ ref('brokerage_trade_history') }}
  ON t_id = th_t_id
JOIN {{ ref('reference_trade_type') }}
  ON t_tt_id = tt_id
JOIN {{ ref('reference_status_type') }} AS ts
  ON t_st_id = ts.st_id
JOIN {{ ref('reference_status_type') }} AS us
  ON th_st_id = us.st_id

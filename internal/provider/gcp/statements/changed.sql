SELECT billing_account_id, invoice.month AS invoice_month,
       FORMAT_DATE('%F', DATE(usage_start_time)) AS usage_day, UNIX_MICROS(MAX(export_time)) AS latest_export_us, COUNT(*) AS new_lines
FROM `{export_table}`
WHERE _PARTITIONTIME >= TIMESTAMP_SUB(TIMESTAMP_TRUNC(TIMESTAMP_MICROS(@since), DAY), INTERVAL 1 DAY)
  AND export_time > TIMESTAMP_MICROS(@since) AND invoice.month >= @oldest_bill
GROUP BY 1, 2, 3

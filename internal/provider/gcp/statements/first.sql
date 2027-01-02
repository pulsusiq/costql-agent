SELECT FORMAT_DATE('%F', DATE(MIN(IF(invoice.month = FORMAT_DATE('%Y%m', DATE(usage_start_time, 'US/Pacific')),
                                     usage_start_time, NULL)))) AS first_day, COUNT(*) AS new_lines,
       UNIX_MICROS(MAX(export_time)) AS latest_export_us,
       COUNTIF(billing_account_id != @billing_account) AS other_accounts
FROM `{export_table}`

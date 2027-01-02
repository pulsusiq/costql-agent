WITH line AS (
  SELECT billing_account_id, FORMAT_DATE('%F', DATE(usage_start_time)) AS usage_day,
   invoice.month AS invoice_month, invoice.publisher_type AS publisher_type, cost_type,
   UNIX_MICROS(usage_start_time) AS usage_start_us, UNIX_MICROS(usage_end_time) AS usage_end_us,
   UNIX_MICROS(export_time) AS export_us,
   service.id AS service_id, service.description AS service_description,
   sku.id AS sku_id, sku.description AS sku_description,
   project.id AS project_id, project.name AS project_name,
   TO_JSON_STRING(STRUCT(project.id AS id, project.number AS number, project.name AS name,
     project.ancestry_numbers AS ancestry_numbers,
     ARRAY(SELECT AS STRUCT a.resource_name, a.display_name
     FROM UNNEST(project.ancestors) AS a WITH OFFSET AS o ORDER BY o) AS ancestors)) AS project,
   TO_JSON_STRING(ARRAY(SELECT AS STRUCT l.key, l.value FROM UNNEST(project.labels) AS l ORDER BY l.key, l.value)) AS project_labels,
   TO_JSON_STRING(ARRAY(SELECT AS STRUCT l.key, l.value FROM UNNEST(labels) AS l ORDER BY l.key, l.value)) AS labels,
   TO_JSON_STRING(ARRAY(SELECT AS STRUCT l.key, l.value FROM UNNEST(system_labels) AS l ORDER BY l.key, l.value)) AS system_labels,
   TO_JSON_STRING(ARRAY(SELECT AS STRUCT t.namespace, t.key, t.value, t.inherited
     FROM UNNEST(tags) AS t ORDER BY t.namespace, t.key, t.value)) AS tags,
   location.location AS location, location.region AS region, location.zone AS zone,
   resource.global_name AS resource_global_name, resource.name AS resource_name,
   currency, CAST(CAST(currency_conversion_rate AS NUMERIC) AS STRING) AS conversion_rate,
   CAST(CAST(cost AS NUMERIC) AS STRING) AS cost,
   CAST(CAST(cost_at_list AS NUMERIC) AS STRING) AS cost_at_list,
   CAST(CAST(cost_at_effective_price_default AS NUMERIC) AS STRING) AS cost_at_effective_price_default,
   TO_JSON_STRING(ARRAY(SELECT AS STRUCT c.type, c.id, c.full_name, c.name,
     CAST(CAST(c.amount AS NUMERIC) AS STRING) AS amount
     FROM UNNEST(credits) AS c WITH OFFSET AS o ORDER BY o)) AS credits,
   FORMAT('%.17g', usage.amount) AS usage_amount, usage.unit AS usage_unit,
   FORMAT('%.17g', usage.amount_in_pricing_units) AS pricing_amount, usage.pricing_unit AS pricing_unit,
   CAST(price.list_price AS STRING) AS list_price,
   CAST(price.effective_price_default AS STRING) AS effective_price_default,
   CAST(price.pricing_unit_quantity AS STRING) AS pricing_unit_quantity,
   CAST(price.tier_start_amount AS STRING) AS tier_start_amount,
   adjustment_info.type AS adjustment_type, adjustment_info.mode AS adjustment_mode,
   adjustment_info.id AS adjustment_id, adjustment_info.description AS adjustment_description,
   transaction_type, seller_name,
   consumption_model.id AS consumption_model_id, consumption_model.description AS consumption_model_description,
   consumption_model.applied_subscription_instance_id AS applied_subscription_instance_id,
   subscription.instance_id AS subscription_instance_id
  FROM `{export_table}`
  WHERE _PARTITIONTIME >= @low AND _PARTITIONTIME < @high AND export_time <= TIMESTAMP_MICROS(@until)
   AND CONCAT(billing_account_id, '|', invoice.month, '|', FORMAT_DATE('%F', DATE(usage_start_time))) IN UNNEST(@scopes))
SELECT line.*, TO_HEX(SHA256(TO_JSON_STRING(line))) AS row_key
FROM line
ORDER BY billing_account_id, usage_day, invoice_month, usage_start_us, row_key

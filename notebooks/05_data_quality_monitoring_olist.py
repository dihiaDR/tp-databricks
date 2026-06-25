# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_data_quality_summary AS
# MAGIC
# MAGIC SELECT
# MAGIC   'silver_orders' AS table_name,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_primary_key,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_foreign_key,
# MAGIC   SUM(CASE WHEN purchase_date IS NULL THEN 1 ELSE 0 END) AS null_critical_field,
# MAGIC   0 AS negative_amounts,
# MAGIC   CASE
# MAGIC     WHEN SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     WHEN SUM(CASE WHEN purchase_date IS NULL THEN 1 ELSE 0 END) > 0 THEN 'WARNING'
# MAGIC     ELSE 'OK'
# MAGIC   END AS quality_status
# MAGIC FROM workspace.olist_silver.silver_orders
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'silver_order_items' AS table_name,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_primary_key,
# MAGIC   SUM(CASE WHEN product_id IS NULL OR seller_id IS NULL THEN 1 ELSE 0 END) AS null_foreign_key,
# MAGIC   0 AS null_critical_field,
# MAGIC   SUM(CASE WHEN price < 0 OR freight_value < 0 THEN 1 ELSE 0 END) AS negative_amounts,
# MAGIC   CASE
# MAGIC     WHEN SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     WHEN SUM(CASE WHEN price < 0 OR freight_value < 0 THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     ELSE 'OK'
# MAGIC   END AS quality_status
# MAGIC FROM workspace.olist_silver.silver_order_items
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'silver_order_payments' AS table_name,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_primary_key,
# MAGIC   0 AS null_foreign_key,
# MAGIC   SUM(CASE WHEN payment_type_clean IS NULL THEN 1 ELSE 0 END) AS null_critical_field,
# MAGIC   SUM(CASE WHEN payment_value < 0 THEN 1 ELSE 0 END) AS negative_amounts,
# MAGIC   CASE
# MAGIC     WHEN SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     WHEN SUM(CASE WHEN payment_value < 0 THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     ELSE 'OK'
# MAGIC   END AS quality_status
# MAGIC FROM workspace.olist_silver.silver_order_payments
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'silver_order_reviews' AS table_name,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN review_id IS NULL THEN 1 ELSE 0 END) AS null_primary_key,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_foreign_key,
# MAGIC   SUM(CASE WHEN review_score IS NULL OR review_score < 1 OR review_score > 5 THEN 1 ELSE 0 END) AS null_critical_field,
# MAGIC   0 AS negative_amounts,
# MAGIC   CASE
# MAGIC     WHEN SUM(CASE WHEN review_id IS NULL THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     WHEN SUM(CASE WHEN review_score IS NULL OR review_score < 1 OR review_score > 5 THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     ELSE 'OK'
# MAGIC   END AS quality_status
# MAGIC FROM workspace.olist_silver.silver_order_reviews
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'silver_products' AS table_name,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END) AS null_primary_key,
# MAGIC   0 AS null_foreign_key,
# MAGIC   SUM(CASE WHEN product_category_name IS NULL THEN 1 ELSE 0 END) AS null_critical_field,
# MAGIC   SUM(CASE WHEN product_weight_g < 0 OR product_volume_cm3 < 0 THEN 1 ELSE 0 END) AS negative_amounts,
# MAGIC   CASE
# MAGIC     WHEN SUM(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     WHEN SUM(CASE WHEN product_category_name IS NULL THEN 1 ELSE 0 END) > 0 THEN 'WARNING'
# MAGIC     ELSE 'OK'
# MAGIC   END AS quality_status
# MAGIC FROM workspace.olist_silver.silver_products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'silver_sellers' AS table_name,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN seller_id IS NULL THEN 1 ELSE 0 END) AS null_primary_key,
# MAGIC   0 AS null_foreign_key,
# MAGIC   SUM(CASE WHEN seller_city_clean IS NULL OR seller_state_clean IS NULL THEN 1 ELSE 0 END) AS null_critical_field,
# MAGIC   0 AS negative_amounts,
# MAGIC   CASE
# MAGIC     WHEN SUM(CASE WHEN seller_id IS NULL THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     WHEN SUM(CASE WHEN seller_city_clean IS NULL OR seller_state_clean IS NULL THEN 1 ELSE 0 END) > 0 THEN 'WARNING'
# MAGIC     ELSE 'OK'
# MAGIC   END AS quality_status
# MAGIC FROM workspace.olist_silver.silver_sellers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'silver_orders_enriched' AS table_name,
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_primary_key,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_foreign_key,
# MAGIC   SUM(CASE WHEN total_payment_value IS NULL OR total_items IS NULL THEN 1 ELSE 0 END) AS null_critical_field,
# MAGIC   SUM(CASE WHEN total_payment_value < 0 OR total_products_value < 0 THEN 1 ELSE 0 END) AS negative_amounts,
# MAGIC   CASE
# MAGIC     WHEN SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) > 0 THEN 'ERROR'
# MAGIC     WHEN SUM(CASE WHEN total_payment_value IS NULL OR total_items IS NULL THEN 1 ELSE 0 END) > 0 THEN 'WARNING'
# MAGIC     ELSE 'OK'
# MAGIC   END AS quality_status
# MAGIC FROM workspace.olist_silver.silver_orders_enriched;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_data_quality_summary
# MAGIC ORDER BY quality_status, table_name;
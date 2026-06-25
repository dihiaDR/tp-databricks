# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_sales_by_month AS
# MAGIC SELECT
# MAGIC   DATE_TRUNC('month', purchase_date) AS order_month,
# MAGIC   COUNT(DISTINCT order_id) AS total_orders,
# MAGIC   COUNT(DISTINCT customer_unique_id) AS total_unique_customers,
# MAGIC   ROUND(SUM(total_payment_value), 2) AS total_revenue,
# MAGIC   ROUND(AVG(total_payment_value), 2) AS avg_order_value,
# MAGIC   ROUND(AVG(total_items), 2) AS avg_items_per_order,
# MAGIC   ROUND(AVG(avg_review_score), 2) AS avg_review_score,
# MAGIC   SUM(is_late) AS late_orders,
# MAGIC   ROUND(SUM(is_late) * 100.0 / COUNT(DISTINCT order_id), 2) AS late_rate
# MAGIC FROM workspace.olist_silver.silver_orders_enriched
# MAGIC WHERE purchase_date IS NOT NULL
# MAGIC GROUP BY DATE_TRUNC('month', purchase_date)
# MAGIC ORDER BY order_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_sales_by_month
# MAGIC ORDER BY order_month;

# COMMAND ----------

# MAGIC %md
# MAGIC La table permet de suivre l’évolution mensuelle des ventes, du nombre de clients uniques, du panier moyen, du score moyen d’avis et du taux de retard.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_delivery_performance AS
# MAGIC SELECT
# MAGIC   customer_state,
# MAGIC   COUNT(DISTINCT order_id) AS total_delivered_orders,
# MAGIC   ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
# MAGIC   ROUND(AVG(delay_days), 2) AS avg_delay_days,
# MAGIC   SUM(is_late) AS late_orders,
# MAGIC   ROUND(SUM(is_late) * 100.0 / COUNT(DISTINCT order_id), 2) AS late_rate,
# MAGIC   ROUND(AVG(avg_review_score), 2) AS avg_review_score
# MAGIC FROM workspace.olist_silver.silver_orders_enriched
# MAGIC WHERE order_status = 'delivered'
# MAGIC GROUP BY customer_state
# MAGIC ORDER BY total_delivered_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_delivery_performance
# MAGIC ORDER BY total_delivered_orders DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC # 2. Validation gold_delivery_performance
# MAGIC La table contient : 27 États brésiliens
# MAGIC
# MAGIC # Exemples :
# MAGIC SP : 40 501 commandes livrées, délai moyen 8,70 jours, taux de retard 4,49 %
# MAGIC RJ : 12 350 commandes livrées, délai moyen 15,24 jours, taux de retard 12,11 %
# MAGIC MG : 11 354 commandes livrées, délai moyen 11,94 jours, taux de retard 4,57 %
# MAGIC BA : 3 256 commandes livrées, délai moyen 19,28 jours, taux de retard 12,16 %
# MAGIC
# MAGIC # Interprétation :
# MAGIC L’État de São Paulo concentre le plus grand volume de commandes livrées et présente un délai moyen relativement faible. À l’inverse, certains États comme RJ ou BA affichent un taux de retard plus élevé, ce qui peut indiquer des difficultés logistiques régionales.
# MAGIC Très bon pour un dashboard.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_payment_analysis AS
# MAGIC SELECT
# MAGIC   payment_type_clean,
# MAGIC   COUNT(*) AS total_payments,
# MAGIC   COUNT(DISTINCT order_id) AS total_orders,
# MAGIC   ROUND(SUM(payment_value), 2) AS total_payment_value,
# MAGIC   ROUND(AVG(payment_value), 2) AS avg_payment_value,
# MAGIC   ROUND(AVG(payment_installments), 2) AS avg_installments,
# MAGIC   SUM(is_installment_payment) AS installment_payments,
# MAGIC   ROUND(SUM(is_installment_payment) * 100.0 / COUNT(*), 2) AS installment_payment_rate
# MAGIC FROM workspace.olist_silver.silver_order_payments
# MAGIC GROUP BY payment_type_clean
# MAGIC ORDER BY total_payment_value DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_payment_analysis;

# COMMAND ----------

# MAGIC %md
# MAGIC # 3. Validation gold_payment_analysis
# MAGIC Résultat très propre :
# MAGIC credit_card : 76 795 paiements, 12 542 084,19
# MAGIC boleto      : 19 784 paiements, 2 869 361,27
# MAGIC voucher     : 5 775 paiements, 379 436,87
# MAGIC debit_card  : 1 529 paiements, 217 989,79
# MAGIC # Interprétation :
# MAGIC La carte bancaire est très largement le moyen de paiement dominant, aussi bien en nombre de paiements qu’en valeur totale. Elle représente également le principal mode de paiement en plusieurs fois, avec un taux de paiement fractionné de 66,85 %.

# COMMAND ----------

# MAGIC %md
# MAGIC # 
# MAGIC # Gold category performance 
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_category_performance AS
# MAGIC SELECT
# MAGIC   COALESCE(p.product_category_name_english, 'unknown') AS product_category,
# MAGIC   COUNT(*) AS total_items_sold,
# MAGIC   COUNT(DISTINCT oi.order_id) AS total_orders,
# MAGIC   COUNT(DISTINCT oi.product_id) AS total_products,
# MAGIC   ROUND(SUM(oi.price), 2) AS total_product_revenue,
# MAGIC   ROUND(SUM(oi.freight_value), 2) AS total_freight_value,
# MAGIC   ROUND(AVG(oi.price), 2) AS avg_product_price,
# MAGIC   ROUND(AVG(r.avg_review_score), 2) AS avg_review_score
# MAGIC FROM workspace.olist_silver.silver_order_items oi
# MAGIC LEFT JOIN workspace.olist_silver.silver_products p
# MAGIC   ON oi.product_id = p.product_id
# MAGIC LEFT JOIN workspace.olist_silver.silver_orders o
# MAGIC   ON oi.order_id = o.order_id
# MAGIC LEFT JOIN (
# MAGIC   SELECT
# MAGIC     order_id,
# MAGIC     AVG(review_score) AS avg_review_score
# MAGIC   FROM workspace.olist_silver.silver_order_reviews
# MAGIC   GROUP BY order_id
# MAGIC ) r
# MAGIC   ON oi.order_id = r.order_id
# MAGIC WHERE o.order_status = 'delivered'
# MAGIC GROUP BY COALESCE(p.product_category_name_english, 'unknown')
# MAGIC ORDER BY total_product_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_category_performance
# MAGIC ORDER BY total_product_revenue DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC # gold costumer analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_customer_analysis AS
# MAGIC SELECT
# MAGIC   customer_state,
# MAGIC   COUNT(DISTINCT customer_unique_id) AS total_unique_customers,
# MAGIC   COUNT(DISTINCT order_id) AS total_orders,
# MAGIC   ROUND(SUM(total_payment_value), 2) AS total_revenue,
# MAGIC   ROUND(AVG(total_payment_value), 2) AS avg_order_value,
# MAGIC   ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
# MAGIC   ROUND(AVG(avg_review_score), 2) AS avg_review_score,
# MAGIC   SUM(is_late) AS late_orders,
# MAGIC   ROUND(SUM(is_late) * 100.0 / COUNT(DISTINCT order_id), 2) AS late_rate
# MAGIC FROM workspace.olist_silver.silver_orders_enriched
# MAGIC WHERE order_status = 'delivered'
# MAGIC GROUP BY customer_state
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_customer_analysis
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC # gold review analysis 

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_review_analysis AS
# MAGIC SELECT
# MAGIC   satisfaction_category,
# MAGIC   review_score,
# MAGIC   COUNT(*) AS total_reviews,
# MAGIC   ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS review_percentage,
# MAGIC   SUM(has_comment) AS reviews_with_comment,
# MAGIC   ROUND(SUM(has_comment) * 100.0 / COUNT(*), 2) AS comment_rate,
# MAGIC   ROUND(AVG(review_answer_delay_days), 2) AS avg_answer_delay_days
# MAGIC FROM workspace.olist_silver.silver_order_reviews
# MAGIC GROUP BY satisfaction_category, review_score
# MAGIC ORDER BY review_score;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_review_analysis
# MAGIC ORDER BY review_score;

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold sellers analysis 

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.olist_gold.gold_seller_performance AS
# MAGIC SELECT
# MAGIC   s.seller_id,
# MAGIC   s.seller_city_clean AS seller_city,
# MAGIC   s.seller_state_clean AS seller_state,
# MAGIC   COUNT(DISTINCT oi.order_id) AS total_orders,
# MAGIC   COUNT(*) AS total_items_sold,
# MAGIC   COUNT(DISTINCT oi.product_id) AS total_products,
# MAGIC   ROUND(SUM(oi.price), 2) AS total_product_revenue,
# MAGIC   ROUND(SUM(oi.freight_value), 2) AS total_freight_value,
# MAGIC   ROUND(AVG(r.avg_review_score), 2) AS avg_review_score,
# MAGIC   SUM(o.is_late) AS late_orders,
# MAGIC   ROUND(SUM(o.is_late) * 100.0 / COUNT(DISTINCT oi.order_id), 2) AS late_rate
# MAGIC FROM workspace.olist_silver.silver_order_items oi
# MAGIC LEFT JOIN workspace.olist_silver.silver_sellers s
# MAGIC   ON oi.seller_id = s.seller_id
# MAGIC LEFT JOIN workspace.olist_silver.silver_orders o
# MAGIC   ON oi.order_id = o.order_id
# MAGIC LEFT JOIN (
# MAGIC   SELECT
# MAGIC     order_id,
# MAGIC     AVG(review_score) AS avg_review_score
# MAGIC   FROM workspace.olist_silver.silver_order_reviews
# MAGIC   GROUP BY order_id
# MAGIC ) r
# MAGIC   ON oi.order_id = r.order_id
# MAGIC WHERE o.order_status = 'delivered'
# MAGIC GROUP BY
# MAGIC   s.seller_id,
# MAGIC   s.seller_city_clean,
# MAGIC   s.seller_state_clean
# MAGIC ORDER BY total_product_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_gold.gold_seller_performance
# MAGIC ORDER BY total_product_revenue DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'gold_sales_by_month' AS table_name, COUNT(*) AS row_count FROM workspace.olist_gold.gold_sales_by_month
# MAGIC UNION ALL
# MAGIC SELECT 'gold_delivery_performance', COUNT(*) FROM workspace.olist_gold.gold_delivery_performance
# MAGIC UNION ALL
# MAGIC SELECT 'gold_payment_analysis', COUNT(*) FROM workspace.olist_gold.gold_payment_analysis
# MAGIC UNION ALL
# MAGIC SELECT 'gold_category_performance', COUNT(*) FROM workspace.olist_gold.gold_category_performance
# MAGIC UNION ALL
# MAGIC SELECT 'gold_customer_analysis', COUNT(*) FROM workspace.olist_gold.gold_customer_analysis
# MAGIC UNION ALL
# MAGIC SELECT 'gold_review_analysis', COUNT(*) FROM workspace.olist_gold.gold_review_analysis
# MAGIC UNION ALL
# MAGIC SELECT 'gold_seller_performance', COUNT(*) FROM workspace.olist_gold.gold_seller_performance;

# COMMAND ----------

# MAGIC %sql DESCRIBE HISTORY workspace.olist_gold.gold_sales_by_month

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.olist_gold.gold_sales_by_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE workspace.olist_gold.gold_sales_by_month;
# MAGIC OPTIMIZE workspace.olist_gold.gold_delivery_performance;
# MAGIC OPTIMIZE workspace.olist_gold.gold_payment_analysis;
# MAGIC OPTIMIZE workspace.olist_gold.gold_category_performance;
# MAGIC OPTIMIZE workspace.olist_gold.gold_customer_analysis;
# MAGIC OPTIMIZE workspace.olist_gold.gold_review_analysis;
# MAGIC OPTIMIZE workspace.olist_gold.gold_seller_performance;

# COMMAND ----------

# MAGIC %md
# MAGIC La couche Gold regroupe les tables analytiques destinées à l’exploitation métier. Les tables ont été construites à partir de la table centrale silver_orders_enriched et des tables Silver spécialisées. Elles permettent d’analyser les ventes mensuelles, les performances de livraison, les moyens de paiement, les catégories produits, les clients, les avis et les vendeurs. Un contrôle de volumétrie a été réalisé afin de vérifier que chaque table Gold contient des données. Les tables sont stockées au format Delta, ce qui permet de bénéficier de l’historique, de la fiabilité transactionnelle et des fonctionnalités d’optimisation.
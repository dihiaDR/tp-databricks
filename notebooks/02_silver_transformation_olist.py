# Databricks notebook source
from pyspark.sql.functions import col, to_date, datediff, when, current_timestamp

bronze_orders = spark.table("workspace.olist_bronze.bronze_orders")

silver_orders = (
    bronze_orders
    .select(
        col("order_id"),
        col("customer_id"),
        col("order_status"),

        col("order_purchase_timestamp"),
        col("order_approved_at"),
        col("order_delivered_carrier_date"),
        col("order_delivered_customer_date"),
        col("order_estimated_delivery_date"),

        col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        col("source_file"),
        col("source_system")
    )
    .withColumn("purchase_date", to_date(col("order_purchase_timestamp")))
    .withColumn("approved_date", to_date(col("order_approved_at")))
    .withColumn("delivered_carrier_date", to_date(col("order_delivered_carrier_date")))
    .withColumn("delivered_customer_date", to_date(col("order_delivered_customer_date")))
    .withColumn("estimated_delivery_date", to_date(col("order_estimated_delivery_date")))

    .withColumn(
        "delivery_days",
        datediff(col("delivered_customer_date"), col("purchase_date"))
    )
    .withColumn(
        "estimated_delivery_days",
        datediff(col("estimated_delivery_date"), col("purchase_date"))
    )
    .withColumn(
        "delay_days",
        datediff(col("delivered_customer_date"), col("estimated_delivery_date"))
    )
    .withColumn(
        "is_delivered",
        when(col("order_status") == "delivered", 1).otherwise(0)
    )
    .withColumn(
        "is_late",
        when(col("delay_days") > 0, 1).otherwise(0)
    )
    .withColumn(
        "silver_processing_timestamp",
        current_timestamp()
    )
    .dropDuplicates(["order_id"])
)

# COMMAND ----------

(
    silver_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_orders")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_orders
# MAGIC LIMIT 10;                                                                                                                                                                                      

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id
# MAGIC FROM workspace.olist_silver.silver_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   order_status,
# MAGIC   COUNT(*) AS total_orders,
# MAGIC   ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
# MAGIC   ROUND(AVG(delay_days), 2) AS avg_delay_days,
# MAGIC   SUM(is_late) AS late_orders
# MAGIC FROM workspace.olist_silver.silver_orders
# MAGIC GROUP BY order_status
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver customers
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import col, upper, lower, trim, current_timestamp

bronze_customers = spark.table("workspace.olist_bronze.bronze_customers")

silver_customers = (
    bronze_customers
    .select(
        col("customer_id"),
        col("customer_unique_id"),
        col("customer_zip_code_prefix"),
        col("customer_city"),
        col("customer_state"),
        col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        col("source_file"),
        col("source_system")
    )
    .withColumn("customer_city_clean", lower(trim(col("customer_city"))))
    .withColumn("customer_state_clean", upper(trim(col("customer_state"))))
    .withColumn("silver_processing_timestamp", current_timestamp())
    .dropDuplicates(["customer_id"])
)

(
    silver_customers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_customers")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_customers
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT customer_id) AS distinct_customer_id,
# MAGIC   COUNT(DISTINCT customer_unique_id) AS distinct_customer_unique_id,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
# MAGIC   SUM(CASE WHEN customer_unique_id IS NULL THEN 1 ELSE 0 END) AS null_customer_unique_id,
# MAGIC   SUM(CASE WHEN customer_city_clean IS NULL THEN 1 ELSE 0 END) AS null_customer_city,
# MAGIC   SUM(CASE WHEN customer_state_clean IS NULL THEN 1 ELSE 0 END) AS null_customer_state
# MAGIC FROM workspace.olist_silver.silver_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   customer_state_clean AS customer_state,
# MAGIC   COUNT(*) AS total_customers
# MAGIC FROM workspace.olist_silver.silver_customers
# MAGIC GROUP BY customer_state_clean
# MAGIC ORDER BY total_customers DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC La table silver_customers a été construite à partir de la table bronze_customers. Les champs de localisation ont été standardisés afin de faciliter les jointures et les analyses géographiques. Les villes ont été nettoyées avec trim/lower et les États avec trim/upper. La table conserve également les colonnes de traçabilité issues de la couche Bronze.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver order items
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, when

bronze_order_items = spark.table("workspace.olist_bronze.bronze_order_items")

silver_order_items = (
    bronze_order_items
    .select(
        col("order_id"),
        col("order_item_id"),
        col("product_id"),
        col("seller_id"),
        col("shipping_limit_date"),
        col("price"),
        col("freight_value"),
        col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        col("source_file"),
        col("source_system")
    )
    .withColumn(
        "item_total_value",
        col("price") + col("freight_value")
    )
    .withColumn(
        "is_valid_price",
        when(col("price") >= 0, 1).otherwise(0)
    )
    .withColumn(
        "is_valid_freight",
        when(col("freight_value") >= 0, 1).otherwise(0)
    )
    .withColumn(
        "silver_processing_timestamp",
        current_timestamp()
    )
    .dropDuplicates(["order_id", "order_item_id"])
)

(
    silver_order_items.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_order_items")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_order_items
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   COUNT(DISTINCT product_id) AS distinct_product_id,
# MAGIC   COUNT(DISTINCT seller_id) AS distinct_seller_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END) AS null_product_id,
# MAGIC   SUM(CASE WHEN seller_id IS NULL THEN 1 ELSE 0 END) AS null_seller_id,
# MAGIC   SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END) AS null_price,
# MAGIC   SUM(CASE WHEN freight_value IS NULL THEN 1 ELSE 0 END) AS null_freight_value,
# MAGIC   SUM(CASE WHEN price < 0 THEN 1 ELSE 0 END) AS negative_price,
# MAGIC   SUM(CASE WHEN freight_value < 0 THEN 1 ELSE 0 END) AS negative_freight_value
# MAGIC FROM workspace.olist_silver.silver_order_items;

# COMMAND ----------

# MAGIC %md
# MAGIC La table silver_order_items est exploitable.
# MAGIC Elle contient 112 650 lignes d’articles de commande.
# MAGIC Une commande pouvant contenir plusieurs articles, il est normal que le nombre de lignes soit supérieur au nombre de commandes distinctes.
# MAGIC Les clés order_id, product_id et seller_id sont complètes, et les montants price / freight_value ne présentent ni valeurs nulles ni valeurs négatives.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   ROUND(SUM(price), 2) AS total_product_revenue,
# MAGIC   ROUND(SUM(freight_value), 2) AS total_freight_value,
# MAGIC   ROUND(SUM(item_total_value), 2) AS total_item_value,
# MAGIC   ROUND(AVG(price), 2) AS avg_item_price,
# MAGIC   ROUND(AVG(freight_value), 2) AS avg_freight_value
# MAGIC FROM workspace.olist_silver.silver_order_items;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   product_id,
# MAGIC   COUNT(*) AS total_items_sold,
# MAGIC   ROUND(SUM(price), 2) AS total_revenue
# MAGIC FROM workspace.olist_silver.silver_order_items
# MAGIC GROUP BY product_id
# MAGIC ORDER BY total_items_sold DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC La table silver_order_items a été construite à partir de la table bronze_order_items. Elle conserve la granularité article, c’est-à-dire une ligne par article dans une commande. Des contrôles ont été ajoutés sur les prix et les frais de livraison afin de vérifier l’absence de valeurs négatives. Une colonne item_total_value a été créée pour représenter la valeur totale d’un article incluant son prix et ses frais de livraison.

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver order payments

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, when, lower, trim

bronze_order_payments = spark.table("workspace.olist_bronze.bronze_order_payments")

silver_order_payments = (
    bronze_order_payments
    .select(
        col("order_id"),
        col("payment_sequential"),
        col("payment_type"),
        col("payment_installments"),
        col("payment_value"),
        col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        col("source_file"),
        col("source_system")
    )
    .withColumn("payment_type_clean", lower(trim(col("payment_type"))))
    .withColumn(
        "is_valid_payment_value",
        when(col("payment_value") >= 0, 1).otherwise(0)
    )
    .withColumn(
        "is_installment_payment",
        when(col("payment_installments") > 1, 1).otherwise(0)
    )
    .withColumn(
        "silver_processing_timestamp",
        current_timestamp()
    )
    .dropDuplicates(["order_id", "payment_sequential"])
)

(
    silver_order_payments.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_order_payments")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_order_payments
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN payment_type_clean IS NULL THEN 1 ELSE 0 END) AS null_payment_type,
# MAGIC   SUM(CASE WHEN payment_value IS NULL THEN 1 ELSE 0 END) AS null_payment_value,
# MAGIC   SUM(CASE WHEN payment_value < 0 THEN 1 ELSE 0 END) AS negative_payment_value,
# MAGIC   SUM(CASE WHEN payment_installments IS NULL THEN 1 ELSE 0 END) AS null_payment_installments,
# MAGIC   SUM(CASE WHEN payment_installments < 0 THEN 1 ELSE 0 END) AS negative_payment_installments
# MAGIC FROM workspace.olist_silver.silver_order_payments;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   payment_type_clean,
# MAGIC   COUNT(*) AS total_payments,
# MAGIC   COUNT(DISTINCT order_id) AS total_orders,
# MAGIC   ROUND(SUM(payment_value), 2) AS total_payment_value,
# MAGIC   ROUND(AVG(payment_value), 2) AS avg_payment_value,
# MAGIC   ROUND(AVG(payment_installments), 2) AS avg_installments
# MAGIC FROM workspace.olist_silver.silver_order_payments
# MAGIC GROUP BY payment_type_clean
# MAGIC ORDER BY total_payment_value DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   order_id,
# MAGIC   COUNT(*) AS number_of_payments,
# MAGIC   ROUND(SUM(payment_value), 2) AS total_payment_value
# MAGIC FROM workspace.olist_silver.silver_order_payments
# MAGIC GROUP BY order_id
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY number_of_payments DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC La table silver_order_payments a été construite à partir de la table bronze_order_payments. Elle conserve la granularité paiement, ce qui signifie qu’une commande peut être associée à plusieurs lignes de paiement. Les types de paiement ont été standardisés, les montants ont été contrôlés afin d’identifier d’éventuelles valeurs nulles ou négatives, et des indicateurs techniques ont été ajoutés pour distinguer les paiements en plusieurs fois.

# COMMAND ----------

# MAGIC %md
# MAGIC - La carte bancaire est le moyen de paiement dominant : 76 795 paiements, soit 12 542 084.19 de valeur totale.
# MAGIC - Le boleto arrive ensuite avec 19 784 paiements.
# MAGIC - Les vouchers sont moins nombreux mais intéressants, car certaines commandes peuvent avoir beaucoup de lignes de paiement.
# MAGIC - Certaines commandes ont plusieurs paiements, jusqu’à 29 paiements pour une même commande.

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver order reviews

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, when, datediff, to_date, trim

bronze_order_reviews = spark.table("workspace.olist_bronze.bronze_order_reviews")

silver_order_reviews = (
    bronze_order_reviews
    .select(
        col("review_id"),
        col("order_id"),
        col("review_score"),
        col("review_comment_title"),
        col("review_comment_message"),
        col("review_creation_date"),
        col("review_answer_timestamp"),
        col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        col("source_file"),
        col("source_system")
    )
    .withColumn("review_creation_dt", to_date(col("review_creation_date")))
    .withColumn("review_answer_dt", to_date(col("review_answer_timestamp")))
    .withColumn(
        "review_answer_delay_days",
        datediff(col("review_answer_dt"), col("review_creation_dt"))
    )
    .withColumn(
        "satisfaction_category",
        when(col("review_score") <= 2, "negative")
        .when(col("review_score") == 3, "neutral")
        .when(col("review_score") >= 4, "positive")
        .otherwise("unknown")
    )
    .withColumn(
        "is_negative_review",
        when(col("review_score") <= 2, 1).otherwise(0)
    )
    .withColumn(
        "is_positive_review",
        when(col("review_score") >= 4, 1).otherwise(0)
    )
    .withColumn(
        "has_comment",
        when(
            (col("review_comment_message").isNotNull()) &
            (trim(col("review_comment_message")) != ""),
            1
        ).otherwise(0)
    )
    .withColumn("silver_processing_timestamp", current_timestamp())
    .dropDuplicates(["review_id", "order_id"])
)

(
    silver_order_reviews.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_order_reviews")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_order_reviews
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT review_id) AS distinct_review_id,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   SUM(CASE WHEN review_id IS NULL THEN 1 ELSE 0 END) AS null_review_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN review_score IS NULL THEN 1 ELSE 0 END) AS null_review_score,
# MAGIC   SUM(CASE WHEN review_score < 1 OR review_score > 5 THEN 1 ELSE 0 END) AS invalid_review_score
# MAGIC FROM workspace.olist_silver.silver_order_reviews;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   review_score,
# MAGIC   COUNT(*) AS total_reviews
# MAGIC FROM workspace.olist_silver.silver_order_reviews
# MAGIC GROUP BY review_score
# MAGIC ORDER BY review_score;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   satisfaction_category,
# MAGIC   COUNT(*) AS total_reviews,
# MAGIC   ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS percentage
# MAGIC FROM workspace.olist_silver.silver_order_reviews
# MAGIC GROUP BY satisfaction_category
# MAGIC ORDER BY total_reviews DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   has_comment,
# MAGIC   COUNT(*) AS total_reviews
# MAGIC FROM workspace.olist_silver.silver_order_reviews
# MAGIC GROUP BY has_comment;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC La table silver_order_reviews a été créée à partir de bronze_order_reviews afin de préparer l’analyse de la satisfaction client. Les notes ont été contrôlées pour vérifier qu’elles appartiennent bien à l’échelle attendue de 1 à 5. Une catégorie de satisfaction a été ajoutée afin de distinguer les avis négatifs, neutres et positifs. Un indicateur has_comment permet également d’identifier les avis contenant un commentaire textuel.

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver products

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lower, trim, when

bronze_products = spark.table("workspace.olist_bronze.bronze_products")
bronze_translation = spark.table("workspace.olist_bronze.bronze_product_category_translation")

silver_products = (
    bronze_products.alias("p")
    .join(
        bronze_translation.alias("t"),
        on="product_category_name",
        how="left"
    )
    .select(
        col("p.product_id"),
        lower(trim(col("p.product_category_name"))).alias("product_category_name"),
        lower(trim(col("t.product_category_name_english"))).alias("product_category_name_english"),

        col("p.product_name_lenght").alias("product_name_length"),
        col("p.product_description_lenght").alias("product_description_length"),
        col("p.product_photos_qty"),

        col("p.product_weight_g"),
        col("p.product_length_cm"),
        col("p.product_height_cm"),
        col("p.product_width_cm"),

        col("p.ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        col("p.source_file"),
        col("p.source_system")
    )
    .withColumn(
        "product_volume_cm3",
        col("product_length_cm") * col("product_height_cm") * col("product_width_cm")
    )
    .withColumn(
        "has_category_translation",
        when(col("product_category_name_english").isNotNull(), 1).otherwise(0)
    )
    .withColumn("silver_processing_timestamp", current_timestamp())
    .dropDuplicates(["product_id"])
)

(
    silver_products.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_products")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_products
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT product_id) AS distinct_product_id,
# MAGIC   SUM(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END) AS null_product_id,
# MAGIC   SUM(CASE WHEN product_category_name IS NULL THEN 1 ELSE 0 END) AS null_category,
# MAGIC   SUM(CASE WHEN product_category_name_english IS NULL THEN 1 ELSE 0 END) AS null_category_translation,
# MAGIC   SUM(CASE WHEN product_weight_g < 0 THEN 1 ELSE 0 END) AS negative_weight,
# MAGIC   SUM(CASE WHEN product_volume_cm3 < 0 THEN 1 ELSE 0 END) AS negative_volume
# MAGIC FROM workspace.olist_silver.silver_products;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   product_category_name_english,
# MAGIC   COUNT(*) AS total_products
# MAGIC FROM workspace.olist_silver.silver_products
# MAGIC GROUP BY product_category_name_english
# MAGIC ORDER BY total_products DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   product_category_name,
# MAGIC   COUNT(*) AS total_products
# MAGIC FROM workspace.olist_silver.silver_products
# MAGIC WHERE product_category_name_english IS NULL
# MAGIC GROUP BY product_category_name
# MAGIC ORDER BY total_products DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Certaines catégories produits ne disposent pas de traduction anglaise. Ces cas sont conservés dans la table Silver afin de ne pas perdre d’information, mais ils seront identifiés dans les analyses Gold grâce à l’indicateur has_category_translation.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver sellers

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lower, upper, trim

bronze_sellers = spark.table("workspace.olist_bronze.bronze_sellers")

silver_sellers = (
    bronze_sellers
    .select(
        col("seller_id"),
        col("seller_zip_code_prefix"),
        col("seller_city"),
        col("seller_state"),
        col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        col("source_file"),
        col("source_system")
    )
    .withColumn("seller_city_clean", lower(trim(col("seller_city"))))
    .withColumn("seller_state_clean", upper(trim(col("seller_state"))))
    .withColumn("silver_processing_timestamp", current_timestamp())
    .dropDuplicates(["seller_id"])
)

(
    silver_sellers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_sellers")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_sellers
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT seller_id) AS distinct_seller_id,
# MAGIC   SUM(CASE WHEN seller_id IS NULL THEN 1 ELSE 0 END) AS null_seller_id,
# MAGIC   SUM(CASE WHEN seller_city_clean IS NULL THEN 1 ELSE 0 END) AS null_seller_city,
# MAGIC   SUM(CASE WHEN seller_state_clean IS NULL THEN 1 ELSE 0 END) AS null_seller_state
# MAGIC FROM workspace.olist_silver.silver_sellers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   seller_state_clean AS seller_state,
# MAGIC   COUNT(*) AS total_sellers
# MAGIC FROM workspace.olist_silver.silver_sellers
# MAGIC GROUP BY seller_state_clean
# MAGIC ORDER BY total_sellers DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC La table silver_sellers a été construite à partir de la table bronze_sellers. Les champs de localisation des vendeurs ont été standardisés en nettoyant les villes et les États, afin de faciliter les futures analyses géographiques et les jointures avec les commandes.

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver geolocation

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lower, upper, trim, avg

bronze_geolocation = spark.table("workspace.olist_bronze.bronze_geolocation")

silver_geolocation = (
    bronze_geolocation
    .withColumn("geolocation_city_clean", lower(trim(col("geolocation_city"))))
    .withColumn("geolocation_state_clean", upper(trim(col("geolocation_state"))))
    .groupBy(
        col("geolocation_zip_code_prefix"),
        col("geolocation_city_clean"),
        col("geolocation_state_clean")
    )
    .agg(
        avg(col("geolocation_lat")).alias("avg_geolocation_lat"),
        avg(col("geolocation_lng")).alias("avg_geolocation_lng")
    )
    .withColumn("silver_processing_timestamp", current_timestamp())
)

(
    silver_geolocation.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_geolocation")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.olist_silver.silver_geolocation
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT geolocation_zip_code_prefix) AS distinct_zip_code_prefix,
# MAGIC   SUM(CASE WHEN geolocation_zip_code_prefix IS NULL THEN 1 ELSE 0 END) AS null_zip_code_prefix,
# MAGIC   SUM(CASE WHEN geolocation_city_clean IS NULL THEN 1 ELSE 0 END) AS null_city,
# MAGIC   SUM(CASE WHEN geolocation_state_clean IS NULL THEN 1 ELSE 0 END) AS null_state,
# MAGIC   SUM(CASE WHEN avg_geolocation_lat IS NULL THEN 1 ELSE 0 END) AS null_lat,
# MAGIC   SUM(CASE WHEN avg_geolocation_lng IS NULL THEN 1 ELSE 0 END) AS null_lng
# MAGIC FROM workspace.olist_silver.silver_geolocation;

# COMMAND ----------

# MAGIC %md
# MAGIC # silver_orders_enriched
# MAGIC
# MAGIC 1. Agréger les paiements par order_id
# MAGIC 2. Agréger les articles par order_id
# MAGIC 3. Agréger les avis par order_id
# MAGIC 4. Joindre tout à orders

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, countDistinct, sum as spark_sum, avg, max as spark_max,
    first, round as spark_round, current_timestamp
)

payments_agg = (
    spark.table("workspace.olist_silver.silver_order_payments")
    .groupBy("order_id")
    .agg(
        spark_sum("payment_value").alias("total_payment_value"),
        count("*").alias("number_of_payments"),
        first("payment_type_clean").alias("main_payment_type"),
        avg("payment_installments").alias("avg_payment_installments"),
        spark_max("is_installment_payment").alias("has_installment_payment")
    )
)

items_agg = (
    spark.table("workspace.olist_silver.silver_order_items")
    .groupBy("order_id")
    .agg(
        count("*").alias("total_items"),
        countDistinct("product_id").alias("distinct_products"),
        countDistinct("seller_id").alias("distinct_sellers"),
        spark_sum("price").alias("total_products_value"),
        spark_sum("freight_value").alias("total_freight_value"),
        spark_sum("item_total_value").alias("total_items_value")
    )
)

reviews_agg = (
    spark.table("workspace.olist_silver.silver_order_reviews")
    .groupBy("order_id")
    .agg(
        avg("review_score").alias("avg_review_score"),
        spark_max("is_negative_review").alias("has_negative_review"),
        spark_max("is_positive_review").alias("has_positive_review"),
        spark_max("has_comment").alias("has_review_comment")
    )
)


orders = spark.table("workspace.olist_silver.silver_orders")
customers = spark.table("workspace.olist_silver.silver_customers")

silver_orders_enriched = (
    orders.alias("o")
    .join(customers.alias("c"), on="customer_id", how="left")
    .join(payments_agg.alias("p"), on="order_id", how="left")
    .join(items_agg.alias("i"), on="order_id", how="left")
    .join(reviews_agg.alias("r"), on="order_id", how="left")
    .select(
        col("o.order_id"),
        col("o.customer_id"),
        col("c.customer_unique_id"),
        col("c.customer_city_clean").alias("customer_city"),
        col("c.customer_state_clean").alias("customer_state"),

        col("o.order_status"),
        col("o.purchase_date"),
        col("o.approved_date"),
        col("o.delivered_customer_date"),
        col("o.estimated_delivery_date"),
        col("o.delivery_days"),
        col("o.estimated_delivery_days"),
        col("o.delay_days"),
        col("o.is_delivered"),
        col("o.is_late"),

        col("p.total_payment_value"),
        col("p.number_of_payments"),
        col("p.main_payment_type"),
        col("p.avg_payment_installments"),
        col("p.has_installment_payment"),

        col("i.total_items"),
        col("i.distinct_products"),
        col("i.distinct_sellers"),
        col("i.total_products_value"),
        col("i.total_freight_value"),
        col("i.total_items_value"),

        col("r.avg_review_score"),
        col("r.has_negative_review"),
        col("r.has_positive_review"),
        col("r.has_review_comment"),

        col("o.source_system"),
        col("o.source_file"),
        current_timestamp().alias("silver_processing_timestamp")
    )
)

(
    silver_orders_enriched.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .saveAsTable("workspace.olist_silver.silver_orders_enriched")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT order_id) AS distinct_order_id,
# MAGIC   SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_id,
# MAGIC   SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
# MAGIC   SUM(CASE WHEN total_payment_value IS NULL THEN 1 ELSE 0 END) AS orders_without_payment,
# MAGIC   SUM(CASE WHEN total_items IS NULL THEN 1 ELSE 0 END) AS orders_without_items,
# MAGIC   SUM(CASE WHEN avg_review_score IS NULL THEN 1 ELSE 0 END) AS orders_without_review
# MAGIC FROM workspace.olist_silver.silver_orders_enriched;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   order_status,
# MAGIC   COUNT(*) AS total_orders,
# MAGIC   ROUND(SUM(total_payment_value), 2) AS total_revenue,
# MAGIC   ROUND(AVG(total_payment_value), 2) AS avg_order_value,
# MAGIC   ROUND(AVG(avg_review_score), 2) AS avg_review_score,
# MAGIC   ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
# MAGIC   SUM(is_late) AS late_orders
# MAGIC FROM workspace.olist_silver.silver_orders_enriched
# MAGIC GROUP BY order_status
# MAGIC ORDER BY total_orders DESC;
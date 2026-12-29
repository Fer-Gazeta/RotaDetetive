# Databricks notebook source
spark.sql("""
    SHOW TBLPROPERTIES workspace.gold.fato_rota_clima
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL workspace.gold.fato_rota_clima
""").display()

# COMMAND ----------


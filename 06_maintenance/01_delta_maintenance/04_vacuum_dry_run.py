# Databricks notebook source
spark.sql("""
    VACUUM workspace.gold.fato_rota_clima DRY RUN
""").show(truncate=False)

# COMMAND ----------


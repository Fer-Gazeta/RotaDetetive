# Databricks notebook source
historico = spark.sql("""
    DESCRIBE HISTORY workspace.gold.fato_rota_clima
""")

display(
    historico.select(
        "version",
        "timestamp",
        "operation"
    )
)

# COMMAND ----------

VERSAO_ANTERIOR = 0  # Substitua pela versão desejada

df_versao_anterior = spark.sql(f"""
    SELECT *
    FROM workspace.gold.fato_rota_clima
    VERSION AS OF {VERSAO_ANTERIOR}
""")

display(df_versao_anterior)

# COMMAND ----------

df_atual = spark.table("workspace.gold.fato_rota_clima")

print("Registros da versão anterior:", df_versao_anterior.count())
print("Registros da versão atual:", df_atual.count())

# COMMAND ----------


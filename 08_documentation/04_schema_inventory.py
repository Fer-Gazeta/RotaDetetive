# Databricks notebook source
from pyspark.sql import functions as F

camadas = ["bronze", "silver", "gold"]

inventario = []

for camada in camadas:

    tabelas = spark.sql(
        f"SHOW TABLES IN workspace.{camada}"
    ).collect()

    for tabela in tabelas:

        nome_tabela = tabela["tableName"]

        caminho = f"workspace.{camada}.{nome_tabela}"

        colunas = spark.sql(
            f"DESCRIBE TABLE {caminho}"
        ).collect()

        for coluna in colunas:

            nome_coluna = coluna["col_name"]
            tipo = coluna["data_type"]

            if nome_coluna and not nome_coluna.startswith("#"):

                inventario.append((
                    camada.upper(),
                    nome_tabela,
                    nome_coluna,
                    tipo
                ))

df_inventario = spark.createDataFrame(
    inventario,
    [
        "camada",
        "tabela",
        "coluna",
        "tipo_dado"
    ]
)

display(df_inventario)

# COMMAND ----------

df_inventario.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.gold.documentation_schema"
    )

print("Inventário de dados salvo com sucesso!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     camada,
# MAGIC     tabela,
# MAGIC     coluna,
# MAGIC     tipo_dado
# MAGIC FROM workspace.gold.documentation_schema
# MAGIC ORDER BY camada, tabela, coluna;

# COMMAND ----------


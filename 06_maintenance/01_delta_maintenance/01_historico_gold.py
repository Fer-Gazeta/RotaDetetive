# Databricks notebook source
# MAGIC %md
# MAGIC # Importação das bibliotecas

# COMMAND ----------

# Importa as funções nativas do PySpark.
# Neste notebook, a biblioteca é importada, mas não é utilizada
# diretamente nas operações apresentadas.
from pyspark.sql import functions as F

# Define o nome completo da tabela que terá seu histórico consultado.
# O caminho segue o padrão catálogo.schema.tabela:
# workspace = catálogo
# gold      = schema
# fato_rota_clima = tabela
TABELA = "workspace.gold.fato_rota_clima"

# Executa o comando DESCRIBE HISTORY para consultar
# o histórico de operações realizadas na tabela Delta.

# O histórico pode apresentar informações como:
# - Tipo da operação executada.
# - Data e horário da operação.
# - Usuário responsável.
# - Parâmetros utilizados.
# - Métricas da operação, quando disponíveis.

# O resultado é armazenado em um DataFrame Spark.
historico = spark.sql(f"""
    DESCRIBE HISTORY {TABELA}
""")

# Exibe o DataFrame com o histórico das operações da tabela.
# Permite acompanhar as alterações realizadas ao longo do tempo,
# como operações de WRITE, MERGE e outras operações Delta.
display(historico)

# COMMAND ----------


# Databricks notebook source
# MAGIC %md
# MAGIC # Consulta ao histórico de versões

# COMMAND ----------

# Consulta o histórico de operações da tabela fato_rota_clima.
# O comando DESCRIBE HISTORY retorna as versões disponíveis
# e informações sobre as operações realizadas na tabela Delta.
historico = spark.sql("""
    DESCRIBE HISTORY workspace.gold.fato_rota_clima
""")

# Exibe somente as principais informações do histórico:
# version   = número da versão da tabela;
# timestamp = data e horário da operação;
# operation = tipo de operação executada.
display(
    historico.select(
        "version",
        "timestamp",
        "operation"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Recuperação de uma versão anterior

# COMMAND ----------

# Define qual versão anterior da tabela será consultada.
# O valor 0 representa a versão inicial registrada no histórico.
# Substitua esse número pela versão que deseja analisar.
VERSAO_ANTERIOR = 0  # Substitua pela versão desejada

# Consulta os dados da tabela exatamente na versão informada.
# O VERSION AS OF permite acessar uma versão histórica
# sem alterar a versão atual da tabela.
df_versao_anterior = spark.sql(f"""
    SELECT *
    FROM workspace.gold.fato_rota_clima
    VERSION AS OF {VERSAO_ANTERIOR}
""")

# Exibe os registros recuperados da versão anterior.
display(df_versao_anterior)

# COMMAND ----------

# MAGIC %md
# MAGIC # Comparação entre a versão anterior e a atual

# COMMAND ----------

# Carrega a versão atual da tabela fato_rota_clima.
df_atual = spark.table("workspace.gold.fato_rota_clima")

# Conta e apresenta a quantidade de registros
# existentes na versão histórica consultada.
print("Registros da versão anterior:", df_versao_anterior.count())

# Conta e apresenta a quantidade de registros
# existentes na versão atual da tabela.
print("Registros da versão atual:", df_atual.count())

# COMMAND ----------


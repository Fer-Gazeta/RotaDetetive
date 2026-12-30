# Databricks notebook source
# MAGIC %md
# MAGIC # Consulta às propriedades da tabela

# COMMAND ----------

# Consulta as propriedades configuradas na tabela Delta.

# O comando SHOW TBLPROPERTIES permite visualizar propriedades
# e configurações associadas à tabela.

# Essas informações podem incluir configurações específicas
# de retenção, caso tenham sido definidas.

# O método show(truncate=False) apresenta os valores completos,
# evitando que informações sejam cortadas na exibição.
spark.sql("""
    SHOW TBLPROPERTIES workspace.gold.fato_rota_clima
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # Consulta aos detalhes da tabela

# COMMAND ----------

# Consulta os detalhes técnicos da tabela Delta.

# O comando DESCRIBE DETAIL apresenta informações como:
# - Formato de armazenamento.
# - Localização física dos arquivos.
# - Quantidade de arquivos.
# - Tamanho total armazenado.
# - Particionamento, quando existente.
# - Propriedades e recursos da tabela.

# O método display() apresenta o resultado diretamente
# na interface do Databricks.
spark.sql("""
    DESCRIBE DETAIL workspace.gold.fato_rota_clima
""").display()

# COMMAND ----------


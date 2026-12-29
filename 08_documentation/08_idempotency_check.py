# Databricks notebook source
from pyspark.sql import functions as F

tabelas = {
    "MUNICIPIOS": (
        "workspace.silver.slv_municipios",
        ["municipio_id"]
    ),

    "ROTAS": (
        "workspace.silver.slv_rotas",
        ["origem_id", "destino_id"]
    ),

    "CLIMA": (
        "workspace.silver.slv_clima_horario",
        ["municipio_id", "data_hora"]
    )
}

for nome, (tabela, chaves) in tabelas.items():

    df = spark.table(tabela)

    total_registros = df.count()

    total_unicos = (
        df.select(*chaves)
        .distinct()
        .count()
    )

    duplicados = total_registros - total_unicos

    print(f"\n===== {nome} =====")
    print("Total de registros:", total_registros)
    print("Registros únicos:", total_unicos)
    print("Duplicidades:", duplicados)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Processamento incremental

# COMMAND ----------

tabelas = [
    "workspace.silver.slv_municipios",
    "workspace.silver.slv_rotas",
    "workspace.silver.slv_clima_horario"
]

for tabela in tabelas:

    print(f"\n===== {tabela} =====")

    df = spark.table(tabela)

    df.select(
        F.countDistinct("_batch_id").alias("total_batches"),
        F.min("_ingestion_timestamp").alias("primeira_ingestao"),
        F.max("_ingestion_timestamp").alias("ultima_ingestao")
    ).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## # Investigando o histórico de execução das tabelas Silver

# COMMAND ----------

tabelas = [
    "workspace.silver.slv_municipios",
    "workspace.silver.slv_rotas",
    "workspace.silver.slv_clima_horario"
]

for tabela in tabelas:

    print(f"\n===== {tabela} =====")

    historico = spark.sql(f"""
        DESCRIBE HISTORY {tabela}
    """)

    display(
        historico.select(
            "version",
            "timestamp",
            "operation",
            "operationParameters"
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificar a estratégia de gravação da Bronze

# COMMAND ----------

tabelas = [
    "workspace.bronze.brz_municipios",
    "workspace.bronze.brz_rotas",
    "workspace.bronze.brz_clima"
]

for tabela in tabelas:

    print(f"\n===== {tabela} =====")

    historico = spark.sql(f"""
        DESCRIBE HISTORY {tabela}
    """)

    display(
        historico.select(
            "version",
            "timestamp",
            "operation",
            "operationParameters"
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compara quantidade de registros na Bronze com a Silver

# COMMAND ----------

tabelas = {
    "MUNICIPIOS": {
        "bronze": "workspace.bronze.brz_municipios",
        "silver": "workspace.silver.slv_municipios"
    },
    "ROTAS": {
        "bronze": "workspace.bronze.brz_rotas",
        "silver": "workspace.silver.slv_rotas"
    },
    "CLIMA": {
        "bronze": "workspace.bronze.brz_clima",
        "silver": "workspace.silver.slv_clima_horario"
    }
}

for nome, tabelas_camadas in tabelas.items():

    qtd_bronze = spark.table(
        tabelas_camadas["bronze"]
    ).count()

    qtd_silver = spark.table(
        tabelas_camadas["silver"]
    ).count()

    print(f"\n===== {nome} =====")
    print("Bronze:", qtd_bronze)
    print("Silver:", qtd_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Investigando os Arquivos de origem

# COMMAND ----------

tabelas = [
    "workspace.bronze.brz_municipios",
    "workspace.bronze.brz_rotas",
    "workspace.bronze.brz_clima"
]

for tabela in tabelas:

    print(f"\n===== {tabela} =====")

    df = spark.table(tabela)

    display(
        df.groupBy(
            "_source_file",
            "_batch_id"
        )
        .count()
        .orderBy("_source_file")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificando consistência dis arquivos de clima

# COMMAND ----------

df_clima_bronze = spark.table(
    "workspace.bronze.brz_clima"
)

display(
    df_clima_bronze
    .groupBy("_source_file", "_batch_id")
    .count()
    .orderBy("_source_file")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificando Integridade dos lotes

# COMMAND ----------

from pyspark.sql import functions as F

tabelas = [
    "workspace.bronze.brz_municipios",
    "workspace.bronze.brz_rotas",
    "workspace.bronze.brz_clima"
]

for tabela in tabelas:

    df = spark.table(tabela)

    print(f"\n===== {tabela} =====")

    df.select(
        F.count("*").alias("total_registros"),
        F.countDistinct("_source_file").alias("total_arquivos"),
        F.countDistinct("_batch_id").alias("total_batches"),
        F.sum(
            F.when(
                F.col("_batch_id").isNull(), 1
            ).otherwise(0)
        ).alias("batches_nulos"),
        F.sum(
            F.when(
                F.col("_source_file").isNull(), 1
            ).otherwise(0)
        ).alias("arquivos_nulos")
    ).show(truncate=False)

# COMMAND ----------


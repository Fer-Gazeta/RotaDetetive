# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from datetime import datetime

print("Bibliotecas carregadas!")
print("Spark:", spark.version)

# COMMAND ----------

CATALOG = "workspace"

SCHEMA = "bronze"

BASE_VOLUME = (
    "/Volumes/workspace/bronze/landing/"
)

TABLES = {
    "municipios_ibge": {
        "table": "brz_municipios",
        "source": "IBGE"
    },

    "rotas_osrm": {
        "table": "brz_rotas",
        "source": "OSRM"
    },

    "clima_openmeteo": {
        "table": "brz_clima",
        "source": "OPEN_METEO"
    }
}

print("Configurações carregadas!")

# COMMAND ----------

def listar_json(path):

    arquivos = []

    conteudo = dbutils.fs.ls(path)

    for item in conteudo:

        if item.isDir():

            arquivos.extend(
                listar_json(item.path)
            )

        elif (
            item.path.endswith(".json")
            and not item.path.endswith(".metadata.json")
        ):

            arquivos.append(item.path)

    return arquivos

# COMMAND ----------

for entidade in TABLES:

    path = BASE_VOLUME + entidade + "/"

    arquivos = listar_json(path)

    print("\nEntidade:", entidade)
    print("Arquivos encontrados:", len(arquivos))

    for arquivo in arquivos:
        print(arquivo)

# COMMAND ----------

def preparar_bronze(
    arquivos,
    source_system
):

    if not arquivos:
        raise ValueError(
            f"Nenhum arquivo encontrado para {source_system}"
        )

    # Leitura dos JSONs originais
    df = (
        spark.read
        .option("multiLine", "true")
        .option("mode", "PERMISSIVE")
        .json(arquivos)
    )

    # Identificar as colunas originais
    colunas_originais = df.columns

    # Metadados técnicos
    df = (
        df
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path")
        )
        .withColumn(
            "_source_system",
            F.lit(source_system)
        )
        .withColumn(
            "_batch_id",
            F.regexp_extract(
                F.col("_source_file"),
                r"([^/]+)\.json$",
                1
            )
        )
        .withColumn(
            "_extraction_year",
            F.regexp_extract(
                F.col("_source_file"),
                r"year=(\d+)",
                1
            ).cast("int")
        )
        .withColumn(
            "_extraction_month",
            F.regexp_extract(
                F.col("_source_file"),
                r"month=(\d+)",
                1
            ).cast("int")
        )
        .withColumn(
            "_extraction_day",
            F.regexp_extract(
                F.col("_source_file"),
                r"day=(\d+)",
                1
            ).cast("int")
        )
    )

    # Data de extração
    df = df.withColumn(
        "_extraction_date",
        F.to_date(
            F.concat_ws(
                "-",
                F.col("_extraction_year"),
                F.lpad(
                    F.col("_extraction_month").cast("string"),
                    2,
                    "0"
                ),
                F.lpad(
                    F.col("_extraction_day").cast("string"),
                    2,
                    "0"
                )
            )
        )
    )

    # Hash técnico para identificar reprocessamentos
    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(
                    *[
                        F.col(c)
                        for c in colunas_originais
                    ]
                )
            ),
            256
        )
    )

    return df

# COMMAND ----------

def gravar_delta_bronze(
    df,
    table_name
):

    full_table_name = (
        f"{CATALOG}.{SCHEMA}.{table_name}"
    )

    if not spark.catalog.tableExists(full_table_name):

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(full_table_name)
        )

        print(
            "Tabela criada:",
            full_table_name
        )

    else:

        delta_table = DeltaTable.forName(
            spark,
            full_table_name
        )

        (
            delta_table.alias("target")
            .merge(
                df.alias("source"),
                """
                target._source_file = source._source_file
                AND target._record_hash = source._record_hash
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

# COMMAND ----------

resultados_bronze = []

for entidade, config in TABLES.items():

    print("\n================================")
    print("PROCESSANDO:", entidade)
    print("================================")

    path = BASE_VOLUME + entidade + "/"

    arquivos = listar_json(path)

    print("Arquivos encontrados:", len(arquivos))

    if not arquivos:
        print("Nenhum arquivo para processar.")
        continue

    df_bronze = preparar_bronze(
        arquivos=arquivos,
        source_system=config["source"]
    )

    print("Schema recebido:")
    df_bronze.printSchema()

    total_registros = df_bronze.count()

    gravar_delta_bronze(
        df=df_bronze,
        table_name=config["table"]
    )

    resultados_bronze.append({
        "entidade": entidade,
        "tabela": config["table"],
        "registros_lidos": total_registros
    })

    print("Registros processados:", total_registros)

print("\n===== BRONZE FINALIZADA =====")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'MUNICIPIOS' AS entidade,
# MAGIC     COUNT(*) AS quantidade
# MAGIC FROM workspace.bronze.brz_municipios
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'ROTAS',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.bronze.brz_rotas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'CLIMA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.bronze.brz_clima;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.brz_municipios
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.brz_rotas;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.brz_clima
# MAGIC LIMIT 2;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.bronze.brz_clima;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.bronze.brz_clima;

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Relatório de Carga Bronze — RotaDetetive
# MAGIC %md
# MAGIC # Carga Bronze do RotaDetetive — Execução de 28/12/2026
# MAGIC
# MAGIC A camada bronze do projeto RotaDetetive foi carregada com sucesso em 28/12/2026: 10 arquivos JSON de 3 fontes externas (IBGE, OSRM e Open-Meteo) foram processados e gravados em 3 tabelas Delta no catálogo `workspace`, schema `bronze` — `brz_municipios` (645 registros), `brz_rotas` (5) e `brz_clima` (4). Todos os registros carregam metadados técnicos completos (timestamp de ingestão, arquivo de origem, sistema-fonte, batch, data de extração e hash do registro), e a gravação usa MERGE idempotente pela combinação `_source_file` + `_record_hash`, permitindo reprocessamentos sem duplicar dados.
# MAGIC
# MAGIC ## Volume ingerido
# MAGIC
# MAGIC O lote único de 28/12/2026 concentrou 10 arquivos no landing volume: 1 arquivo de municípios do IBGE, 5 respostas de rota do OSRM e 4 consultas de clima do Open-Meteo, todos em `year=2026/month=12/day=28`. A distribuição de registros por tabela ficou: MUNICIPIOS 645, ROTAS 5, CLIMA 4.
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/4cb8ed00-1769-400e-9cb6-6ff52737f842/visualization/14d67125-fd95-4ffa-a614-b68a2b5ad0f3
# MAGIC :::
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/4cb8ed00-1769-400e-9cb6-6ff52737f842/result/0
# MAGIC :::
# MAGIC
# MAGIC A assimetria de volumes é esperada: municípios chegam como uma listagem completa, enquanto cada registro de rota e de clima corresponde a uma resposta individual da API de origem.
# MAGIC
# MAGIC ## Municípios (IBGE)
# MAGIC
# MAGIC A tabela `brz_municipios` contém os 645 municípios do estado de São Paulo, com 645 IDs IBGE distintos — cobertura integral do estado, sem duplicatas. O schema preserva a hierarquia territorial do IBGE em structs aninhados (município → microrregião → mesorregião → UF → região, além das regiões imediata e intermediária).
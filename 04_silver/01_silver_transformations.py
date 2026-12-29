# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

from datetime import datetime

CATALOG = "workspace"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

BASE_VOLUME = "/Volumes/workspace/bronze/landing/"

print("Silver inicializada!")

# COMMAND ----------

dbutils.widgets.dropdown(
    "modo_carga",
    "incremental",
    ["incremental", "full"],
    "Modo de carga"
)

modo_carga = dbutils.widgets.get("modo_carga")

print("Modo selecionado:", modo_carga)

# COMMAND ----------

def listar_metadados(path):

    arquivos = []

    for item in dbutils.fs.ls(path):

        if item.isDir():

            arquivos.extend(
                listar_metadados(item.path)
            )

        elif item.path.endswith(".metadata.json"):

            arquivos.append(item.path)

    return arquivos

# COMMAND ----------

def carregar_metadados(entidade):

    path = BASE_VOLUME + entidade + "/"

    arquivos = listar_metadados(path)

    if not arquivos:
        raise ValueError(
            f"Nenhum metadado encontrado: {entidade}"
        )

    df = (
        spark.read
        .option("multiLine", "true")
        .json(arquivos)
    )

    return df

# COMMAND ----------

metadata_osrm = carregar_metadados(
    "rotas_osrm"
)

metadata_clima = carregar_metadados(
    "clima_openmeteo"
)

display(metadata_osrm)
display(metadata_clima)

# COMMAND ----------

metadata_rotas = metadata_osrm.select(
    F.col("batch_id"),
    F.col("metadata.origem_id").cast("long").alias("origem_id"),
    F.col("metadata.origem_nome").alias("origem_nome"),
    F.col("metadata.destino_id").cast("long").alias("destino_id"),
    F.col("metadata.destino_nome").alias("destino_nome"),
    F.col("extracted_at").alias("metadata_extracted_at")
)

metadata_meteorologico = metadata_clima.select(
    F.col("batch_id"),
    F.col("metadata.municipio_id").cast("long").alias("municipio_id"),
    F.col("metadata.municipio_nome").alias("municipio_nome"),
    F.col("metadata.uf").alias("uf"),
    F.col("metadata.data_inicio").alias("data_inicio"),
    F.col("metadata.data_fim").alias("data_fim"),
    F.col("extracted_at").alias("metadata_extracted_at")
)

display(metadata_rotas)
display(metadata_meteorologico)

# COMMAND ----------

df_municipios_bronze = spark.table(
    "workspace.bronze.brz_municipios"
)

df_municipios_silver = df_municipios_bronze.select(

    F.col("id").cast("long").alias("municipio_id"),

    F.initcap(
        F.trim(F.col("nome"))
    ).alias("municipio_nome"),

    F.col("microrregiao.id")
        .cast("long")
        .alias("microrregiao_id"),

    F.initcap(
        F.trim(F.col("microrregiao.nome"))
    ).alias("microrregiao_nome"),

    F.col("microrregiao.mesorregiao.id")
        .cast("long")
        .alias("mesorregiao_id"),

    F.initcap(
        F.trim(F.col("microrregiao.mesorregiao.nome"))
    ).alias("mesorregiao_nome"),

    F.col("microrregiao.mesorregiao.UF.id")
        .cast("long")
        .alias("uf_id"),

    F.col("microrregiao.mesorregiao.UF.sigla")
        .alias("uf_sigla"),

    F.initcap(
        F.trim(F.col("microrregiao.mesorregiao.UF.nome"))
    ).alias("uf_nome"),

    F.col("microrregiao.mesorregiao.UF.regiao.id")
        .cast("long")
        .alias("regiao_id"),

    F.initcap(
        F.trim(F.col("microrregiao.mesorregiao.UF.regiao.nome"))
    ).alias("regiao_nome"),

    F.col("_source_system"),
    F.col("_source_file"),
    F.col("_batch_id"),
    F.col("_record_hash"),
    F.col("_ingestion_timestamp")
)

# COMMAND ----------

df_municipios_silver = (
    df_municipios_silver
    .filter(F.col("municipio_id").isNotNull())
    .filter(F.col("municipio_nome").isNotNull())
    .filter(F.col("uf_sigla").isNotNull())
    .dropDuplicates(["municipio_id"])
)

print(
    "Municípios válidos:",
    df_municipios_silver.count()
)

display(df_municipios_silver)

# COMMAND ----------

df_rotas_bronze = spark.table(
    "workspace.bronze.brz_rotas"
)

df_rotas_exploded = (
    df_rotas_bronze
    .withColumn(
        "route",
        F.explode("routes")
    )
)

df_rotas_silver = (
    df_rotas_exploded.alias("r")
    .join(
        metadata_rotas.alias("m"),
        F.col("r._batch_id") == F.col("m.batch_id"),
        "inner"
    )
    .select(

        F.col("m.origem_id"),
        F.col("m.origem_nome"),

        F.col("m.destino_id"),
        F.col("m.destino_nome"),

        F.col("r.route.distance")
            .cast("double")
            .alias("distancia_metros"),

        (
            F.col("r.route.distance") / 1000
        ).cast("double").alias("distancia_km"),

        F.col("r.route.duration")
            .cast("double")
            .alias("duracao_segundos"),

        (
            F.col("r.route.duration") / 60
        ).cast("double").alias("duracao_minutos"),

        F.col("r.route.geometry.type")
            .alias("geometria_tipo"),

        F.to_json(
            F.col("r.route.geometry")
        ).alias("geometria_json"),

        F.col("r._source_system"),
        F.col("r._source_file"),
        F.col("r._batch_id"),
        F.col("r._record_hash"),
        F.col("r._ingestion_timestamp")
    )
)

# COMMAND ----------

df_rotas_silver = (
    df_rotas_silver
    .filter(F.col("origem_id").isNotNull())
    .filter(F.col("destino_id").isNotNull())
    .filter(F.col("origem_id") != F.col("destino_id"))
    .filter(F.col("distancia_km") > 0)
    .filter(F.col("duracao_segundos") > 0)
    .dropDuplicates([
        "origem_id",
        "destino_id"
    ])
)

print("Rotas válidas:", df_rotas_silver.count())

display(df_rotas_silver)

# COMMAND ----------

df_clima_bronze = spark.table(
    "workspace.bronze.brz_clima"
)

df_clima_zip = (
    df_clima_bronze
    .withColumn(
        "weather",
        F.explode(
            F.arrays_zip(
                F.col("hourly.time"),
                F.col("hourly.temperature_2m"),
                F.col("hourly.precipitation"),
                F.col("hourly.relative_humidity_2m"),
                F.col("hourly.wind_speed_10m"),
                F.col("hourly.weather_code")
            )
        )
    )
)

print("Arrays desaninados!")

# COMMAND ----------

df_clima_silver = (
    df_clima_zip.alias("c")
    .join(
        metadata_meteorologico.alias("m"),
        F.col("c._batch_id") == F.col("m.batch_id"),
        "inner"
    )
    .select(

        F.col("m.municipio_id"),
        F.col("m.municipio_nome"),
        F.col("m.uf"),

        F.to_timestamp(
            F.col("c.weather.time"),
            "yyyy-MM-dd'T'HH:mm"
        ).alias("data_hora"),

        F.col("c.weather.temperature_2m")
            .cast("double")
            .alias("temperatura_celsius"),

        F.col("c.weather.precipitation")
            .cast("double")
            .alias("precipitacao_mm"),

        F.col("c.weather.relative_humidity_2m")
            .cast("double")
            .alias("umidade_percentual"),

        F.col("c.weather.wind_speed_10m")
            .cast("double")
            .alias("vento_kmh"),

        F.col("c.weather.weather_code")
            .cast("int")
            .alias("codigo_climatico"),

        F.col("c._source_system"),
        F.col("c._source_file"),
        F.col("c._batch_id"),
        F.col("c._record_hash"),
        F.col("c._ingestion_timestamp")
    )
)

# COMMAND ----------

df_clima_silver = (
    df_clima_silver
    .filter(F.col("municipio_id").isNotNull())
    .filter(F.col("data_hora").isNotNull())
    .filter(
        F.col("temperatura_celsius").isNull()
        | F.col("temperatura_celsius").between(-90, 65)
    )
    .filter(
        F.col("precipitacao_mm").isNull()
        | (F.col("precipitacao_mm") >= 0)
    )
    .filter(
        F.col("umidade_percentual").isNull()
        | F.col("umidade_percentual").between(0, 100)
    )
    .filter(
        F.col("vento_kmh").isNull()
        | (F.col("vento_kmh") >= 0)
    )
    .dropDuplicates([
        "municipio_id",
        "data_hora"
    ])
)

print(
    "Registros meteorológicos válidos:",
    df_clima_silver.count()
)

display(df_clima_silver)

# COMMAND ----------

from pyspark.sql.window import Window

def upsert_silver(
    df,
    table_name,
    keys
):

    full_table_name = (
        f"{CATALOG}.{SILVER_SCHEMA}.{table_name}"
    )

    # Selecionar o registro mais recente por chave
    window_spec = (
        Window
        .partitionBy(*keys)
        .orderBy(
            F.col("_ingestion_timestamp").desc(),
            F.col("_batch_id").desc()
        )
    )

    df = (
        df
        .withColumn(
            "_row_number",
            F.row_number().over(window_spec)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    if modo_carga == "full" or not spark.catalog.tableExists(
        full_table_name
    ):

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(full_table_name)
        )

        print("Tabela criada/recriada:", full_table_name)

    else:

        delta_table = DeltaTable.forName(
            spark,
            full_table_name
        )

        condition = " AND ".join(
            [
                f"target.{key} = source.{key}"
                for key in keys
            ]
        )

        (
            delta_table.alias("target")
            .merge(
                df.alias("source"),
                condition
            )
            .whenMatchedUpdateAll(
                condition="""
                NOT (
                    target._record_hash
                    <=> source._record_hash
                )
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        print("Upsert concluído:", full_table_name)

    print(
        "Registros considerados:",
        df.count()
    )

# COMMAND ----------

upsert_silver(
    df=df_municipios_silver,
    table_name="slv_municipios",
    keys=["municipio_id"]
)

# COMMAND ----------

upsert_silver(
    df=df_rotas_silver,
    table_name="slv_rotas",
    keys=[
        "origem_id",
        "destino_id"
    ]
)

# COMMAND ----------

upsert_silver(
    df=df_clima_silver,
    table_name="slv_clima_horario",
    keys=[
        "municipio_id",
        "data_hora"
    ]
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.silver;

# COMMAND ----------


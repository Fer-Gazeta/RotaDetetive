# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

CATALOG = "workspace"
SILVER = "workspace.silver"
GOLD = "workspace.gold"

print("Camada Gold inicializada!")

# COMMAND ----------

df_municipios = spark.table(
    f"{SILVER}.slv_municipios"
)

df_rotas = spark.table(
    f"{SILVER}.slv_rotas"
)

df_clima = spark.table(
    f"{SILVER}.slv_clima_horario"
)

print("Municípios:", df_municipios.count())
print("Rotas:", df_rotas.count())
print("Observações climáticas:", df_clima.count())

# COMMAND ----------

df_dim_municipio = (
    df_municipios
    .select(
        F.col("municipio_id"),
        F.col("municipio_nome"),
        F.col("uf_sigla"),
        F.col("uf_nome"),
        F.col("regiao_nome"),
        F.col("mesorregiao_nome"),
        F.col("microrregiao_nome")
    )
    .dropDuplicates(["municipio_id"])
)

display(df_dim_municipio)

# COMMAND ----------

(
    df_dim_municipio.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.dim_municipio")
)

print("Dimensão de municípios criada!")

# COMMAND ----------

df_dim_data = (
    df_clima
    .select(
        F.to_date("data_hora").alias("data")
    )
    .distinct()
    .withColumn(
        "ano",
        F.year("data")
    )
    .withColumn(
        "mes",
        F.month("data")
    )
    .withColumn(
        "nome_mes",
        F.date_format("data", "MMMM")
    )
    .withColumn(
        "trimestre",
        F.quarter("data")
    )
    .withColumn(
        "dia",
        F.dayofmonth("data")
    )
    .withColumn(
        "dia_semana",
        F.date_format("data", "EEEE")
    )
    .withColumn(
        "dia_semana_numero",
        F.dayofweek("data")
    )
    .withColumn(
        "data_id",
        F.date_format("data", "yyyyMMdd").cast("int")
    )
)

display(df_dim_data)

# COMMAND ----------

(
    df_dim_data.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.dim_data")
)

print("Dimensão calendário criada!")

# COMMAND ----------

clima_origem = df_clima.select(
    F.col("municipio_id").alias("origem_id"),
    F.col("data_hora"),
    F.col("temperatura_celsius").alias("temperatura_origem"),
    F.col("precipitacao_mm").alias("precipitacao_origem"),
    F.col("umidade_percentual").alias("umidade_origem"),
    F.col("vento_kmh").alias("vento_origem")
)

clima_destino = df_clima.select(
    F.col("municipio_id").alias("destino_id"),
    F.col("data_hora"),
    F.col("temperatura_celsius").alias("temperatura_destino"),
    F.col("precipitacao_mm").alias("precipitacao_destino"),
    F.col("umidade_percentual").alias("umidade_destino"),
    F.col("vento_kmh").alias("vento_destino")
)

# COMMAND ----------

df_fato_rota_clima = (
    df_rotas.alias("r")

    .join(
        clima_origem.alias("co"),
        F.col("r.origem_id") == F.col("co.origem_id"),
        "inner"
    )

    .join(
        clima_destino.alias("cd"),
        (
            (F.col("r.destino_id") == F.col("cd.destino_id"))
            &
            (F.col("co.data_hora") == F.col("cd.data_hora"))
        ),
        "inner"
    )

    .select(
        F.col("r.origem_id"),
        F.col("r.destino_id"),
        F.col("co.data_hora"),

        F.col("r.distancia_km"),
        F.col("r.duracao_minutos"),

        F.col("co.temperatura_origem"),
        F.col("co.precipitacao_origem"),
        F.col("co.umidade_origem"),
        F.col("co.vento_origem"),

        F.col("cd.temperatura_destino"),
        F.col("cd.precipitacao_destino"),
        F.col("cd.umidade_destino"),
        F.col("cd.vento_destino")
    )
)

# COMMAND ----------

df_fato_rota_clima = (
    df_fato_rota_clima

    .withColumn(
        "velocidade_media_estimada_kmh",
        F.when(
            F.col("duracao_minutos") > 0,
            F.col("distancia_km") /
            (F.col("duracao_minutos") / 60)
        )
    )

    .withColumn(
        "precipitacao_media_mm",
        (
            F.coalesce(F.col("precipitacao_origem"), F.lit(0.0))
            +
            F.coalesce(F.col("precipitacao_destino"), F.lit(0.0))
        ) / 2
    )

    .withColumn(
        "diferenca_temperatura",
        F.abs(
            F.col("temperatura_origem")
            -
            F.col("temperatura_destino")
        )
    )

    .withColumn(
        "data_id",
        F.date_format(
            "data_hora",
            "yyyyMMdd"
        ).cast("int")
    )
)

display(df_fato_rota_clima)

# COMMAND ----------

(
    df_fato_rota_clima.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.fato_rota_clima")
)

print("Tabela fato criada!")

# COMMAND ----------

df_ranking_rotas = (
    df_rotas
    .select(
        "origem_id",
        "origem_nome",
        "destino_id",
        "destino_nome",
        "distancia_km",
        "duracao_minutos"
    )
    .withColumn(
        "ranking_distancia",
        F.dense_rank().over(
            Window.orderBy(
                F.col("distancia_km").desc()
            )
        )
    )
    .withColumn(
        "ranking_duracao",
        F.dense_rank().over(
            Window.orderBy(
                F.col("duracao_minutos").desc()
            )
        )
    )
)

(
    df_ranking_rotas.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.agg_ranking_rotas")
)

display(df_ranking_rotas)

# COMMAND ----------

df_agg_clima = (
    df_clima
    .groupBy(
        "municipio_id",
        "municipio_nome",
        "uf"
    )
    .agg(
        F.count("*").alias("total_observacoes"),

        F.avg("temperatura_celsius")
            .alias("temperatura_media"),

        F.max("temperatura_celsius")
            .alias("temperatura_maxima"),

        F.avg("precipitacao_mm")
            .alias("precipitacao_media"),

        F.sum("precipitacao_mm")
            .alias("precipitacao_acumulada"),

        F.max("vento_kmh")
            .alias("vento_maximo"),

        F.avg("umidade_percentual")
            .alias("umidade_media")
    )
)

(
    df_agg_clima.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.agg_clima_municipio")
)

display(df_agg_clima)

# COMMAND ----------

df_agg_clima_diario = (
    df_clima
    .groupBy(
        "municipio_id",
        "municipio_nome",
        F.to_date("data_hora").alias("data")
    )
    .agg(
        F.avg("temperatura_celsius")
            .alias("temperatura_media"),

        F.max("temperatura_celsius")
            .alias("temperatura_maxima"),

        F.sum("precipitacao_mm")
            .alias("precipitacao_total"),

        F.avg("vento_kmh")
            .alias("vento_medio"),

        F.max("vento_kmh")
            .alias("vento_maximo")
    )
)

(
    df_agg_clima_diario.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.agg_clima_diario")
)

display(df_agg_clima_diario)

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE workspace.gold.dim_municipio
# MAGIC IS 'Dimensão geográfica com cadastro padronizado de municípios brasileiros.';
# MAGIC
# MAGIC COMMENT ON TABLE workspace.gold.dim_data
# MAGIC IS 'Dimensão calendário para análises temporais do RotaDetetive.';
# MAGIC
# MAGIC COMMENT ON TABLE workspace.gold.fato_rota_clima
# MAGIC IS 'Fato analítica que relaciona rotas calculadas pelo OSRM com observações meteorológicas nos municípios de origem e destino.';
# MAGIC
# MAGIC COMMENT ON TABLE workspace.gold.agg_ranking_rotas
# MAGIC IS 'Ranking de rotas por distância e duração estimada.';
# MAGIC
# MAGIC COMMENT ON TABLE workspace.gold.agg_clima_municipio
# MAGIC IS 'Indicadores meteorológicos agregados por município no período consultado.';
# MAGIC
# MAGIC COMMENT ON TABLE workspace.gold.agg_clima_diario
# MAGIC IS 'Indicadores meteorológicos agregados por município e dia.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN distancia_km
# MAGIC COMMENT 'Distância estimada da rota em quilômetros.';
# MAGIC
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN duracao_minutos
# MAGIC COMMENT 'Duração estimada da rota em minutos, retornada pelo OSRM.';
# MAGIC
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN precipitacao_origem
# MAGIC COMMENT 'Precipitação horária no município de origem, em milímetros.';
# MAGIC
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN precipitacao_destino
# MAGIC COMMENT 'Precipitação horária no município de destino, em milímetros.';
# MAGIC
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN velocidade_media_estimada_kmh
# MAGIC COMMENT 'Velocidade média matemática estimada a partir da distância e duração da rota.';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'DIM_MUNICIPIO' AS tabela,
# MAGIC     COUNT(*) AS registros
# MAGIC FROM workspace.gold.dim_municipio
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'DIM_DATA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.dim_data
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'FATO_ROTA_CLIMA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.fato_rota_clima
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'AGG_RANKING_ROTAS',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_ranking_rotas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'AGG_CLIMA_MUNICIPIO',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_clima_municipio
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'AGG_CLIMA_DIARIO',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_clima_diario;

# COMMAND ----------


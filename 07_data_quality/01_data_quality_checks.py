# Databricks notebook source
from pyspark.sql import functions as F

# Carregar tabelas Gold
df_municipios = spark.table(
    "workspace.gold.dim_municipio"
)

df_rotas = spark.table(
    "workspace.gold.fato_rota_clima"
)

df_clima = spark.table(
    "workspace.gold.agg_clima_municipio"
)

df_ranking = spark.table(
    "workspace.gold.agg_ranking_rotas"
)

print("Tabelas carregadas com sucesso!")

print("Municípios:", df_municipios.count())
print("Fato rota e clima:", df_rotas.count())
print("Clima por município:", df_clima.count())
print("Ranking de rotas:", df_ranking.count())

# COMMAND ----------

campos_obrigatorios = [
    "origem_id",
    "destino_id",
    "data_hora",
    "distancia_km",
    "duracao_minutos"
]

resultado_nulos = []

for campo in campos_obrigatorios:

    quantidade_nulos = (
        df_rotas
        .filter(F.col(campo).isNull())
        .count()
    )

    resultado_nulos.append(
        (campo, quantidade_nulos)
    )

df_nulos = spark.createDataFrame(
    resultado_nulos,
    ["campo", "quantidade_nulos"]
)

display(df_nulos)

# COMMAND ----------

# Identificar combinações duplicadas
df_duplicados = (
    df_rotas
    .groupBy(
        "origem_id",
        "destino_id",
        "data_hora"
    )
    .count()
    .filter(F.col("count") > 1)
)

print("Quantidade de combinações duplicadas:")

print(df_duplicados.count())

display(df_duplicados)

# COMMAND ----------

df_valores_invalidos = df_rotas.filter(
    (F.col("distancia_km") <= 0) |
    (F.col("duracao_minutos") <= 0) |
    (F.col("temperatura_origem").isNull()) |
    (F.col("temperatura_destino").isNull())
)

print(
    "Quantidade de registros inválidos:",
    df_valores_invalidos.count()
)

display(df_valores_invalidos)

# COMMAND ----------

from pyspark.sql import functions as F
from uuid import uuid4

# Identificador único desta execução
run_id = str(uuid4())

# Quantidade de problemas encontrados
total_nulos = sum(
    row["quantidade_nulos"]
    for row in df_nulos.collect()
)

total_duplicados = df_duplicados.count()

total_invalidos = df_valores_invalidos.count()

# Montar os resultados
resultados = [
    ("CAMPOS_NULOS", total_nulos),
    ("REGISTROS_DUPLICADOS", total_duplicados),
    ("VALORES_INVALIDOS", total_invalidos)
]

# Criar DataFrame de auditoria
df_auditoria = spark.createDataFrame(
    resultados,
    ["verificacao", "quantidade_problemas"]
)

df_auditoria = (
    df_auditoria
    .withColumn("run_id", F.lit(run_id))
    .withColumn(
        "status",
        F.when(
            F.col("quantidade_problemas") == 0,
            "APROVADO"
        ).otherwise("REPROVADO")
    )
    .withColumn(
        "data_execucao",
        F.current_timestamp()
    )
    .select(
        "run_id",
        "verificacao",
        "quantidade_problemas",
        "status",
        "data_execucao"
    )
)

display(df_auditoria)

# COMMAND ----------

df_auditoria.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable("workspace.gold.audit_qualidade")

print("Auditoria salva com sucesso!")

# COMMAND ----------

display(
    spark.sql("""
        SELECT *
        FROM workspace.gold.audit_qualidade
        ORDER BY data_execucao DESC
    """)
)

# COMMAND ----------

df_origens_invalidas = (
    df_rotas.alias("f")
    .join(
        df_municipios.alias("m"),
        F.col("f.origem_id") == F.col("m.municipio_id"),
        "left_anti"
    )
)

print(
    "Origens sem correspondência:",
    df_origens_invalidas.count()
)

display(df_origens_invalidas)

# COMMAND ----------

df_destinos_invalidos = (
    df_rotas.alias("f")
    .join(
        df_municipios.alias("m"),
        F.col("f.destino_id") == F.col("m.municipio_id"),
        "left_anti"
    )
)

print(
    "Destinos sem correspondência:",
    df_destinos_invalidos.count()
)

display(df_destinos_invalidos)

# COMMAND ----------

from uuid import uuid4

run_id = str(uuid4())

resultados_integridade = [
    (
        "ORIGEM_SEM_DIMENSAO",
        df_origens_invalidas.count()
    ),
    (
        "DESTINO_SEM_DIMENSAO",
        df_destinos_invalidos.count()
    )
]

df_auditoria_integridade = spark.createDataFrame(
    resultados_integridade,
    ["verificacao", "quantidade_problemas"]
)

df_auditoria_integridade = (
    df_auditoria_integridade
    .withColumn("run_id", F.lit(run_id))
    .withColumn(
        "status",
        F.when(
            F.col("quantidade_problemas") == 0,
            "APROVADO"
        ).otherwise("REPROVADO")
    )
    .withColumn("data_execucao", F.current_timestamp())
)

df_auditoria_integridade.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable("workspace.gold.audit_qualidade")

print("Verificações de integridade registradas!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     verificacao,
# MAGIC     status,
# MAGIC     quantidade_problemas,
# MAGIC     data_execucao
# MAGIC FROM workspace.gold.audit_qualidade
# MAGIC ORDER BY data_execucao DESC;

# COMMAND ----------

from pyspark.sql import functions as F

df_score = spark.sql("""
    SELECT
        COUNT(*) AS total_verificacoes,

        SUM(
            CASE
                WHEN status = 'APROVADO' THEN 1
                ELSE 0
            END
        ) AS verificacoes_aprovadas,

        SUM(
            CASE
                WHEN status = 'REPROVADO' THEN 1
                ELSE 0
            END
        ) AS verificacoes_reprovadas

    FROM workspace.gold.audit_qualidade
""")

df_score = (
    df_score
    .withColumn(
        "score_qualidade",
        F.round(
            F.col("verificacoes_aprovadas") /
            F.col("total_verificacoes") * 100,
            2
        )
    )
    .withColumn(
        "classificacao",
        F.when(F.col("score_qualidade") == 100, "EXCELENTE")
         .when(F.col("score_qualidade") >= 90, "BOA")
         .when(F.col("score_qualidade") >= 70, "ATENCAO")
         .otherwise("CRITICA")
    )
)

display(df_score)

# COMMAND ----------

df_score.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.gold.agg_quality_score")

print("Indicador de qualidade salvo!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.agg_quality_score;

# COMMAND ----------


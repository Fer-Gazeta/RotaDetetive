# Databricks notebook source
# Importa as funções nativas do PySpark para realizar
# filtros, condições, cálculos e transformações nos DataFrames.
from pyspark.sql import functions as F


# Carrega a dimensão de municípios da camada Gold.
# Essa tabela será utilizada nas verificações de integridade
# dos municípios de origem e destino das rotas.
df_municipios = spark.table(
    "workspace.gold.dim_municipio"
)


# Carrega a tabela fato que relaciona rotas e condições climáticas.
# Será a principal fonte das verificações de qualidade.
df_rotas = spark.table(
    "workspace.gold.fato_rota_clima"
)


# Carrega os indicadores climáticos consolidados por município.
df_clima = spark.table(
    "workspace.gold.agg_clima_municipio"
)


# Carrega a tabela de ranking das rotas.
df_ranking = spark.table(
    "workspace.gold.agg_ranking_rotas"
)


# Informa que as tabelas foram carregadas.
print("Tabelas carregadas com sucesso!")


# Apresenta a quantidade de registros de cada tabela.
# Essa conferência permite verificar se os dados estão disponíveis
# antes de iniciar os testes de qualidade.
print("Municípios:", df_municipios.count())
print("Fato rota e clima:", df_rotas.count())
print("Clima por município:", df_clima.count())
print("Ranking de rotas:", df_ranking.count())

# COMMAND ----------

# Define a lista de campos considerados obrigatórios
# na tabela fato de rotas e clima.
campos_obrigatorios = [
    "origem_id",
    "destino_id",
    "data_hora",
    "distancia_km",
    "duracao_minutos"
]


# Cria uma lista vazia para armazenar os resultados
# das verificações de valores nulos.
resultado_nulos = []


# Percorre cada campo definido como obrigatório.
for campo in campos_obrigatorios:

    # Filtra os registros em que o campo atual apresenta valor nulo
    # e contabiliza a quantidade encontrada.
    quantidade_nulos = (
        df_rotas
        .filter(F.col(campo).isNull())
        .count()
    )

    # Armazena o nome do campo e a quantidade de valores nulos.
    resultado_nulos.append(
        (campo, quantidade_nulos)
    )


# Converte a lista de resultados em um DataFrame Spark.
# O DataFrame terá duas colunas:
# campo = nome da coluna analisada;
# quantidade_nulos = quantidade de valores nulos encontrados.
df_nulos = spark.createDataFrame(
    resultado_nulos,
    ["campo", "quantidade_nulos"]
)


# Exibe o resultado da verificação de campos obrigatórios.
display(df_nulos)

# COMMAND ----------

# Identifica possíveis registros duplicados na tabela fato.
df_duplicados = (
    df_rotas

    # Agrupa os registros pela combinação de:
    # município de origem, município de destino e data/hora.
    .groupBy(
        "origem_id",
        "destino_id",
        "data_hora"
    )

    # Conta quantas vezes cada combinação aparece.
    .count()

    # Mantém somente as combinações que aparecem
    # mais de uma vez na tabela.
    .filter(F.col("count") > 1)
)


# Apresenta a descrição da verificação.
print("Quantidade de combinações duplicadas:")


# Conta quantas combinações duplicadas foram identificadas.
print(df_duplicados.count())


# Exibe os detalhes das combinações duplicadas encontradas.
display(df_duplicados)

# COMMAND ----------

# Filtra os registros da tabela fato que apresentam
# condições consideradas inválidas pelas regras definidas.
df_valores_invalidos = df_rotas.filter(

    # Distância da rota menor ou igual a zero.
    (F.col("distancia_km") <= 0) |

    # Duração estimada menor ou igual a zero.
    (F.col("duracao_minutos") <= 0) |

    # Temperatura de origem sem informação.
    (F.col("temperatura_origem").isNull()) |

    # Temperatura de destino sem informação.
    (F.col("temperatura_destino").isNull())
)


# Apresenta a quantidade de registros que atendem
# a pelo menos uma das condições de invalidez.
print(
    "Quantidade de registros inválidos:",
    df_valores_invalidos.count()
)


# Exibe os registros identificados para análise.
display(df_valores_invalidos)

# COMMAND ----------

# Importa novamente as funções do PySpark.
# A biblioteca já havia sido importada no início do notebook.
from pyspark.sql import functions as F

# Importa uuid4 para gerar um identificador único
# para cada execução das verificações de qualidade.
from uuid import uuid4


# Gera um identificador único para esta execução.
# Esse identificador permite agrupar as verificações
# pertencentes ao mesmo processamento.
run_id = str(uuid4())


# Soma a quantidade de valores nulos encontrados
# em todos os campos obrigatórios.
#
# collect() traz os resultados do DataFrame para o driver
# para realizar a soma dos valores.
total_nulos = sum(
    row["quantidade_nulos"]
    for row in df_nulos.collect()
)


# Conta a quantidade de combinações duplicadas identificadas.
total_duplicados = df_duplicados.count()


# Conta a quantidade de registros inválidos identificados.
total_invalidos = df_valores_invalidos.count()


# Monta uma lista consolidada com o nome de cada verificação
# e sua respectiva quantidade de problemas encontrados.
resultados = [
    ("CAMPOS_NULOS", total_nulos),
    ("REGISTROS_DUPLICADOS", total_duplicados),
    ("VALORES_INVALIDOS", total_invalidos)
]


# Cria o DataFrame de auditoria a partir dos resultados.
# São definidas duas colunas:
# verificacao = nome do teste executado;
# quantidade_problemas = quantidade de ocorrências identificadas.
df_auditoria = spark.createDataFrame(
    resultados,
    ["verificacao", "quantidade_problemas"]
)


# Acrescenta informações de rastreabilidade ao DataFrame.
df_auditoria = (
    df_auditoria

    # Adiciona o identificador único da execução.
    .withColumn("run_id", F.lit(run_id))

    # Define o status da verificação.
    # Quando não existem problemas, o resultado é APROVADO.
    # Quando existem problemas, o resultado é REPROVADO.
    .withColumn(
        "status",
        F.when(
            F.col("quantidade_problemas") == 0,
            "APROVADO"
        ).otherwise("REPROVADO")
    )

    # Registra a data e o horário da execução.
    .withColumn(
        "data_execucao",
        F.current_timestamp()
    )

    # Organiza as colunas na ordem desejada.
    .select(
        "run_id",
        "verificacao",
        "quantidade_problemas",
        "status",
        "data_execucao"
    )
)


# Exibe os resultados consolidados das verificações.
display(df_auditoria)

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação da auditoria de qualidade

# COMMAND ----------

# Grava os resultados das verificações na tabela Delta
# responsável por armazenar o histórico de auditoria.
df_auditoria.write \

    # Define o formato de armazenamento Delta Lake.
    .format("delta") \

    # Adiciona os novos resultados sem substituir
    # as auditorias registradas anteriormente.
    .mode("append") \

    # Salva os resultados na tabela de auditoria da camada Gold.
    .saveAsTable("workspace.gold.audit_qualidade")


# Confirma que os resultados foram registrados.
print("Auditoria salva com sucesso!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Consulta ao histórico de auditorias

# COMMAND ----------

# Consulta todos os registros armazenados na tabela de auditoria.
# A ordenação decrescente apresenta primeiro as verificações
# realizadas mais recentemente.
display(
    spark.sql("""
        SELECT *
        FROM workspace.gold.audit_qualidade
        ORDER BY data_execucao DESC
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Verificação de integridade dos municípios de origem

# COMMAND ----------

# Identifica registros da tabela fato cujos municípios de origem
# não possuem correspondência na dimensão de municípios.
df_origens_invalidas = (
    df_rotas.alias("f")

    # Realiza um LEFT ANTI JOIN entre a tabela fato e a dimensão.
    # Esse tipo de junção retorna somente os registros da tabela fato
    # que não encontram correspondência na dimensão.
    .join(
        df_municipios.alias("m"),
        F.col("f.origem_id") == F.col("m.municipio_id"),
        "left_anti"
    )
)


# Apresenta a quantidade de origens sem correspondência
# na dimensão de municípios.
print(
    "Origens sem correspondência:",
    df_origens_invalidas.count()
)


# Exibe os registros identificados na verificação.
display(df_origens_invalidas)

# COMMAND ----------

# MAGIC %md
# MAGIC # Verificação de integridade dos municípios de destino

# COMMAND ----------

# Identifica registros da tabela fato cujos municípios de destino
# não possuem correspondência na dimensão de municípios.
df_destinos_invalidos = (
    df_rotas.alias("f")

    # Realiza um LEFT ANTI JOIN para retornar somente
    # os destinos que não foram encontrados na dimensão.
    .join(
        df_municipios.alias("m"),
        F.col("f.destino_id") == F.col("m.municipio_id"),
        "left_anti"
    )
)


# Apresenta a quantidade de destinos sem correspondência
# na dimensão de municípios.
print(
    "Destinos sem correspondência:",
    df_destinos_invalidos.count()
)


# Exibe os registros identificados na verificação.
display(df_destinos_invalidos)

# COMMAND ----------

# MAGIC %md
# MAGIC # Registro das verificações de integridade

# COMMAND ----------

# Importa uuid4 para gerar um identificador único
# para a execução das verificações de integridade.
from uuid import uuid4


# Gera um identificador exclusivo para este conjunto de testes.
run_id = str(uuid4())


# Consolida os resultados das verificações de integridade.
# Cada item contém o nome do teste e a quantidade de problemas.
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


# Converte os resultados em um DataFrame Spark.
# As colunas representam o nome da verificação
# e a quantidade de problemas identificados.
df_auditoria_integridade = spark.createDataFrame(
    resultados_integridade,
    ["verificacao", "quantidade_problemas"]
)


# Adiciona informações de rastreabilidade e classificação.
df_auditoria_integridade = (
    df_auditoria_integridade

    # Identifica a execução responsável pelos resultados.
    .withColumn("run_id", F.lit(run_id))

    # Classifica cada verificação:
    # APROVADO quando não existem problemas;
    # REPROVADO quando existe pelo menos um problema.
    .withColumn(
        "status",
        F.when(
            F.col("quantidade_problemas") == 0,
            "APROVADO"
        ).otherwise("REPROVADO")
    )

    # Registra a data e o horário da execução.
    .withColumn("data_execucao", F.current_timestamp())
)


# Adiciona os resultados de integridade à tabela de auditoria.
# O modo append preserva os registros de execuções anteriores.
df_auditoria_integridade.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable("workspace.gold.audit_qualidade")


# Confirma o registro das verificações de integridade.
print("Verificações de integridade registradas!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Consulta consolidada dos resultados de qualidade

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Consulta os resultados armazenados na tabela de auditoria.
# MAGIC -- Apresenta o nome da verificação, seu status,
# MAGIC -- a quantidade de problemas e o horário da execução.
# MAGIC --
# MAGIC -- A ordenação decrescente permite visualizar primeiro
# MAGIC -- os resultados registrados mais recentemente.
# MAGIC
# MAGIC SELECT
# MAGIC     verificacao,
# MAGIC     status,
# MAGIC     quantidade_problemas,
# MAGIC     data_execucao
# MAGIC FROM workspace.gold.audit_qualidade
# MAGIC ORDER BY data_execucao DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC # Cálculo do indicador de qualidade (Quality Score)

# COMMAND ----------

# Importa as funções nativas do PySpark para realizar
# cálculos e criar colunas derivadas.
from pyspark.sql import functions as F


# Consulta a tabela de auditoria e calcula
# a quantidade total de verificações aprovadas e reprovadas.
df_score = spark.sql("""
    SELECT

        -- Conta a quantidade total de verificações registradas.
        COUNT(*) AS total_verificacoes,

        -- Conta quantas verificações foram aprovadas.
        -- O resultado será 1 para cada registro APROVADO.
        -- Os demais registros recebem 0.
        SUM(
            CASE
                WHEN status = 'APROVADO' THEN 1
                ELSE 0
            END
        ) AS verificacoes_aprovadas,

        -- Conta quantas verificações foram reprovadas.
        -- O resultado será 1 para cada registro REPROVADO.
        -- Os demais registros recebem 0.
        SUM(
            CASE
                WHEN status = 'REPROVADO' THEN 1
                ELSE 0
            END
        ) AS verificacoes_reprovadas

    -- Utiliza a tabela de auditoria como fonte dos indicadores.
    FROM workspace.gold.audit_qualidade
""")


# Calcula o percentual de verificações aprovadas
# e classifica o resultado de acordo com as faixas definidas.
df_score = (
    df_score

    # Calcula o Quality Score:
    # quantidade de verificações aprovadas /
    # quantidade total de verificações * 100.
    #
    # A função round limita o resultado a duas casas decimais.
    .withColumn(
        "score_qualidade",
        F.round(
            F.col("verificacoes_aprovadas") /
            F.col("total_verificacoes") * 100,
            2
        )
    )

    # Classifica o resultado do indicador de qualidade.
    .withColumn(
        "classificacao",

        # Score igual a 100%: qualidade excelente.
        F.when(F.col("score_qualidade") == 100, "EXCELENTE")

        # Score igual ou superior a 90%: qualidade boa.
        .when(F.col("score_qualidade") >= 90, "BOA")

        # Score igual ou superior a 70%: requer atenção.
        .when(F.col("score_qualidade") >= 70, "ATENCAO")

        # Score abaixo de 70%: qualidade crítica.
        .otherwise("CRITICA")
    )
)


# Exibe o resumo dos indicadores de qualidade calculados.
display(df_score)

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação do indicador de qualidade

# COMMAND ----------

# Grava o resultado consolidado do Quality Score
# em uma tabela Delta na camada Gold.
df_score.write \

    # Define o formato de armazenamento Delta Lake.
    .format("delta") \

    # Substitui os resultados anteriores pelo indicador atual.
    .mode("overwrite") \

    # Salva a tabela de indicadores de qualidade.
    .saveAsTable("workspace.gold.agg_quality_score")


# Confirma que o indicador de qualidade foi salvo.
print("Indicador de qualidade salvo!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Consulta ao indicador de qualidade

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Consulta todos os indicadores consolidados de qualidade.
# MAGIC -- Permite visualizar:
# MAGIC -- total de verificações;
# MAGIC -- quantidade de verificações aprovadas;
# MAGIC -- quantidade de verificações reprovadas;
# MAGIC -- percentual de qualidade;
# MAGIC -- classificação final.
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.gold.agg_quality_score;

# COMMAND ----------


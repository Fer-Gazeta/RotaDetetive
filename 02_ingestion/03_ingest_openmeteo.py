# Databricks notebook source
# MAGIC %run ../01_libraries/00_api_client

# COMMAND ----------

# MAGIC %md
# MAGIC Criando/Configurando parâmetros

# COMMAND ----------

from datetime import datetime, timezone, timedelta

dbutils.widgets.text(
    "data_inicio",
    "2025-12-01",
    "Data inicial"
)

dbutils.widgets.text(
    "data_fim",
    "2025-12-07",
    "Data final"
)

data_inicio = dbutils.widgets.get("data_inicio")
data_fim = dbutils.widgets.get("data_fim")

inicio = datetime.strptime(
    data_inicio, "%Y-%m-%d"
).date()

fim = datetime.strptime(
    data_fim, "%Y-%m-%d"
).date()

limite_historico = (
    datetime.now(timezone.utc).date()
    - timedelta(days=5)
)

if inicio > fim:
    raise ValueError(
        "A data inicial não pode ser maior que a final."
    )

if fim > limite_historico:
    raise ValueError(
        "Escolha uma data final com pelo menos "
        "5 dias de antecedência."
    )

print("Período selecionado:")
print("Início:", inicio)
print("Fim:", fim)

# COMMAND ----------

# MAGIC %md
# MAGIC Cadastro geográfico

# COMMAND ----------

municipios = [
    {
        "municipio_id": 3550308,
        "municipio_nome": "São Paulo",
        "uf": "SP",
        "latitude": -23.5505,
        "longitude": -46.6333
    },
    {
        "municipio_id": 3543402,
        "municipio_nome": "Ribeirão Preto",
        "uf": "SP",
        "latitude": -21.1775,
        "longitude": -47.8103
    },
    {
        "municipio_id": 3509502,
        "municipio_nome": "Campinas",
        "uf": "SP",
        "latitude": -22.9056,
        "longitude": -47.0608
    },
    {
        "municipio_id": 3549805,
        "municipio_nome": "São José do Rio Preto",
        "uf": "SP",
        "latitude": -20.8113,
        "longitude": -49.3758
    }
]

print("Municípios para consulta:", len(municipios))

# COMMAND ----------

# MAGIC %md
# MAGIC Função de extração

# COMMAND ----------

def consultar_clima(municipio):

    url = (
        "https://archive-api.open-meteo.com/v1/archive"
    )

    params = {
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
        "start_date": data_inicio,
        "end_date": data_fim,
        "hourly": (
            "temperature_2m,"
            "precipitation,"
            "relative_humidity_2m,"
            "wind_speed_10m,"
            "weather_code"
        ),
        "timezone": "America/Sao_Paulo",
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
        "wind_speed_unit": "kmh"
    }

    response = get_api_data(
        url=url,
        params=params,
        api_name="OPEN_METEO"
    )

    data = response["data"]

    if "hourly" not in data:
        raise ValueError(
            "Resposta sem dados horários."
        )

    hourly = data["hourly"]

    if not hourly.get("time"):
        raise ValueError(
            "A API não retornou horários."
        )

    return {
        "data": data,
        "metadata": {
            "source": "OPEN_METEO",
            "municipio_id": municipio["municipio_id"],
            "municipio_nome": municipio["municipio_nome"],
            "uf": municipio["uf"],
            "latitude": municipio["latitude"],
            "longitude": municipio["longitude"],
            "data_inicio": data_inicio,
            "data_fim": data_fim,
            "record_count": len(hourly["time"]),
            "status_code": response["status_code"],
            "request_url": response["url"]
        }
    }

# COMMAND ----------

# MAGIC %md
# MAGIC Pipeline de extração

# COMMAND ----------

import time

climas_sucesso = []
climas_falha = []

for municipio in municipios:

    nome = municipio["municipio_nome"]

    print(f"\nConsultando clima: {nome}")

    try:

        resultado = consultar_clima(municipio)

        file_path = save_raw_json(
            data=resultado["data"],
            entity="clima_openmeteo",
            metadata=resultado["metadata"]
        )

        climas_sucesso.append({
            "municipio": nome,
            "arquivo": file_path,
            "registros": resultado["metadata"]["record_count"]
        })

    except Exception as error:

        print("Erro:", str(error))

        climas_falha.append({
            "municipio": nome,
            "erro": str(error)
        })

    time.sleep(1)

print("\n========== RESULTADO DA INGESTÃO ==========")

print("Municípios processados:", len(municipios))
print("Sucessos:", len(climas_sucesso))
print("Falhas:", len(climas_falha))

print(
    "Total de registros horários:",
    sum(x["registros"] for x in climas_sucesso)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verificando armazenamento

# COMMAND ----------

path_clima = (
    "/Volumes/workspace/bronze/landing/"
    "clima_openmeteo/"
)

arquivos_clima = dbutils.fs.ls(path_clima)

display(arquivos_clima)

print(
    "Quantidade de arquivos:",
    len(arquivos_clima)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verificando estrutura JSON

# COMMAND ----------

if climas_sucesso:

    primeiro_arquivo = climas_sucesso[0]["arquivo"]

    conteudo = dbutils.fs.head(
        primeiro_arquivo,
        15000
    )

    resposta = json.loads(conteudo)

    print(
        json.dumps(
            resposta,
            indent=4,
            ensure_ascii=False
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Validando os arrays

# COMMAND ----------

hourly = resposta["hourly"]

print("Total de horários:", len(hourly["time"]))

for campo, valores in hourly.items():

    print(
        campo,
        "->",
        len(valores)
    )

# COMMAND ----------


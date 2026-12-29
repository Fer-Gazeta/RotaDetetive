# Databricks notebook source
print("=================================")
print(" ROTADETETIVE - ENVIRONMENT CHECK")
print("=================================")

print(f"Spark Version: {spark.version}")
print(f"Catalog: {spark.sql('SELECT CURRENT_CATALOG()').first()[0]}")
print(f"Schema: {spark.sql('SELECT CURRENT_SCHEMA()').first()[0]}")
print("Ambiente inicializado com sucesso!")

# COMMAND ----------

volume_path = "/Volumes/workspace/bronze/landing/"

test_path = volume_path + "teste_ambiente.txt"

# Escrevendo arquivo
dbutils.fs.put(
    test_path,
    "RotaDetetive - Teste de armazenamento",
    True
)

print("Arquivo gravado com sucesso!")

# Lendo arquivo
content = dbutils.fs.head(test_path)

print("Conteúdo:", content)

# Removendo arquivo de teste
dbutils.fs.rm(test_path)

# COMMAND ----------

import requests

def test_api(name, url, params=None):

    print(f"\nTestando API: {name}")

    try:

        response = requests.get(
            url,
            params=params,
            timeout=30
        )

        response.raise_for_status()

        data = response.json()

        print("Status HTTP:", response.status_code)
        print("Conexão: OK")
        print("Tipo de resposta:", type(data).__name__)

        if isinstance(data, dict):
            print("Campos:", list(data.keys())[:10])

        elif isinstance(data, list):
            print("Quantidade de registros:", len(data))

        return data

    except requests.exceptions.RequestException as error:

        print("Falha na conexão:", str(error))

    except ValueError as error:

        print("Falha ao interpretar JSON:", str(error))

    return None

# COMMAND ----------

ibge_data = test_api(
    name="IBGE",
    url="https://servicodados.ibge.gov.br/api/v1/localidades/municipios/3550308"
)

# COMMAND ----------

clima_data = test_api(
    name="Open-Meteo",
    url="https://api.open-meteo.com/v1/forecast",
    params={
        "latitude": -23.5505,
        "longitude": -46.6333,
        "current": "temperature_2m,precipitation,wind_speed_10m",
        "hourly": "temperature_2m,precipitation",
        "forecast_days": 1
    }
)

# COMMAND ----------

osrm_data = test_api(
    name="OSRM",
    url="https://router.project-osrm.org/route/v1/driving/-46.6333,-23.5505;-47.8103,-21.1775",
    params={
        "overview": "false"
    }
)

# COMMAND ----------

results = {
    "IBGE": ibge_data is not None,
    "OPEN_METEO": clima_data is not None,
    "OSRM": osrm_data is not None
}

print("\n===== RESULTADO DOS TESTES =====")

for api, status in results.items():

    print(
        f"{api}: {'OK' if status else 'FALHA'}"
    )

print("\nAPIs disponíveis:",
      sum(results.values()),
      "de",
      len(results))

# COMMAND ----------


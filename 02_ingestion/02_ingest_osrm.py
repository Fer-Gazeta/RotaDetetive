# Databricks notebook source
# MAGIC %run ../01_libraries/00_api_client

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

print("Municípios cadastrados:", len(municipios))

# COMMAND ----------

rotas = [
    ("3550308", "3543402"),
    ("3550308", "3509502"),
    ("3550308", "3549805"),
    ("3509502", "3543402"),
    ("3543402", "3549805")
]

municipios_dict = {
    str(m["municipio_id"]): m
    for m in municipios
}

print("Total de rotas:", len(rotas))

# COMMAND ----------

def consultar_rota_osrm(
    origem,
    destino
):

    municipio_origem = municipios_dict[origem]
    municipio_destino = municipios_dict[destino]

    coordenadas = (
        f"{municipio_origem['longitude']},"
        f"{municipio_origem['latitude']};"
        f"{municipio_destino['longitude']},"
        f"{municipio_destino['latitude']}"
    )

    url = (
        "https://router.project-osrm.org/"
        f"route/v1/driving/{coordenadas}"
    )

    params = {
        "overview": "simplified",
        "geometries": "geojson",
        "steps": "false",
        "alternatives": "false"
    }

    response = get_api_data(
        url=url,
        params=params,
        api_name="OSRM"
    )

    data = response["data"]

    if data.get("code") != "Ok":
        raise ValueError(
            f"OSRM retornou: {data.get('code')}"
        )

    if not data.get("routes"):
        raise ValueError("Nenhuma rota encontrada.")

    return {
        "data": data,
        "metadata": {
            "origem_id": origem,
            "origem_nome": municipio_origem["municipio_nome"],
            "destino_id": destino,
            "destino_nome": municipio_destino["municipio_nome"],
            "status_code": response["status_code"],
            "request_url": response["url"]
        }
    }

# COMMAND ----------

import time

rotas_sucesso = []
rotas_falha = []

for origem, destino in rotas:

    origem_nome = municipios_dict[origem]["municipio_nome"]
    destino_nome = municipios_dict[destino]["municipio_nome"]

    print(
        f"\nConsultando: {origem_nome} -> {destino_nome}"
    )

    try:

        resultado = consultar_rota_osrm(
            origem,
            destino
        )

        file_path = save_raw_json(
            data=resultado["data"],
            entity="rotas_osrm",
            metadata=resultado["metadata"]
        )

        rotas_sucesso.append({
            "origem": origem_nome,
            "destino": destino_nome,
            "arquivo": file_path
        })

    except Exception as error:

        print("Falha:", str(error))

        rotas_falha.append({
            "origem": origem_nome,
            "destino": destino_nome,
            "erro": str(error)
        })

    time.sleep(1)

print("\n========== RESULTADO ==========")
print("Sucessos:", len(rotas_sucesso))
print("Falhas:", len(rotas_falha))

# COMMAND ----------

path_osrm = (
    "/Volumes/workspace/bronze/landing/rotas_osrm/"
)

arquivos_osrm = dbutils.fs.ls(path_osrm)

print("Arquivos encontrados:", len(arquivos_osrm))

display(arquivos_osrm)

# COMMAND ----------

if rotas_sucesso:

    primeiro_arquivo = rotas_sucesso[0]["arquivo"]

    conteudo = dbutils.fs.head(
        primeiro_arquivo,
        10000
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

rota = resposta["routes"][0]

print("Distância (metros):", rota["distance"])
print("Duração (segundos):", rota["duration"])
print("Geometria:", rota["geometry"]["type"])

# COMMAND ----------


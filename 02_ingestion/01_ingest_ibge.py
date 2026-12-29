# Databricks notebook source
# MAGIC %md
# MAGIC Importando biblioteca compartilhada

# COMMAND ----------

# MAGIC %run ../01_libraries/00_api_client

# COMMAND ----------

# MAGIC %md
# MAGIC Parametrização

# COMMAND ----------

dbutils.widgets.text(
    "uf",
    "SP",
    "UF de extração"
)

uf = dbutils.widgets.get("uf").upper()

if len(uf) != 2:
    raise ValueError("Informe uma UF válida.")

print("Estado selecionado:", uf)

# COMMAND ----------

# MAGIC %md
# MAGIC Consultando a API

# COMMAND ----------

url_ibge = (
    "https://servicodados.ibge.gov.br/"
    f"api/v1/localidades/estados/{uf}/municipios"
)

response_ibge = get_api_data(
    url=url_ibge,
    api_name="IBGE"
)

municipios = response_ibge["data"]

print("Total de municípios:", len(municipios))

# COMMAND ----------

# MAGIC %md
# MAGIC Inspecionar os dados
# MAGIC Vamos conhecer a estrutura original 

# COMMAND ----------

print(
    json.dumps(
        municipios[0],
        indent=4,
        ensure_ascii=False
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Salvando JSON original no Volume

# COMMAND ----------

ibge_file = save_raw_json(
    data=municipios,
    entity="municipios_ibge",
    metadata={
        "source": "IBGE",
        "endpoint": url_ibge,
        "uf": uf,
        "status_code": response_ibge["status_code"],
        "record_count": len(municipios),
        "request_url": response_ibge["url"]
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validando a aterrissagem

# COMMAND ----------

print("Arquivo gerado:", ibge_file)

print("\nConteúdo do diretório:")

display(
    dbutils.fs.ls(
        ibge_file.rsplit("/", 1)[0]
    )
)

# COMMAND ----------


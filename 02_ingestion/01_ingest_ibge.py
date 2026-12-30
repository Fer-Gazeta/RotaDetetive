# Databricks notebook source
# MAGIC %md
# MAGIC # Importando biblioteca compartilhada

# COMMAND ----------

# Executa o notebook responsável pelas funções genéricas
# de comunicação com APIs e armazenamento dos dados brutos.
#
# Permite reutilizar as funções get_api_data() e save_raw_json()
# sem precisar duplicar seus códigos neste notebook.

# MAGIC %run ../01_libraries/00_api_client

%run ../01_libraries/00_api_client

# COMMAND ----------

# MAGIC %md
# MAGIC # Parametrização

# COMMAND ----------

# Cria um widget para permitir a seleção da UF que será
# utilizada na consulta à API do IBGE.
#
# O valor padrão definido é SP (São Paulo).

dbutils.widgets.text(
    "uf",
    "SP",
    "UF de extração"
)

# Recupera o valor informado no widget e converte
# o conteúdo para letras maiúsculas.
uf = dbutils.widgets.get("uf").upper()

# Valida se a UF informada possui exatamente dois caracteres.
# Caso contrário, interrompe a execução apresentando um erro.
if len(uf) != 2:
    raise ValueError("Informe uma UF válida.")

# Exibe a UF selecionada para acompanhamento da execução.
print("Estado selecionado:", uf)

# COMMAND ----------

# MAGIC %md
# MAGIC # Consultando a API

# COMMAND ----------

# Monta dinamicamente o endpoint da API do IBGE,
# utilizando a UF selecionada como parâmetro da consulta.
#
# O endpoint retorna a relação de municípios pertencentes
# à Unidade Federativa informada.

url_ibge = (
    "https://servicodados.ibge.gov.br/"
    f"api/v1/localidades/estados/{uf}/municipios"
)

# Executa a consulta utilizando a função compartilhada
# get_api_data(), responsável pela comunicação HTTP,
# tratamento de erros e retorno dos metadados.
response_ibge = get_api_data(
    url=url_ibge,
    api_name="IBGE"
)

# Extrai da resposta apenas os dados dos municípios.
municipios = response_ibge["data"]

# Exibe a quantidade de municípios retornados pela API.
print("Total de municípios:", len(municipios))

# COMMAND ----------

# MAGIC %md
# MAGIC # Inspecionar os dados

# COMMAND ----------

# Exibe o primeiro registro retornado pela API do IBGE
# para analisar a estrutura original dos dados.

# A formatação indentada facilita a leitura do JSON,
# preservando caracteres especiais e acentuação.

print(
    json.dumps(
        municipios[0],
        indent=4,
        ensure_ascii=False
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Salvando JSON original no Volume

# COMMAND ----------

# Utiliza a função save_raw_json() para armazenar os dados
# originais dos municípios retornados pela API do IBGE.
#
# Os dados são gravados em formato JSON no Volume de landing,
# acompanhados de metadados sobre a origem da extração.

ibge_file = save_raw_json(
    data=municipios,
    entity="municipios_ibge",
    metadata={

        # Identificação da fonte dos dados.
        "source": "IBGE",

        # Endpoint utilizado para realizar a consulta.
        "endpoint": url_ibge,

        # Unidade Federativa consultada.
        "uf": uf,

        # Código HTTP retornado pela API.
        "status_code": response_ibge["status_code"],

        # Quantidade de registros obtidos na consulta.
        "record_count": len(municipios),

        # URL efetivamente utilizada na requisição.
        "request_url": response_ibge["url"]
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Validando a aterrissagem

# COMMAND ----------

# Exibe o caminho do arquivo JSON gerado durante a extração.
# Em seguida, lista os arquivos presentes no diretório
# correspondente dentro do Volume Bronze.
#
# Essa verificação permite confirmar visualmente se o arquivo
# e seus metadados foram armazenados corretamente.

# Apresenta o caminho completo do arquivo gerado.
print("Arquivo gerado:", ibge_file)

# Exibe uma identificação para a listagem do diretório.
print("\nConteúdo do diretório:")

# Lista e apresenta os arquivos armazenados no diretório
# onde o JSON da extração foi gravado.
display(
    dbutils.fs.ls(
        ibge_file.rsplit("/", 1)[0]
    )
)

# COMMAND ----------


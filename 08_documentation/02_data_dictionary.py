# Databricks notebook source
dicionario_dados = {
    "BRONZE": [
        {
            "tabela": "brz_municipios",
            "descricao": "Dados brutos de municípios do IBGE"
        },
        {
            "tabela": "brz_rotas",
            "descricao": "Dados brutos de rotas do OSRM"
        },
        {
            "tabela": "brz_clima",
            "descricao": "Dados brutos meteorológicos"
        }
    ],

    "SILVER": [
        {
            "tabela": "slv_municipios",
            "descricao": "Municípios normalizados"
        },
        {
            "tabela": "slv_rotas",
            "descricao": "Rotas estruturadas e tratadas"
        },
        {
            "tabela": "slv_clima_horario",
            "descricao": "Observações meteorológicas por hora"
        }
    ],

    "GOLD": [
        {
            "tabela": "dim_municipio",
            "descricao": "Dimensão de municípios"
        },
        {
            "tabela": "dim_data",
            "descricao": "Dimensão calendário"
        },
        {
            "tabela": "fato_rota_clima",
            "descricao": "Fatos de rotas associados ao clima"
        },
        {
            "tabela": "agg_ranking_rotas",
            "descricao": "Ranking de rotas"
        },
        {
            "tabela": "agg_clima_municipio",
            "descricao": "Indicadores climáticos por município"
        },
        {
            "tabela": "agg_clima_diario",
            "descricao": "Indicadores climáticos diários"
        },
        {
            "tabela": "audit_qualidade",
            "descricao": "Histórico de verificações de qualidade"
        },
        {
            "tabela": "agg_quality_score",
            "descricao": "Indicador agregado de qualidade"
        }
    ]
}

for camada, tabelas in dicionario_dados.items():

    print(f"\n===== {camada} =====")

    for tabela in tabelas:
        print(
            f"{tabela['tabela']} - "
            f"{tabela['descricao']}"
        )

# COMMAND ----------


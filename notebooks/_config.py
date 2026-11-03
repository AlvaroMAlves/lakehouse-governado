# Databricks notebook source
# MAGIC %md
# MAGIC # Configuração comum
# MAGIC
# MAGIC Os outros notebooks rodam este com `%run ./_config`. Assim, nome do catálogo e caminhos ficam num lugar só.
# MAGIC
# MAGIC **Ambiente:** cada ambiente tem o seu catálogo (`fintech_dev`, `fintech_prod`). O mesmo código roda nos dois;
# MAGIC só muda o parâmetro. É assim que empresas separam desenvolvimento de produção no Unity Catalog.

# COMMAND ----------

dbutils.widgets.dropdown("ambiente", "dev", ["dev", "prod"], "Ambiente")
ambiente = dbutils.widgets.get("ambiente")

catalogo = f"fintech_{ambiente}"

# Arquivos brutos chegam num "volume" (uma pasta governada pelo Unity Catalog)
caminho_arquivos = f"/Volumes/{catalogo}/landing/arquivos"

# O Auto Loader guarda aqui o que já leu, para não ler o mesmo arquivo duas vezes
caminho_checkpoints = f"/Volumes/{catalogo}/landing/checkpoints"

# "Hoje" para a fintech fictícia: os dados vão até esta data.
# Serve para saber se uma cobrança não paga já venceu (inadimplência) ou ainda está no prazo.
data_referencia = "2026-10-31"

print(f"Ambiente: {ambiente} | Catálogo: {catalogo} | Data de referência: {data_referencia}")

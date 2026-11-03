# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Preparar o ambiente
# MAGIC
# MAGIC Cria a estrutura no Unity Catalog. A hierarquia é **catálogo → schema → tabela (ou volume)**.
# MAGIC
# MAGIC | Schema | Para que serve |
# MAGIC | --- | --- |
# MAGIC | `landing` | Onde os arquivos dos sistemas de origem chegam, do jeito que vieram |
# MAGIC | `bronze` | Os mesmos dados, já em tabela, sem nenhuma correção. É a "foto" da origem |
# MAGIC | `silver` | Dados limpos: sem duplicatas, formatos padronizados, regras de qualidade aplicadas |
# MAGIC | `gold` | Tabelas prontas para relatório e indicadores |
# MAGIC
# MAGIC Pode rodar quantas vezes quiser: tudo usa `IF NOT EXISTS`.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Fintech fictícia: ambiente {ambiente}'")

camadas = {
    "landing": "Arquivos brutos recebidos dos sistemas de origem",
    "bronze": "Dados brutos em tabela, sem correções, com metadados de ingestão",
    "silver": "Dados limpos e padronizados, com regras de qualidade",
    "gold": "Tabelas de negócio prontas para relatórios e indicadores",
}
for schema, descricao in camadas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{descricao}'")

# Volumes: pastas de arquivos governadas pelo Unity Catalog
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.arquivos COMMENT 'Arquivos exportados pelos sistemas de origem'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.checkpoints COMMENT 'Controle interno do Auto Loader'")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))

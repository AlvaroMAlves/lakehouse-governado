# Databricks notebook source
# MAGIC %md
# MAGIC # 03. Ingerir na camada Bronze (Auto Loader)
# MAGIC
# MAGIC Lê os arquivos da `landing` e grava em tabelas Bronze **sem corrigir nada**. Cada linha ganha dois metadados:
# MAGIC - `_arquivo_origem`: de qual arquivo a linha veio (rastreabilidade)
# MAGIC - `_ingerido_em`: quando foi carregada
# MAGIC
# MAGIC **Auto Loader** é o leitor incremental do Databricks: ele guarda num "checkpoint" quais arquivos já leu.
# MAGIC Na próxima execução, lê só os arquivos novos. Por isso, rodar este notebook depois do lote 2 acrescenta
# MAGIC só outubro, sem recarregar tudo.
# MAGIC
# MAGIC Todas as colunas entram como texto (string). Converter tipos é trabalho da Silver; a Bronze guarda o dado como veio.
# MAGIC Se um registro vier com campo inesperado, ele vai para a coluna `_rescued_data` em vez de se perder.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F

def ingerir(entidade, formato):
    origem = f"{caminho_arquivos}/{entidade}"
    checkpoint = f"{caminho_checkpoints}/{entidade}"
    tabela = f"{catalogo}.bronze.{entidade}"

    leitor = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", formato)
        .option("cloudFiles.schemaLocation", checkpoint)
        .option("cloudFiles.inferColumnTypes", "false")  # tudo como texto
        .option("cloudFiles.partitionColumns", "lote")    # lê o número do lote do nome da pasta (lote=1)
    )
    if formato == "csv":
        leitor = leitor.option("header", "true")

    dados = leitor.load(origem).select(
        "*",
        F.col("_metadata.file_path").alias("_arquivo_origem"),
        F.current_timestamp().alias("_ingerido_em"),
    )

    consulta = (
        dados.writeStream
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)  # lê o que houver de novo e para (modo lote)
        .toTable(tabela)
    )
    consulta.awaitTermination()
    print(f"{tabela}: ok")

# COMMAND ----------

ingerir("clientes", "json")
ingerir("cobrancas", "csv")
ingerir("pagamentos", "json")

# COMMAND ----------

# Conferência: quantas linhas de cada lote estão na Bronze
display(spark.sql(f"""
    SELECT 'clientes' AS tabela, lote, count(*) AS linhas FROM {catalogo}.bronze.clientes GROUP BY lote
    UNION ALL
    SELECT 'cobrancas', lote, count(*) FROM {catalogo}.bronze.cobrancas GROUP BY lote
    UNION ALL
    SELECT 'pagamentos', lote, count(*) FROM {catalogo}.bronze.pagamentos GROUP BY lote
    ORDER BY tabela, lote
"""))

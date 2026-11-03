# Databricks notebook source
# MAGIC %md
# MAGIC # 99. Apagar todos os dados do ambiente
# MAGIC
# MAGIC Apaga o catálogo inteiro (arquivos, checkpoints e tabelas de todas as camadas) para começar do zero.
# MAGIC Depois, rode de novo: 01 → 02 (lote 1) → 03 → 02 (lote 2) → 03 → 04 → 05.
# MAGIC
# MAGIC **Proteção:** só apaga se a caixa "Confirmar" estiver em SIM.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("confirmar", "NAO", ["NAO", "SIM"], "Confirmar")

if dbutils.widgets.get("confirmar") == "SIM":
    spark.sql(f"DROP CATALOG IF EXISTS {catalogo} CASCADE")
    print(f"Catálogo {catalogo} apagado. Volte a caixa Confirmar para NAO.")
else:
    print("Nada foi apagado. Para apagar, mude a caixa Confirmar para SIM e rode de novo.")

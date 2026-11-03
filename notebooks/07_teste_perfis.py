# Databricks notebook source
# MAGIC %md
# MAGIC # 07. Teste: o que cada perfil enxerga
# MAGIC
# MAGIC Mostra de quais grupos você faz parte agora e o que enxerga na Silver (dado pessoal) e na Gold (produtos).
# MAGIC Rode com membros diferentes nos grupos para comparar perfis.
# MAGIC
# MAGIC **Atenção:** mudanças de grupo levam uns 40 minutos para valer. E enquanto você estiver fora do
# MAGIC `servico_pipeline` e da `auditoria`, **não rode os notebooks 04 e 05**: eles leriam dado mascarado e gravariam a Silver errada.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

grupos = ["engenharia_dados", "servico_pipeline", "auditoria", "analistas", "area_credito", "area_cartoes"]
consulta = ", ".join(f"is_account_group_member('{gr}') AS {gr}" for gr in grupos)
display(spark.sql(f"SELECT {consulta}"))

# COMMAND ----------

# Dado pessoal na Silver: aparece com máscara para quem não é da auditoria nem do servico_pipeline
display(spark.sql(f"""
    SELECT cliente_id, nome, cpf, email, telefone, data_nascimento, renda_mensal
    FROM {catalogo}.silver.clientes ORDER BY cliente_id LIMIT 5
"""))

# COMMAND ----------

# Produtos visíveis na Gold: área de crédito deve ver só EMPRESTIMO
display(spark.sql(f"""
    SELECT produto, count(*) AS cobrancas_visiveis
    FROM {catalogo}.gold.fato_cobrancas GROUP BY produto ORDER BY produto
"""))

# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 0b: teste de grupos
# MAGIC
# MAGIC Antes de rodar: crie o grupo **auditoria** (avatar → Settings → Identity and access → Groups) e coloque você como membro.
# MAGIC
# MAGIC O teste confere se o grupo é do tipo que o Unity Catalog aceita (grupo da conta) ou do tipo antigo (grupo local do workspace).

# COMMAND ----------

resultados = []

def testar(nome, sql):
    try:
        linhas = spark.sql(sql).limit(5).collect()
        resultados.append((nome, "OK", str(linhas[:2])[:200]))
    except Exception as e:
        resultados.append((nome, "ERRO", str(e).split("\n")[0][:200]))

# COMMAND ----------

# 1. O grupo é visto como grupo da conta (o tipo que o Unity Catalog usa)?
testar("grupo_da_conta", "SELECT is_account_group_member('auditoria') AS membro")

# 2. O grupo é visto como grupo local do workspace (tipo antigo)?
testar("grupo_local", "SELECT is_member('auditoria') AS membro")

# COMMAND ----------

# 3. O Unity Catalog aceita dar permissão para o grupo?
spark.sql("CREATE CATALOG IF NOT EXISTS teste_grupos")
testar("grant_para_grupo", "GRANT USE CATALOG ON CATALOG teste_grupos TO `auditoria`")
testar("ver_permissoes", "SHOW GRANTS ON CATALOG teste_grupos")

# COMMAND ----------

# 4. A máscara mostra o CPF inteiro para quem é da auditoria?
spark.sql("CREATE SCHEMA IF NOT EXISTS teste_grupos.teste")
spark.sql("""
    CREATE OR REPLACE TABLE teste_grupos.teste.clientes AS
    SELECT * FROM VALUES (1, '123.456.789-01') AS t(id, cpf)
""")
spark.sql("""
    CREATE OR REPLACE FUNCTION teste_grupos.teste.mascara_cpf(cpf STRING)
    RETURN CASE WHEN is_account_group_member('auditoria') THEN cpf
                ELSE concat('***.***.***-', right(cpf, 2)) END
""")
spark.sql("ALTER TABLE teste_grupos.teste.clientes ALTER COLUMN cpf SET MASK teste_grupos.teste.mascara_cpf")
testar("mascara_para_auditoria", "SELECT cpf FROM teste_grupos.teste.clientes")

# COMMAND ----------

# 5. Limpeza
spark.sql("DROP CATALOG IF EXISTS teste_grupos CASCADE")

# COMMAND ----------

# 6. Resultado: tire um print e cole no chat
display(spark.createDataFrame(resultados, ["teste", "status", "detalhe"]))

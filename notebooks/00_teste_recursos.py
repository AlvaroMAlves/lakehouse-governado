# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 0: teste dos recursos da Free Edition
# MAGIC
# MAGIC Este notebook confere se a versão gratuita do Databricks tem o que o projeto precisa:
# MAGIC criar catálogo, marcar colunas (tags), máscara de coluna, filtro de linha, grupos e tabelas de sistema
# MAGIC (auditoria, linhagem, custo).
# MAGIC
# MAGIC **Como usar:** clique em **Run all** (Executar tudo). A última célula mostra uma tabela com OK ou ERRO para cada teste.
# MAGIC No fim, tudo o que foi criado é apagado.

# COMMAND ----------

# Cada teste roda um comando SQL e guarda se deu certo ou não.
resultados = []

def testar(nome, sql):
    try:
        df = spark.sql(sql)
        linhas = df.limit(5).collect()
        resultados.append((nome, "OK", str(linhas[:2])[:200]))
    except Exception as e:
        resultados.append((nome, "ERRO", str(e).split("\n")[0][:200]))

# COMMAND ----------

# 1. Quem sou eu e quais catálogos existem
testar("usuario_atual", "SELECT current_user() AS usuario, current_metastore() AS metastore")
testar("listar_catalogos", "SHOW CATALOGS")

# COMMAND ----------

# 2. Criar um catálogo próprio (ideal: um catálogo por ambiente, como dev e prod).
#    Se der erro, usamos o catálogo padrão "workspace" e separamos por schema.
testar("criar_catalogo", "CREATE CATALOG IF NOT EXISTS teste_fase0")

# Se o catálogo não puder ser criado, o teste continua no catálogo padrão.
catalogo = "teste_fase0" if resultados[-1][1] == "OK" else "workspace"
print("Catálogo usado nos testes:", catalogo)

# COMMAND ----------

# 3. Schema e tabela com um CPF fictício
testar("criar_schema", f"CREATE SCHEMA IF NOT EXISTS {catalogo}.teste")
testar("criar_tabela", f"""
    CREATE OR REPLACE TABLE {catalogo}.teste.clientes AS
    SELECT * FROM VALUES
        (1, 'Ana',   '123.456.789-01', 'SP'),
        (2, 'Bruno', '987.654.321-00', 'RS')
    AS t(id, nome, cpf, uf)
""")

# COMMAND ----------

# 4. Tag de classificação na coluna (marca o CPF como dado pessoal, para a LGPD)
testar("tag_coluna", f"ALTER TABLE {catalogo}.teste.clientes ALTER COLUMN cpf SET TAGS ('classificacao' = 'dado_pessoal')")

# COMMAND ----------

# 5. Máscara de coluna: quem não está no grupo 'auditoria' vê só os 2 últimos dígitos do CPF.
#    Como o grupo ainda não existe, o esperado é ver o CPF mascarado.
testar("criar_funcao_mascara", f"""
    CREATE OR REPLACE FUNCTION {catalogo}.teste.mascara_cpf(cpf STRING)
    RETURN CASE WHEN is_account_group_member('auditoria') THEN cpf
                ELSE concat('***.***.***-', right(cpf, 2)) END
""")
testar("aplicar_mascara", f"ALTER TABLE {catalogo}.teste.clientes ALTER COLUMN cpf SET MASK {catalogo}.teste.mascara_cpf")
testar("ler_com_mascara", f"SELECT id, cpf FROM {catalogo}.teste.clientes")

# COMMAND ----------

# 6. Filtro de linha: quem não está no grupo 'auditoria' vê só os clientes de SP.
testar("criar_funcao_filtro", f"""
    CREATE OR REPLACE FUNCTION {catalogo}.teste.filtro_uf(uf STRING)
    RETURN is_account_group_member('auditoria') OR uf = 'SP'
""")
testar("aplicar_filtro", f"ALTER TABLE {catalogo}.teste.clientes SET ROW FILTER {catalogo}.teste.filtro_uf ON (uf)")
testar("ler_com_filtro", f"SELECT id, nome, uf FROM {catalogo}.teste.clientes")

# COMMAND ----------

# 7. Grupos: a função que as máscaras usam responde?
testar("funcao_grupo", "SELECT is_account_group_member('admins') AS sou_admin")

# COMMAND ----------

# 8. Tabelas de sistema (auditoria, linhagem, custo, catálogo de metadados)
testar("sistema_auditoria", "SELECT event_time, action_name FROM system.access.audit LIMIT 5")
testar("sistema_linhagem", "SELECT * FROM system.access.table_lineage LIMIT 5")
testar("sistema_custo", "SELECT usage_date, sku_name, usage_quantity FROM system.billing.usage LIMIT 5")
testar("sistema_tags", "SELECT * FROM system.information_schema.column_tags LIMIT 5")

# COMMAND ----------

# 9. Limpeza: apaga tudo o que o teste criou
if catalogo == "teste_fase0":
    spark.sql("DROP CATALOG IF EXISTS teste_fase0 CASCADE")
else:
    spark.sql("DROP SCHEMA IF EXISTS workspace.teste CASCADE")

# COMMAND ----------

# 10. Resultado: copie esta tabela (ou tire um print) e cole no chat do Claude Code
display(spark.createDataFrame(resultados, ["teste", "status", "detalhe"]))

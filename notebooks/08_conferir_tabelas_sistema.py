# Databricks notebook source
# MAGIC %md
# MAGIC # 08. Fase 4: as tabelas de sistema já têm dados?
# MAGIC
# MAGIC O Databricks registra sozinho, em tabelas do catálogo `system`, **quem acessou o quê** (auditoria),
# MAGIC **de onde veio cada tabela** (linhagem) e **quanto foi usado** (uso/custo). O painel de governança vai ler daí.
# MAGIC
# MAGIC Na Fase 0 essas tabelas abriam, mas vieram vazias (conta nova). Este notebook confere de novo:
# MAGIC para cada tabela de sistema, mostra quantas linhas existem, o período coberto e quantas falam do nosso catálogo.
# MAGIC
# MAGIC **Como usar:** **Run all**. Copie a tabela da última célula (ou tire um print) e cole no chat do Claude Code.
# MAGIC Não altera nada: só lê.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

resultados = []

def conferir(nome, sql):
    """Roda uma contagem e guarda o resultado (ou o erro, sem parar o notebook)."""
    try:
        linha = spark.sql(sql).collect()[0]
        resultados.append((nome, "OK", str(linha.asDict())[:300]))
    except Exception as e:
        resultados.append((nome, "ERRO", str(e).split("\n")[0][:300]))

# COMMAND ----------

# 1. Auditoria: eventos registrados (quem fez o quê, quando)
conferir("auditoria_total", """
    SELECT count(*) AS linhas, min(event_time) AS primeiro, max(event_time) AS ultimo
    FROM system.access.audit
""")

# Eventos que citam o nosso catálogo (leituras, GRANTs, criação de tabelas...)
conferir("auditoria_nosso_catalogo", f"""
    SELECT count(*) AS linhas, count(DISTINCT action_name) AS tipos_de_acao
    FROM system.access.audit
    WHERE to_json(request_params) LIKE '%{catalogo}%'
""")

# Tipos de ação mais comuns (ajuda a escolher o que mostrar no painel)
conferir("auditoria_top_acoes", """
    SELECT to_json(collect_list(struct(action_name, n))) AS top
    FROM (SELECT action_name, count(*) AS n FROM system.access.audit
          GROUP BY action_name ORDER BY n DESC LIMIT 8)
""")

# COMMAND ----------

# 2. Linhagem de tabelas: de qual tabela saiu cada tabela
conferir("linhagem_tabelas_total", """
    SELECT count(*) AS linhas, min(event_time) AS primeiro, max(event_time) AS ultimo
    FROM system.access.table_lineage
""")

conferir("linhagem_tabelas_nosso_catalogo", f"""
    SELECT count(*) AS linhas,
           count(DISTINCT target_table_full_name) AS tabelas_destino
    FROM system.access.table_lineage
    WHERE target_table_catalog = '{catalogo}' OR source_table_catalog = '{catalogo}'
""")

# Linhagem de colunas: de qual coluna saiu cada coluna (útil para rastrear o CPF da Bronze até a Silver)
conferir("linhagem_colunas_nosso_catalogo", f"""
    SELECT count(*) AS linhas
    FROM system.access.column_lineage
    WHERE target_table_catalog = '{catalogo}'
""")

# COMMAND ----------

# 3. Uso (billing): na versão gratuita provavelmente vazio. Se vier vazio, o painel mostra
#    uso por grupo a partir da auditoria, sem inventar custo (regra do projeto).
conferir("uso_billing", """
    SELECT count(*) AS linhas, min(usage_date) AS primeiro, max(usage_date) AS ultimo,
           to_json(collect_set(billing_origin_product)) AS produtos
    FROM system.billing.usage
""")

# Histórico de consultas: alternativa para medir uso por pessoa/grupo
conferir("historico_consultas", """
    SELECT count(*) AS linhas, min(start_time) AS primeiro, max(start_time) AS ultimo
    FROM system.query.history
""")

# COMMAND ----------

# 4. Metadados de governança (já sabemos que funcionam; aqui medimos a cobertura)
conferir("tags_de_coluna_nosso_catalogo", f"""
    SELECT count(*) AS colunas_com_tag
    FROM system.information_schema.column_tags
    WHERE catalog_name = '{catalogo}'
""")

conferir("tabelas_com_descricao", f"""
    SELECT count(*) AS tabelas,
           count_if(comment IS NOT NULL AND comment <> '') AS com_descricao,
           count_if(table_owner = 'engenharia_dados') AS dono_grupo
    FROM system.information_schema.tables
    WHERE table_catalog = '{catalogo}' AND table_schema <> 'information_schema'
""")

# COMMAND ----------

# 5. Resultado: copie esta tabela (ou tire um print) e cole no chat do Claude Code
display(spark.createDataFrame(resultados, ["verificacao", "status", "detalhe"]))

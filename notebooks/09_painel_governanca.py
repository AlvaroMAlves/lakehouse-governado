# Databricks notebook source
# MAGIC %md
# MAGIC # 09. Fase 4: tabelas do painel de governança
# MAGIC
# MAGIC Lê as tabelas de sistema do Databricks e grava, no schema `painel`, tabelas prontas para o painel (dashboard):
# MAGIC
# MAGIC | Tabela | Responde a pergunta |
# MAGIC | --- | --- |
# MAGIC | `cobertura` | Quanto do catálogo está documentado, tem dono e tem dado pessoal protegido? |
# MAGIC | `acessos` | Quem acessou quais tabelas, quando, e quantas tentativas foram **negadas**? |
# MAGIC | `linhagem` | De qual tabela saiu cada tabela (o caminho Bronze → Silver → Gold)? |
# MAGIC | `linhagem_dado_pessoal` | Para onde vai cada coluna com dado pessoal? Ela chega na Gold? (não deveria) |
# MAGIC | `uso_diario` | Quanto o projeto consumiu por dia e por produto do Databricks (em DBU, **não em reais**) |
# MAGIC
# MAGIC **Por que gravar tabelas em vez de ler direto das tabelas de sistema?**
# MAGIC 1. Só administradores leem as tabelas de sistema. Gravando um resumo, a `auditoria` lê o painel sem ganhar acesso ao sistema todo.
# MAGIC 2. O painel fica rápido e mostra uma "foto" com data e hora (`atualizado_em`).
# MAGIC
# MAGIC **Dado pessoal no próprio painel:** a auditoria registra o e-mail de quem acessou. Por isso a coluna `usuario`
# MAGIC recebe a mesma tag e a mesma máscara de e-mail das outras tabelas. A governança vale para ela também.
# MAGIC
# MAGIC **Como usar:** rode depois do 06, com você na `auditoria` ou no `servico_pipeline` (para gravar o e-mail sem máscara).
# MAGIC Pode rodar quantas vezes quiser: cada execução substitui a foto anterior.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

c = catalogo
p = f"{c}.painel"
g = f"{c}.governanca"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {p} COMMENT 'Tabelas do painel de governança, geradas a partir das tabelas de sistema'")

def ler_ou_vazio(nome_view, sql):
    """Algumas visões de metadados podem não existir em todas as versões. Se falhar, segue sem elas."""
    try:
        spark.sql(sql).createOrReplaceTempView(nome_view)
        return True
    except Exception as e:
        print(f"Aviso: {nome_view} indisponível ({str(e).splitlines()[0][:150]})")
        return False

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Cobertura da governança, por camada

# COMMAND ----------

tem_mascaras = ler_ou_vazio("v_mascaras", f"""
    SELECT table_schema, table_name, column_name FROM {c}.information_schema.column_masks
""")

# Cada parte é contada por camada em separado e depois juntada (mais fácil de ler e de conferir)
mascaradas = (f"""
    SELECT pe.camada, count(*) AS colunas_sensiveis_mascaradas
    FROM pessoais pe JOIN v_mascaras m
      ON m.table_schema = pe.camada AND m.table_name = pe.table_name AND m.column_name = pe.column_name
    GROUP BY pe.camada""" if tem_mascaras else
    "SELECT camada, CAST(NULL AS BIGINT) AS colunas_sensiveis_mascaradas FROM pessoais GROUP BY camada")

spark.sql(f"""
    CREATE OR REPLACE TABLE {p}.cobertura AS
    WITH pessoais AS (
        SELECT DISTINCT schema_name AS camada, table_name, column_name
        FROM {c}.information_schema.column_tags
        WHERE tag_name = 'classificacao' AND schema_name IN ('bronze', 'silver', 'gold')
    ),
    t AS (
        SELECT table_schema AS camada,
               count(*) AS tabelas,
               count_if(comment IS NOT NULL AND comment <> '') AS tabelas_com_descricao,
               count_if(table_owner = 'engenharia_dados') AS tabelas_com_dono_grupo
        FROM {c}.information_schema.tables
        WHERE table_schema IN ('bronze', 'silver', 'gold')
        GROUP BY table_schema
    ),
    co AS (
        SELECT table_schema AS camada,
               count(*) AS colunas,
               count_if(comment IS NOT NULL AND comment <> '') AS colunas_com_descricao
        FROM {c}.information_schema.columns
        WHERE table_schema IN ('bronze', 'silver', 'gold')
        GROUP BY table_schema
    ),
    pe AS (SELECT camada, count(*) AS colunas_sensiveis FROM pessoais GROUP BY camada),
    ma AS ({mascaradas})
    SELECT t.camada, t.tabelas, t.tabelas_com_descricao, t.tabelas_com_dono_grupo,
           co.colunas, co.colunas_com_descricao,
           coalesce(pe.colunas_sensiveis, 0) AS colunas_sensiveis,
           coalesce(ma.colunas_sensiveis_mascaradas, 0) AS colunas_sensiveis_mascaradas,
           current_timestamp() AS atualizado_em
    FROM t
    LEFT JOIN co ON co.camada = t.camada
    LEFT JOIN pe ON pe.camada = t.camada
    LEFT JOIN ma ON ma.camada = t.camada
""")
display(spark.table(f"{p}.cobertura").orderBy("camada"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Acessos às tabelas do projeto (auditoria)
# MAGIC
# MAGIC Cada leitura de tabela gera eventos no Unity Catalog. Contamos por dia, pessoa, tabela, ação e resultado.
# MAGIC Um resultado **negado** mostra a governança funcionando: alguém tentou ler o que não podia.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {p}.acessos AS
    WITH eventos AS (
        SELECT event_date AS data,
               user_identity.email AS usuario,
               action_name AS acao,
               coalesce(request_params['full_name_arg'], request_params['table_full_name'],
                        request_params['name']) AS objeto,
               CASE WHEN response.status_code = 200 THEN 'permitido' ELSE 'negado' END AS resultado
        FROM system.access.audit
        WHERE service_name = 'unityCatalog'
    )
    SELECT data, usuario, acao, objeto,
           split(objeto, '[.]')[1] AS camada,
           resultado,
           count(*) AS eventos,
           current_timestamp() AS atualizado_em
    FROM eventos
    WHERE objeto LIKE '{c}.%'
    GROUP BY ALL
""")

# O e-mail é dado pessoal: mesma tag e mesma máscara das outras tabelas
spark.sql(f"""ALTER TABLE {p}.acessos ALTER COLUMN usuario
              SET TAGS ('classificacao' = 'dado_pessoal', 'tipo_dado_pessoal' = 'email')""")
spark.sql(f"ALTER TABLE {p}.acessos ALTER COLUMN usuario SET MASK {g}.mascara_email")

display(spark.sql(f"""
    SELECT camada, resultado, sum(eventos) AS eventos
    FROM {p}.acessos GROUP BY ALL ORDER BY camada, resultado
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Linhagem de tabelas

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {p}.linhagem AS
    SELECT coalesce(source_table_full_name, source_path) AS origem,
           target_table_full_name AS destino,
           split(target_table_full_name, '[.]')[1] AS camada_destino,
           max(event_time) AS ultima_execucao,
           count(*) AS execucoes,
           current_timestamp() AS atualizado_em
    FROM system.access.table_lineage
    WHERE target_table_catalog = '{c}'
      AND split(target_table_full_name, '[.]')[1] IN ('bronze', 'silver', 'gold')
    GROUP BY ALL
""")
display(spark.table(f"{p}.linhagem").orderBy("camada_destino", "destino"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Para onde vai o dado pessoal (linhagem de colunas)
# MAGIC
# MAGIC Parte das colunas marcadas como dado pessoal e segue a linhagem. A regra do projeto é que nenhum dado
# MAGIC pessoal **bruto** chegue à Gold. Na Gold só podem aparecer versões **generalizadas** (por exemplo,
# MAGIC `renda_mensal` vira `faixa_renda` e `data_nascimento` vira `faixa_etaria`). A coluna `forma` mostra isso.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {p}.linhagem_dado_pessoal AS
    SELECT DISTINCT
           l.source_table_full_name AS tabela_origem,
           l.source_column_name     AS coluna_origem,
           t.tag_value              AS tipo_dado_pessoal,
           l.target_table_full_name AS tabela_destino,
           l.target_column_name     AS coluna_destino,
           split(l.target_table_full_name, '[.]')[1] AS camada_destino,
           CASE WHEN l.target_column_name = l.source_column_name THEN 'bruto'
                ELSE 'derivado' END AS forma,
           current_timestamp()      AS atualizado_em
    FROM system.access.column_lineage l
    JOIN {c}.information_schema.column_tags t
      ON l.source_table_full_name = concat('{c}.', t.schema_name, '.', t.table_name)
     AND l.source_column_name = t.column_name
     AND t.tag_name = 'tipo_dado_pessoal'
    WHERE l.target_table_catalog = '{c}'
""")
display(spark.table(f"{p}.linhagem_dado_pessoal").orderBy("tabela_origem", "coluna_origem"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Uso diário (em DBU)
# MAGIC
# MAGIC DBU é a unidade de consumo do Databricks. A versão gratuita não é cobrada, então o painel mostra **consumo**,
# MAGIC não custo em reais. Em uma empresa, bastaria juntar com `system.billing.list_prices` para ter o valor.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {p}.uso_diario AS
    SELECT usage_date AS data,
           billing_origin_product AS produto,
           sku_name,
           usage_unit AS unidade,
           sum(usage_quantity) AS quantidade,
           current_timestamp() AS atualizado_em
    FROM system.billing.usage
    GROUP BY ALL
""")
display(spark.table(f"{p}.uso_diario").orderBy("data", "produto"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Descrições, permissões e dono

# COMMAND ----------

descricoes = {
    "cobertura": "Cobertura da governança por camada: descrição, dono e dado pessoal mascarado",
    "acessos": "Eventos de acesso às tabelas do projeto por dia, pessoa, tabela e resultado (permitido ou negado)",
    "linhagem": "Linhagem de tabelas: de qual origem cada tabela foi gerada",
    "linhagem_dado_pessoal": "Caminho das colunas com dado pessoal entre as camadas",
    "uso_diario": "Consumo diário do Databricks por produto, em DBU (não é custo em reais)",
}
for tabela, texto in descricoes.items():
    spark.sql(f"COMMENT ON TABLE {p}.{tabela} IS '{texto}'")
    spark.sql(f"ALTER TABLE {p}.{tabela} SET TAGS ('camada' = 'painel', 'dominio' = 'governanca')")
    spark.sql(f"ALTER TABLE {p}.{tabela} OWNER TO `engenharia_dados`")

# A auditoria lê o painel; engenharia e pipeline já têm acesso pelo catálogo
spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {p} TO `auditoria`")
spark.sql(f"ALTER SCHEMA {p} OWNER TO `engenharia_dados`")
print("Painel pronto:", ", ".join(descricoes))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência rápida (copie e cole no chat do Claude Code)

# COMMAND ----------

resumo = spark.sql(f"""
    SELECT 'cobertura' AS tabela, count(*) AS linhas FROM {p}.cobertura
    UNION ALL SELECT 'acessos', count(*) FROM {p}.acessos
    UNION ALL SELECT 'acessos_negados', coalesce(sum(eventos), 0) FROM {p}.acessos WHERE resultado = 'negado'
    UNION ALL SELECT 'linhagem', count(*) FROM {p}.linhagem
    UNION ALL SELECT 'linhagem_dado_pessoal', count(*) FROM {p}.linhagem_dado_pessoal
    UNION ALL SELECT 'dado_pessoal_bruto_na_gold (deve ser 0)', count(*) FROM {p}.linhagem_dado_pessoal
              WHERE camada_destino = 'gold' AND forma = 'bruto'
    UNION ALL SELECT 'dado_pessoal_generalizado_na_gold', count(*) FROM {p}.linhagem_dado_pessoal
              WHERE camada_destino = 'gold' AND forma = 'derivado'
    UNION ALL SELECT 'uso_diario', count(*) FROM {p}.uso_diario
""")
display(resumo)

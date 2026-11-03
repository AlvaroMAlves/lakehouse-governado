# Databricks notebook source
# MAGIC %md
# MAGIC # 05. Camada Gold: tabelas de negócio
# MAGIC
# MAGIC Modelo dimensional (Kimball): uma tabela de **fatos** (os eventos que se medem: cobranças) e uma de
# MAGIC **dimensão** (o contexto para filtrar e agrupar: o cliente).
# MAGIC
# MAGIC | Tabela | O que é |
# MAGIC | --- | --- |
# MAGIC | `gold.dim_cliente` | Perfil do cliente **sem dados pessoais** (sem nome, CPF, e-mail ou telefone) |
# MAGIC | `gold.fato_cobrancas` | Uma linha por cobrança, com o pagamento e a situação (paga, em atraso, vencida, em aberto) |
# MAGIC | `gold.indicadores_mensais` | Valor emitido, recebido e inadimplência por mês, produto e região |
# MAGIC
# MAGIC **Minimização de dados (LGPD):** quem analisa indicadores não precisa saber quem é o cliente.
# MAGIC Por isso a Gold não tem dados pessoais; eles ficam só na Silver, que terá acesso restrito na Fase 3.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.gold.dim_cliente AS
SELECT
    cliente_id,
    uf,
    regiao,
    CASE
        WHEN idade < 25 THEN '18-24'
        WHEN idade < 35 THEN '25-34'
        WHEN idade < 45 THEN '35-44'
        WHEN idade < 60 THEN '45-59'
        ELSE '60+'
    END AS faixa_etaria,
    CASE
        WHEN renda_mensal < 2000 THEN 'até 2 mil'
        WHEN renda_mensal < 5000 THEN '2 a 5 mil'
        WHEN renda_mensal < 10000 THEN '5 a 10 mil'
        ELSE 'acima de 10 mil'
    END AS faixa_renda,
    data_cadastro,
    cpf_valido
FROM (
    SELECT *, floor(months_between(DATE '{data_referencia}', data_nascimento) / 12) AS idade
    FROM {catalogo}.silver.clientes
)
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.gold.fato_cobrancas AS
WITH pagos AS (
    SELECT cobranca_id,
           sum(valor_pago)             AS valor_pago,
           min(data_pagamento)         AS data_pagamento,
           min_by(meio_pagamento, data_pagamento) AS meio_pagamento
    FROM {catalogo}.silver.pagamentos
    GROUP BY cobranca_id
)
SELECT
    c.cobranca_id,
    c.cliente_id,
    c.produto,
    c.valor,
    c.data_emissao,
    c.data_vencimento,
    p.valor_pago,
    CAST(p.data_pagamento AS DATE) AS data_pagamento,
    p.meio_pagamento,
    datediff(CAST(p.data_pagamento AS DATE), c.data_vencimento) AS dias_atraso,
    CASE
        WHEN p.cobranca_id IS NOT NULL AND CAST(p.data_pagamento AS DATE) <= c.data_vencimento THEN 'PAGA_EM_DIA'
        WHEN p.cobranca_id IS NOT NULL THEN 'PAGA_COM_ATRASO'
        WHEN c.data_vencimento < DATE '{data_referencia}' THEN 'VENCIDA'
        ELSE 'EM_ABERTO'
    END AS situacao
FROM {catalogo}.silver.cobrancas c
LEFT JOIN pagos p ON c.cobranca_id = p.cobranca_id
""")

# COMMAND ----------

# Inadimplência = valor vencido e não pago ÷ valor das cobranças que já venceram.
# Cobranças que ainda não venceram ficam fora da conta: ainda estão no prazo.
spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.gold.indicadores_mensais AS
SELECT
    date_trunc('MONTH', f.data_emissao)                                   AS mes,
    f.produto,
    d.regiao,
    count(*)                                                              AS qtd_cobrancas,
    sum(f.valor)                                                          AS valor_emitido,
    coalesce(sum(f.valor_pago), 0)                                        AS valor_recebido,
    sum(CASE WHEN f.situacao = 'VENCIDA' THEN f.valor ELSE 0 END)         AS valor_vencido,
    round(
        sum(CASE WHEN f.situacao = 'VENCIDA' THEN f.valor ELSE 0 END)
        / nullif(sum(CASE WHEN f.data_vencimento < DATE '{data_referencia}' THEN f.valor END), 0)
    , 4)                                                                  AS taxa_inadimplencia
FROM {catalogo}.gold.fato_cobrancas f
JOIN {catalogo}.gold.dim_cliente d ON f.cliente_id = d.cliente_id
GROUP BY ALL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# Situação das cobranças
display(spark.sql(f"""
    SELECT situacao, count(*) AS qtd, sum(valor) AS valor
    FROM {catalogo}.gold.fato_cobrancas GROUP BY situacao ORDER BY qtd DESC
"""))

# COMMAND ----------

# Inadimplência por produto (todos os meses)
display(spark.sql(f"""
    SELECT produto,
           sum(valor_emitido) AS valor_emitido,
           sum(valor_vencido) AS valor_vencido,
           round(sum(valor_vencido) / sum(valor_emitido) * 100, 2) AS pct_vencido_sobre_emitido
    FROM {catalogo}.gold.indicadores_mensais
    GROUP BY produto ORDER BY produto
"""))

# COMMAND ----------

# Inadimplência por faixa de renda e por região (só cobranças que já venceram)
display(spark.sql(f"""
    SELECT 'faixa_renda' AS dimensao, d.faixa_renda AS grupo,
           round(avg(CASE WHEN f.situacao = 'VENCIDA' THEN 1 ELSE 0 END) * 100, 2) AS pct_inadimplencia
    FROM {catalogo}.gold.fato_cobrancas f JOIN {catalogo}.gold.dim_cliente d USING (cliente_id)
    WHERE f.data_vencimento < DATE '{data_referencia}'
    GROUP BY ALL
    UNION ALL
    SELECT 'regiao', d.regiao,
           round(avg(CASE WHEN f.situacao = 'VENCIDA' THEN 1 ELSE 0 END) * 100, 2)
    FROM {catalogo}.gold.fato_cobrancas f JOIN {catalogo}.gold.dim_cliente d USING (cliente_id)
    WHERE f.data_vencimento < DATE '{data_referencia}'
    GROUP BY ALL
    ORDER BY dimensao, pct_inadimplencia DESC
"""))

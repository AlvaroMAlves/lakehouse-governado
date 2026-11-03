# Databricks notebook source
# MAGIC %md
# MAGIC # 04. Camada Silver: limpar e padronizar
# MAGIC
# MAGIC | Tabela | O que é feito |
# MAGIC | --- | --- |
# MAGIC | `silver.clientes` | Remove duplicatas, fica com a versão mais recente de cada cliente, padroniza CPF, e-mail, UF e data de nascimento, marca CPF inválido e cria a coluna região |
# MAGIC | `silver.cobrancas` | Converte tipos, padroniza o produto e deixa só cobranças válidas |
# MAGIC | `silver.pagamentos` | Converte tipos, remove pagamentos duplicados e deixa só os de cobranças válidas |
# MAGIC | `silver.quarentena` | Registros rejeitados, com o motivo. Nada é apagado em silêncio |
# MAGIC
# MAGIC **Por que quarentena?** Dado ruim descartado sem aviso esconde problema na origem. Isolando e contando,
# MAGIC dá para medir a qualidade e cobrar a correção de quem gera o dado.
# MAGIC
# MAGIC **Recarga completa:** as tabelas são recriadas a cada execução a partir da Bronze (`CREATE OR REPLACE`).
# MAGIC Com este volume de dados é simples e seguro. Com milhões de linhas, o caminho seria carga incremental com `MERGE`.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Função de validação do CPF
# MAGIC
# MAGIC Uma função SQL guardada no Unity Catalog. Ela confere os dois dígitos verificadores pela regra oficial
# MAGIC e pode ser reutilizada por qualquer consulta, com permissão controlada como uma tabela.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE FUNCTION {catalogo}.silver.cpf_valido(cpf STRING)
RETURNS BOOLEAN
COMMENT 'Confere os dígitos verificadores de um CPF com 11 números (sem pontuação)'
RETURN CASE
    WHEN cpf IS NULL OR NOT cpf RLIKE '^[0-9]{{11}}$' THEN false
    ELSE
        (aggregate(sequence(0, 8), 0, (soma, i) -> soma + try_cast(substr(cpf, i + 1, 1) AS INT) * (10 - i)) * 10) % 11 % 10
            = try_cast(substr(cpf, 10, 1) AS INT)
        AND
        (aggregate(sequence(0, 9), 0, (soma, i) -> soma + try_cast(substr(cpf, i + 1, 1) AS INT) * (11 - i)) * 10) % 11 % 10
            = try_cast(substr(cpf, 11, 1) AS INT)
END
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clientes

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.silver.clientes AS
WITH tratados AS (
    SELECT
        try_cast(cliente_id AS BIGINT)                       AS cliente_id,
        trim(nome)                                           AS nome,
        regexp_replace(cpf, '[^0-9]', '')                    AS cpf,           -- só números
        lower(trim(email))                                   AS email,
        telefone,
        coalesce(try_to_date(data_nascimento, 'yyyy-MM-dd'),
                 try_to_date(data_nascimento, 'dd/MM/yyyy')) AS data_nascimento,  -- aceita os dois formatos
        upper(trim(uf))                                      AS uf,
        try_cast(renda_mensal AS DECIMAL(12, 2))             AS renda_mensal,
        try_cast(data_cadastro AS DATE)                      AS data_cadastro,
        try_cast(atualizado_em AS TIMESTAMP)                 AS atualizado_em,
        _ingerido_em
    FROM {catalogo}.bronze.clientes
)
SELECT
    cliente_id, nome, cpf,
    {catalogo}.silver.cpf_valido(cpf) AS cpf_valido,
    email, telefone, data_nascimento, uf,
    CASE
        WHEN uf IN ('PR', 'RS', 'SC') THEN 'Sul'
        WHEN uf IN ('SP', 'RJ', 'MG', 'ES') THEN 'Sudeste'
        WHEN uf IN ('DF', 'GO', 'MT', 'MS') THEN 'Centro-Oeste'
        WHEN uf IN ('BA', 'PE', 'CE', 'MA', 'PB', 'RN', 'AL', 'PI', 'SE') THEN 'Nordeste'
        WHEN uf IN ('PA', 'AM', 'RO', 'TO', 'AC', 'AP', 'RR') THEN 'Norte'
    END AS regiao,
    renda_mensal, data_cadastro, atualizado_em
FROM tratados
-- Para cada cliente, fica só a versão mais recente (remove duplicatas e versões antigas)
QUALIFY row_number() OVER (PARTITION BY cliente_id ORDER BY atualizado_em DESC, _ingerido_em DESC) = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cobranças: avaliar cada registro e separar os rejeitados

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW cobrancas_avaliadas AS
WITH tratadas AS (
    SELECT
        try_cast(cobranca_id AS BIGINT)          AS cobranca_id,
        try_cast(cliente_id AS BIGINT)           AS cliente_id,
        upper(trim(produto))                     AS produto,
        try_cast(valor AS DECIMAL(12, 2))        AS valor,
        try_cast(data_emissao AS DATE)           AS data_emissao,
        try_cast(data_vencimento AS DATE)        AS data_vencimento,
        _arquivo_origem
    FROM {catalogo}.bronze.cobrancas
    QUALIFY row_number() OVER (PARTITION BY cobranca_id ORDER BY _ingerido_em DESC) = 1
)
SELECT
    t.*,
    CASE
        WHEN t.valor IS NULL OR t.valor <= 0 THEN 'valor_invalido'
        WHEN c.cliente_id IS NULL THEN 'cliente_inexistente'
        WHEN t.produto NOT IN ('EMPRESTIMO', 'CARTAO', 'CONTA') THEN 'produto_desconhecido'
        WHEN t.data_emissao IS NULL OR t.data_vencimento IS NULL THEN 'data_invalida'
    END AS motivo_rejeicao
FROM tratadas t
LEFT JOIN {catalogo}.silver.clientes c ON t.cliente_id = c.cliente_id
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.silver.cobrancas AS
SELECT cobranca_id, cliente_id, produto, valor, data_emissao, data_vencimento
FROM cobrancas_avaliadas
WHERE motivo_rejeicao IS NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pagamentos

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW pagamentos_avaliados AS
WITH tratados AS (
    SELECT
        try_cast(pagamento_id AS BIGINT)         AS pagamento_id,
        try_cast(cobranca_id AS BIGINT)          AS cobranca_id,
        try_cast(data_pagamento AS TIMESTAMP)    AS data_pagamento,
        try_cast(valor_pago AS DECIMAL(12, 2))   AS valor_pago,
        upper(trim(meio_pagamento))              AS meio_pagamento,
        _arquivo_origem
    FROM {catalogo}.bronze.pagamentos
    -- O mesmo pagamento exportado duas vezes vira um só
    QUALIFY row_number() OVER (PARTITION BY pagamento_id ORDER BY _ingerido_em DESC) = 1
)
SELECT
    t.*,
    CASE
        WHEN c.cobranca_id IS NULL THEN 'cobranca_rejeitada_ou_inexistente'
        WHEN t.valor_pago IS NULL OR t.valor_pago <= 0 THEN 'valor_invalido'
    END AS motivo_rejeicao
FROM tratados t
LEFT JOIN {catalogo}.silver.cobrancas c ON t.cobranca_id = c.cobranca_id
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.silver.pagamentos AS
SELECT pagamento_id, cobranca_id, data_pagamento, valor_pago, meio_pagamento
FROM pagamentos_avaliados
WHERE motivo_rejeicao IS NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarentena: tudo o que foi rejeitado, com o motivo e o registro original

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.silver.quarentena AS
SELECT 'cobrancas' AS tabela_origem, CAST(cobranca_id AS STRING) AS chave, motivo_rejeicao,
       to_json(struct(*)) AS registro, _arquivo_origem, current_timestamp() AS rejeitado_em
FROM cobrancas_avaliadas WHERE motivo_rejeicao IS NOT NULL
UNION ALL
SELECT 'pagamentos', CAST(pagamento_id AS STRING), motivo_rejeicao,
       to_json(struct(*)), _arquivo_origem, current_timestamp()
FROM pagamentos_avaliados WHERE motivo_rejeicao IS NOT NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# Linhas na Bronze x Silver: a diferença são duplicatas, versões antigas e rejeitados
display(spark.sql(f"""
    SELECT 'clientes' AS tabela,
           (SELECT count(*) FROM {catalogo}.bronze.clientes) AS bronze,
           (SELECT count(*) FROM {catalogo}.silver.clientes) AS silver
    UNION ALL
    SELECT 'cobrancas', (SELECT count(*) FROM {catalogo}.bronze.cobrancas), (SELECT count(*) FROM {catalogo}.silver.cobrancas)
    UNION ALL
    SELECT 'pagamentos', (SELECT count(*) FROM {catalogo}.bronze.pagamentos), (SELECT count(*) FROM {catalogo}.silver.pagamentos)
"""))

# COMMAND ----------

# Problemas encontrados
display(spark.sql(f"""
    SELECT tabela_origem AS tabela, motivo_rejeicao AS problema, count(*) AS quantidade
    FROM {catalogo}.silver.quarentena GROUP BY ALL
    UNION ALL
    SELECT 'clientes', 'cpf_invalido (mantido, com marcação)', count(*)
    FROM {catalogo}.silver.clientes WHERE NOT cpf_valido
    UNION ALL
    SELECT 'clientes', 'sem_email (mantido)', count(*)
    FROM {catalogo}.silver.clientes WHERE email IS NULL
    ORDER BY tabela, problema
"""))

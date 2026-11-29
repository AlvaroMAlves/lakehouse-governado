# Databricks notebook source
# MAGIC %md
# MAGIC # 06. Governança no Unity Catalog
# MAGIC
# MAGIC | Etapa | O que faz |
# MAGIC | --- | --- |
# MAGIC | 1. Funções de política | Quem pode ver dado pessoal e quem vê cada produto, definido num lugar só |
# MAGIC | 2. Documentação | Descrição de todas as tabelas e das colunas da Silver e da Gold |
# MAGIC | 3. Classificação | Tags nas colunas com dado pessoal (LGPD) e dado financeiro |
# MAGIC | 4. Máscaras a partir das tags | Toda coluna marcada como dado pessoal recebe a máscara do seu tipo, automaticamente |
# MAGIC | 5. Filtro de linha | Áreas de produto veem só as linhas do próprio produto na Gold |
# MAGIC | 6. Permissões | Cada grupo recebe só o acesso de que precisa (menor privilégio) |
# MAGIC | 7. Donos | Schemas, tabelas e volumes passam a ter um grupo como dono, não uma pessoa |
# MAGIC
# MAGIC **Grupos** (criar antes pela tela: avatar → Settings → Identity and access → Groups):
# MAGIC
# MAGIC | Grupo | Acesso |
# MAGIC | --- | --- |
# MAGIC | `engenharia_dados` | Todas as camadas, leitura e escrita. Vê dado pessoal mascarado |
# MAGIC | `servico_pipeline` | Identidade do pipeline. Vê dado pessoal sem máscara para conseguir processar (exceção documentada) |
# MAGIC | `auditoria` | Só leitura da Silver e da Gold. Vê dado pessoal sem máscara |
# MAGIC | `analistas` | Só leitura da Gold (que não tem dado pessoal), todos os produtos |
# MAGIC | `area_credito` / `area_cartoes` | Só leitura da Gold, e só as linhas do próprio produto |
# MAGIC
# MAGIC **Rode este notebook sempre depois do 04 e do 05.** Eles recriam as tabelas, e isso pode desfazer descrições,
# MAGIC tags e máscaras. Este notebook pode rodar quantas vezes quiser: ele reaplica tudo.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Funções de política
# MAGIC
# MAGIC Ficam no schema `governanca`. As máscaras e filtros chamam estas funções; para mudar a regra, muda-se só aqui.

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.governanca COMMENT 'Funções de política: máscaras e filtros de linha'")
g = f"{catalogo}.governanca"

politicas = [
    # Quem pode ver dado pessoal sem máscara
    f"""CREATE OR REPLACE FUNCTION {g}.pode_ver_dado_pessoal()
        RETURNS BOOLEAN
        COMMENT 'Auditoria e a identidade do pipeline veem dado pessoal sem máscara'
        RETURN is_account_group_member('auditoria') OR is_account_group_member('servico_pipeline')""",

    # Quem vê todos os produtos na Gold
    f"""CREATE OR REPLACE FUNCTION {g}.ve_todos_produtos()
        RETURNS BOOLEAN
        COMMENT 'Grupos que veem as linhas de todos os produtos'
        RETURN is_account_group_member('engenharia_dados') OR is_account_group_member('servico_pipeline')
            OR is_account_group_member('analistas') OR is_account_group_member('auditoria')""",

    # Máscaras, uma por tipo de dado pessoal
    f"""CREATE OR REPLACE FUNCTION {g}.mascara_cpf(valor STRING) RETURNS STRING
        COMMENT 'Mostra só os 2 últimos dígitos do CPF'
        RETURN CASE WHEN {g}.pode_ver_dado_pessoal() THEN valor ELSE concat('***.***.***-', right(valor, 2)) END""",
    f"""CREATE OR REPLACE FUNCTION {g}.mascara_email(valor STRING) RETURNS STRING
        COMMENT 'Mostra só a primeira letra e o domínio do e-mail'
        RETURN CASE WHEN {g}.pode_ver_dado_pessoal() THEN valor ELSE regexp_replace(valor, '^(.)[^@]*', '$1***') END""",
    f"""CREATE OR REPLACE FUNCTION {g}.mascara_telefone(valor STRING) RETURNS STRING
        COMMENT 'Mostra só os 4 últimos dígitos do telefone'
        RETURN CASE WHEN {g}.pode_ver_dado_pessoal() THEN valor ELSE concat('(**) *****-', right(valor, 4)) END""",
    f"""CREATE OR REPLACE FUNCTION {g}.mascara_nome(valor STRING) RETURNS STRING
        COMMENT 'Mostra só o primeiro nome'
        RETURN CASE WHEN {g}.pode_ver_dado_pessoal() THEN valor ELSE concat(element_at(split(valor, ' '), 1), ' ***') END""",
    f"""CREATE OR REPLACE FUNCTION {g}.mascara_data(valor DATE) RETURNS DATE
        COMMENT 'Generaliza a data para 1º de janeiro do ano'
        RETURN CASE WHEN {g}.pode_ver_dado_pessoal() THEN valor ELSE make_date(year(valor), 1, 1) END""",
    f"""CREATE OR REPLACE FUNCTION {g}.mascara_valor(valor DECIMAL(12, 2)) RETURNS DECIMAL(12, 2)
        COMMENT 'Esconde o valor (dado financeiro pessoal)'
        RETURN CASE WHEN {g}.pode_ver_dado_pessoal() THEN valor ELSE NULL END""",
    f"""CREATE OR REPLACE FUNCTION {g}.mascara_texto(valor STRING) RETURNS STRING
        COMMENT 'Máscara genérica para texto (usada na Bronze, onde tudo é texto)'
        RETURN CASE WHEN {g}.pode_ver_dado_pessoal() THEN valor ELSE '***' END""",

    # Filtro de linha por produto
    f"""CREATE OR REPLACE FUNCTION {g}.filtro_produto(produto STRING) RETURNS BOOLEAN
        COMMENT 'Áreas de produto veem só as linhas do próprio produto'
        RETURN {g}.ve_todos_produtos()
            OR (produto = 'EMPRESTIMO' AND is_account_group_member('area_credito'))
            OR (produto = 'CARTAO' AND is_account_group_member('area_cartoes'))""",
]
for sql in politicas:
    spark.sql(sql)
print(f"{len(politicas)} funções de política criadas em {g}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Documentação: descrição das tabelas e colunas

# COMMAND ----------

def sql_texto(texto):
    return texto.replace("'", "\\'")

descricao_tabelas = {
    "bronze.clientes": "Cadastro de clientes vindo do CRM, como chegou (tudo texto, com duplicatas)",
    "bronze.cobrancas": "Cobranças vindas do ERP, como chegaram (tudo texto)",
    "bronze.pagamentos": "Pagamentos vindos do gateway, como chegaram (tudo texto, com duplicatas)",
    "silver.clientes": "Clientes limpos: uma linha por cliente, versão mais recente, CPF validado. Contém dado pessoal",
    "silver.cobrancas": "Cobranças válidas, com tipos convertidos e produto padronizado",
    "silver.pagamentos": "Pagamentos válidos e sem duplicatas",
    "silver.quarentena": "Registros rejeitados pelas regras de qualidade, com o motivo e o registro original",
    "gold.dim_cliente": "Dimensão de clientes sem dado pessoal: região, faixa etária e faixa de renda",
    "gold.fato_cobrancas": "Uma linha por cobrança, com pagamento, atraso e situação",
    "gold.indicadores_mensais": "Valor emitido, recebido, vencido e inadimplência por mês, produto e região",
}

descricao_colunas = {
    "silver.clientes": {
        "cliente_id": "Identificador do cliente no CRM",
        "nome": "Nome completo (dado pessoal)",
        "cpf": "CPF só com números (dado pessoal)",
        "cpf_valido": "Verdadeiro se os dígitos verificadores do CPF conferem",
        "email": "E-mail em minúsculas (dado pessoal)",
        "telefone": "Telefone (dado pessoal)",
        "data_nascimento": "Data de nascimento (dado pessoal)",
        "uf": "Estado, em sigla maiúscula",
        "regiao": "Região do Brasil, derivada da UF",
        "renda_mensal": "Renda mensal declarada, em reais (dado financeiro)",
        "data_cadastro": "Data de cadastro no CRM",
        "atualizado_em": "Data e hora da última atualização no CRM",
    },
    "silver.cobrancas": {
        "cobranca_id": "Identificador da cobrança no ERP",
        "cliente_id": "Cliente cobrado",
        "produto": "Produto: EMPRESTIMO, CARTAO ou CONTA",
        "valor": "Valor cobrado, em reais",
        "data_emissao": "Data de emissão",
        "data_vencimento": "Data de vencimento",
    },
    "silver.pagamentos": {
        "pagamento_id": "Identificador do pagamento no gateway",
        "cobranca_id": "Cobrança paga",
        "data_pagamento": "Data e hora do pagamento",
        "valor_pago": "Valor pago, em reais (com juros, se atrasou)",
        "meio_pagamento": "PIX, BOLETO ou CARTAO",
    },
    "silver.quarentena": {
        "tabela_origem": "Tabela de onde veio o registro rejeitado",
        "chave": "Identificador do registro rejeitado",
        "motivo_rejeicao": "Regra de qualidade que o registro não cumpriu",
        "registro": "Registro original em JSON",
        "_arquivo_origem": "Arquivo de onde o registro veio",
        "rejeitado_em": "Quando o registro foi rejeitado",
    },
    "gold.dim_cliente": {
        "cliente_id": "Identificador do cliente",
        "uf": "Estado",
        "regiao": "Região do Brasil",
        "faixa_etaria": "Faixa de idade na data de referência",
        "faixa_renda": "Faixa de renda mensal",
        "data_cadastro": "Data de cadastro",
        "cpf_valido": "Verdadeiro se o CPF do cliente é válido",
    },
    "gold.fato_cobrancas": {
        "cobranca_id": "Identificador da cobrança",
        "cliente_id": "Cliente cobrado (liga com dim_cliente)",
        "produto": "Produto: EMPRESTIMO, CARTAO ou CONTA",
        "valor": "Valor cobrado, em reais",
        "data_emissao": "Data de emissão",
        "data_vencimento": "Data de vencimento",
        "valor_pago": "Valor pago, em reais (vazio se não pago)",
        "data_pagamento": "Data do pagamento (vazio se não pago)",
        "meio_pagamento": "Meio do pagamento",
        "dias_atraso": "Dias entre o vencimento e o pagamento (negativo se pagou antes)",
        "situacao": "PAGA_EM_DIA, PAGA_COM_ATRASO, VENCIDA (não paga e vencida) ou EM_ABERTO (no prazo)",
    },
    "gold.indicadores_mensais": {
        "mes": "Mês de emissão",
        "produto": "Produto",
        "regiao": "Região do cliente",
        "qtd_cobrancas": "Quantidade de cobranças emitidas",
        "valor_emitido": "Soma do valor emitido",
        "valor_recebido": "Soma do valor recebido",
        "valor_vencido": "Soma do valor vencido e não pago",
        "taxa_inadimplencia": "Valor vencido ÷ valor das cobranças que já venceram",
    },
}

for tabela, texto in descricao_tabelas.items():
    spark.sql(f"COMMENT ON TABLE {catalogo}.{tabela} IS '{sql_texto(texto)}'")
for tabela, colunas in descricao_colunas.items():
    for coluna, texto in colunas.items():
        spark.sql(f"ALTER TABLE {catalogo}.{tabela} ALTER COLUMN {coluna} COMMENT '{sql_texto(texto)}'")

# Bronze: as colunas são as da origem, como chegaram (tudo texto). Em vez de repetir à mão,
# reaproveita a descrição da coluna de mesmo nome na Silver e marca que é o valor bruto.
colunas_tecnicas = {
    "_arquivo_origem": "Arquivo de onde a linha veio (rastreabilidade)",
    "_carregado_em": "Data e hora em que a linha foi carregada na Bronze",
    "_rescued_data": "Campos que não couberam no esquema esperado (guardados pelo Auto Loader)",
}
descricao_por_nome = {col: txt for cols in descricao_colunas.values() for col, txt in cols.items()}
colunas_bronze = spark.sql(f"""
    SELECT table_name, column_name FROM {catalogo}.information_schema.columns
    WHERE table_schema = 'bronze'
""").collect()
for col in colunas_bronze:
    nome = col.column_name
    if nome in colunas_tecnicas:
        texto = colunas_tecnicas[nome]
    elif nome in descricao_por_nome:
        texto = f"Valor bruto da origem, em texto. Na Silver: {descricao_por_nome[nome]}"
    else:
        texto = "Valor bruto da origem, em texto, sem tratamento"
    spark.sql(f"ALTER TABLE {catalogo}.bronze.{col.table_name} ALTER COLUMN `{nome}` COMMENT '{sql_texto(texto)}'")
print(f"Descrições aplicadas (inclusive {len(colunas_bronze)} colunas da Bronze)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Classificação: tags
# MAGIC
# MAGIC - Na tabela: `camada` e `dominio`
# MAGIC - Na coluna: `classificacao` (dado_pessoal ou dado_financeiro) e `tipo_dado_pessoal`, que diz qual máscara usar

# COMMAND ----------

for tabela in descricao_tabelas:
    camada, nome = tabela.split(".")
    dominio = nome.replace("dim_", "").replace("fato_", "").replace("indicadores_mensais", "indicadores")
    spark.sql(f"ALTER TABLE {catalogo}.{tabela} SET TAGS ('camada' = '{camada}', 'dominio' = '{dominio}')")

# coluna: (classificação, tipo, que define a máscara)
colunas_sensiveis = {
    "nome": ("dado_pessoal", "nome"),
    "cpf": ("dado_pessoal", "cpf"),
    "email": ("dado_pessoal", "email"),
    "telefone": ("dado_pessoal", "telefone"),
    "data_nascimento": ("dado_pessoal", "data"),
    "renda_mensal": ("dado_financeiro", "valor"),
}
for tabela in ["bronze.clientes", "silver.clientes"]:
    for coluna, (classificacao, tipo) in colunas_sensiveis.items():
        spark.sql(f"""ALTER TABLE {catalogo}.{tabela} ALTER COLUMN {coluna}
                      SET TAGS ('classificacao' = '{classificacao}', 'tipo_dado_pessoal' = '{tipo}')""")
print("Tags aplicadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Máscaras a partir das tags (política como código)
# MAGIC
# MAGIC O script não lista colunas à mão: ele consulta quais colunas têm a tag `tipo_dado_pessoal` e aplica a máscara
# MAGIC correspondente. Se uma coluna nova com dado pessoal surgir, basta marcá-la com a tag.

# COMMAND ----------

colunas_marcadas = spark.sql(f"""
    SELECT t.schema_name, t.table_name, t.column_name, t.tag_value AS tipo, c.data_type
    FROM {catalogo}.information_schema.column_tags t
    JOIN {catalogo}.information_schema.columns c
      ON c.table_schema = t.schema_name AND c.table_name = t.table_name AND c.column_name = t.column_name
    WHERE t.tag_name = 'tipo_dado_pessoal'
""").collect()

aplicadas = []
for col in colunas_marcadas:
    # Na Bronze tudo é texto: data e valor usam a máscara genérica de texto
    if col.tipo in ("data", "valor") and col.data_type == "STRING":
        funcao = "mascara_texto"
    else:
        funcao = f"mascara_{col.tipo}"
    tabela = f"{catalogo}.{col.schema_name}.{col.table_name}"
    try:
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {col.column_name} DROP MASK")
    except Exception:
        pass  # ainda não tinha máscara
    spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {col.column_name} SET MASK {g}.{funcao}")
    aplicadas.append((col.schema_name, col.table_name, col.column_name, funcao))

display(spark.createDataFrame(aplicadas, ["schema", "tabela", "coluna", "mascara"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Filtro de linha por produto na Gold

# COMMAND ----------

for tabela in ["gold.fato_cobrancas", "gold.indicadores_mensais"]:
    try:
        spark.sql(f"ALTER TABLE {catalogo}.{tabela} DROP ROW FILTER")
    except Exception:
        pass
    spark.sql(f"ALTER TABLE {catalogo}.{tabela} SET ROW FILTER {g}.filtro_produto ON (produto)")
print("Filtros de linha aplicados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Permissões (menor privilégio)
# MAGIC
# MAGIC Permissões dadas no catálogo valem para tudo dentro dele; dadas no schema, valem para as tabelas do schema.

# COMMAND ----------

c = catalogo
permissoes = [
    # Engenharia e pipeline: constroem e mantêm todas as camadas
    f"GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION, CREATE VOLUME, READ VOLUME, WRITE VOLUME, EXECUTE ON CATALOG {c} TO `engenharia_dados`",
    f"GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION, CREATE VOLUME, READ VOLUME, WRITE VOLUME, EXECUTE ON CATALOG {c} TO `servico_pipeline`",
    # Auditoria: só leitura da Silver e da Gold
    f"GRANT USE CATALOG ON CATALOG {c} TO `auditoria`",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA {c}.silver TO `auditoria`",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA {c}.gold TO `auditoria`",
]
# Analistas e áreas de produto: só leitura da Gold
for grupo in ["analistas", "area_credito", "area_cartoes"]:
    permissoes += [
        f"GRANT USE CATALOG ON CATALOG {c} TO `{grupo}`",
        f"GRANT USE SCHEMA, SELECT ON SCHEMA {c}.gold TO `{grupo}`",
    ]

for sql in permissoes:
    spark.sql(sql)
print(f"{len(permissoes)} permissões aplicadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Donos: grupo, não pessoa
# MAGIC
# MAGIC Se o dono é uma pessoa e ela sai da empresa, a tabela fica sem responsável. O catálogo continua com você
# MAGIC (o administrador); schemas, tabelas e volumes passam para o grupo `engenharia_dados`.

# COMMAND ----------

for schema in ["landing", "bronze", "silver", "gold", "governanca"]:
    spark.sql(f"ALTER SCHEMA {c}.{schema} OWNER TO `engenharia_dados`")
for tabela in descricao_tabelas:
    spark.sql(f"ALTER TABLE {c}.{tabela} OWNER TO `engenharia_dados`")
for volume in ["landing.arquivos", "landing.checkpoints"]:
    spark.sql(f"ALTER VOLUME {c}.{volume} OWNER TO `engenharia_dados`")

# As funções de política também precisam ser do grupo. A máscara e o filtro rodam com os direitos
# do DONO da função: se o dono for uma pessoa que muda de grupo, a política quebra para todo mundo.
funcoes = ["pode_ver_dado_pessoal", "ve_todos_produtos", "mascara_cpf", "mascara_email", "mascara_telefone",
           "mascara_nome", "mascara_data", "mascara_valor", "mascara_texto", "filtro_produto"]
for funcao in funcoes:
    spark.sql(f"ALTER FUNCTION {g}.{funcao} OWNER TO `engenharia_dados`")
spark.sql(f"ALTER FUNCTION {c}.silver.cpf_valido OWNER TO `engenharia_dados`")
print("Donos definidos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# Cobertura de documentação e dono por camada
display(spark.sql(f"""
    SELECT table_schema AS camada,
           count(*) AS tabelas,
           sum(CASE WHEN comment IS NOT NULL THEN 1 ELSE 0 END) AS com_descricao,
           sum(CASE WHEN table_owner = 'engenharia_dados' THEN 1 ELSE 0 END) AS dono_grupo
    FROM {c}.information_schema.tables
    WHERE table_schema IN ('bronze', 'silver', 'gold')
    GROUP BY table_schema ORDER BY camada
"""))

# COMMAND ----------

# Permissões por grupo
grants = []
for objeto in [f"CATALOG {c}", f"SCHEMA {c}.silver", f"SCHEMA {c}.gold"]:
    for r in spark.sql(f"SHOW GRANTS ON {objeto}").collect():
        if r.Principal != spark.sql("SELECT current_user()").first()[0]:
            grants.append((r.Principal, objeto, r.ActionType))
display(spark.createDataFrame(grants, ["grupo", "objeto", "permissao"]).orderBy("grupo", "objeto"))

# COMMAND ----------

# Como você vê a Silver agora (se estiver na auditoria ou no servico_pipeline, sem máscara)
display(spark.sql(f"SELECT cliente_id, nome, cpf, email, telefone, data_nascimento, renda_mensal FROM {c}.silver.clientes LIMIT 5"))

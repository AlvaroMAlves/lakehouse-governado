# Databricks notebook source
# MAGIC %md
# MAGIC # 02. Gerar os dados dos sistemas de origem
# MAGIC
# MAGIC Simula três sistemas de uma fintech fictícia exportando arquivos:
# MAGIC
# MAGIC | Sistema | Entidade | Formato | Conteúdo |
# MAGIC | --- | --- | --- | --- |
# MAGIC | CRM | `clientes` | JSON | Cadastro de clientes (com CPF, e-mail e telefone: dados pessoais) |
# MAGIC | ERP | `cobrancas` | CSV | Cobranças emitidas por produto (empréstimo, cartão, conta) |
# MAGIC | Gateway de pagamento | `pagamentos` | JSON | Pagamentos recebidos |
# MAGIC
# MAGIC **Lotes:** o lote 1 traz tudo até 30/09/2026 (carga inicial). O lote 2 traz outubro de 2026 (carga incremental),
# MAGIC com clientes novos, clientes que mudaram de e-mail ou renda, e novas cobranças e pagamentos.
# MAGIC
# MAGIC **Problemas de qualidade de propósito:** dados reais vêm sujos. Os problemas abaixo são inseridos aqui para a camada
# MAGIC Silver ter o que corrigir (e para você ter o que contar na entrevista):
# MAGIC - CPF com e sem pontuação, e alguns com dígito verificador inválido
# MAGIC - e-mail vazio ou em maiúsculas; UF em minúsculas; data de nascimento em dois formatos
# MAGIC - registros duplicados (o mesmo arquivo exportado duas vezes)
# MAGIC - cobranças com valor negativo ou zero, com cliente que não existe, e produto escrito de formas diferentes
# MAGIC
# MAGIC Todos os dados são fictícios e gerados com semente fixa: rodar de novo gera exatamente os mesmos dados.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("lote", "1", ["1", "2"], "Lote")
lote = int(dbutils.widgets.get("lote"))

# COMMAND ----------

import random
import unicodedata
from datetime import date, datetime, timedelta

# Período de cada lote (pela data do evento: cadastro, emissão ou pagamento)
PERIODO_LOTE = {
    1: (date(2000, 1, 1), date(2026, 9, 30)),
    2: (date(2026, 10, 1), date(2026, 10, 31)),
}
DATA_CORTE = date(2026, 10, 31)  # "hoje" para a fintech fictícia
QTD_CLIENTES = 5000

PRIMEIROS_NOMES = [
    "Ana", "Bruno", "Carla", "Daniel", "Eduarda", "Felipe", "Gabriela", "Henrique", "Isabela", "João",
    "Larissa", "Lucas", "Mariana", "Mateus", "Natália", "Otávio", "Paula", "Rafael", "Sofia", "Thiago",
    "Vanessa", "Vitor", "Beatriz", "Caio", "Débora", "Gustavo", "Helena", "Igor", "Júlia", "Leonardo",
]
SOBRENOMES = [
    "Silva", "Santos", "Oliveira", "Souza", "Lima", "Pereira", "Ferreira", "Costa", "Rodrigues", "Almeida",
    "Nascimento", "Carvalho", "Araújo", "Ribeiro", "Gomes", "Martins", "Rocha", "Barbosa", "Mendes", "Cardoso",
]
# Peso de cada UF (aproximado à população)
UFS = (["SP"] * 22 + ["MG"] * 10 + ["RJ"] * 8 + ["BA"] * 7 + ["PR"] * 6 + ["RS"] * 5 + ["PE"] * 5 + ["CE"] * 4
       + ["PA"] * 4 + ["SC"] * 4 + ["GO"] * 3 + ["MA"] * 3 + ["AM"] * 2 + ["ES"] * 2 + ["PB"] * 2 + ["DF"] * 2
       + ["MT"] * 2 + ["MS"] * 1 + ["RN"] * 2 + ["AL"] * 2 + ["PI"] * 2 + ["SE"] * 1 + ["RO"] * 1 + ["TO"] * 1)
PRODUTOS = {  # produto: (valor mínimo, valor máximo)
    "EMPRESTIMO": (300, 3000),
    "CARTAO": (50, 2500),
    "CONTA": (10, 60),
}

# Chance de NÃO pagar (inadimplência), para os dados contarem uma história realista:
# empréstimo atrasa mais que tarifa de conta; renda baixa atrasa mais; há diferença entre regiões.
INADIMPLENCIA_PRODUTO = {"EMPRESTIMO": 0.18, "CARTAO": 0.12, "CONTA": 0.04}
REGIOES_MAIOR_RISCO = {"PA", "AM", "RO", "TO", "BA", "PE", "CE", "MA", "PB", "RN", "AL", "PI", "SE"}  # Norte e Nordeste
REGIOES_MENOR_RISCO = {"PR", "RS", "SC"}  # Sul

def chance_de_nao_pagar(produto, renda, uf):
    if renda < 2000:
        fator_renda = 1.6
    elif renda < 5000:
        fator_renda = 1.1
    elif renda < 10000:
        fator_renda = 0.7
    else:
        fator_renda = 0.45
    fator_regiao = 1.15 if uf in REGIOES_MAIOR_RISCO else 0.85 if uf in REGIOES_MENOR_RISCO else 1.0
    return min(0.6, INADIMPLENCIA_PRODUTO[produto] * fator_renda * fator_regiao)

# COMMAND ----------

# Funções auxiliares

def data_entre(rng, inicio, fim):
    return inicio + timedelta(days=rng.randint(0, (fim - inicio).days))

def gerar_cpf(rng, valido=True):
    """CPF fictício. Os 2 últimos dígitos são calculados pela regra oficial; se valido=False, o último sai errado."""
    numeros = [rng.randint(0, 9) for _ in range(9)]
    for tamanho in (9, 10):
        soma = sum(n * peso for n, peso in zip(numeros, range(tamanho + 1, 1, -1)))
        numeros.append(soma * 10 % 11 % 10)
    if not valido:
        numeros[-1] = (numeros[-1] + 1) % 10
    digitos = "".join(map(str, numeros))
    # Metade vem com pontuação, metade só números (cada sistema grava de um jeito)
    if rng.random() < 0.5:
        return f"{digitos[:3]}.{digitos[3:6]}.{digitos[6:9]}-{digitos[9:]}"
    return digitos

def sem_acento(texto):
    return unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode()

def gerar_email(rng, nome, cliente_id):
    partes = sem_acento(nome).lower().split()
    email = f"{partes[0]}.{partes[-1]}{cliente_id}@example.com"  # example.com é um domínio reservado para exemplos
    return email.upper() if rng.random() < 0.05 else email

def gerar_telefone(rng):
    return f"({rng.randint(11, 99)}) 9{rng.randint(1000, 9999)}-{rng.randint(1000, 9999)}"

# COMMAND ----------

# Gera o "universo" completo de dados. Como a semente é fixa, cada execução gera tudo igual,
# e cada lote grava só a sua fatia. Assim o lote 2 é coerente com o lote 1.

def gerar_universo():
    rng = random.Random(42)
    clientes, cobrancas, pagamentos = [], [], []
    cobranca_id = pagamento_id = 0

    for cliente_id in range(1, QTD_CLIENTES + 1):
        nome = f"{rng.choice(PRIMEIROS_NOMES)} {rng.choice(SOBRENOMES)} {rng.choice(SOBRENOMES)}"
        cadastro = data_entre(rng, date(2024, 1, 1), DATA_CORTE)
        nascimento = data_entre(rng, date(1950, 1, 1), date(2006, 12, 31))
        uf = rng.choice(UFS)
        renda = min(80000, rng.lognormvariate(8.3, 0.6))

        cliente = {
            "cliente_id": str(cliente_id),
            "nome": nome,
            "cpf": gerar_cpf(rng, valido=rng.random() > 0.005),
            "email": None if rng.random() < 0.01 else gerar_email(rng, nome, cliente_id),
            "telefone": gerar_telefone(rng),
            "data_nascimento": nascimento.strftime("%d/%m/%Y") if rng.random() < 0.05 else nascimento.isoformat(),
            "uf": uf.lower() if rng.random() < 0.03 else uf,
            "renda_mensal": f"{renda:.2f}",
            "data_cadastro": cadastro.isoformat(),
            "atualizado_em": f"{cadastro.isoformat()}T{rng.randint(8, 20):02d}:{rng.randint(0, 59):02d}:00",
            "_data_evento": cadastro,
        }
        clientes.append(cliente)

        # 3% dos clientes antigos mudam de e-mail, telefone ou renda em outubro (chega no lote 2)
        if cadastro < date(2026, 10, 1) and rng.random() < 0.03:
            mudanca = data_entre(rng, date(2026, 10, 1), DATA_CORTE)
            atualizado = dict(cliente)
            atualizado["email"] = gerar_email(rng, nome, cliente_id).replace("@", ".novo@")
            atualizado["telefone"] = gerar_telefone(rng)
            atualizado["renda_mensal"] = f"{float(cliente['renda_mensal']) * rng.uniform(0.9, 1.4):.2f}"
            atualizado["atualizado_em"] = f"{mudanca.isoformat()}T{rng.randint(8, 20):02d}:{rng.randint(0, 59):02d}:00"
            atualizado["_data_evento"] = mudanca
            clientes.append(atualizado)

        # Cobranças mensais de janeiro a outubro de 2026 (a partir do mês de cadastro)
        for mes in range(1, 11):
            if date(2026, mes, 28) < cadastro:
                continue
            for _ in range(rng.choice([0, 1, 1, 2])):
                cobranca_id += 1
                produto = rng.choice(list(PRODUTOS))
                emissao = max(date(2026, mes, rng.randint(1, 28)), cadastro)  # nunca antes do cadastro
                vencimento = emissao + timedelta(days=10)
                valor = round(rng.uniform(*PRODUTOS[produto]), 2)

                id_cliente_cobranca = str(cliente_id)
                if rng.random() < 0.002:  # cliente que não existe no CRM
                    id_cliente_cobranca = str(900000 + rng.randint(1, 9999))
                if rng.random() < 0.003:  # valor inválido
                    valor = rng.choice([0.0, -valor])

                produto_texto = produto
                if rng.random() < 0.03:  # produto escrito de outro jeito
                    produto_texto = rng.choice([produto.lower(), produto.title()])

                cobrancas.append({
                    "cobranca_id": str(cobranca_id),
                    "cliente_id": id_cliente_cobranca,
                    "produto": produto_texto,
                    "valor": f"{valor:.2f}",
                    "data_emissao": emissao.isoformat(),
                    "data_vencimento": vencimento.isoformat(),
                    "_data_evento": emissao,
                })

                # A chance de pagar depende do produto, da renda e da região; 30% dos pagamentos atrasam, com juros
                if valor > 0 and rng.random() >= chance_de_nao_pagar(produto, renda, uf):
                    atraso = rng.randint(-5, 0) if rng.random() < 0.7 else rng.randint(1, 30)
                    data_pagamento = vencimento + timedelta(days=atraso)
                    if data_pagamento > DATA_CORTE:
                        continue  # ainda não foi pago até "hoje"
                    valor_pago = valor * (1.02 + 0.00033 * atraso) if atraso > 0 else valor
                    pagamento_id += 1
                    pagamentos.append({
                        "pagamento_id": str(pagamento_id),
                        "cobranca_id": str(cobranca_id),
                        "data_pagamento": f"{data_pagamento.isoformat()}T{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}",
                        "valor_pago": f"{valor_pago:.2f}",
                        "meio_pagamento": rng.choices(["PIX", "BOLETO", "CARTAO"], weights=[60, 30, 10])[0],
                        "_data_evento": data_pagamento,
                    })

    return clientes, cobrancas, pagamentos

# COMMAND ----------

# Separa a fatia do lote e duplica alguns registros (simula o mesmo dado exportado duas vezes)

def fatia_do_lote(registros, taxa_duplicatas):
    inicio, fim = PERIODO_LOTE[lote]
    rng = random.Random(1000 + lote)
    selecionados = [r for r in registros if inicio <= r["_data_evento"] <= fim]
    duplicados = [r for r in selecionados if rng.random() < taxa_duplicatas]
    linhas = selecionados + duplicados
    rng.shuffle(linhas)
    return [{k: v for k, v in r.items() if not k.startswith("_")} for r in linhas]

def gravar(registros, entidade, formato):
    destino = f"{caminho_arquivos}/{entidade}/lote={lote}"
    colunas = list(registros[0].keys())
    df = spark.createDataFrame(
        [tuple(r.get(c) for c in colunas) for r in registros],
        schema=", ".join(f"{c} string" for c in colunas),
    )
    escritor = df.coalesce(1).write.mode("overwrite")
    if formato == "csv":
        escritor.option("header", True).csv(destino)
    else:
        escritor.json(destino)
    print(f"{entidade}: {len(registros)} registros gravados em {destino}")

# COMMAND ----------

# Proteção: não gravar o mesmo lote duas vezes. Se gravasse, o Auto Loader leria arquivos novos
# com os mesmos dados e a Bronze ficaria com tudo em dobro.
try:
    dbutils.fs.ls(f"{caminho_arquivos}/clientes/lote={lote}")
    ja_existe = True
except Exception:
    ja_existe = False

if ja_existe:
    print(f"O lote {lote} já foi gerado. Nada a fazer.")
else:
    clientes, cobrancas, pagamentos = gerar_universo()
    gravar(fatia_do_lote(clientes, 0.01), "clientes", "json")
    gravar(fatia_do_lote(cobrancas, 0.0), "cobrancas", "csv")
    gravar(fatia_do_lote(pagamentos, 0.005), "pagamentos", "json")

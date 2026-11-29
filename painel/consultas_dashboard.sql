-- Consultas do painel de governança (Databricks AI/BI Dashboard)
-- Cada bloco vira um "dataset" no dashboard. Rode antes o notebook 09_painel_governanca.
-- Catálogo: fintech_dev (troque para fintech_prod em produção).

-- =========================================================================
-- 1. indicadores_governanca: números grandes no topo do painel
-- =========================================================================
SELECT
  round(100 * sum(tabelas_com_descricao) / sum(tabelas), 0)              AS pct_tabelas_documentadas,
  round(100 * sum(tabelas_com_dono_grupo) / sum(tabelas), 0)             AS pct_tabelas_com_dono_grupo,
  round(100 * sum(colunas_com_descricao) / sum(colunas), 0)              AS pct_colunas_documentadas,
  round(100 * sum(colunas_sensiveis_mascaradas) / sum(colunas_sensiveis), 0) AS pct_dado_pessoal_mascarado,
  (SELECT coalesce(sum(eventos), 0) FROM fintech_dev.painel.acessos WHERE resultado = 'negado') AS acessos_negados,
  (SELECT count(*) FROM fintech_dev.painel.linhagem_dado_pessoal
    WHERE camada_destino = 'gold' AND forma = 'bruto')                    AS dado_pessoal_bruto_na_gold,
  max(atualizado_em)                                                      AS atualizado_em
FROM fintech_dev.painel.cobertura;

-- =========================================================================
-- 2. cobertura_por_camada: tabela/barras por camada
-- =========================================================================
SELECT camada, tabelas, tabelas_com_descricao, tabelas_com_dono_grupo,
       colunas, colunas_com_descricao, colunas_sensiveis, colunas_sensiveis_mascaradas
FROM fintech_dev.painel.cobertura
ORDER BY CASE camada WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END;

-- =========================================================================
-- 3. acessos_por_dia: barras empilhadas (permitido x negado)
-- =========================================================================
SELECT data, resultado, sum(eventos) AS eventos
FROM fintech_dev.painel.acessos
GROUP BY ALL;

-- =========================================================================
-- 4. acessos_negados: quem tentou acessar o quê sem permissão
--    O e-mail é mascarado AQUI, de forma fixa. Motivo: dashboard publicado roda, por padrão,
--    com as credenciais de quem publicou; a máscara da tabela seria avaliada como o publicador
--    (que pode ver dado pessoal) e todo leitor veria o e-mail inteiro.
-- =========================================================================
SELECT data, regexp_replace(usuario, '^(.)[^@]*', '$1***') AS usuario,
       objeto, acao, sum(eventos) AS tentativas
FROM fintech_dev.painel.acessos
WHERE resultado = 'negado'
GROUP BY ALL
ORDER BY data DESC, tentativas DESC;

-- =========================================================================
-- 5. linhagem: de onde vem cada tabela
-- =========================================================================
SELECT replace(origem, 'fintech_dev.', '')  AS origem,
       replace(destino, 'fintech_dev.', '') AS destino,
       camada_destino, ultima_execucao
FROM fintech_dev.painel.linhagem
ORDER BY CASE camada_destino WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END, destino;

-- =========================================================================
-- 6. caminho_dado_pessoal: onde cada dado pessoal vai parar
-- =========================================================================
SELECT replace(tabela_origem, 'fintech_dev.', '')  AS origem,
       coluna_origem, tipo_dado_pessoal,
       replace(tabela_destino, 'fintech_dev.', '') AS destino,
       coluna_destino, forma
FROM fintech_dev.painel.linhagem_dado_pessoal
ORDER BY origem, coluna_origem, destino;

-- =========================================================================
-- 7. uso_diario: consumo em DBU por produto (não é custo em reais)
-- =========================================================================
SELECT data, produto, sum(quantidade) AS dbu
FROM fintech_dev.painel.uso_diario
WHERE unidade = 'DBU'
GROUP BY ALL;

-- =========================================================================
-- 8. vencido_por_produto: indicador de negócio, respeitando o filtro de linha
--    (a área de crédito vê só EMPRESTIMO).
--    Definição: valor vencido e não pago ÷ valor emitido no mês. Meses recentes ficam menores
--    porque parte das cobranças ainda está no prazo. A taxa exata por região está em taxa_inadimplencia.
-- =========================================================================
SELECT mes, produto,
       round(100 * sum(valor_vencido) / nullif(sum(valor_emitido), 0), 1) AS pct_vencido_sobre_emitido
FROM fintech_dev.gold.indicadores_mensais
GROUP BY ALL
ORDER BY mes, produto;

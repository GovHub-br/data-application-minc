-- Silver eixo3 — premiacoes_valor.
-- Origem: bronze_premiacoes_valor, cópia fiel de seeds.eixo3_premiacoes_valor,
-- onde tudo chega como text (eixo3_planilhas_dag, ADR 0012).
-- Uma linha por edital (ano) e versão da planilha. A carga já recusa a planilha
-- com ano que não é ano, valor que não é número (só ponto decimal, sem R$ nem
-- milhar), nome ou link vazio e dois editais no mesmo ano. Qual versão vale é
-- regra da gold.
select
    {{ bronze_inteiro("ano") }} as ano,
    {{ bronze_texto("nome_premio") }} as nome_premio,
    {{ bronze_numerico("valor_premio_individual") }} as valor_premio_individual,
    {{ bronze_texto("link_edital") }} as link_edital,
    {{ bronze_inteiro("linha") }} as linha,
    {{ bronze_data("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from {{ ref("bronze_premiacoes_valor") }}

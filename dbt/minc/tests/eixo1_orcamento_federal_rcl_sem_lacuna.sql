-- Todo exercício do gasto federal tem a RCL da União: do Tesouro antes da var
-- eixo1_orcamento_federal_rcl_siconfi_desde, do RREO do SICONFI dela em
-- diante. Sem este teste, um ano que sumisse de uma das cargas deixaria a
-- participação nula em silêncio, porque as golds mantêm o exercício sem RCL.
-- O último exercício do gasto é a var eixo1_orcamento_federal_ultimo_ano: ao
-- subi-la, o RREO do 6º bimestre desse ano precisa estar carregado.
select ano, valor_empenhado
from {{ ref("eixo1_orcamento_federal_impacto_rcl") }}
where rcl is null

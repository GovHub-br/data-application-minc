-- Intermediate — os planos de ação do Fundo a Fundo (TransfereGov) com o
-- programa e o ente do SICONFI.
--
-- Cruza duas fontes (ADR 0010, regra 2; ADR 0015, decisão 3):
-- • transferegov: cada plano de silver_plano_acao_minc, sem filtro de
-- programa nem de situação, com o programa de silver_programa_minc (mesma
-- fonte, pelo id_programa);
-- • siconfi: o nome, a UF, a esfera e a região do ente recebedor
-- (silver_entes), pelo código IBGE: 2 dígitos no estado, 7 no município.
--
-- Qual programa é PNAB Ciclo 1 ou 2 e qual situação conta como adesão é regra
-- de negócio, e fica na Gold. 
-- GRÃO: uma linha por plano de ação (id_plano_acao).
select
    plano.id_plano_acao,
    plano.id_programa,
    programa.codigo_programa,
    programa.nome_programa,
    programa.ano_programa,
    plano.situacao_plano_acao,
    plano.valor_total_plano_acao,
    plano.cod_ibge,
    plano.tipo_ente,
    ente.ente,
    ente.sigla_uf,
    ente.esfera,
    ente.regiao
from {{ ref("silver_plano_acao_minc") }} as plano
left join
    {{ ref("silver_programa_minc") }} as programa
    on plano.id_programa = programa.id_programa
left join {{ ref("silver_entes") }} as ente on plano.cod_ibge = ente.cod_ibge

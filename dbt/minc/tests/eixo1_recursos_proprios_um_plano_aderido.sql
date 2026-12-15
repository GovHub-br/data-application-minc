{{ config(severity="warn") }}
-- Cada ente tem no máximo um plano aderido por programa. Na conferência de
-- 15/12/2026 era assim: os entes aderidos batem um a um com a planilha de
-- adesão da PNAB. Se um ente passar a ter dois planos aderidos no mesmo
-- programa (um replanejamento ao lado do autorizado, por exemplo), a
-- eixo1_recursos_proprios_ente_ano soma os dois e o repasse dobra. Avisa,
-- sem travar, porque a soma pode estar certa: quem analisa confere o caso.
select cod_ibge, codigo_programa, count(*) as planos_aderidos
from {{ ref("eixo1_recursos_proprios_plano_acao") }}
where conta_como_adesao
group by cod_ibge, codigo_programa
having count(*) > 1

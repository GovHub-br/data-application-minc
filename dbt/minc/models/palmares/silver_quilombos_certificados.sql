-- Silver palmares — quilombos_certificados.
-- Origem: bronze_quilombos_certificados, cópia fiel de
-- seeds.palmares_quilombos_certificados, onde tudo chega como text da carga de
-- fonte estática (palmares_quilombos_dag, ADR 0012). Tipar é o trabalho desta
-- camada.
--
-- Uma linha por certidão de autodefinição, na versão mais recente da planilha.
-- Certidão não é comunidade: uma certidão cobre no_de_crq comunidades. A origem
-- guarda cada versão ao lado das anteriores, e a mesma certidão aparece uma vez
-- em cada; ficar só com a mais recente é deduplicar a repetição da extração
-- (ADR 0015, decisão 3). É a versão inteira, e não a última linha de cada
-- certidão: a Palmares corrige a planilha, e a certidão que sai de uma versão
-- tem de sair daqui. A versão é AAAA-MM-DD (a DAG não grava outro formato),
-- então o max do texto é a mais recente.
--
-- O código IBGE vem como a Palmares digitou: um código, vários separados por
-- '|', ',', '/' ou quebra de linha, ou o código sem o verificador (6 dígitos).
-- cods_municipio_ibge traz cada código uma vez, na ordem em que aparece, com 7
-- dígitos (macro codigo_municipio_ibge); cod_municipio_ibge, só quando a
-- certidão é de um município só. Código que não existe ou que é de outra UF
-- fica como está: conferir contra o cadastro do IBGE cruza fontes, e é trabalho
-- da intermediate.
--
-- O tipo vem do padrão medido no dado em 30/11/2026, exigindo 100% dos valores
-- preenchidos casando. O que não casa fica texto: no_da_folha (zero à esquerda),
-- no_da_portaria ('nov./06' é a Portaria 11/2006 que o Excel virou data),
-- retificacao_no_dou (datas e texto livre), no_de_moradores (famílias e pessoas
-- misturadas), populacao_ibge (traz coordenadas) e cont (sempre 1).
--
-- Toda coluna passa pelo texto_limpo antes do cast: a planilha traz U+00A0 nas
-- pontas, que o trim das macros bronze_* mantém, e o valor viraria nulo sem
-- aviso. Data passa pela data_iso, e não pela bronze_data: a planilha é digitada
-- à mão, e um '2019-17-03' estouraria o cast em toda consulta à view.
with
    bronze as (select * from {{ ref("bronze_quilombos_certificados") }}),

    ultima as (select max(versao) as versao from bronze),

    atual as (
        select
            b.*,
            -- Cada código uma vez, na ordem da primeira aparição: a mesma
            -- certidão não pode contar duas vezes para um município porque o
            -- código foi digitado duas vezes. Sem nenhum código no texto, nulo,
            -- e não lista vazia: valor ausente fica nulo (ADR 0010, regra 1).
            nullif(
                array(
                    select d.cod
                    from
                        (
                            select
                                {{ codigo_municipio_ibge("t.m[1]") }} as cod,
                                min(t.n) as ordem
                            from regexp_matches(b.codigo_do_ibge, '[0-9]+', 'g')
                            with ordinality as t(m, n)  -- noqa: LT01
                            group by cod
                        ) as d
                    where d.cod is not null
                    order by d.ordem
                ),
                '{}'
            ) as cods_municipio_ibge
        from bronze as b
        where b.versao = (select u.versao from ultima as u)
    )

select
    {{ bronze_inteiro(texto_limpo("linha")) }} as linha,
    {{ texto_limpo("regiao") }} as regiao,
    {{ texto_limpo("uf") }} as uf,
    {{ texto_limpo("municipio") }} as municipio,
    {{ texto_limpo("codigo_do_ibge") }} as codigo_do_ibge,
    case
        when cardinality(cods_municipio_ibge) = 1 then cods_municipio_ibge[1]
    end as cod_municipio_ibge,
    cods_municipio_ibge,
    {{ texto_limpo("comunidade") }} as comunidade,
    {{ texto_limpo("no_processo_na_fcp") }} as no_processo_na_fcp,
    -- Quase sempre AAAA-MM-DD; as poucas digitadas como dd/mm/aaaa entram pela
    -- data_texto. Data que não é de calendário fica nula.
    coalesce(
        {{ data_iso(texto_limpo("data_da_abertura")) }},
        {{ data_texto(texto_limpo("data_da_abertura")) }}
    ) as data_da_abertura,
    {{ bronze_inteiro(texto_limpo("no_do_livro_de_registro"), "bigint") }}
    as no_do_livro_de_registro,
    {{ bronze_inteiro(texto_limpo("no_do_registro"), "bigint") }} as no_do_registro,
    {{ texto_limpo("no_da_folha") }} as no_da_folha,
    {{ texto_limpo("no_da_portaria") }} as no_da_portaria,
    {{ data_iso(texto_limpo("data_da_portaria_no_dou")) }} as data_da_portaria_no_dou,
    {{ texto_limpo("retificacao_no_dou") }} as retificacao_no_dou,
    {{ texto_limpo("no_processo_incra") }} as no_processo_incra,
    {{ texto_limpo("etapa_do_processo_de_titulacao") }} as etapa_do_processo_de_titulacao,
    {{ bronze_inteiro(texto_limpo("no_de_crq")) }} as no_de_crq,
    {{ texto_limpo("no_de_moradores") }} as no_de_moradores,
    {{ texto_limpo("populacao_ibge") }} as populacao_ibge,
    {{ bronze_inteiro(texto_limpo("ano_certificacao")) }} as ano_certificacao,
    {{ texto_limpo("porta_de_entrada") }} as porta_de_entrada,
    {{ texto_limpo("cont") }} as cont,
    {{ bronze_data("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from atual

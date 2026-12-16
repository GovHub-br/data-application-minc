-- Silver legislacao_estadual — normas.
-- Origem: as oito bronzes da fonte, uma por sistema de origem. Uma linha por norma.
--
-- Põe os sistemas no mesmo formato, sem cruzar com outra fonte:
-- * tipo tem um nome só por espécie de norma; tipo_origem guarda o da origem;
-- * numero perde o ponto de milhar e segue texto (há '123-A' e '10 a 12');
-- * datas vêm em quatro formatos; a que não é data de calendário vira NULL;
-- * no PR cada linha da bronze é uma movimentação: a lei promulgada depois de veto
-- parcial vem duas vezes, e fica a movimentação mais antiga;
-- * em MG, id_origem é o nome da norma, porque o numDoc da API se repete.
-- Não filtra assunto, esfera nem situação: a escolha é da gold.
with
    sapl as (
        select
            _uf as uf,
            'sapl' as sistema,
            id as id_origem,
            case
                esfera_federacao
                when 'F'
                then 'federal'
                when 'M'
                then 'municipal'
                else 'estadual'
            end as esfera,
            _tipo_nome as tipo_origem,
            numero,
            ano,
            {{ data_iso("data") }} as data_norma,
            {{ data_iso("data_publicacao") }} as data_publicacao,
            ementa,
            null::text as situacao,
            texto_integral as link,
            dt_ingest
        from {{ ref("bronze_sapl") }}
    ),

    mg as (
        select
            _uf as uf,
            'mg' as sistema,
            norma as id_origem,
            'estadual' as esfera,
            regexp_replace(norma, '\s+[0-9].*$', '') as tipo_origem,
            numero,
            ano,
            {{ data_iso("regexp_replace(data, '^(.{4})(.{2})(.{2})$', '\\1-\\2-\\3')") }}
            as data_norma,
            null::date as data_publicacao,
            ementa,
            situacao,
            'https://www.almg.gov.br/legislacao-mineira/texto/'
            || tipo
            || '/'
            || numero
            || '/'
            || ano
            || '/' as link,
            dt_ingest
        from {{ ref("bronze_mg") }}
    ),

    go as (
        select
            _uf as uf,
            'go' as sistema,
            id as id_origem,
            'estadual' as esfera,
            tipo_legislacao::json ->> 'nome' as tipo_origem,
            numero,
            ano,
            {{ data_texto("data_legislacao") }} as data_norma,
            {{ data_texto("(diarios::json -> 0 ->> 'data_diario')") }} as data_publicacao,
            ementa,
            estado_legislacao::json ->> 'nome' as situacao,
            'https://legisla.casacivil.go.gov.br/pesquisa_legislacao/' || id as link,
            dt_ingest
        from {{ ref("bronze_go") }}
    ),

    pa as (
        select
            _uf as uf,
            'pa' as sistema,
            id as id_origem,
            case
                when tipo = 'Emendas Constitucionais Federais'
                then 'federal'
                else 'estadual'
            end as esfera,
            tipo as tipo_origem,
            numero,
            ano,
            null::date as data_norma,
            null::date as data_publicacao,
            ementa,
            null::text as situacao,
            link_pdf as link,
            dt_ingest
        from {{ ref("bronze_pa") }}
    ),

    pr as (
        select distinct
            on (codigo)
            _uf as uf,
            'pr' as sistema,
            codigo as id_origem,
            'estadual' as esfera,
            descricao_tipo_norma_legal as tipo_origem,
            numero,
            ano,
            {{ data_iso("substr(data, 1, 10)") }} as data_norma,
            {{ data_iso("substr(data_publicacao_diario_oficial_movimentacao, 1, 10)") }}
            as data_publicacao,
            ementa,
            null::text as situacao,
            null::text as link,
            dt_ingest
        from {{ ref("bronze_pr") }}
        order by
            codigo,
            data_publicacao_diario_oficial_movimentacao nulls last,
            tipo_movimentacao
    ),

    se as (
        select
            _uf as uf,
            'se' as sistema,
            id as id_origem,
            'estadual' as esfera,
            act_type as tipo_origem,
            number as numero,
            substr(act_date, 1, 4) as ano,
            {{ data_iso("substr(act_date, 1, 10)") }} as data_norma,
            {{ data_iso("substr(publication_date, 1, 10)") }} as data_publicacao,
            summary as ementa,
            null::text as situacao,
            null::text as link,
            dt_ingest
        from {{ ref("bronze_se") }}
    ),

    es as (
        select
            _uf as uf,
            'es' as sistema,
            id as id_origem,
            'estadual' as esfera,
            tipo as tipo_origem,
            numero,
            ano,
            {{ data_texto("split_part(data, ' ', 1)") }} as data_norma,
            null::date as data_publicacao,
            ementa,
            situacao,
            coalesce(arquivo, arquivo_html) as link,
            dt_ingest
        from {{ ref("bronze_es") }}
    ),

    df as (
        select
            _uf as uf,
            'df' as sistema,
            id as id_origem,
            'estadual' as esfera,
            tipo_norma as tipo_origem,
            substring(sigla_numero_ano from '(\S+)/[0-9]{4}$') as numero,
            ano,
            {{ data_iso("data_assinatura") }} as data_norma,
            null::date as data_publicacao,
            ementa,
            null::text as situacao,
            null::text as link,
            dt_ingest
        from {{ ref("bronze_df") }}
    ),

    unidas as (
        select *
        from sapl
        union all
        select *
        from mg
        union all
        select *
        from go
        union all
        select *
        from pa
        union all
        select *
        from pr
        union all
        select *
        from se
        union all
        select *
        from es
        union all
        select *
        from df
    ),

    com_tipo as (
        select *, {{ sem_acento("trim(tipo_origem)") }} as tipo_chave from unidas
    )

select
    uf || '-' || id_origem as norma_id,
    uf,
    sistema,
    id_origem,
    esfera,
    case
        when tipo_chave like 'lei complementar%'
        then 'Lei Complementar'
        when
            tipo_chave = 'lei'
            or tipo_chave like 'lei ordinaria%'
            or tipo_chave like 'lei promulgada%'
        then 'Lei'
        when tipo_chave like 'decreto legislativo%'
        then 'Decreto Legislativo'
        when tipo_chave like 'decreto%'
        then 'Decreto'
        when tipo_chave like 'resoluc%'
        then 'Resolução'
        when tipo_chave like 'emenda%'
        then 'Emenda Constitucional'
        else 'Outros'
    end as tipo,
    {{ texto_limpo("tipo_origem") }} as tipo_origem,
    {{ texto_limpo("replace(numero, '.', '')") }} as numero,
    {{ bronze_inteiro("ano") }} as ano,
    data_norma,
    data_publicacao,
    {{ texto_limpo("ementa") }} as ementa,
    {{ texto_limpo("situacao") }} as situacao,
    {{ texto_limpo("link") }} as link,
    {{ bronze_texto("dt_ingest") }} as dt_ingest
from com_tipo

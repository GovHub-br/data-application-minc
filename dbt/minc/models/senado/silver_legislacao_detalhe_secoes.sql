{{ config(materialized="table") }}

-- Silver senado — legislacao_detalhe_secoes: um elemento de seção do detalhe de
-- cada norma por linha, tipado. As seções são publicacoes, vides (normas
-- posteriores que alteram, regulamentam ou revogam a norma), edivs (normas
-- anteriores relacionadas), disps (dispositivos), catalogo e indexacao (frases de
-- indexação) e classes (classe temática do Senado).
-- Origem: bronze_legislacao_detalhe_secoes, cópia fiel de
-- senado.legislacao_detalhe_secoes (toda coluna varchar), e
-- silver_legislacao_detalhe, que diz qual detalhe vale para cada norma.
--
-- Só ficam as seções do detalhe que vale (o _arquivo da silver_legislacao_detalhe):
-- as do outro detalhe da mesma norma saem junto com ele. O mesmo arquivo carregado
-- duas vezes repete (_arquivo, secao, _item): fica uma linha, a de menor md5.
--
-- valor vem como texto nas frases e na classe, e como JSON compacto nos demais
-- elementos. valor_texto é o texto aparado; valor_json, o JSON como jsonb. A
-- escolha é pela seção, como no SECOES do loader (plugins/senado_bronze.py):
-- catalogo, indexacao e classes são sempre texto, porque o loader grava texto
-- como veio e uma frase pode começar com colchete ("[Revogado] ..."), o que
-- quebraria o cast. Nas outras seções, o cast só vale para o valor que começa
-- com { ou [; um elemento que a API mande como texto puro fica em valor_texto.
--
-- Abertos em colunas, do JSON, os campos que o Eixo 3 usa:
-- • publicacoes: tipo (PUB é a publicação original; RET retificação, REP
-- republicação, ANX anexo...), data e fonte (o diário e a data);
-- • vides e edivs: a norma relacionada (codnormaposterior e nomeNormaPosterior nas
-- vides; codnormaAnterior e nomeNormaAnterior nas edivs), a data de assinatura
-- dela (datAssinatura) e o comentario, que diz a relação ("Declaração de
-- Alteração Provisória", "Declaração de Regulamentação Permanente de Norma"...).
-- Fora das suas seções, essas colunas ficam nulas. Dispositivos ficam só no JSON.
-- Chaves e padrões medidos em 07/12/2026: datas em dd/mm/aaaa (data_texto) e
-- códigos de norma só dígitos.
--
-- Nenhuma coluna é dado pessoal: são atos públicos.
with
    bronze as (select * from {{ ref("bronze_legislacao_detalhe_secoes") }}),

    detalhe as (select _arquivo from {{ ref("silver_legislacao_detalhe") }}),

    linhas as (
        select
            b.*,
            row_number() over (
                partition by b._arquivo, b.secao, b._item order by md5(b::text)
            ) as _repeticao,
            coalesce(
                {{ texto_limpo("b.secao") }} in ('catalogo', 'indexacao', 'classes'),
                false
            ) as _e_texto
        from bronze as b
        inner join detalhe as d on b._arquivo = d._arquivo
    ),

    tipado as (
        select
            {{ bronze_inteiro(texto_limpo("id"), "bigint") }} as id,
            {{ texto_limpo("secao") }} as secao,
            {{ bronze_inteiro("_item") }} as _item,
            case
                when _e_texto or valor !~ '^\s*[\[{]' then {{ texto_limpo("valor") }}
            end as valor_texto,
            case
                when not _e_texto and valor ~ '^\s*[\[{]' then valor::jsonb
            end as valor_json,
            _arquivo
        from linhas
        where _repeticao = 1
    ),

    relacao as (
        select
            *,
            case
                secao
                when 'vides'
                then valor_json ->> 'codnormaposterior'
                when 'edivs'
                then valor_json ->> 'codnormaAnterior'
            end as _norma_relacionada_id,
            case
                secao
                when 'vides'
                then valor_json ->> 'nomeNormaPosterior'
                when 'edivs'
                then valor_json ->> 'nomeNormaAnterior'
            end as _norma_relacionada_nome,
            case
                when secao in ('vides', 'edivs') then valor_json ->> 'datAssinatura'
            end as _norma_relacionada_data,
            case
                when secao in ('vides', 'edivs') then valor_json ->> 'comentario'
            end as _comentario,
            case when secao = 'publicacoes' then valor_json ->> 'tipo' end as _pub_tipo,
            case when secao = 'publicacoes' then valor_json ->> 'data' end as _pub_data,
            case when secao = 'publicacoes' then valor_json ->> 'fonte' end as _pub_fonte
        from tipado
    )

select
    id,
    secao,
    _item,
    valor_texto,
    valor_json,
    {{ texto_limpo("_pub_tipo") }} as publicacao_tipo,
    {{ data_texto(texto_limpo("_pub_data")) }} as publicacao_data,
    {{ texto_limpo("_pub_fonte") }} as publicacao_fonte,
    {{ bronze_inteiro(texto_limpo("_norma_relacionada_id"), "bigint") }}
    as norma_relacionada_id,
    {{ texto_limpo("_norma_relacionada_nome") }} as norma_relacionada_nome,
    {{ data_texto(texto_limpo("_norma_relacionada_data")) }}
    as norma_relacionada_data_assinatura,
    {{ texto_limpo("_comentario") }} as comentario,
    _arquivo
from relacao

-- Silver iphan — inrc_03_1identificacao.
-- Origem: bronze_inrc_03_1identificacao, cópia fiel de
-- seeds.iphan_inrc_03_1identificacao, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (1 itens): número só quando 100% dos valores preenchidos são inteiros,
-- data só quando são dd/mm/aaaa, e campo de múltipla escolha como text[]. Campo
-- que entrar no formulário depois não aparece aqui até a silver ser refeita.
--
-- Ficam fora os campos do WordPress que não são dado do item (o HTML do documento,
-- miniatura, comentários, links de exportação, a paginação da carga) e o nome do
-- usuário que cadastrou. O título e a descrição do item já são campos do formulário.
-- A carga substitui a coleção inteira a cada run, então não há repetição a
-- deduplicar: o id do item é único (teste no schema.yml).
-- O CTE é materialized: sem isso o Postgres converte o JSON do formulário de novo a
-- cada campo, e a view fica lenta.
with
    bronze as materialized(  -- noqa: LT01 (o sqlfmt tira o espaço)
        select *, metadata::jsonb as formulario
        from {{ ref("bronze_inrc_03_1identificacao") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-15") }} as description,
    {{ tainacan_texto("title-15") }} as title,
    {{ tainacan_texto("argumente-a-classificacao") }} as argumente_a_classificacao,
    {{ tainacan_inteiro("quantas-pessoas-aproximadamente-compoem-a-comunidade") }}
    as quantas_pessoas_aproximadamente_compoem_a_comunidade,
    {{ tainacan_texto("perfil-das-crencas-e-espiritualidade") }}
    as perfil_das_crencas_e_espiritualidade,
    {{ tainacan_texto("fatos-ou-narrativas-sobre-a-formacao-historica-da-comunidade") }}
    as fatos_ou_narrativas_sobre_a_formacao_historica_da_comunidade,
    {{
        tainacan_texto(
            "quais-foram-as-principais-transformacoes-pelas-quais-a-comunidade-passoudescrever-eventos-que-impactaram-a-comunidade-seja-no-vies-populacional-mudanca-de-territorio-impactos-etc"
        )
    }}
    as quais_foram_as_principais_transformacoes_pelas_quais_a_comunida,
    {{ tainacan_texto("linha-do-tempo") }} as linha_do_tempo,
    {{ tainacan_texto("como-a-comunidade-se-organiza") }}
    as como_a_comunidade_se_organiza,
    {{ tainacan_texto("quais-sao-os-criterios-de-pertencimento-a-comunidade") }}
    as quais_sao_os_criterios_de_pertencimento_a_comunidade,
    {{
        tainacan_texto(
            "quais-sao-as-orientacoes-para-pessoas-externas-contatarem-acessarem-estabelecerem-parcerias-com-a-comunidade-como-acessar-os-conhecimentos-tradicionais"
        )
    }}
    as quais_sao_as_orientacoes_para_pessoas_externas_contatarem_acess,
    {{ tainacan_texto("formas-de-representacao-e-instancias-decisorias") }}
    as formas_de_representacao_e_instancias_decisorias,
    {{ tainacan_lista("midias-6") }} as midias,
    {{ tainacan_texto("referencias-5") }} as referencias,
    {{ tainacan_texto("6-cultura-alimentar") }} as cultura_alimentar,
    {{ tainacan_texto("7-educacao") }} as educacao,
    {{ tainacan_texto("8-saude") }} as saude,
    {{ tainacan_texto("9-redes-de-colaboracao") }} as redes_de_colaboracao,
    {{ tainacan_lista("2-10-contexto-socio-espacial") }} as contexto_socio_espacial,
    {{ tainacan_texto("4-6-instituicoes-representam-a-comunidade-grupo") }}
    as instituicoes_representam_a_comunidade_grupo,
    {{ tainacan_lista("projetos-relacionados") }} as projetos_relacionados,
    {{ tainacan_lista("1-2-tipo-de-comunidade") }} as tipo_de_comunidade,
    {{ tainacan_texto("composicao-numerica-da-comunidade") }}
    as composicao_numerica_da_comunidade,
    {{ tainacan_texto("composicao-por-genero") }} as composicao_por_genero,
    {{ tainacan_texto("descricao-contexto-socioespacial") }}
    as descricao_contexto_socioespacial,
    {{ tainacan_texto("9-5-organizacoes-que-atuam-junto-a-comunidade") }}
    as organizacoes_que_atuam_junto_a_comunidade,
    {{ tainacan_texto("alimentos-culturalmente-destacados") }}
    as alimentos_culturalmente_destacados,
    {{ tainacan_texto("13-diagnostico") }} as diagnostico,
    {{ tainacan_lista("documentos") }} as documentos,
    {{ tainacan_texto("explicacao-da-classificacao-etnico-racial") }}
    as explicacao_da_classificacao_etnico_racial,
    {{ tainacan_texto("caracteristica-do-alimento") }} as caracteristica_do_alimento,
    {{ tainacan_texto("etnico-racial") }} as etnico_racial,
    {{ tainacan_texto("geracao-de-renda") }} as geracao_de_renda,
    {{ tainacan_texto("atividades-produtivas-2") }} as atividades_produtivas,
    {{ tainacan_texto("detalhamento-da-atividade-produtiva") }}
    as detalhamento_da_atividade_produtiva,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

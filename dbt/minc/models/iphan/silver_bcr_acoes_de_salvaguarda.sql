-- Silver iphan — bcr_acoes_de_salvaguarda.
-- Origem: bronze_bcr_acoes_de_salvaguarda, cópia fiel de
-- seeds.iphan_bcr_acoes_de_salvaguarda, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (1510 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_bcr_acoes_de_salvaguarda") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-40") }} as titulo,
    {{ tainacan_texto("descricao-41") }} as descricao,
    {{
        tainacan_lista(
            "bens-culturais-registrados-beneficiados-com-a-acao-de-salvaguarda-realizada"
        )
    }} as bens_culturais_registrados_beneficiados_com_a_acao_de_salvaguar,
    {{ tainacan_lista("tipologia-da-acao-de-salvaguarda") }}
    as tipologia_da_acao_de_salvaguarda,
    {{ tainacan_lista("unidade-do-iphan-responsavel-pela-acao-de-salvaguarda") }}
    as unidade_do_iphan_responsavel_pela_acao_de_salvaguarda,
    {{ tainacan_lista("tipologia-da-acao-de-salvaguarda-conforme-portaria-299-2015") }}
    as tipologia_da_acao_de_salvaguarda_conforme_portaria_299,
    {{ tainacan_texto("status") }} as campo_status,
    {{ tainacan_lista("localidades-beneficiadas-2") }} as localidades_beneficiadas,
    {{ tainacan_lista("tematicas-transversais-sugeridos") }}
    as tematicas_transversais_sugeridos,
    {{ tainacan_lista("publico-alvo") }} as publico_alvo,
    {{ tainacan_texto("formato-de-realizacao") }} as formato_de_realizacao,
    {{ tainacan_texto("acao-emergencial") }} as acao_emergencial,
    {{ tainacan_lista("imagens-sons-e-videos-3") }} as imagens_sons_e_videos,
    {{ tainacan_lista("bibliografia-11") }} as bibliografia,
    {{ tainacan_lista("documentos-11") }} as documentos,
    {{ tainacan_lista("ano-de-realizacao") }} as ano_de_realizacao,
    {{ tainacan_lista("localidades-beneficiadas-no-exterior") }}
    as localidades_beneficiadas_no_exterior,
    {{ tainacan_lista("objetivos-de-desenvolvimento-sustentavel-ods-relacionadas") }}
    as objetivos_de_desenvolvimento_sustentavel_ods_relacionadas,
    {{ tainacan_lista("outras-acoes-de-salvaguarda-relacionadas-com-esta") }}
    as outras_acoes_de_salvaguarda_relacionadas_com_esta,
    {{ tainacan_lista("instituicoes-parceiras-relacionadas-2") }}
    as instituicoes_parceiras_relacionadas,
    {{ tainacan_lista("grupos-detentores-2") }} as grupos_detentores,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

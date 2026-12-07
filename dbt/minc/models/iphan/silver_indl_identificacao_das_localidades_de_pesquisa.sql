-- Silver iphan — indl_identificacao_das_localidades_de_pesquisa.
-- Origem: bronze_indl_identificacao_das_localidades_de_pesquisa, cópia fiel de
-- seeds.iphan_indl_identificacao_das_localidades_de_pesquisa, que a tainacan_dag grava
-- a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (20 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_identificacao_das_localidades_de_pesquisa") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-21") }} as titulo,
    {{ tainacan_texto("visita-in-loco-pela-pesquisa") }} as visita_in_loco_pela_pesquisa,
    {{ tainacan_texto("c-localizacao-geografica") }} as c_localizacao_geografica,
    {{ tainacan_texto("e-tipo-do-uso-do-solo") }} as e_tipo_do_uso_do_solo,
    {{ tainacan_lista("f-estatuto-juridico-da-localidade") }}
    as f_estatuto_juridico_da_localidade,
    {{ tainacan_coordenada("c-coordenadas-geograficas", 1) }}
    as c_coordenadas_geograficas_latitude,
    {{ tainacan_coordenada("c-coordenadas-geograficas", 2) }}
    as c_coordenadas_geograficas_longitude,
    {{
        tainacan_lista(
            "g-linguas-e-numero-de-falantes-por-lingua-identificados-pela-pesquisa"
        )
    }} as g_linguas_e_numero_de_falantes_por_lingua_identificados_pela_pe,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

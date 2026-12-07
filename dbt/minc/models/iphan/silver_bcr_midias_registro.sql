-- Silver iphan — bcr_midias_registro.
-- Origem: bronze_bcr_midias_registro, cópia fiel de seeds.iphan_bcr_midias_registro,
-- que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (554 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_bcr_midias_registro") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-27") }} as titulo,
    {{ tainacan_texto("descricao-27") }} as descricao,
    {{ tainacan_texto("data-5") }} as data,
    {{ tainacan_lista("autoria-2") }} as autoria,
    {{ tainacan_lista("bem-cultural-relacionado-2") }} as bem_cultural_relacionado,
    {{ tainacan_lista("localizacao-do-fato-objeto-ou-pessoa-registrada") }}
    as localizacao_do_fato_objeto_ou_pessoa_registrada,
    {{ tainacan_lista("taxonomia-2") }} as taxonomia,
    {{ tainacan_texto("ha-pessoas-representadas-na-imagem-som-ou-video") }}
    as ha_pessoas_representadas_na_imagem_som_ou_video,
    {{ tainacan_lista("direitos-de-imagem-e-voz-2") }} as direitos_de_imagem_e_voz,
    {{ tainacan_coordenada("geocoordenada", 1) }} as geocoordenada_latitude,
    {{ tainacan_coordenada("geocoordenada", 2) }} as geocoordenada_longitude,
    {{ tainacan_texto("documento-de-autorizacao") }} as documento_de_autorizacao,
    {{ tainacan_texto("tipo-de-midia-2") }} as tipo_de_midia,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

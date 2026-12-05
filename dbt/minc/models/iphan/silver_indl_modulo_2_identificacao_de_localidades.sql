-- Silver iphan — indl_modulo_2_identificacao_de_localidades.
-- Origem: bronze_indl_modulo_2_identificacao_de_localidades, cópia fiel de
-- seeds.iphan_indl_modulo_2_identificacao_de_localidades, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (238 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_modulo_2_identificacao_de_localidades") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-24") }} as titulo,
    {{ tainacan_texto("descricao-24") }} as descricao,
    {{
        tainacan_texto(
            "faz-parte-da-area-ocupada-pela-comunidade-de-referencia-da-lingua"
        )
    }} as faz_parte_da_area_ocupada_pela_comunidade_de_referencia_da_ling,
    {{ tainacan_texto("voce-considera-que-a-lingua-esta-em-risco-nessa-localidade-2") }}
    as voce_considera_que_a_lingua_esta_em_risco_nessa_localidade,
    {{ tainacan_texto("nome-da-localidade-na-lingua-de-referencia") }}
    as nome_da_localidade_na_lingua_de_referencia,
    {{ tainacan_texto("projeto-5") }} as projeto,
    {{ tainacan_texto("observacoes-26") }} as observacoes,
    {{ tainacan_texto("tipo-de-localidade") }} as tipo_de_localidade,
    {{ tainacan_texto("e-comunidade-de-referencia") }} as e_comunidade_de_referencia,
    {{ tainacan_lista("demografia-2") }} as demografia,
    {{ tainacan_lista("temporalidade-2") }} as temporalidade,
    {{ tainacan_lista("economia-2") }} as economia,
    {{ tainacan_lista("infraestrutura-2") }} as infraestrutura,
    {{ tainacan_texto("observacoes-27") }} as observacoes_27,
    {{ tainacan_coordenada("coordenadas-geograficas-2", 1) }}
    as coordenadas_geograficas_latitude,
    {{ tainacan_coordenada("coordenadas-geograficas-2", 2) }}
    as coordenadas_geograficas_longitude,
    {{ tainacan_lista("localizacao-geografica") }} as localizacao_geografica,
    {{ tainacan_texto("tipo-de-uso-do-solo") }} as tipo_de_uso_do_solo,
    {{ tainacan_texto("estatuto-juridico-da-localidade-2") }}
    as estatuto_juridico_da_localidade,
    {{ tainacan_texto("lingua-do-inventario-7") }} as lingua_do_inventario,
    {{ tainacan_texto("terra-indigena") }} as terra_indigena,
    {{ tainacan_texto("aldeia") }} as aldeia,
    {{ tainacan_lista("localizacao-geografica-2") }} as localizacao_geografica_2,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

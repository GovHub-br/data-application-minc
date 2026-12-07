-- Silver iphan — indl_caracterizacao_territorial.
-- Origem: bronze_indl_caracterizacao_territorial, cópia fiel de
-- seeds.iphan_indl_caracterizacao_territorial, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (24 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_caracterizacao_territorial") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("title-2") }} as title,
    {{ tainacan_texto("description-2") }} as description,
    {{
        tainacan_texto(
            "1-1-localidades-de-ocorrencia-da-lingua-fora-da-area-de-abrangencia-da-pesquisa"
        )
    }}
    as localidades_de_ocorrencia_da_lingua_fora_da_area_de_abrangencia,
    {{ tainacan_texto("composto-2") }} as composto,
    {{ tainacan_texto("2-4-acervo") }} as acervo,
    {{ tainacan_texto("projeto-2") }} as projeto,
    {{ tainacan_lista("2-5-mapas-de-distribuicao-geografica-da-lingua") }}
    as mapas_de_distribuicao_geografica_da_lingua,
    {{ tainacan_texto("5-1-a-populacao-falante-da-lingua-se-encontra") }}
    as a_populacao_falante_da_lingua_se_encontra,
    {{ tainacan_lista("5-2-com-relacao-ao-padrao-de-residencia-em-locais-urbanos") }}
    as com_relacao_ao_padrao_de_residencia_em_locais_urbanos,
    {{ tainacan_texto("5-3-movimentos-migratorios") }} as movimentos_migratorios,
    {{ tainacan_texto("7-1-caracteristicas-sociais") }} as caracteristicas_sociais,
    {{ tainacan_texto("7-2-caracteristicas-geograficas") }}
    as caracteristicas_geograficas,
    {{ tainacan_texto("7-3-caracteristicas-ecologicas") }} as caracteristicas_ecologicas,
    {{ tainacan_texto("7-4-caracteristicas-economicas") }} as caracteristicas_economicas,
    {{
        tainacan_texto(
            "7-5-semelhancas-e-diferencas-sociolinguisticas-marcantes-entre-as-localidades-de-ocorrencia-da-lingua"
        )
    }}
    as semelhancas_e_diferencas_sociolinguisticas_marcantes_entre_as_l,
    {{
        tainacan_texto(
            "7-6-sintese-das-situacoes-de-risco-para-a-comunidade-linguistica-e-a-lingua"
        )
    }} as sintese_das_situacoes_de_risco_para_a_comunidade_linguistica_e,
    {{ tainacan_lista("2-2-localidades") }} as localidades,
    {{ tainacan_lista("6-3-midias-relacionadas-a-localidade") }}
    as midias_relacionadas_a_localidade,
    {{ tainacan_lista("lingua-do-inventario-2") }} as lingua_do_inventario,
    {{ tainacan_texto("identificacao-da-pesquisa") }} as identificacao_da_pesquisa,
    {{ tainacan_texto("comunidade-linguistica-2") }} as comunidade_linguistica,
    {{ tainacan_texto("identificacao-e-caracterizacao-da-lingua-referencia-2") }}
    as identificacao_e_caracterizacao_da_lingua_referencia,
    {{ tainacan_texto("diagnostico-sociolinguistico-3") }}
    as diagnostico_sociolinguistico,
    {{ tainacan_texto("avaliacao-da-vitalidade-linguistica-revitalizacao-2") }}
    as avaliacao_da_vitalidade_linguistica_revitalizacao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

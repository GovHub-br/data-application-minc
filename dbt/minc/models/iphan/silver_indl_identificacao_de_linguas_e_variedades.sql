-- Silver iphan — indl_identificacao_de_linguas_e_variedades.
-- Origem: bronze_indl_identificacao_de_linguas_e_variedades, cópia fiel de
-- seeds.iphan_indl_identificacao_de_linguas_e_variedades, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (16 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_identificacao_de_linguas_e_variedades") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-20") }} as titulo,
    {{ tainacan_texto("localidades-ou-regioes-onde-e-falada") }}
    as localidades_ou_regioes_onde_e_falada,
    {{
        tainacan_texto(
            "a-equipe-tem-produzido-dados-e-trabalhado-com-a-comunidade-de-falantes-dessa-variedade-lingua"
        )
    }}
    as a_equipe_tem_produzido_dados_e_trabalhado_com_a_comunidade_de_f,
    {{ tainacan_lista("o-levantamento-considera-esta-variedade-lingua-como-uma") }}
    as o_levantamento_considera_esta_variedade_lingua_como_uma,
    {{ tainacan_lista("identificacao-sociolinguistica") }}
    as identificacao_sociolinguistica,
    {{ tainacan_lista("grau-de-inteligibilidade-esta-lingua-variedade-e") }}
    as grau_de_inteligibilidade_esta_lingua_variedade_e,
    {{ tainacan_lista("grau-de-percepcao-dos-falantes") }}
    as grau_de_percepcao_dos_falantes,
    {{ tainacan_lista("observacoes-22") }} as observacoes,
    {{ tainacan_texto("projeto-8") }} as projeto,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

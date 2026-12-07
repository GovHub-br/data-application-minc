-- Silver iphan — indl_pessoas_de_referencia.
-- Origem: bronze_indl_pessoas_de_referencia, cópia fiel de
-- seeds.iphan_indl_pessoas_de_referencia, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (427 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_pessoas_de_referencia") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-5") }} as titulo,
    {{ tainacan_texto("descricao-5") }} as descricao,
    {{ tainacan_texto("nome-como-e-conhecido-no-grupo-ou-comunidade") }}
    as nome_como_e_conhecido_no_grupo_ou_comunidade,
    {{ tainacan_texto("data-ingressou-como-praticante-da-lingua") }}
    as data_ingressou_como_praticante_da_lingua,
    {{ tainacan_texto("nivel-de-conhecimento-sobre-a-lingua") }}
    as nivel_de_conhecimento_sobre_a_lingua,
    {{ tainacan_texto("quais-lingua-fala") }} as quais_lingua_fala,
    {{ tainacan_texto("que-grau-usa-a-lingua") }} as que_grau_usa_a_lingua,
    {{ tainacan_texto("escolaridade-ou-formacao-profissional") }}
    as escolaridade_ou_formacao_profissional,
    {{ tainacan_texto("tipo-de-pessoa") }} as tipo_de_pessoa,
    {{ tainacan_texto("caracterizacao-das-pessoas") }} as caracterizacao_das_pessoas,
    {{ tainacan_texto("e-membro-da-comunidade-linguistica") }}
    as e_membro_da_comunidade_linguistica,
    {{ tainacan_texto("principais-atividades-que-realiza") }}
    as principais_atividades_que_realiza,
    {{ tainacan_texto("projeto-de-identificacao-3") }} as projeto_de_identificacao,
    {{ tainacan_lista("links") }} as links,
    {{ tainacan_texto("amostras-de-fala") }} as amostras_de_fala,
    {{ tainacan_texto("autorizacao-de-uso-de-voz-imagem-e-informacao") }}
    as autorizacao_de_uso_de_voz_imagem_e_informacao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

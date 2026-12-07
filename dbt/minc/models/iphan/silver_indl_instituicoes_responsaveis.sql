-- Silver iphan — indl_instituicoes_responsaveis.
-- Origem: bronze_indl_instituicoes_responsaveis, cópia fiel de
-- seeds.iphan_indl_instituicoes_responsaveis, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (7 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_instituicoes_responsaveis") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-6") }} as titulo,
    {{ tainacan_texto("descricao-6") }} as descricao,
    {{ tainacan_texto("5-categorizacao-da-atuacao-2") }} as categorizacao_da_atuacao,
    {{ tainacan_texto("6-e-mail") }} as e_mail,
    {{ tainacan_texto("7-telefone-fixo") }} as telefone_fixo,
    {{ tainacan_texto("8-telefone-celular") }} as telefone_celular,
    {{ tainacan_texto("9-facebook") }} as facebook,
    {{ tainacan_texto("10-instagram") }} as instagram,
    {{ tainacan_texto("11-twitter") }} as twitter,
    {{ tainacan_texto("12-linkedin") }} as linkedin,
    {{ tainacan_texto("13-site-da-instituicao") }} as site_da_instituicao,
    {{ tainacan_texto("3-formalizacao-2") }} as formalizacao,
    {{ tainacan_texto("confirmacao-das-informacoes") }} as confirmacao_das_informacoes,
    {{ tainacan_texto("tipo-de-organizacao") }} as tipo_de_organizacao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

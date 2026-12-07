-- Silver iphan — indl_midias.
-- Origem: bronze_indl_midias, cópia fiel de seeds.iphan_indl_midias, que a tainacan_dag
-- grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (461 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_indl_midias") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-2") }} as titulo,
    {{ tainacan_texto("descricao-2") }} as descricao,
    {{ tainacan_texto("assunto-palavras-chave") }} as assunto_palavras_chave,
    {{ tainacan_texto("descreva-caracteristicas-extras-exclusivas-do-objeto") }}
    as descreva_caracteristicas_extras_exclusivas_do_objeto,
    {{ tainacan_texto("localizacao-da-midia-original") }}
    as localizacao_da_midia_original,
    {{ tainacan_texto("data-de-producao") }} as data_de_producao,
    {{ tainacan_texto("data-existente-no-anexo") }} as data_existente_no_anexo,
    {{ tainacan_texto("produtores") }} as produtores,
    {{ tainacan_texto("condicoes-de-usoautoria-de-terceiros") }}
    as condicoes_de_usoautoria_de_terceiros,
    {{ tainacan_texto("classificacao-da-npidia") }} as classificacao_da_npidia,
    {{ tainacan_texto("localizacao-4") }} as localizacao,
    {{ tainacan_texto("autoria-3") }} as autoria_3,
    {{ tainacan_texto("nomes-das-pessoas-representadas") }}
    as nomes_das_pessoas_representadas,
    {{ tainacan_texto("documento-comprobatorio") }} as documento_comprobatorio,
    {{ tainacan_texto("nome-completo") }} as nome_completo,
    {{ tainacan_texto("voce-autoriza-a-publicacao-e-o-uso-da-imagem") }}
    as voce_autoriza_a_publicacao_e_o_uso_da_imagem,
    {{ tainacan_lista("projeto-de-identificacao-6") }} as projeto_de_identificacao,
    {{ tainacan_texto("modulo-2") }} as modulo,
    {{ tainacan_texto("assunto-palavras-chave-2") }} as assunto_palavras_chave_2,
    {{ tainacan_texto("autoria") }} as autoria,
    {{ tainacan_lista("palavras-chave-2") }} as palavras_chave,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

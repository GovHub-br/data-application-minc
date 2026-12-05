-- Silver iphan — inrc_2_1_projetos.
-- Origem: bronze_inrc_2_1_projetos, cópia fiel de seeds.iphan_inrc_2_1_projetos, que a
-- tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (236 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_inrc_2_1_projetos") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-4") }} as titulo,
    {{ tainacan_texto("descricao-5") }} as descricao,
    {{ tainacan_lista("equipe") }} as equipe,
    {{ tainacan_lista("3-regiao") }} as regiao,
    {{ tainacan_texto("4-instituicao-executadora") }} as instituicao_executadora,
    {{ tainacan_lista("estado") }} as estado,
    {{ tainacan_texto("versao-do-inrc") }} as versao_do_inrc,
    {{ tainacan_texto("contato-dos-responsaveis") }} as contato_dos_responsaveis,
    {{ tainacan_texto("data-de-inicio") }} as data_de_inicio,
    {{ tainacan_texto("data-de-finalizacao") }} as data_de_finalizacao,
    {{ tainacan_lista("bioma-relacionado") }} as bioma_relacionado,
    {{ tainacan_lista("eixo-tematico") }} as eixo_tematico,
    {{ tainacan_lista("terras-indigenas") }} as terras_indigenas,
    {{ tainacan_lista("territorios-quilombolas") }} as territorios_quilombolas,
    {{ tainacan_texto("objetivos-de-desenvolvimento-sustentavel") }}
    as objetivos_de_desenvolvimento_sustentavel,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
-- O item 854613, "Projeto de Identificação Teste", é teste da equipe do Iphan e não
-- projeto: o script do Eixo 3 também o tira. É lixo da origem, não regra de negócio.
where id <> '854613'

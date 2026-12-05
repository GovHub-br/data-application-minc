-- Silver iphan — inrc_audiovisuais.
-- Origem: bronze_inrc_audiovisuais, cópia fiel de seeds.iphan_inrc_audiovisuais, que a
-- tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (1087 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_inrc_audiovisuais") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-8") }} as description,
    {{ tainacan_texto("title-8") }} as title,
    {{ tainacan_lista("assunto") }} as assunto,
    {{ tainacan_texto("localizacao-3") }} as localizacao,
    {{ tainacan_texto("tipo-2") }} as tipo,
    {{ tainacan_texto("data-3") }} as data,
    {{ tainacan_texto("licenca-de-uso") }} as licenca_de_uso,
    {{ tainacan_lista("projetos-relacionados-12") }} as projetos_relacionados,
    {{ tainacan_texto("documento-de-autorizacao-direitos-de-imagem") }}
    as documento_de_autorizacao_direitos_de_imagem,
    {{ tainacan_texto("coordenadas-geograficas") }} as coordenadas_geograficas,
    {{ tainacan_texto("assunto-2") }} as assunto_2,
    {{ tainacan_texto("a-localizacao-e") }} as a_localizacao_e,
    {{ tainacan_texto("produtores") }} as produtores,
    {{ tainacan_lista("assunto-3") }} as assunto_3,
    {{ tainacan_texto("conteudo-descricao-breve") }} as conteudo_descricao_breve,
    {{ tainacan_texto("como-foi-obtida-a-midia") }} as como_foi_obtida_a_midia,
    {{ tainacan_texto("contexto-historico-procedencia-2") }}
    as contexto_historico_procedencia,
    {{ tainacan_lista("autores-principalis-da-midia") }} as autores_principalis_da_midia,
    {{ tainacan_texto("documento-de-cessao-de-direitos") }}
    as documento_de_cessao_de_direitos,
    {{ tainacan_texto("outros-colaboradores") }} as outros_colaboradores,
    {{ tainacan_texto("custodia-de-midia") }} as custodia_de_midia,
    {{ tainacan_texto("qual-era-o-formato-original-da-midia") }}
    as qual_era_o_formato_original_da_midia,
    {{ tainacan_texto("ha-pessoas-representadas-na-imagem-som-ou-video") }}
    as ha_pessoas_representadas_na_imagem_som_ou_video,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

-- Silver iphan — indl_comunidade_linguistica.
-- Origem: bronze_indl_comunidade_linguistica, cópia fiel de
-- seeds.iphan_indl_comunidade_linguistica, que a tainacan_dag grava a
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
        from {{ ref("bronze_indl_comunidade_linguistica") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("title-5") }} as title,
    {{ tainacan_texto("texto-longo-7") }} as texto_longo,
    {{ tainacan_texto("identifique-o-pais-de-origem") }} as identifique_o_pais_de_origem,
    {{ tainacan_texto("identifique-a-etnia") }} as identifique_a_etnia,
    {{ tainacan_texto("projeto-3") }} as projeto,
    {{ tainacan_texto("identifique-o-pais-regiao-de-origem") }}
    as identifique_o_pais_regiao_de_origem,
    {{ tainacan_texto("2-1-populacao-identificada-na-pesquisa") }}
    as populacao_identificada_na_pesquisa,
    {{ tainacan_texto("2-2-estimativa-da-populacao-total") }}
    as estimativa_da_populacao_total,
    {{ tainacan_lista("observacoes-6") }} as observacoes,
    {{ tainacan_lista("anexar-arquivos-fazer-upload-de-arquivos") }}
    as anexar_arquivos_fazer_upload_de_arquivos,
    {{ tainacan_texto("autodenominacao-da-etnia") }} as autodenominacao_da_etnia,
    {{ tainacan_texto("observacao-territorios-extintos") }}
    as observacao_territorios_extintos,
    {{ tainacan_texto("observacao-territorios-extintos-2") }}
    as observacao_territorios_extintos_2,
    {{ tainacan_texto("3-1-historico") }} as historico,
    {{ tainacan_texto("lingua-registrada") }} as lingua_registrada,
    {{ tainacan_texto("identifique-o-pais-regiao-de-origem-2") }}
    as identifique_o_pais_regiao_de_origem_2,
    {{ tainacan_texto("observacao-territorios-extintos-3") }}
    as observacao_territorios_extintos_3,
    {{ tainacan_texto("identifique-o-pais-regiao-de-origem-3") }}
    as identifique_o_pais_regiao_de_origem_3,
    {{ tainacan_texto("observacao-territorios-extintos-4") }}
    as observacao_territorios_extintos_4,
    {{ tainacan_lista("anexar-midiass-fazer-upload-de-midiass") }}
    as anexar_midiass_fazer_upload_de_midiass,
    {{ tainacan_lista("1-4-lingua-do-inventario") }} as lingua_do_inventario,
    {{ tainacan_texto("identificacao-da-pesquisa-2") }} as identificacao_da_pesquisa,
    {{ tainacan_texto("caracterizacao-territorial-2") }} as caracterizacao_territorial,
    {{ tainacan_texto("identificacao-e-caracterizacao-da-lingua-referencia-3") }}
    as identificacao_e_caracterizacao_da_lingua_referencia,
    {{ tainacan_texto("diagnostico-sociolinguistico-4") }}
    as diagnostico_sociolinguistico,
    {{ tainacan_texto("avaliacao-da-vitalidade-linguistica-revitalizacao-3") }}
    as avaliacao_da_vitalidade_linguistica_revitalizacao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

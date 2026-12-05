-- Silver iphan — inrc_04_identificacao_territorio.
-- Origem: bronze_inrc_04_identificacao_territorio, cópia fiel de
-- seeds.iphan_inrc_04_identificacao_territorio, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (106 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_inrc_04_identificacao_territorio") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-16") }} as description,
    {{ tainacan_texto("title-16") }} as title,
    {{ tainacan_lista("outros-nomes-do-territorio") }} as outros_nomes_do_territorio,
    {{ tainacan_lista("onde-se-localiza") }} as onde_se_localiza,
    {{ tainacan_lista("linha-do-tempo-2") }} as linha_do_tempo,
    {{ tainacan_lista("bioma") }} as bioma,
    {{ tainacan_lista("descricao-recursos-hidricos") }} as descricao_recursos_hidricos,
    {{ tainacan_lista("vegetacao") }} as vegetacao,
    {{ tainacan_lista("descricao-da-vegetacao") }} as descricao_da_vegetacao,
    {{ tainacan_lista("descricao-recursos-minerais") }} as descricao_recursos_minerais,
    {{ tainacan_lista("midias-7") }} as midias,
    {{ tainacan_texto("referencias-6") }} as referencias,
    {{ tainacan_texto("4-4-impacto-de-atividades-e-empreendimentos") }}
    as impacto_de_atividades_e_empreendimentos,
    {{ tainacan_texto("5-1-infraestrutura-urbana") }} as infraestrutura_urbana,
    {{ tainacan_lista("5-3-regulamentacoes-e-normas-incidentes") }}
    as regulamentacoes_e_normas_incidentes,
    {{ tainacan_texto("acoes-incidentes") }} as acoes_incidentes,
    {{ tainacan_lista("projetos-relacionados-2") }} as projetos_relacionados,
    {{ tainacan_lista("4-3-problemas-que-afetam-2") }} as problemas_que_afetam,
    {{ tainacan_texto("5-1-meio-ambiente") }} as meio_ambiente,
    {{ tainacan_texto("manejo-tradicional-do-meio-ambiente") }}
    as manejo_tradicional_do_meio_ambiente,
    {{ tainacan_texto("1-5-formacao-historica-do-territorio") }}
    as formacao_historica_do_territorio,
    {{ tainacan_lista("documentos-3") }} as documentos,
    {{ tainacan_lista("dados-georreferenciados") }} as dados_georreferenciados,
    {{ tainacan_lista("coordenadas-geograficas-do-marco-fisico") }}
    as coordenadas_geograficas_do_marco_fisico,
    {{ tainacan_texto("bens-culturais-relacionados") }} as bens_culturais_relacionados,
    {{ tainacan_texto("8-detentores-relacionados-ao-territorio") }}
    as detentores_relacionados_ao_territorio,
    {{ tainacan_lista("comunidades-relacionadas-ao-territorio") }}
    as comunidades_relacionadas_ao_territorio,
    {{ tainacan_texto("territorios-relacionados") }} as territorios_relacionados,
    {{ tainacan_lista("descricao-dos-pontos-georreferenciados") }}
    as descricao_dos_pontos_georreferenciados,
    {{ tainacan_texto("marcos-legais-e-normativos-que-incidem-no-territorio") }}
    as marcos_legais_e_normativos_que_incidem_no_territorio,
    {{ tainacan_texto("acoes-direcionadas-aos-bens-culturais-no-territorio") }}
    as acoes_direcionadas_aos_bens_culturais_no_territorio,
    {{ tainacan_texto("areas-protegidas") }} as areas_protegidas,
    {{ tainacan_texto("nome-das-areas-protegidas") }} as nome_das_areas_protegidas,
    {{ tainacan_lista("descricao-da-area") }} as descricao_da_area,
    {{ tainacan_lista("marcos-fisicos-e-edificados-de-relevancia-para-o-territorio") }}
    as marcos_fisicos_e_edificados_de_relevancia_para_o_territorio,
    {{ tainacan_texto("taxonomia-3") }} as taxonomia,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

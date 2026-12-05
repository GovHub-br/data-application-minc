-- Silver iphan — inrc_06_grupo.
-- Origem: bronze_inrc_06_grupo, cópia fiel de seeds.iphan_inrc_06_grupo, que a
-- tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (84 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_inrc_06_grupo") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-18") }} as description,
    {{ tainacan_texto("title-18") }} as title,
    {{ tainacan_lista("tipo-de-relacoes-predominantes") }}
    as tipo_de_relacoes_predominantes,
    {{ tainacan_texto("descricao") }} as descricao,
    {{ tainacan_texto("numero-de-participantes-que-compoem-o-grupo") }}
    as numero_de_participantes_que_compoem_o_grupo,
    {{ tainacan_texto("origens-do-grupo") }} as origens_do_grupo,
    {{ tainacan_texto("como-o-grupo-organiza-sua-hierarquia") }}
    as como_o_grupo_organiza_sua_hierarquia,
    {{ tainacan_texto("formas-de-tomada-as-decisoes") }} as formas_de_tomada_as_decisoes,
    {{ tainacan_lista("papeis-e-funcoes-dos-integrantes-do-grupo") }}
    as papeis_e_funcoes_dos_integrantes_do_grupo,
    {{ tainacan_texto("qual-o-perfil-de-formalizacao-institucional-do-grupo") }}
    as qual_o_perfil_de_formalizacao_institucional_do_grupo,
    {{ tainacan_lista("quais-as-principais-atividades-economicas-do-grupo") }}
    as quais_as_principais_atividades_economicas_do_grupo,
    {{ tainacan_texto("que-produtos-sao-gerados-pela-atividade-economica-do-grupo") }}
    as que_produtos_sao_gerados_pela_atividade_economica_do_grupo,
    {{ tainacan_texto("comercializacao-2") }} as comercializacao,
    {{
        tainacan_texto(
            "dificuldades-na-producao-distribuicao-comercializacao-dos-produtos"
        )
    }} as dificuldades_na_producao_distribuicao_comercializacao_dos_produ,
    {{ tainacan_texto("referencias-8") }} as referencias,
    {{ tainacan_texto("midias-8") }} as midias,
    {{ tainacan_lista("6-diretrizes-de-acao-de-salvaguarda") }}
    as diretrizes_de_acao_de_salvaguarda,
    {{ tainacan_texto("4-2-caso-o-grupo-tenha-certificacao-social-identifique-qual-e") }}
    as caso_o_grupo_tenha_certificacao_social_identifique_qual_e,
    {{ tainacan_texto("4-3-renda") }} as renda,
    {{ tainacan_texto("4-4-a-atividade-que-organiza-o-grupo-e-geradora-de-renda") }}
    as a_atividade_que_organiza_o_grupo_e_geradora_de_renda,
    {{ tainacan_lista("projetos-relacionados-4") }} as projetos_relacionados,
    {{ tainacan_texto("1-4-localizacao") }} as localizacao,
    {{ tainacan_lista("3-composicao-do-grupo") }} as composicao_do_grupo,
    {{ tainacan_lista("4-composicao-do-grupo-por-idade") }}
    as composicao_do_grupo_por_idade,
    {{
        tainacan_texto(
            "1-3-nomes-das-principais-liderancas-do-grupo-ou-de-seus-representantes"
        )
    }} as nomes_das_principais_liderancas_do_grupo_ou_de_seus_representan,
    {{ tainacan_lista("2-localizacao") }} as localizacao_2,
    {{ tainacan_texto("documentos-4") }} as documentos,
    {{ tainacan_lista("3-1-acontecimentos-e-marcos-temporais") }}
    as acontecimentos_e_marcos_temporais,
    {{ tainacan_texto("8-atuacao-em-rede") }} as atuacao_em_rede,
    {{ tainacan_lista("4-perfil-etnico-racial") }} as perfil_etnico_racial,
    {{ tainacan_texto("outras-liderancas-representantes-e-interlocutores-do-grupo") }}
    as outras_liderancas_representantes_e_interlocutores_do_grupo,
    {{ tainacan_texto("diagnostico-identificado-pelo-grupo") }}
    as diagnostico_identificado_pelo_grupo,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

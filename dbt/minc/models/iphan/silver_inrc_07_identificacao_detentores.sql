-- Silver iphan — inrc_07_identificacao_detentores.
-- Origem: bronze_inrc_07_identificacao_detentores, cópia fiel de
-- seeds.iphan_inrc_07_identificacao_detentores, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (2683 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_inrc_07_identificacao_detentores") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-19") }} as description,
    {{ tainacan_texto("title-19") }} as title,
    {{
        tainacan_texto(
            "com-quem-aprendeu-os-saberes-e-as-praticas-que-conformam-o-bem-cultural"
        )
    }} as com_quem_aprendeu_os_saberes_e_as_praticas_que_conformam_o_bem,
    {{ tainacan_texto("voce-transmite-ou-ensina-a-pratica-cultural-a-alguem") }}
    as voce_transmite_ou_ensina_a_pratica_cultural_a_alguem,
    {{
        tainacan_texto(
            "realiza-algum-tipo-de-atividade-relacionada-a-producao-do-bem-cultural-em-rede"
        )
    }}
    as realiza_algum_tipo_de_atividade_relacionada_a_producao_do_bem_c,
    {{ tainacan_texto("como-se-da-a-atividade-em-rede") }}
    as como_se_da_a_atividade_em_rede,
    {{ tainacan_lista("midias-5") }} as midias,
    {{ tainacan_texto("referencias") }} as referencias,
    {{ tainacan_texto("identificacao-de-genero-2") }} as identificacao_de_genero,
    {{
        tainacan_texto(
            "e-remunerado-pelo-seu-conhecimento-e-exercicio-do-bem-cultural-2"
        )
    }} as e_remunerado_pelo_seu_conhecimento_e_exercicio_do_bem_cultural,
    {{
        tainacan_texto(
            "indique-qual-beneficio-incentivo-ou-beneficio-recebe-para-transmitir-os-saberes-associados-a-pratica-cultural"
        )
    }}
    as indique_qual_beneficio_incentivo_ou_beneficio_recebe_para_trans,
    {{ tainacan_lista("projetos-relacionados-5") }} as projetos_relacionados,
    {{ tainacan_texto("data-de-nascimento") }} as data_de_nascimento,
    {{ tainacan_lista("2-localizacao-2") }} as localizacao,
    {{ tainacan_texto("3-1-nivel-de-conhecimento-sobre-bem-cultural") }}
    as nivel_de_conhecimento_sobre_bem_cultural,
    {{ tainacan_lista("5-1-organizacoes-representativas") }}
    as organizacoes_representativas,
    {{ tainacan_lista("1-5-perfil-etnico-racial") }} as perfil_etnico_racial,
    {{ tainacan_texto("lista-de-selecao-2") }} as lista_de_selecao,
    {{ tainacan_lista("midias-relacionadas") }} as midias_relacionadas,
    {{ tainacan_lista("detentores-com-os-quais-aprendeu-sobre-o-bem-cultural") }}
    as detentores_com_os_quais_aprendeu_sobre_o_bem_cultural,
    {{ tainacan_texto("texto-longo") }} as texto_longo,
    {{ tainacan_lista("documentos-relacionados-3") }} as documentos_relacionados,
    {{ tainacan_lista("1-7-pertence-a-algum-povo-ou-comunidade-tradicional") }}
    as pertence_a_algum_povo_ou_comunidade_tradicional,
    {{ tainacan_texto("grupos-representativos") }} as grupos_representativos,
    {{ tainacan_lista("bens-culturais-relacionados-2") }} as bens_culturais_relacionados,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

-- Silver iphan — inrc_2_2_detalhamento_dos_projetos_de_identificacao.
-- Origem: bronze_inrc_2_2_detalhamento_dos_projetos_de_identificacao, cópia fiel de
-- seeds.iphan_inrc_2_2_detalhamento_dos_projetos_de_identificacao, que a tainacan_dag
-- grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (3 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_inrc_2_2_detalhamento_dos_projetos_de_identificacao") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-20") }} as description,
    {{ tainacan_texto("por-que-realizar-o-inventario-justificativa") }}
    as por_que_realizar_o_inventario_justificativa,
    {{ tainacan_texto("quais-os-objetivos-do-projeto") }}
    as quais_os_objetivos_do_projeto,
    {{ tainacan_texto("como-pretende-realizar-o-inventario-metodologia") }}
    as como_pretende_realizar_o_inventario_metodologia,
    {{ tainacan_lista("classificacao-de-finalidade") }} as classificacao_de_finalidade,
    {{ tainacan_lista("midias-9") }} as midias,
    {{ tainacan_texto("bibliografia") }} as bibliografia,
    {{ tainacan_lista("documentos-2") }} as documentos,
    {{ tainacan_lista("financiamento-e-formas-de-fomento") }}
    as financiamento_e_formas_de_fomento,
    {{ tainacan_lista("equipe-pessoas") }} as equipe_pessoas,
    {{ tainacan_texto("equipe-instituicoes") }} as equipe_instituicoes,
    {{ tainacan_texto("cronograma") }} as cronograma,
    {{ tainacan_texto("formas-de-deliberacao-2") }} as formas_de_deliberacao,
    {{ tainacan_texto("consultas-de-interesse") }} as consultas_de_interesse,
    {{ tainacan_texto("anuencia-2") }} as anuencia,
    {{ tainacan_texto("participacao-nas-atividades-2") }} as participacao_nas_atividades,
    {{ tainacan_lista("mecanismos-de-consulta-2") }} as mecanismos_de_consulta,
    {{ tainacan_texto("devolutivas-e-validacao-de-resultados-2") }}
    as devolutivas_e_validacao_de_resultados,
    {{ tainacan_texto("direitos-e-autorias") }} as direitos_e_autorias,
    {{ tainacan_texto("direitos-de-imagem-2") }} as direitos_de_imagem,
    {{ tainacan_texto("projeto-2") }} as projeto,
    {{ tainacan_texto("7-1-custo-esperado-do-projeto") }} as custo_esperado_do_projeto,
    {{
        tainacan_lista(
            "sites-redes-sociais-e-demais-plataformas-digitais-vinculadas-oficialmente-ao-projeto"
        )
    }}
    as sites_redes_sociais_e_demais_plataformas_digitais_vinculadas_of,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

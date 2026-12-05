-- Silver iphan — indl_instituicoes_modulo_4.
-- Origem: bronze_indl_instituicoes_modulo_4, cópia fiel de
-- seeds.iphan_indl_instituicoes_modulo_4, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (49 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_instituicoes_modulo_4") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-17") }} as titulo,
    {{ tainacan_texto("local-2") }} as local,
    {{ tainacan_lista("niveis-contemplados-2") }} as niveis_contemplados,
    {{ tainacan_texto("possui-educacao-intercultural-bilingue-ou-diferenciada-2") }}
    as possui_educacao_intercultural_bilingue_ou_diferenciada,
    {{ tainacan_texto("se-sim-explique") }} as se_sim_explique,
    {{ tainacan_lista("lingua-de-alfabetizacao-2") }} as lingua_de_alfabetizacao,
    {{ tainacan_texto("se-marcou-a-opcao-outra-explique") }}
    as se_marcou_a_opcao_outra_explique,
    {{ tainacan_texto("lingua-de-instrucao-2") }} as lingua_de_instrucao,
    {{ tainacan_texto("a-partir-de-qual-ano-escolar") }} as a_partir_de_qual_ano_escolar,
    {{ tainacan_texto("com-que-regularidade-frequencia-no-ano-escolar") }}
    as com_que_regularidade_frequencia_no_ano_escolar,
    {{ tainacan_texto("ate-que-ano-escolar") }} as ate_que_ano_escolar,
    {{ tainacan_texto("breve-descricao-do-que-trata-a-disciplina") }}
    as breve_descricao_do_que_trata_a_disciplina,
    {{ tainacan_texto("observacoes-14") }} as observacoes,
    {{
        tainacan_texto(
            "especifique-quais-outras-linguas-sao-faladas-na-instituicao-escolar"
        )
    }} as especifique_quais_outras_linguas_sao_faladas_na_instituicao_esc,
    {{ tainacan_lista("lingua-como-disciplina") }} as lingua_como_disciplina,
    {{ tainacan_texto("projeto-de-identificacao") }} as projeto_de_identificacao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

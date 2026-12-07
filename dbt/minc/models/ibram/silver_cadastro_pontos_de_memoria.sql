-- Silver ibram — cadastro_pontos_de_memoria.
-- Origem: bronze_cadastro_pontos_de_memoria, cópia fiel de
-- seeds.ibram_cadastro_pontos_de_memoria, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (536 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_cadastro_pontos_de_memoria") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-8") }} as titulo,
    {{ tainacan_texto("descricao-8") }} as descricao,
    {{ tainacan_texto("estado") }} as estado,
    {{ tainacan_texto("tipo-de-entidade") }} as tipo_de_entidade,
    {{ tainacan_data("data-de-criacao") }} as data_de_criacao,
    {{ tainacan_texto("natureza-juridica") }} as natureza_juridica,
    {{ tainacan_texto("endereco-da-sede") }} as endereco_da_sede,
    {{ tainacan_texto("e-mail-da-sede") }} as e_mail_da_sede,
    {{ tainacan_texto("nome-do-responsavel-pelo-coletivo") }}
    as nome_do_responsavel_pelo_coletivo,
    {{ tainacan_lista("tematica") }} as tematica,
    {{ tainacan_texto("breve-historia-sobre-o-ponto-de-memoria") }}
    as breve_historia_sobre_o_ponto_de_memoria,
    {{ tainacan_texto("publico-alvo-das-acoes-promovidas") }}
    as publico_alvo_das_acoes_promovidas,
    {{ tainacan_texto("breve-descricao-do-acervo") }} as breve_descricao_do_acervo,
    {{ tainacan_texto("relacao-com-a-comunidade-de-referencia") }}
    as relacao_com_a_comunidade_de_referencia,
    {{ tainacan_texto("o-ponto-possui-sede-propria") }} as o_ponto_possui_sede_propria,
    {{ tainacan_texto("o-espaco-da-sede-e-aberto-ao-publico") }}
    as o_espaco_da_sede_e_aberto_ao_publico,
    {{ tainacan_texto("o-ponto-ja-realizou-o-inventario-participativo") }}
    as o_ponto_ja_realizou_o_inventario_participativo,
    {{ tainacan_texto("o-ponto-possui-acervo") }} as o_ponto_possui_acervo,
    {{ tainacan_lista("acervos") }} as acervos,
    {{ tainacan_texto("o-acervo-ja-foi-inventariado") }} as o_acervo_ja_foi_inventariado,
    {{ tainacan_texto("o-ponto-possui-acervos-digitais") }}
    as o_ponto_possui_acervos_digitais,
    {{ tainacan_texto("o-ponto-promove-atividades-regulares") }}
    as o_ponto_promove_atividades_regulares,
    {{ tainacan_texto("quais-atividades") }} as quais_atividades,
    {{ tainacan_texto("a-entidade-promove-acoes-de-capacitacao") }}
    as a_entidade_promove_acoes_de_capacitacao,
    {{ tainacan_texto("quais-acoes-de-capacitacao") }} as quais_acoes_de_capacitacao,
    {{ tainacan_texto("o-ponto-promove-eventos-abertos-ao-publico") }}
    as o_ponto_promove_eventos_abertos_ao_publico,
    {{ tainacan_texto("quais-eventos") }} as quais_eventos,
    {{ tainacan_texto("ja-foi-contemplado-em-algum-edital-do-ibram") }}
    as ja_foi_contemplado_em_algum_edital_do_ibram,
    {{ tainacan_texto("quais-editais-do-ibram") }} as quais_editais_do_ibram,
    {{ tainacan_texto("contemplado-em-outros-editais-publico-ou-privado") }}
    as contemplado_em_outros_editais_publico_ou_privado,
    {{ tainacan_texto("contemplado-em-quais-outros-editais") }}
    as contemplado_em_quais_outros_editais,
    {{ tainacan_texto("os-integrantes-participaram-de-acao-do-ibram") }}
    as os_integrantes_participaram_de_acao_do_ibram,
    {{ tainacan_data("data-da-acao") }} as data_da_acao,
    {{ tainacan_texto("participaram-de-capacitacao-de-outra-instituicao") }}
    as participaram_de_capacitacao_de_outra_instituicao,
    {{ tainacan_texto("qual-capacitacao") }} as qual_capacitacao,
    {{ tainacan_data("data-da-capacitacao") }} as data_da_capacitacao,
    {{ tainacan_texto("o-ponto-faz-parte-de-alguma-rede") }}
    as o_ponto_faz_parte_de_alguma_rede,
    {{ tainacan_texto("qual-rede") }} as qual_rede,
    {{ tainacan_texto("qual-acao") }} as qual_acao,
    {{ tainacan_texto("o-ponto-possui-parceria-com-poder-publico") }}
    as o_ponto_possui_parceria_com_poder_publico,
    {{ tainacan_texto("qual-parceria-com-poder-publico") }}
    as qual_parceria_com_poder_publico,
    {{ tainacan_texto("o-ponto-possui-parceria-com-instituicoes-privadas") }}
    as o_ponto_possui_parceria_com_instituicoes_privadas,
    {{ tainacan_texto("quais-parcerias-com-instituicoes-privadas") }}
    as quais_parcerias_com_instituicoes_privadas,
    {{ tainacan_texto("o-ponto-tem-participacao-ativa-em-conselhos") }}
    as o_ponto_tem_participacao_ativa_em_conselhos,
    {{ tainacan_texto("quais-conselhos") }} as quais_conselhos,
    {{ tainacan_lista("cargo-do-responsavel") }} as cargo_do_responsavel,
    {{ tainacan_texto("redes-sociais") }} as redes_sociais,
    {{ tainacan_texto("endereco-do-site") }} as endereco_do_site,
    {{ tainacan_coordenada("localizacao", 1) }} as localizacao_latitude,
    {{ tainacan_coordenada("localizacao", 2) }} as localizacao_longitude,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

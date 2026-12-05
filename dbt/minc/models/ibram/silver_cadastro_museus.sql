-- Silver ibram — cadastro_museus.
-- Origem: bronze_cadastro_museus, cópia fiel de seeds.ibram_cadastro_museus, que a
-- tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (4159 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_cadastro_museus") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo") }} as titulo,
    {{ tainacan_texto("descricao") }} as descricao,
    {{ tainacan_coordenada("location", 1) }} as location_latitude,
    {{ tainacan_coordenada("location", 2) }} as location_longitude,
    {{ tainacan_lista("acessibilidade_fisica") }} as acessibilidade_fisica,
    {{ tainacan_texto("esfera") }} as esfera,
    {{ tainacan_texto("mus_status") }} as mus_status,
    {{ tainacan_texto("mus_tipo") }} as mus_tipo,
    {{ tainacan_texto("mus_tipo_tematica") }} as mus_tipo_tematica,
    {{ tainacan_texto("museu-matriz") }} as museu_matriz,
    {{ tainacan_lista("site-4") }} as site,
    {{ tainacan_lista("email") }} as email,
    {{ tainacan_lista("telefone") }} as telefone,
    {{ tainacan_texto("logradouro") }} as logradouro,
    {{ tainacan_texto("numero-2") }} as numero,
    {{ tainacan_texto("complemento-2") }} as complemento,
    {{
        tainacan_lista(
            "infraestrutura-para-pessoas-com-deficiencias-auditivas-e-ou-visuais"
        )
    }} as infraestrutura_para_pessoas_com_deficiencias_auditivas_e_ou_vis,
    {{ tainacan_lista("infraestrutura-para-atendimento-a-turistas-estrangeiros") }}
    as infraestrutura_para_atendimento_a_turistas_estrangeiros,
    {{ tainacan_lista("instalacoes-basicas-e-servicos") }}
    as instalacoes_basicas_e_servicos,
    {{ tainacan_lista("publicos-especificos-com-atividades-educativas-ou-culturais") }}
    as publicos_especificos_com_atividades_educativas_ou_culturais,
    {{ tainacan_texto("cnpj") }} as cnpj,
    {{ tainacan_texto("data-de-previsao-de-abertura") }} as data_de_previsao_de_abertura,
    {{ tainacan_texto("dias-e-horarios-de-abertura-para-o-publico") }}
    as dias_e_horarios_de_abertura_para_o_publico,
    {{ tainacan_lista("valor-da-entrada") }} as valor_da_entrada,
    {{ tainacan_texto("observacoes-sobre-a-cobranca-da-entrada") }}
    as observacoes_sobre_a_cobranca_da_entrada,
    {{ tainacan_inteiro("capacidade-de-publico-do-teatro-ou-auditorio") }}
    as capacidade_de_publico_do_teatro_ou_auditorio,
    {{ tainacan_texto("disponibilidade-de-arquivo-historico") }}
    as disponibilidade_de_arquivo_historico,
    {{ tainacan_texto("redes-sociais-3") }} as redes_sociais,
    {{ tainacan_inteiro("ano-de-abertura") }} as ano_de_abertura,
    {{ tainacan_texto("instrumento-de-criacao") }} as instrumento_de_criacao,
    {{ tainacan_texto("instituicao-mantenedora") }} as instituicao_mantenedora,
    {{ tainacan_texto("contrato-da-gestao") }} as contrato_da_gestao,
    {{ tainacan_texto("o-museu-possui-contrato-para-gestao") }}
    as o_museu_possui_contrato_para_gestao,
    {{ tainacan_texto("qualificacoes-da-contratada") }} as qualificacoes_da_contratada,
    {{ tainacan_inteiro("quantas-pessoas-trabalham-no-museu") }}
    as quantas_pessoas_trabalham_no_museu,
    {{ tainacan_inteiro("total-de-funcionarios-terceirizados-do-museu") }}
    as total_de_funcionarios_terceirizados_do_museu,
    {{ tainacan_texto("o-museu-possui-estagiarios") }} as o_museu_possui_estagiarios,
    {{ tainacan_texto("o-museu-possui-possui-regimento-interno") }}
    as o_museu_possui_possui_regimento_interno,
    {{ tainacan_texto("o-museu-possui-plano-museologico") }}
    as o_museu_possui_plano_museologico,
    {{ tainacan_texto("o-museu-e-de-carater-comunitario") }}
    as o_museu_e_de_carater_comunitario,
    {{ tainacan_texto("total-de-bens-culturais") }} as total_de_bens_culturais,
    {{ tainacan_lista("instrumentos-de-documentacao-de-acervos-utilizados") }}
    as instrumentos_de_documentacao_de_acervos_utilizados,
    {{ tainacan_texto("o-museu-possui-politica-de-aquisicao-de-acervo") }}
    as o_museu_possui_politica_de_aquisicao_de_acervo,
    {{ tainacan_texto("o-museu-possui-politica-de-decarte-do-acervo") }}
    as o_museu_possui_politica_de_decarte_do_acervo,
    {{ tainacan_lista("taxonomia") }} as taxonomia,
    {{ tainacan_texto("tipo-de-manejo-da-unidade-de-conservacao") }}
    as tipo_de_manejo_da_unidade_de_conservacao,
    {{ tainacan_texto("estado-do-acervo-material") }} as estado_do_acervo_material,
    {{ tainacan_texto("informacoes-adicionais-de-contato") }}
    as informacoes_adicionais_de_contato,
    {{ tainacan_texto("bairro-3") }} as bairro,
    {{ tainacan_texto("cep-4") }} as cep,
    {{ tainacan_texto("o-museu-possui-voluntarios") }} as o_museu_possui_voluntarios,
    {{ tainacan_texto("a-entrada-ao-museu-e-cobrada") }} as a_entrada_ao_museu_e_cobrada,
    {{
        tainacan_lista(
            "outras-infraestruturas-para-pessoas-com-dificuldade-de-locomocao"
        )
    }} as outras_infraestruturas_para_pessoas_com_dificuldade_de_locomoca,
    {{
        tainacan_lista(
            "outras-infraestrutura-para-pessoas-com-deficiencias-auditivas-e-ou-visuais"
        )
    }} as outras_infraestrutura_para_pessoas_com_deficiencias_auditivas_e,
    {{ tainacan_lista("infraestrutura-para-atendimento-a-turistas-estrangeiros-2") }}
    as infraestrutura_para_atendimento_a_turistas_estrangeiros_2,
    {{ tainacan_texto("disponibilidade-de") }} as disponibilidade_de,
    {{
        tainacan_texto(
            "o-museu-promove-visitas-com-guia-mediador-monitor-educador-orientador"
        )
    }} as o_museu_promove_visitas_com_guia_mediador_monitor_educador_orie,
    {{ tainacan_texto("numero-do-documento-de-criacao") }}
    as numero_do_documento_de_criacao,
    {{ tainacan_texto("registrado") }} as registrado,
    {{ tainacan_texto("codigo-identificador-ibram-2") }} as codigo_identificador_ibram,
    {{ tainacan_lista("se-houver-informe-outros-publicos-especificos") }}
    as se_houver_informe_outros_publicos_especificos,
    {{ tainacan_texto("uf") }} as uf,
    {{ tainacan_texto("municipio") }} as municipio,
    {{ tainacan_texto("cadastrado") }} as cadastrado,
    {{ tainacan_texto("brasiliana") }} as brasiliana,
    {{ tainacan_texto("vinculo-federal") }} as vinculo_federal,
    {{ tainacan_texto("arquitetura") }} as arquitetura,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

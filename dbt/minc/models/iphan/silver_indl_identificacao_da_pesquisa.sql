-- Silver iphan — indl_identificacao_da_pesquisa.
-- Origem: bronze_indl_identificacao_da_pesquisa, cópia fiel de
-- seeds.iphan_indl_identificacao_da_pesquisa, que a tainacan_dag grava a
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
        from {{ ref("bronze_indl_identificacao_da_pesquisa") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("title") }} as title,
    {{ tainacan_texto("description") }} as description,
    {{ tainacan_lista("1-3-nome-do-responsavel-pela-instituicao-texto-simples") }}
    as nome_do_responsavel_pela_instituicao_texto_simples,
    {{ tainacan_lista("1-5-nome-do-responsavel-pela-pesquisa") }}
    as nome_do_responsavel_pela_pesquisa,
    {{ tainacan_texto("qual-o-escopo-do-inventario") }} as qual_o_escopo_do_inventario,
    {{ tainacan_lista("6-1-nome-para-identificacao-da-area-de-abrangencia-da-pesquisa") }}
    as nome_para_identificacao_da_area_de_abrangencia_da_pesquisa,
    {{ tainacan_lista("6-2-a-area-de-abrangencia-da-pesquisa-foi-escolhida-com-base") }}
    as a_area_de_abrangencia_da_pesquisa_foi_escolhida_com_base,
    {{ tainacan_lista("tipo-de-instituicao") }} as tipo_de_instituicao,
    {{ tainacan_lista("documento-de-anuencia") }} as documento_de_anuencia,
    {{ tainacan_texto("5-3-aprofundamento-das-informacoes") }}
    as aprofundamento_das_informacoes,
    {{ tainacan_lista("estado-e-municipio-brasileiro") }}
    as estado_e_municipio_brasileiro,
    {{ tainacan_lista("terras-indigenas") }} as terras_indigenas,
    {{ tainacan_texto("terras-quilombolas") }} as terras_quilombolas,
    {{ tainacan_lista("regiao-3") }} as regiao,
    {{ tainacan_lista("nome-da-organizacao") }} as nome_da_organizacao,
    {{ tainacan_lista("pedido-de-reconhecimento-da-lingua") }}
    as pedido_de_reconhecimento_da_lingua,
    {{ tainacan_lista("6-6-mapas") }} as mapas,
    {{ tainacan_lista("projeto") }} as projeto,
    {{ tainacan_texto("lista-de-selecao-4") }} as lista_de_selecao,
    {{ tainacan_texto("qual-quais-linguas") }} as qual_quais_linguas,
    {{ tainacan_lista("pais-2") }} as pais,
    {{ tainacan_texto("texto-simples") }} as texto_simples,
    {{ tainacan_texto("texto-longo-2") }} as texto_longo,
    {{ tainacan_texto("texto-longo-3") }} as texto_longo_3,
    {{ tainacan_texto("texto-longo-4") }} as texto_longo_4,
    {{ tainacan_texto("observacoes-17") }} as observacoes,
    {{ tainacan_lista("b-como-o-numero-de-falantes-foi-obtido") }}
    as b_como_o_numero_de_falantes_foi_obtido,
    {{ tainacan_texto("observacoes-18") }} as observacoes_18,
    {{ tainacan_lista("c-como-foram-aferidos-os-tipos-de-falantes") }}
    as c_como_foram_aferidos_os_tipos_de_falantes,
    {{ tainacan_texto("observacoes-19") }} as observacoes_19,
    {{ tainacan_lista("a-como-a-populacao-da-comunidade-foi-aferida") }}
    as a_como_a_populacao_da_comunidade_foi_aferida,
    {{ tainacan_texto("1-7-credenciais-da-equipe") }} as credenciais_da_equipe,
    {{ tainacan_lista("relacionamento-3") }} as relacionamento,
    {{ tainacan_texto("observacao") }} as observacao,
    {{ tainacan_texto("nome-da-lingua") }} as nome_da_lingua,
    {{ tainacan_texto("sintese-2") }} as sintese,
    {{ tainacan_texto("familia-linguistica") }} as familia_linguistica,
    {{ tainacan_texto("9-1-denominacao-da-area-focal") }} as denominacao_da_area_focal,
    {{ tainacan_texto("9-2-localidades-circunscritas-a-area-focal") }}
    as localidades_circunscritas_a_area_focal,
    {{ tainacan_texto("9-3-motivacoes") }} as motivacoes,
    {{ tainacan_texto("6-1-houve-pesquisa-de-campo-para-a-producao-de-dados-originais") }}
    as houve_pesquisa_de_campo_para_a_producao_de_dados_originais,
    {{
        tainacan_texto(
            "6-2-quais-dados-do-formulario-foram-produzidos-e-ou-atualizados-em-campo"
        )
    }} as quais_dados_do_formulario_foram_produzidos_e_ou_atualizados_em,
    {{
        tainacan_texto(
            "6-3-com-relacao-aos-dados-secundarios-explique-sumariamente-quais-tipos-de-dados-foram-atualizados-em-campo"
        )
    }}
    as com_relacao_aos_dados_secundarios_explique_sumariamente_quais_t,
    {{
        tainacan_texto(
            "6-4-com-relacao-aos-dados-secundarios-explique-sumariamente-para-quais-tipos-de-dados-houve-pouca-ou-nenhuma-atualizacao"
        )
    }}
    as com_relacao_aos_dados_secundarios_explique_sumariamente_para_qu,
    {{
        tainacan_texto(
            "9-3-2-motivacoes-que-tipos-de-questoes-de-pesquisa-ela-serviu-para-responder"
        )
    }} as motivacoes_que_tipos_de_questoes_de_pesquisa_ela_serviu_para_re,
    {{ tainacan_lista("anexar-arquivos-fazer-upload-de-arquivos-2") }}
    as anexar_arquivos_fazer_upload_de_arquivos,
    {{ tainacan_texto("anexar-documentoss-fazer-upload-de-documentoss") }}
    as anexar_documentoss_fazer_upload_de_documentoss,
    {{ tainacan_texto("lingua-do-inventario") }} as lingua_do_inventario,
    {{ tainacan_texto("comunidade-linguistica") }} as comunidade_linguistica,
    {{ tainacan_texto("identificacao-e-caracterizacao-da-lingua-referencia") }}
    as identificacao_e_caracterizacao_da_lingua_referencia,
    {{ tainacan_texto("diagnostico-sociolinguistico-2") }}
    as diagnostico_sociolinguistico,
    {{ tainacan_texto("avaliacao-da-vitalidade-linguistica-revitalizacao") }}
    as avaliacao_da_vitalidade_linguistica_revitalizacao,
    {{ tainacan_texto("caracterizacao-territorial") }} as caracterizacao_territorial,
    {{ tainacan_lista("documento-de-anuencia-em-audio-ou-video") }}
    as documento_de_anuencia_em_audio_ou_video,
    {{ tainacan_lista("5-4-documentacao-do-processo-de-reconhecimento-da-lingua") }}
    as documentacao_do_processo_de_reconhecimento_da_lingua,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

-- Silver iphan — indl_identificacao_e_caracterizacao_da_lingua_referencia.
-- Origem: bronze_indl_identificacao_e_caracterizacao_da_lingua_referencia, cópia fiel
-- de seeds.iphan_indl_identificacao_e_caracterizacao_da_lingua_referencia, que a
-- tainacan_dag grava a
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
        from {{ ref("bronze_indl_identificacao_e_caracterizacao_da_lingua_referencia") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("title-6") }} as title,
    {{ tainacan_lista("heteronimos") }} as heteronimos,
    {{
        tainacan_lista(
            "denominacao-denominacoes-de-ampla-circulacao-nomes-pelos-qual-quais-a-lingua-e-mais-conhecidas"
        )
    }}
    as denominacao_denominacoes_de_ampla_circulacao_nomes_pelos_qual_q,
    {{
        tainacan_texto(
            "denominacao-utilizada-neste-formulario-e-que-foi-aprovada-por-um-corpo-representativo-da-comunidade-linguistica"
        )
    }}
    as denominacao_utilizada_neste_formulario_e_que_foi_aprovada_por_u,
    {{
        tainacan_texto(
            "3-1-a-lingua-e-falada-no-territorio-nacional-ha-pelo-menos-tres-geracoes"
        )
    }} as a_lingua_e_falada_no_territorio_nacional_ha_pelo_menos_tres_ger,
    {{ tainacan_texto("5-3-documentacao-da-pesquisa-sobre-linguas-e-variedades") }}
    as documentacao_da_pesquisa_sobre_linguas_e_variedades,
    {{ tainacan_texto("6-1-oficializacao") }} as oficializacao,
    {{ tainacan_texto("6-2-patrimonializacao") }} as patrimonializacao,
    {{ tainacan_texto("texto-longo-8") }} as texto_longo,
    {{ tainacan_texto("9-2-demais-servicos-publicos") }} as demais_servicos_publicos,
    {{ tainacan_texto("modalidade-da-lingua-2") }} as modalidade_da_lingua,
    {{ tainacan_lista("classificacao-da-lingua") }} as classificacao_da_lingua,
    {{ tainacan_lista("estado-e-municipio-brasileiro-2") }}
    as estado_e_municipio_brasileiro,
    {{ tainacan_texto("6-4-fac-similes-dos-documentos") }} as fac_similes_dos_documentos,
    {{ tainacan_lista("pessoas-de-referencia") }} as pessoas_de_referencia,
    {{ tainacan_lista("relacionamento-2") }} as relacionamento,
    {{ tainacan_lista("projeto-4") }} as projeto,
    {{ tainacan_texto("caso-haja-indique-o-nome-do-estado-e-ou-do-municipio-2") }}
    as caso_haja_indique_o_nome_do_estado_e_ou_do_municipio,
    {{ tainacan_texto("6-3-caracterizacao-das-leis-e-estado-atual-de-regulamentacao-2") }}
    as caracterizacao_das_leis_e_estado_atual_de_regulamentacao,
    {{ tainacan_texto("7-3-disponibilidade-das-producoes-documentais-na-comunidade-3") }}
    as disponibilidade_das_producoes_documentais_na_comunidade_3,
    {{ tainacan_texto("observacoes-12") }} as observacoes_12,
    {{ tainacan_lista("nivel-de-oficializacao-2") }} as nivel_de_oficializacao,
    {{ tainacan_lista("nivel-de-patrimonilizacao-2") }} as nivel_de_patrimonilizacao,
    {{ tainacan_texto("observacoes-8") }} as observacoes_8,
    {{ tainacan_texto("observacoes-2") }} as observacoes_2,
    {{ tainacan_texto("justificativa") }} as justificativa,
    {{ tainacan_texto("observacoes-10") }} as observacoes_10,
    {{ tainacan_texto("observacoes-3") }} as observacoes_3,
    {{ tainacan_texto("observacoes-4") }} as observacoes_4,
    {{ tainacan_lista("autodenominacoes") }} as autodenominacoes,
    {{ tainacan_lista("10-2-outras-instituicoes") }} as outras_instituicoes,
    {{ tainacan_lista("escola") }} as escola,
    {{ tainacan_lista("7-2-principais-referencias-documentais-2") }}
    as principais_referencias_documentais,
    {{ tainacan_lista("localizacao") }} as localizacao,
    {{ tainacan_texto("indique-as-linguas-que-lhes-deram-origem") }}
    as indique_as_linguas_que_lhes_deram_origem,
    {{ tainacan_lista("observacao-2") }} as observacao,
    {{ tainacan_texto("observacao-3") }} as observacao_3,
    {{ tainacan_lista("classificacao-linguistica") }} as classificacao_linguistica,
    {{ tainacan_lista("4-4-tronco-linguistico") }} as tronco_linguistico,
    {{ tainacan_texto("4-5-familia-linguistica") }} as familia_linguistica,
    {{ tainacan_lista("4-4-especificar-outra-classificacao-linguistica") }}
    as especificar_outra_classificacao_linguistica,
    {{ tainacan_lista("6-1-3-nome-da-lei-de-oficializacao") }}
    as nome_da_lei_de_oficializacao,
    {{ tainacan_lista("6-1-4-numero-do-processo-ou-publicacao") }}
    as numero_do_processo_ou_publicacao,
    {{ tainacan_lista("6-1-5-link-para-o-documento") }} as link_para_o_documento,
    {{ tainacan_lista("6-2-3-lei-de-patrimonializacao") }} as lei_de_patrimonializacao,
    {{ tainacan_lista("6-2-4-numero-do-processo-ou-publicacao") }}
    as numero_do_processo_ou_publicacao_2,
    {{ tainacan_texto("6-2-5-link-para-o-documento") }} as link_para_o_documento_2,
    {{ tainacan_lista("10-1-nome-da-instituicao") }} as nome_da_instituicao,
    {{ tainacan_texto("10-2-acoes-prejudiciais") }} as acoes_prejudiciais,
    {{ tainacan_texto("10-3-consequencias") }} as consequencias,
    {{ tainacan_texto("exitem-escolas-na-comunidade-de-referencia") }}
    as exitem_escolas_na_comunidade_de_referencia,
    {{ tainacan_lista("91-1-ha-professores-que-falam-a-lingua-de-referencia") }}
    as ha_professores_que_falam_a_lingua_de_referencia,
    {{ tainacan_lista("9-1-2-ha-materiais-didatica-na-e-sobre-a-lingua-de-referencia") }}
    as ha_materiais_didatica_na_e_sobre_a_lingua_de_referencia,
    {{ tainacan_texto("9-1-3-observacoes-professores-e-materiais-didaticos") }}
    as observacoes_professores_e_materiais_didaticos,
    {{ tainacan_texto("observacoes") }} as observacoes,
    {{
        tainacan_lista(
            "9-1-5-indique-a-situacao-atual-da-promocao-da-lingua-no-contexto-escolar"
        )
    }} as indique_a_situacao_atual_da_promocao_da_lingua_no_contexto_esco,
    {{
        tainacan_texto(
            "9-1-6-justificativa-e-caracterizacao-das-situacoes-desfavoraveis-para-a-promocao-da-lingua-no-contexto-escolar"
        )
    }}
    as justificativa_e_caracterizacao_das_situacoes_desfavoraveis_para,
    {{ tainacan_texto("5-1-denominacao-da-variedade-ou-lingua") }}
    as denominacao_da_variedade_ou_lingua,
    {{ tainacan_texto("5-2-localidades-ou-regioes-onde-e-falada") }}
    as localidades_ou_regioes_onde_e_falada,
    {{ tainacan_texto("5-3-a-equipe-possui-dados-sobre-essa-variedade") }}
    as a_equipe_possui_dados_sobre_essa_variedade,
    {{ tainacan_texto("5-4-classificacao-da-variedade") }} as classificacao_da_variedade,
    {{ tainacan_texto("5-5-identificacao-sociolinguistica") }}
    as identificacao_sociolinguistica,
    {{ tainacan_texto("5-6-grau-de-inteligibilidade") }} as grau_de_inteligibilidade,
    {{ tainacan_texto("5-7-grau-de-percepcao-dos-falantes") }}
    as grau_de_percepcao_dos_falantes,
    {{ tainacan_texto("5-8-observacoes-sobre-variedades-linguisticas") }}
    as observacoes_sobre_variedades_linguisticas,
    {{
        tainacan_texto(
            "5-9-diferencas-estruturais-entre-linguas-consideradas-uma-mesma-lingua"
        )
    }} as diferencas_estruturais_entre_linguas_consideradas_uma_mesma_lin,
    {{
        tainacan_texto(
            "5-10-divergencias-na-literatura-sobre-linguas-consideradas-linguas-diferentes"
        )
    }}
    as divergencias_na_literatura_sobre_linguas_consideradas_linguas_d,
    {{ tainacan_texto("4-7-observacoes-gerais") }} as observacoes_gerais,
    {{ tainacan_lista("5-1-identificacao-de-linguas-e-variedades") }}
    as identificacao_de_linguas_e_variedades,
    {{ tainacan_texto("observacoes-7") }} as observacoes_7,
    {{ tainacan_texto("disponibilidade-das-producoes-documentais-na-comunidade") }}
    as disponibilidade_das_producoes_documentais_na_comunidade,
    {{ tainacan_lista("lingua-do-inventario-3") }} as lingua_do_inventario,
    {{ tainacan_texto("1-4-lexicos-e-listas-de-palavras") }}
    as lexicos_e_listas_de_palavras,
    {{ tainacan_texto("13-1-pesquisa-relacionada-modulo-1") }}
    as pesquisa_relacionada_modulo,
    {{ tainacan_texto("13-2-territorios-relacionados-modulo-2") }}
    as territorios_relacionados_modulo,
    {{ tainacan_texto("13-3-comunidades-linguisticas-relacionadas-modulo-3") }}
    as comunidades_linguisticas_relacionadas_modulo,
    {{ tainacan_texto("13-4-diagnosticos-sociolinguisticos-relacionados-modulo-5") }}
    as diagnosticos_sociolinguisticos_relacionados_modulo,
    {{
        tainacan_texto(
            "13-5-avaliacoes-de-vitalidade-e-revitalizacao-relacionadas-modulo-6"
        )
    }} as avaliacoes_de_vitalidade_e_revitalizacao_relacionadas_modulo,
    {{ tainacan_texto("anexar-documentoss-fazer-upload-de-documentoss-2") }}
    as anexar_documentoss_fazer_upload_de_documentoss,
    {{ tainacan_lista("anexar-midiass-fazer-upload-de-midiass-2") }}
    as anexar_midiass_fazer_upload_de_midiass,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

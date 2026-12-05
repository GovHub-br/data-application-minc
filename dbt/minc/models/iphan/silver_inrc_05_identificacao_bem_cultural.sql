-- Silver iphan — inrc_05_identificacao_bem_cultural.
-- Origem: bronze_inrc_05_identificacao_bem_cultural, cópia fiel de
-- seeds.iphan_inrc_05_identificacao_bem_cultural, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (429 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_inrc_05_identificacao_bem_cultural") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-17") }} as description,
    {{ tainacan_texto("title-17") }} as title,
    {{ tainacan_lista("outros-nomes-do-bem-cultural") }} as outros_nomes_do_bem_cultural,
    {{ tainacan_lista("narrativas-sobre-o-bem") }} as narrativas_sobre_o_bem,
    {{ tainacan_lista("especifique-a-periodicidade") }} as especifique_a_periodicidade,
    {{ tainacan_lista("lugares-associados-ao-bem") }} as lugares_associados_ao_bem,
    {{ tainacan_texto("contexto-socio-historico-de-formacao-do-bem-cultural") }}
    as contexto_socio_historico_de_formacao_do_bem_cultural,
    {{
        tainacan_texto(
            "narrativas-historicas-mais-antigas-encontradas-acerca-da-existencia-do-bem"
        )
    }} as narrativas_historicas_mais_antigas_encontradas_acerca_da_existe,
    {{ tainacan_texto("acontecimentos") }} as acontecimentos,
    {{ tainacan_texto("pessoas-e-instituicoes-reponsaveis") }}
    as pessoas_e_instituicoes_reponsaveis,
    {{ tainacan_lista("o-que-importante-para-a-manutencao-da-transmissao") }}
    as o_que_importante_para_a_manutencao_da_transmissao,
    {{
        tainacan_texto(
            "grupos-ou-associacoes-de-detentores-do-bem-cultural-instituicoes"
        )
    }} as grupos_ou_associacoes_de_detentores_do_bem_cultural_instituicoe,
    {{ tainacan_texto("grupos-ou-associacoes-de-detentores-do-bem-cultural-grupos") }}
    as grupos_ou_associacoes_de_detentores_do_bem_cultural_grupos,
    {{ tainacan_lista("midias") }} as midias,
    {{ tainacan_texto("referencias-7") }} as referencias,
    {{
        tainacan_texto(
            "10-11-como-se-da-o-surgimento-e-o-reconhecimento-de-novos-grupos-conunidades-ou-agentes-detentores"
        )
    }}
    as como_se_da_o_surgimento_e_o_reconhecimento_de_novos_grupos_conu,
    {{
        tainacan_texto(
            "11-5-o-bem-cultural-e-protegido-por-algum-instrumento-de-protecao-do-patrimonio-cultural"
        )
    }}
    as o_bem_cultural_e_protegido_por_algum_instrumento_de_protecao_do,
    {{
        tainacan_lista(
            "11-7-o-bem-cultural-ja-foi-objeto-de-acoes-de-difusao-conduzidas-e-ou-financiadas-por-instituicoes-do-poder-publico"
        )
    }}
    as o_bem_cultural_ja_foi_objeto_de_acoes_de_difusao_conduzidas_e_o,
    {{
        tainacan_texto(
            "12-em-que-medida-o-qualidade-do-acesso-da-comunidade-aos-servicos-basicos-afetam-a-producao-e-reproducao-do-bem-cultural"
        )
    }}
    as em_que_medida_o_qualidade_do_acesso_da_comunidade_aos_servicos,
    {{ tainacan_lista("6-7-produtos-derivados") }} as produtos_derivados,
    {{
        tainacan_texto(
            "10-2-ha-risco-de-desaparecimento-de-mestres-ou-pessoas-de-referencia-para-a-producao-do-bem-cultural-3"
        )
    }}
    as ha_risco_de_desaparecimento_de_mestres_ou_pessoas_de_referencia,
    {{
        tainacan_texto(
            "se-sim-qual-o-risco-de-desaparecimento-esgotamento-do-recuso-natural"
        )
    }} as se_sim_qual_o_risco_de_desaparecimento_esgotamento_do_recuso_na,
    {{
        tainacan_texto(
            "10-10-existe-uma-estimativa-de-quantas-pessoas-praticam-ou-sao-detentoras-de-conhecimentos-sobre-o-bem-cultural-2"
        )
    }}
    as existe_uma_estimativa_de_quantas_pessoas_praticam_ou_sao_detent,
    {{ tainacan_texto("em-caso-positivo") }} as em_caso_positivo,
    {{ tainacan_texto("em-caso-positivo-cite-quais-grupos") }}
    as em_caso_positivo_cite_quais_grupos,
    {{
        tainacan_texto(
            "4-1-fontes-orais-e-documentais-sobre-a-historia-do-bem-cultural-pessoas"
        )
    }} as fontes_orais_e_documentais_sobre_a_historia_do_bem_cultural_pes,
    {{
        tainacan_texto(
            "4-1-fontes-orais-e-documentais-sobre-a-historia-do-bem-cultural-instituicoes"
        )
    }} as fontes_orais_e_documentais_sobre_a_historia_do_bem_cultural_ins,
    {{ tainacan_lista("projetos-relacionados-3") }} as projetos_relacionados,
    {{
        tainacan_texto(
            "4-1-fontes-orais-e-documentais-sobre-a-historia-do-bem-cultural-audiovisuais"
        )
    }} as fontes_orais_e_documentais_sobre_a_historia_do_bem_cultural_aud,
    {{
        tainacan_texto(
            "4-1-fontes-orais-e-documentais-sobre-a-historia-do-bem-cultural-bibliografia"
        )
    }} as fontes_orais_e_documentais_sobre_a_historia_do_bem_cultural_bib,
    {{ tainacan_texto("em-caso-positivo-disserte-a-respeito") }}
    as em_caso_positivo_disserte_a_respeito,
    {{ tainacan_texto("em-caso-positivo-disserte-a-respeito-2") }}
    as em_caso_positivo_disserte_a_respeito_2,
    {{
        tainacan_lista(
            "1-4-grupos-ou-associacoes-de-detentores-do-bem-cultural-detentores"
        )
    }} as grupos_ou_associacoes_de_detentores_do_bem_cultural_detentores,
    {{ tainacan_lista("em-caso-positivo-2") }} as em_caso_positivo_2,
    {{ tainacan_texto("em-caso-positivo-3") }} as em_caso_positivo_3,
    {{
        tainacan_texto(
            "12-1-em-que-medida-a-producao-e-reproducao-do-bem-cultural-esta-relacionada-com-o-ambiente-escolar-2"
        )
    }}
    as em_que_medida_a_producao_e_reproducao_do_bem_cultural_esta_rela,
    {{ tainacan_texto("perfil-de-idade-dos-detentores") }}
    as perfil_de_idade_dos_detentores,
    {{ tainacan_lista("categoria-de-bem-cultural") }} as categoria_de_bem_cultural,
    {{ tainacan_lista("1-4-localizacao-2") }} as localizacao,
    {{ tainacan_lista("5-etapas") }} as etapas,
    {{ tainacan_lista("6-2-alimentacao") }} as alimentacao,
    {{ tainacan_texto("6-3-roupas-e-aderecos") }} as roupas_e_aderecos,
    {{ tainacan_lista("6-4-dancas-e-performances") }} as dancas_e_performances,
    {{ tainacan_lista("6-5-musicas") }} as musicas,
    {{ tainacan_texto("6-6-objetos") }} as objetos,
    {{ tainacan_lista("6-1-recursos-e-insumos-necessarios") }}
    as recursos_e_insumos_necessarios,
    {{ tainacan_texto("8-1-mercado-cultural") }} as mercado_cultural,
    {{ tainacan_lista("9-publico-do-bem-cultural") }} as publico_do_bem_cultural,
    {{ tainacan_lista("10-contexto-de-transmissao") }} as contexto_de_transmissao,
    {{ tainacan_lista("relacionamento") }} as relacionamento,
    {{ tainacan_lista("documentos-relacionados") }} as documentos_relacionados,
    {{ tainacan_texto("4-7-midias-sobre-a-historia-do-bem") }}
    as midias_sobre_a_historia_do_bem,
    {{ tainacan_texto("descreva-a-ameaca-externa") }} as descreva_a_ameaca_externa,
    {{ tainacan_lista("dados-georreferenciados-2") }} as dados_georreferenciados,
    {{ tainacan_texto("autor-fabricante") }} as autor_fabricante,
    {{ tainacan_texto("materiais-usados-no-objeto") }} as materiais_usados_no_objeto,
    {{ tainacan_texto("medidas-do-objeto-cm") }} as medidas_do_objeto_cm,
    {{ tainacan_lista("datas-e-periodos-associados-ao-bem-cultural") }}
    as datas_e_periodos_associados_ao_bem_cultural,
    {{ tainacan_lista("territorios-associados-ao-bem") }}
    as territorios_associados_ao_bem,
    {{ tainacan_lista("uso-da-edificacao") }} as uso_da_edificacao,
    {{ tainacan_texto("estado-de-conservacao") }} as estado_de_conservacao,
    {{ tainacan_texto("presenca-de-marcas-ou-inscricoes") }}
    as presenca_de_marcas_ou_inscricoes,
    {{ tainacan_texto("data-de-criacao") }} as data_de_criacao,
    {{ tainacan_texto("estado-de-conservacao-2") }} as estado_de_conservacao_2,
    {{ tainacan_texto("data-estimada-de-construcao") }} as data_estimada_de_construcao,
    {{ tainacan_texto("construtor-autor-ou-arquiteto") }}
    as construtor_autor_ou_arquiteto,
    {{ tainacan_texto("ocupacao") }} as ocupacao,
    {{ tainacan_texto("tecnicas-ou-modos-de-fazer") }} as tecnicas_ou_modos_de_fazer,
    {{ tainacan_texto("outras-informacoes") }} as outras_informacoes,
    {{ tainacan_lista("composto-2") }} as composto,
    {{ tainacan_texto("vitalidade-do-bem") }} as vitalidade_do_bem,
    {{ tainacan_texto("projeto-relacionado-3") }} as projeto_relacionado,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

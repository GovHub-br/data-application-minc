-- Silver iphan — indl_diagnostico_sociolinguistico.
-- Origem: bronze_indl_diagnostico_sociolinguistico, cópia fiel de
-- seeds.iphan_indl_diagnostico_sociolinguistico, que a tainacan_dag grava a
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
        from {{ ref("bronze_indl_diagnostico_sociolinguistico") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("title-7") }} as title,
    {{ tainacan_lista("aqual-lingua-e-mais-comumente-aprendida-como-primeira-lingua") }}
    as aqual_lingua_e_mais_comumente_aprendida_como_primeira_lingua,
    {{ tainacan_lista("qual-lingua-e-mais-comumente-aprendida-como-segunda-lingua") }}
    as qual_lingua_e_mais_comumente_aprendida_como_segunda_lingua,
    {{ tainacan_lista("cpara-as-linguas-adquiridas-como-segunda-lingua-indique") }}
    as cpara_as_linguas_adquiridas_como_segunda_lingua_indique,
    {{ tainacan_texto("4-1-1-identificar-a-existencia-de-grafias") }}
    as identificar_a_existencia_de_grafias,
    {{
        tainacan_lista(
            "a-qual-lingua-e-mais-frequentemente-usada-nas-situacoes-cotidianas-na-comunidade"
        )
    }}
    as a_qual_lingua_e_mais_frequentemente_usada_nas_situacoes_cotidia,
    {{ tainacan_texto("texto-longo") }} as texto_longo,
    {{ tainacan_lista("5-3-dinamica-dos-usos-da-lingua-de-referencia") }}
    as dinamica_dos_usos_da_lingua_de_referencia,
    {{ tainacan_texto("grau-de-transmissao-da-lingua") }}
    as grau_de_transmissao_da_lingua,
    {{ tainacan_lista("anexar-fazzer-upload-arquivos-no-acervo") }}
    as anexar_fazzer_upload_arquivos_no_acervo,
    {{ tainacan_texto("observacoes-11") }} as observacoes,
    {{ tainacan_texto("6-2-atitude-em-relacao-as-demais-linguas-2") }}
    as atitude_em_relacao_as_demais_linguas,
    {{ tainacan_texto("taxonomia-2") }} as taxonomia,
    {{ tainacan_lista("projeto-7") }} as projeto,
    {{
        tainacan_texto(
            "d-ha-diferencas-notaveis-entre-a-aquisicao-da-lingua-de-referencia-em-diferentes-localidades-investigadas-2"
        )
    }}
    as d_ha_diferencas_notaveis_entre_a_aquisicao_da_lingua_de_referen,
    {{
        tainacan_texto(
            "anexar-fazer-upload-entrevistas-reunioes-com-falantes-de-referencia"
        )
    }} as anexar_fazer_upload_entrevistas_reunioes_com_falantes_de_refere,
    {{ tainacan_texto("7-2-panorama-das-linguas-em-contato") }}
    as panorama_das_linguas_em_contato,
    {{ tainacan_texto("observacoes-5") }} as observacoes_5,
    {{ tainacan_texto("justificativa-e-detalhamentos") }}
    as justificativa_e_detalhamentos,
    {{
        tainacan_texto(
            "5-4-usos-linguisticos-especiais-da-lingua-de-referencia-identificacao-dos-usos-especiais"
        )
    }}
    as usos_linguisticos_especiais_da_lingua_de_referencia_identificac,
    {{ tainacan_texto("texto-longo-6") }} as texto_longo_6,
    {{ tainacan_texto("1-1-numero-de-falantes-na-comunidade-de-referencia") }}
    as numero_de_falantes_na_comunidade_de_referencia,
    {{ tainacan_texto("1-2-numero-de-falantes-na-comunidade-linguistica") }}
    as numero_de_falantes_na_comunidade_linguistica,
    {{ tainacan_texto("1-3-numero-de-falantes-parciais-na-comunidade-de-referencia") }}
    as numero_de_falantes_parciais_na_comunidade_de_referencia,
    {{ tainacan_texto("1-4-numero-de-falantes-parciais-na-comunidade-linguistica") }}
    as numero_de_falantes_parciais_na_comunidade_linguistica,
    {{ tainacan_texto("1-5-numeros-de-nao-falantes-na-comunidade-de-referencia") }}
    as numeros_de_nao_falantes_na_comunidade_de_referencia,
    {{ tainacan_texto("1-6-numeros-de-nao-falantes-na-comunidade-linguistica") }}
    as numeros_de_nao_falantes_na_comunidade_linguistica,
    {{ tainacan_texto("2-1-na-lingua-de-referencia-na-comunidade-de-referencia") }}
    as na_lingua_de_referencia_na_comunidade_de_referencia,
    {{ tainacan_texto("2-2-na-lingua-de-referencia-na-comunidade-linguistica") }}
    as na_lingua_de_referencia_na_comunidade_linguistica,
    {{ tainacan_texto("2-3-em-portugues-na-comunidade-de-referencia") }}
    as em_portugues_na_comunidade_de_referencia,
    {{ tainacan_texto("2-4-em-portugues-na-comunidade-linguistica") }}
    as em_portugues_na_comunidade_linguistica,
    {{
        tainacan_texto(
            "2-5-nas-demais-linguas-faladas-no-territorio-na-comunidade-de-referencia"
        )
    }} as nas_demais_linguas_faladas_no_territorio_na_comunidade_de_refer,
    {{
        tainacan_texto(
            "2-6-nas-demais-linguas-faladas-no-territorio-na-comunidade-linguistica"
        )
    }} as nas_demais_linguas_faladas_no_territorio_na_comunidade_linguist,
    {{ tainacan_texto("2-7-observacoes") }} as observacoes_2,
    {{ tainacan_texto("3-1-quantos-tambem-falam-portugues-na-comunidade-de-referencia") }}
    as quantos_tambem_falam_portugues_na_comunidade_de_referencia,
    {{ tainacan_texto("quantos-tambem-falam-portugues-na-comunidade-linguistica") }}
    as quantos_tambem_falam_portugues_na_comunidade_linguistica,
    {{
        tainacan_texto(
            "3-3-quanto-tambem-falam-uma-outra-lingua-na-comunidade-de-referencia"
        )
    }} as quanto_tambem_falam_uma_outra_lingua_na_comunidade_de_referenci,
    {{
        tainacan_texto(
            "3-4-quanto-tambem-falam-uma-outra-lingua-na-comunidade-de-referencia"
        )
    }} as quanto_tambem_falam_uma_outra_lingua_na_comunidade_de_refere_2,
    {{ tainacan_texto("observacoes-15") }} as observacoes_15,
    {{
        tainacan_texto(
            "4-1-quantos-individuos-na-comunidade-que-falam-tres-ou-mais-linguas"
        )
    }} as quantos_individuos_na_comunidade_que_falam_tres_ou_mais_linguas,
    {{
        tainacan_texto(
            "4-2-quantos-individuos-na-comunidade-linguistica-que-falam-tres-ou-mais-linguas"
        )
    }}
    as quantos_individuos_na_comunidade_linguistica_que_falam_tres_ou,
    {{
        tainacan_texto(
            "4-3-quais-sao-as-linguas-mais-comuns-faladas-por-individuos-que-dominam-mais-de-duas"
        )
    }}
    as quais_sao_as_linguas_mais_comuns_faladas_por_individuos_que_dom,
    {{ tainacan_texto("4-4-observacoes") }} as observacoes_3,
    {{ tainacan_lista("6-1-faixa-etaria") }} as faixa_etaria,
    {{ tainacan_texto("numero-absoluto-de-falantes-fluentes") }}
    as numero_absoluto_de_falantes_fluentes,
    {{ tainacan_texto("numero-percentual-de-falantes-fluentes") }}
    as numero_percentual_de_falantes_fluentes,
    {{ tainacan_texto("numero-absoluto-de-falantes-com-proficiencia-parcial") }}
    as numero_absoluto_de_falantes_com_proficiencia_parcial,
    {{ tainacan_texto("numero-percentual-de-falantes-com-proficiencia-parcial") }}
    as numero_percentual_de_falantes_com_proficiencia_parcial,
    {{ tainacan_texto("numero-absoluto-de-nao-falantes") }}
    as numero_absoluto_de_nao_falantes,
    {{ tainacan_texto("numero-percentual-de-nao-falantes") }}
    as numero_percentual_de_nao_falantes,
    {{ tainacan_texto("numero-absoluto-de-falantes-fluentes-2") }}
    as numero_absoluto_de_falantes_fluentes_2,
    {{ tainacan_texto("numero-percentual-de-falantes-fluentes-2") }}
    as numero_percentual_de_falantes_fluentes_2,
    {{ tainacan_texto("numero-absoluto-de-falantes-com-proficiencia-parcial-2") }}
    as numero_absoluto_de_falantes_com_proficiencia_parcial_2,
    {{ tainacan_texto("numero-percentual-de-falantes-com-proficiencia-parcial-2") }}
    as numero_percentual_de_falantes_com_proficiencia_parcial_2,
    {{ tainacan_texto("numero-absoluto-de-nao-falantes-2") }}
    as numero_absoluto_de_nao_falantes_2,
    {{ tainacan_texto("numero-percentual-de-nao-falantes-2") }}
    as numero_percentual_de_nao_falantes_2,
    {{ tainacan_texto("numero-absoluto-de-falantes-fluentes-3") }}
    as numero_absoluto_de_falantes_fluentes_3,
    {{ tainacan_texto("numero-percentual-de-falantes-fluentes-3") }}
    as numero_percentual_de_falantes_fluentes_3,
    {{ tainacan_texto("numero-absoluto-de-falantes-com-proficiencia-parcial-3") }}
    as numero_absoluto_de_falantes_com_proficiencia_parcial_3,
    {{ tainacan_texto("numero-percentual-de-falantes-com-proficiencia-parcial-3") }}
    as numero_percentual_de_falantes_com_proficiencia_parcial_3,
    {{ tainacan_texto("numero-absoluto-de-nao-falantes-3") }}
    as numero_absoluto_de_nao_falantes_3,
    {{ tainacan_texto("numero-percentual-de-nao-falantes-3") }}
    as numero_percentual_de_nao_falantes_3,
    {{ tainacan_texto("numero-absoluto-de-falantes-fluentes-4") }}
    as numero_absoluto_de_falantes_fluentes_4,
    {{ tainacan_texto("numero-percentual-de-falantes-fluentes-4") }}
    as numero_percentual_de_falantes_fluentes_4,
    {{ tainacan_texto("numero-absoluto-de-falantes-com-proficiencia-parcial-4") }}
    as numero_absoluto_de_falantes_com_proficiencia_parcial_4,
    {{ tainacan_texto("numero-percentual-de-falantes-com-proficiencia-parcial-4") }}
    as numero_percentual_de_falantes_com_proficiencia_parcial_4,
    {{ tainacan_texto("numero-absoluto-de-nao-falantes-4") }}
    as numero_absoluto_de_nao_falantes_4,
    {{ tainacan_texto("numero-percentual-de-nao-falantes-4") }}
    as numero_percentual_de_nao_falantes_4,
    {{ tainacan_texto("numero-absoluto-de-falantes-fluentes-5") }}
    as numero_absoluto_de_falantes_fluentes_5,
    {{ tainacan_texto("numero-percentual-de-falantes-fluentes-5") }}
    as numero_percentual_de_falantes_fluentes_5,
    {{ tainacan_texto("numero-absoluto-de-falantes-com-proficiencia-parcial-5") }}
    as numero_absoluto_de_falantes_com_proficiencia_parcial_5,
    {{ tainacan_texto("numero-percentual-de-falantes-com-proficiencia-parcial-5") }}
    as numero_percentual_de_falantes_com_proficiencia_parcial_5,
    {{ tainacan_texto("numero-absoluto-de-nao-falantes-5") }}
    as numero_absoluto_de_nao_falantes_5,
    {{ tainacan_texto("numero-percentual-de-nao-falantes-5") }}
    as numero_percentual_de_nao_falantes_5,
    {{ tainacan_lista("caracterizar-as-grafias-existentes") }}
    as caracterizar_as_grafias_existentes,
    {{ tainacan_texto("contrastar-as-grafias-existentes") }}
    as contrastar_as_grafias_existentes,
    {{
        tainacan_texto(
            "8-4-as-pessoas-da-comunidade-costumam-escrever-na-sua-propria-lingua"
        )
    }} as as_pessoas_da_comunidade_costumam_escrever_na_sua_propria_lingu,
    {{ tainacan_texto("quais-tipos-de-texto") }} as quais_tipos_de_texto,
    {{
        tainacan_texto(
            "8-6-ha-quanto-tempo-existe-o-uso-da-escrita-na-lingua-de-referencia-pela-comunidade"
        )
    }}
    as ha_quanto_tempo_existe_o_uso_da_escrita_na_lingua_de_referencia,
    {{
        tainacan_texto(
            "8-7-pode-se-dizer-que-existe-uma-tradicao-de-textos-escritos-em-diferentes-generos-discursivos-na-comunidade"
        )
    }}
    as pode_se_dizer_que_existe_uma_tradicao_de_textos_escritos_em_dif,
    {{ tainacan_texto("8-8-comente-a-questao-anterior-se-sua-resposta-for-sim") }}
    as comente_a_questao_anterior_se_sua_resposta_for_sim,
    {{ tainacan_texto("8-9-as-pessoas-da-comunidade-costumam-escrever-em-portugues") }}
    as as_pessoas_da_comunidade_costumam_escrever_em_portugues,
    {{ tainacan_texto("8-10-quais-tipos-de-textos") }} as quais_tipos_de_textos,
    {{
        tainacan_texto(
            "8-11-comente-sobre-as-principais-diferencas-entre-a-pratica-de-escrita-e-leitura-na-lingua-portuguesa-e-na-lingua-de-referencia-da-comunidade"
        )
    }}
    as comente_sobre_as_principais_diferencas_entre_a_pratica_de_escri,
    {{
        tainacan_texto(
            "9-1-quais-sao-os-principais-tipos-de-textos-escritos-que-costumam-estar-expostos-na-paisagem-linguistica-das-localidades-de-ocorrencia-da-lingua-de-referencia"
        )
    }}
    as quais_sao_os_principais_tipos_de_textos_escritos_que_costumam_e,
    {{ tainacan_texto("9-2-caso-tenha-marcado-a-opcao-outros-explique") }}
    as caso_tenha_marcado_a_opcao_outros_explique,
    {{ tainacan_texto("9-3-documentos-sobre-a-paisagem-linguistica") }}
    as documentos_sobre_a_paisagem_linguistica,
    {{ tainacan_texto("10-1-numero-de-falantes-com-proficiencia-plena-em-leitura") }}
    as numero_de_falantes_com_proficiencia_plena_em_leitura,
    {{ tainacan_texto("10-2-estimativa-de-proficiencia-plena-em-leitura") }}
    as estimativa_de_proficiencia_plena_em_leitura,
    {{ tainacan_texto("10-3-numero-de-falantes-com-proficiencia-plena-em-escrita") }}
    as numero_de_falantes_com_proficiencia_plena_em_escrita,
    {{ tainacan_texto("10-4-estimativa-de-proficiencia-plena-em-escrita") }}
    as estimativa_de_proficiencia_plena_em_escrita,
    {{ tainacan_texto("10-5-numero-de-falantes-com-proficiencia-parcial-em-leitura") }}
    as numero_de_falantes_com_proficiencia_parcial_em_leitura,
    {{ tainacan_texto("10-6-estimativa-de-proficiencia-parcial-em-leitura") }}
    as estimativa_de_proficiencia_parcial_em_leitura,
    {{ tainacan_texto("10-7-numero-de-falantes-com-proficiencia-parcial-em-escrita") }}
    as numero_de_falantes_com_proficiencia_parcial_em_escrita,
    {{ tainacan_texto("10-8-estimativa-sem-proficiencia-em-leitura") }}
    as estimativa_sem_proficiencia_em_leitura,
    {{ tainacan_texto("10-9-numero-de-falantes-sem-proficiencia-em-leitura") }}
    as numero_de_falantes_sem_proficiencia_em_leitura,
    {{ tainacan_texto("10-10-estimativa-sem-proficiencia-em-leitura") }}
    as estimativa_sem_proficiencia_em_leitura_2,
    {{ tainacan_texto("10-11-numero-de-falantes-sem-proficiencia-em-escrita") }}
    as numero_de_falantes_sem_proficiencia_em_escrita,
    {{ tainacan_texto("10-12-estimativa-sem-proficiencia-em-escrita") }}
    as estimativa_sem_proficiencia_em_escrita,
    {{ tainacan_texto("observacoes-20") }} as observacoes_20,
    {{ tainacan_texto("11-1-numero-de-falantes-com-proficiencia-plena-em-leitura") }}
    as numero_de_falantes_com_proficiencia_plena_em_leitura_2,
    {{ tainacan_texto("11-2-estimativa-de-proficiencia-plena-em-leitura") }}
    as estimativa_de_proficiencia_plena_em_leitura_2,
    {{ tainacan_texto("11-3-numero-de-falantes-com-proficiencia-plena-em-escrita") }}
    as numero_de_falantes_com_proficiencia_plena_em_escrita_2,
    {{ tainacan_texto("11-4-estimativa-de-proficiencia-plena-em-escrita") }}
    as estimativa_de_proficiencia_plena_em_escrita_2,
    {{ tainacan_texto("11-5-numero-de-falantes-com-proficiencia-parcial-em-leitura") }}
    as numero_de_falantes_com_proficiencia_parcial_em_leitura_2,
    {{ tainacan_texto("11-6-estimativa-de-proficiencia-parcial-em-leitura") }}
    as estimativa_de_proficiencia_parcial_em_leitura_2,
    {{ tainacan_texto("numero-de-falantes-com-proficiencia-parcial-em-escrita") }}
    as numero_de_falantes_com_proficiencia_parcial_em_escrita_2,
    {{ tainacan_texto("11-8-estimativa-de-proficiencia-parcial-em-escrita") }}
    as estimativa_de_proficiencia_parcial_em_escrita,
    {{ tainacan_texto("11-9-numero-de-falantes-sem-proficiencia-em-leitura") }}
    as numero_de_falantes_sem_proficiencia_em_leitura_2,
    {{ tainacan_texto("11-10-estimativa-sem-proficiencia-em-leitura") }}
    as estimativa_sem_proficiencia_em_leitura_3,
    {{ tainacan_texto("11-12-estimativa-sem-proficiencia-em-escrita") }}
    as estimativa_sem_proficiencia_em_escrita_2,
    {{ tainacan_texto("11-11-numero-de-falantes-sem-proficiencia-em-escrita") }}
    as numero_de_falantes_sem_proficiencia_em_escrita_2,
    {{ tainacan_texto("5-1-1-ordem-de-frequencia-de-uso") }}
    as ordem_de_frequencia_de_uso,
    {{ tainacan_lista("14-1-uso-linguistico-especial") }} as uso_linguistico_especial,
    {{ tainacan_lista("descricao-das-caracteristicas-formais-e-dos-conteudos") }}
    as descricao_das_caracteristicas_formais_e_dos_conteudos,
    {{ tainacan_lista("14-3-situacoes-sociais-de-ocorrencia") }}
    as situacoes_sociais_de_ocorrencia,
    {{ tainacan_texto("14-4-documentacao-associada-ao-uso-linguistico-especial") }}
    as documentacao_associada_ao_uso_linguistico_especial,
    {{
        tainacan_texto(
            "15-1-proporcao-de-individuos-que-conhecem-o-uso-linguistico-especial"
        )
    }} as proporcao_de_individuos_que_conhecem_o_uso_linguistico_especial,
    {{ tainacan_texto("15-2-frequencia-atual-do-uso-linguistico-especial") }}
    as frequencia_atual_do_uso_linguistico_especial,
    {{ tainacan_texto("15-3-situacao-da-transmissao-do-uso-linguistico-especial") }}
    as situacao_da_transmissao_do_uso_linguistico_especial,
    {{ tainacan_texto("15-4-observacoes-sobre-os-usos-linguisticos-especiais") }}
    as observacoes_sobre_os_usos_linguisticos_especiais,
    {{
        tainacan_texto(
            "17-1-nesse-momento-qual-ou-quais-linguas-a-pesquisa-identifica-como-dominante-para-a-vida-cotidiana-e-valores-culturais-na-comunidade-incluindo-os-fatores-consideradas-nesse-diagnostico-aquisicao"
        )
    }}
    as nesse_momento_qual_ou_quais_linguas_a_pesquisa_identifica_como,
    {{ tainacan_texto("observacoes-13") }} as observacoes_13,
    {{
        tainacan_lista(
            "anexar-midias-fazer-upload-de-midias-relacionadas-ao-uso-da-lingua"
        )
    }} as anexar_midias_fazer_upload_de_midias_relacionadas_ao_uso_da_lin,
    {{ tainacan_lista("lingua-do-inventario-4") }} as lingua_do_inventario,
    {{ tainacan_texto("identificacao-da-pesquisa-3") }} as identificacao_da_pesquisa,
    {{ tainacan_texto("caracterizacao-territorial-3") }} as caracterizacao_territorial,
    {{ tainacan_texto("comunidade-linguistica-3") }} as comunidade_linguistica,
    {{ tainacan_texto("identificacao-e-caracterizacao-da-lingua-referencia-4") }}
    as identificacao_e_caracterizacao_da_lingua_referencia,
    {{ tainacan_texto("avaliacao-da-vitalidade-linguistica-revitalizacao-4") }}
    as avaliacao_da_vitalidade_linguistica_revitalizacao,
    {{ tainacan_texto("observacoes-23") }} as observacoes_23,
    {{ tainacan_texto("observacoes-24") }} as observacoes_24,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

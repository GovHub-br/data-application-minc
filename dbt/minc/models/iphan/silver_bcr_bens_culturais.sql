-- Silver iphan — bcr_bens_culturais.
-- Origem: bronze_bcr_bens_culturais, cópia fiel de seeds.iphan_bcr_bens_culturais, que
-- a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (70 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_bcr_bens_culturais") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-25") }} as titulo,
    {{ tainacan_texto("descricao-25") }} as descricao,
    {{ tainacan_texto("territorio-2") }} as territorio,
    {{ tainacan_texto("livro-de-registro") }} as livro_de_registro,
    {{ tainacan_lista("proponente-do-registro") }} as proponente_do_registro,
    {{ tainacan_texto("recomendacoes-e-diretrizes-para-salvaguarda-do-dossie") }}
    as recomendacoes_e_diretrizes_para_salvaguarda_do_dossie,
    {{ tainacan_data("data-de-registro") }} as data_de_registro,
    {{ tainacan_lista("vinculo-com-inventario-nacional-de-referencias-culturais") }}
    as vinculo_com_inventario_nacional_de_referencias_culturais,
    {{ tainacan_texto("comunidade-detentora") }} as comunidade_detentora,
    {{ tainacan_lista("solicitacao-de-registro-do-bem") }}
    as solicitacao_de_registro_do_bem,
    {{ tainacan_lista("anuencia-da-comunidade") }} as anuencia_da_comunidade,
    {{ tainacan_lista("nota-tecnica-de-pertinencia") }} as nota_tecnica_de_pertinencia,
    {{ tainacan_lista("ata-decisao-da-camara-tecnica-do-patrimonio-imaterial") }}
    as ata_decisao_da_camara_tecnica_do_patrimonio_imaterial,
    {{ tainacan_lista("dossie-do-registro") }} as dossie_do_registro,
    {{ tainacan_lista("parecer-tecnico-do-iphan") }} as parecer_tecnico_do_iphan,
    {{ tainacan_lista("aviso-de-tramitacao-no-dou") }} as aviso_de_tramitacao_no_dou,
    {{
        tainacan_lista(
            "parecer-do-relator-do-conselho-consultivo-do-patrimonio-cultural"
        )
    }} as parecer_do_relator_do_conselho_consultivo_do_patrimonio_cultura,
    {{ tainacan_lista("ata-do-conselho-consultivo-do-patrimonio-cultural") }}
    as ata_do_conselho_consultivo_do_patrimonio_cultural,
    {{ tainacan_lista("titulo-do-bem") }} as titulo_do_bem,
    {{ tainacan_texto("certidao-do-registro-do-bem") }} as certidao_do_registro_do_bem,
    {{ tainacan_lista("plano-de-salvaguarda-2") }} as plano_de_salvaguarda,
    {{ tainacan_texto("patrimonio-cultural-imaterial-da-humanidade") }}
    as patrimonio_cultural_imaterial_da_humanidade,
    {{ tainacan_lista("tag-tematica") }} as tag_tematica,
    {{ tainacan_texto("outros-documentos-e-publicacoes-relacionadas") }}
    as outros_documentos_e_publicacoes_relacionadas,
    {{ tainacan_texto("outras-imagens-sons-ou-videos-relacionados") }}
    as outras_imagens_sons_ou_videos_relacionados,
    {{ tainacan_lista("objetivos-de-desenvolvimento-sutentavel") }}
    as objetivos_de_desenvolvimento_sutentavel,
    {{ tainacan_lista("instituicoes-parceiras-2") }} as instituicoes_parceiras,
    {{ tainacan_texto("video-de-registro") }} as video_de_registro,
    {{ tainacan_texto("acoes-de-salvaguarda-realizadas-2") }}
    as acoes_de_salvaguarda_realizadas_2,
    {{ tainacan_lista("nota-tecnica") }} as nota_tecnica,
    {{ tainacan_texto("parecer-tecnico-de-revalidacao") }}
    as parecer_tecnico_de_revalidacao,
    {{
        tainacan_texto(
            "publicacao-do-extrato-de-parecer-de-reavaliacao-no-diario-oficial"
        )
    }} as publicacao_do_extrato_de_parecer_de_reavaliacao_no_diario_ofici,
    {{ tainacan_lista("ata-da-reuniao-da-camara-tecnica-de-patrimonio-imaterial") }}
    as ata_da_reuniao_da_camara_tecnica_de_patrimonio_imaterial,
    {{ tainacan_lista("relatorio-do-conselho-consultivo") }}
    as relatorio_do_conselho_consultivo,
    {{ tainacan_lista("ata-da-reuniao-do-conselho-consultivo") }}
    as ata_da_reuniao_do_conselho_consultivo,
    {{ tainacan_texto("novo-titulo-do-bem") }} as novo_titulo_do_bem,
    {{ tainacan_data("data-de-revalidacao-do-registro") }}
    as data_de_revalidacao_do_registro,
    {{ tainacan_texto("link-para-o-processo-sei") }} as link_para_o_processo_sei,
    {{ tainacan_texto("link-para-o-processo-sei-registro-2") }}
    as link_para_o_processo_sei_registro,
    {{ tainacan_texto("descricao-completa") }} as descricao_completa,
    {{ tainacan_texto("abrangencia-do-registro-2") }} as abrangencia_do_registro,
    {{ tainacan_texto("periodo-de-ocorrencia-2") }} as periodo_de_ocorrencia,
    {{ tainacan_lista("estados-brasileiros") }} as estados_brasileiros,
    {{ tainacan_lista("municipios-brasileiros") }} as municipios_brasileiros,
    {{ tainacan_texto("termo-de-averbacao") }} as termo_de_averbacao,
    {{ tainacan_texto("publicacoes") }} as publicacoes,
    {{ tainacan_texto("bibliografias") }} as bibliografias,
    {{ tainacan_texto("acoes-de-salvaguarda-realizadas") }}
    as acoes_de_salvaguarda_realizadas,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

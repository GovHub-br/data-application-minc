-- Intermediate — as salas de exibição da Ancine com o código IBGE do município.
--
-- Cruza duas fontes e não decide nada (ADR 0010, regras 2 e 6; ADR 0015,
-- decisão 3):
-- • ancine: silver_salas_exibicao, uma linha por sala na versão mais recente do
-- arquivo, com o município do complexo só pelo nome (em maiúsculas) e a UF;
-- • ibge: silver_areas_territoriais_mun, um município por linha, pelo código de
-- 7 dígitos. As duas áreas operacionais das lagoas do RS (4300001 e 4300002)
-- não são município e ficam fora do casamento.
--
-- O casamento é pela UF em maiúsculas e pela chave do nome (macro
-- chave_municipio: sem o sufixo entre parênteses, sem acento e caixa, só
-- letras), e só com chave não vazia. É a regra dos notebooks eixo5/01 e
-- eixo5/02 do analytics_minc. Na publicação de 2025 do IBGE a chave é única por
-- UF (teste em schema_territorial.yml), então o join não multiplica a sala.
-- A grafia da Ancine que não casa assim vai na correção abaixo, de chave para
-- chave; conferida em 10/12/2026 contra a publicação de 2025.
--
-- Não decide quem conta: sala fechada, NÃO ENCONTRADA e itinerante entram.
-- Qual situação conta como "em funcionamento" é regra, e fica na Gold.
--
-- É ponte: só a chave da sala, o município como veio e o do IBGE. A Gold junta
-- com silver_salas_exibicao por linha para o resto das colunas.
--
-- Em 10/12/2026: 6.440 salas, 6.415 casadas e 25 sem_par, todas NÃO ENCONTRADA
-- e sem município na origem.
-- GRÃO: uma linha por sala de silver_salas_exibicao (linha).
with
    sala as (
        select
            linha,
            registro_sala,
            registro_complexo,
            uf_complexo,
            municipio_complexo,
            upper(uf_complexo) as uf_chave,
            {{ chave_municipio("municipio_complexo") }} as nome_chave
        from {{ ref("silver_salas_exibicao") }}
    ),

    municipio as (
        select
            cd_mun,
            nm_mun,
            upper(nm_uf_sigla) as uf_chave,
            {{ chave_municipio("nm_mun") }} as nome_chave
        from {{ ref("silver_areas_territoriais_mun") }}
        where cd_mun not in (4300001, 4300002)
    ),

    -- Chave da Ancine -> chave do IBGE, uma linha por grafia que não casa.
    correcao as (
        select *
        from
            (
                values
                    -- Campos dos Goytacazes: a Ancine escreve com I, o IBGE com Y.
                    ('RJ', 'camposdosgoitacazes', 'camposdosgoytacazes')
            ) as grafia(uf_chave, nome_chave, nome_chave_ibge)  -- noqa: LT01
    ),

    chaveada as (
        select
            sala.*,
            coalesce(correcao.nome_chave_ibge, sala.nome_chave) as nome_chave_ibge,
            correcao.nome_chave_ibge is not null as corrigida
        from sala
        left join
            correcao
            on sala.uf_chave = correcao.uf_chave
            and sala.nome_chave = correcao.nome_chave
    )

select
    chaveada.linha,
    chaveada.registro_sala,
    chaveada.registro_complexo,
    chaveada.uf_complexo,
    chaveada.municipio_complexo,
    municipio.cd_mun as cod_ibge,
    municipio.nm_mun as nm_mun_ibge,
    case
        when municipio.cd_mun is null
        then 'sem_par'
        when chaveada.corrigida
        then 'correcao'
        else 'nome'
    end as casamento
from chaveada
left join
    municipio
    on chaveada.nome_chave_ibge <> ''
    and chaveada.uf_chave = municipio.uf_chave
    and chaveada.nome_chave_ibge = municipio.nome_chave

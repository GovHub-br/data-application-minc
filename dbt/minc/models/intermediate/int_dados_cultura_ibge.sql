-- Intermediate — as bibliotecas do SNBP com o código IBGE do município.
--
-- Cruza duas fontes e não decide nada (ADR 0010, regras 2 e 6; ADR 0015,
-- decisão 3):
-- • dados_cultura: silver_snbp_bibliotecas, uma linha por biblioteca e versão do
-- arquivo, com o município só pelo nome (em maiúsculas) e a sigla da UF;
-- • ibge: silver_areas_territoriais_mun, um município por linha, pelo código de
-- 7 dígitos, pela macro municipios_ibge (sem as duas áreas operacionais das
-- lagoas do RS, 4300001 e 4300002, que não são município).
--
-- O casamento é pela UF em maiúsculas e pela chave do nome (macro
-- chave_municipio: sem o sufixo entre parênteses, sem acento e caixa, só
-- letras), e só com chave não vazia: a regra única do projeto (#296), a mesma
-- de int_ancine_ibge e int_ibge_ibram. A chave é única por UF (teste singular
-- ibge_territorial_chave_municipio_unica_por_uf), então o join não multiplica
-- a biblioteca. As grafias do SNBP que não casam assim vão no de-para abaixo,
-- de chave para chave; conferidas em 07/12/2026 contra a publicação de 2025 do
-- IBGE. Grafia nova que não casar fica com cod_municipio nulo e
-- origem_municipio 'sem_municipio', e o teste not_null do schema.yml falha: é o
-- sinal para acrescentar a linha aqui.
--
-- Qual versão do arquivo vale e a contagem por município são regra, e ficam
-- na Gold.
-- GRÃO: uma linha por biblioteca e versão de silver_snbp_bibliotecas.
with
    biblioteca as (
        select
            *,
            upper(sigla_uf) as uf_chave,
            {{ chave_municipio("nome_municipio") }} as nome_chave
        from {{ ref("silver_snbp_bibliotecas") }}
    ),

    municipio as (select * from {{ municipios_ibge() }}),

    -- Chave do SNBP -> chave do IBGE, com o nome oficial ao lado para
    -- conferência.
    de_para as (
        select *
        from
            (
                values
                    ('BA', 'lafayetecoutinho', 'lafaietecoutinho'),  -- Lafaiete Coutinho
                    ('BA', 'lagedodotabocal', 'lajedodotabocal'),  -- Lajedo do Tabocal
                    ('RN', 'ares', 'arez'),  -- Arez
                    ('RN', 'acu', 'assu'),  -- Assú
                    ('RR', 'saoluiz', 'saoluizdoanaua'),  -- São Luiz do Anauá
                    ('SP', 'valentimgentilsp', 'valentimgentil')  -- Valentim Gentil
            ) as grafia(uf_chave, nome_chave, nome_chave_ibge)  -- noqa: LT01
    ),

    chaveada as (
        select
            biblioteca.*,
            coalesce(de_para.nome_chave_ibge, biblioteca.nome_chave) as nome_chave_ibge,
            de_para.nome_chave_ibge is not null as corrigida
        from biblioteca
        left join
            de_para
            on biblioteca.uf_chave = de_para.uf_chave
            and biblioteca.nome_chave = de_para.nome_chave
    ),

    casado as (
        select
            chaveada.*,
            municipio.cd_mun,
            municipio.nm_mun,
            case
                when municipio.cd_mun is null
                then 'sem_municipio'
                when chaveada.corrigida
                then 'alias'
                else 'nome'
            end as origem_municipio
        from chaveada
        left join
            municipio
            on chaveada.nome_chave_ibge <> ''
            and chaveada.uf_chave = municipio.uf_chave
            and chaveada.nome_chave_ibge = municipio.nome_chave
    )

select
    regiao,
    uf,
    sigla_uf,
    nome_municipio,
    vinculo,
    tipo_biblioteca,
    nome_da_biblioteca,
    versao,
    dt_ingest,
    origem_municipio,
    cd_mun as cod_municipio,
    nm_mun as nome_municipio_ibge
from casado

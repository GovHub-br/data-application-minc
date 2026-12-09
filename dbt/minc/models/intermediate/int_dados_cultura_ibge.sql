-- Intermediate — as bibliotecas do SNBP com o código IBGE do município.
--
-- Cruza duas fontes e não decide nada (ADR 0010, regras 2 e 6; ADR 0015,
-- decisão 3):
-- • dados_cultura: silver_snbp_bibliotecas, uma linha por biblioteca e versão do
-- arquivo, com o município só pelo nome (em maiúsculas) e a sigla da UF;
-- • ibge: silver_areas_territoriais_mun, um município por linha, pelo código de
-- 7 dígitos. As duas áreas operacionais das lagoas do RS (4300001 e 4300002)
-- não são município e ficam fora do casamento.
--
-- O casamento é pelo nome sem acento e caixa e pela sigla da UF. Nome repetido
-- na mesma UF no IBGE não casa, para o join não multiplicar a linha (não há
-- nenhum na publicação de 2025). As grafias do SNBP que não casam assim vão no
-- de-para abaixo, direto para o código; conferidas em 07/12/2026 contra a
-- publicação de 2025 do IBGE. Grafia nova que não casar fica com cod_municipio
-- nulo e origem_municipio 'sem_municipio', e o teste not_null do schema.yml
-- falha: é o sinal para acrescentar a linha aqui.
--
-- Qual versão do arquivo vale e a contagem por município são regra, e ficam
-- na Gold.
-- GRÃO: uma linha por biblioteca e versão de silver_snbp_bibliotecas.
with
    biblioteca as (
        select *, {{ sem_acento("nome_municipio") }} as nome_municipio_chave
        from {{ ref("silver_snbp_bibliotecas") }}
    ),

    municipio as (
        select cd_mun, nm_mun, nm_uf_sigla, {{ sem_acento("nm_mun") }} as nome_chave
        from {{ ref("silver_areas_territoriais_mun") }}
        where cd_mun not in (4300001, 4300002)
    ),

    municipio_sem_homonimo as (
        select nm_uf_sigla, nome_chave, min(cd_mun) as cd_mun
        from municipio
        group by nm_uf_sigla, nome_chave
        having count(*) = 1
    ),

    -- Grafia do SNBP (sem acento e caixa) -> código IBGE, com o nome oficial
    -- ao lado para conferência.
    de_para as (
        select *
        from
            (
                values
                    ('BA', 'lafayete coutinho', 2918704),  -- Lafaiete Coutinho
                    ('BA', 'lagedo do tabocal', 2919058),  -- Lajedo do Tabocal
                    ('RN', 'ares', 2401206),  -- Arez
                    ('RN', 'acu', 2400208),  -- Assú
                    ('RR', 'sao luiz', 1400605),  -- São Luiz do Anauá
                    ('SP', 'valentim gentil sp', 3556107)  -- Valentim Gentil
            ) as grafia(sigla_uf, nome_municipio_chave, cd_mun)  -- noqa: LT01
    ),

    casado as (
        select
            biblioteca.*,
            coalesce(por_nome.cd_mun, de_para.cd_mun) as cd_mun,
            case
                when por_nome.cd_mun is not null
                then 'nome'
                when de_para.cd_mun is not null
                then 'alias'
                else 'sem_municipio'
            end as origem_municipio
        from biblioteca
        left join
            municipio_sem_homonimo as por_nome
            on biblioteca.sigla_uf = por_nome.nm_uf_sigla
            and biblioteca.nome_municipio_chave = por_nome.nome_chave
        left join
            de_para
            on biblioteca.sigla_uf = de_para.sigla_uf
            and biblioteca.nome_municipio_chave = de_para.nome_municipio_chave
    )

select
    casado.regiao,
    casado.uf,
    casado.sigla_uf,
    casado.nome_municipio,
    casado.vinculo,
    casado.tipo_biblioteca,
    casado.nome_da_biblioteca,
    casado.versao,
    casado.dt_ingest,
    casado.origem_municipio,
    municipio.cd_mun as cod_municipio,
    municipio.nm_mun as nome_municipio_ibge
from casado
left join municipio on casado.cd_mun = municipio.cd_mun

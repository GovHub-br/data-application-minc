-- Intermediate — os museus do Ibram com o código IBGE do município.
--
-- Cruza duas fontes e não decide nada (ADR 0010, regras 2 e 6; ADR 0015,
-- decisão 3):
-- • ibram: silver_cadastro_museus, uma linha por museu do cadastro (item do
-- Tainacan), com o município só pelo nome e a sigla da UF;
-- • ibge: silver_areas_territoriais_mun, um município por linha, pelo código de
-- 7 dígitos. As duas áreas operacionais das lagoas do RS (4300001 e 4300002)
-- não são município e ficam fora do casamento.
--
-- O casamento é pela UF em maiúsculas e pela chave do nome (macro
-- chave_municipio: sem o sufixo entre parênteses que o Ibram usa para
-- desambiguar, como 'Rio Negro (Paraná)', sem acento e caixa, só letras), e só
-- com chave não vazia. É a regra dos notebooks eixo5/01 e eixo5/02 do
-- analytics_minc. Na publicação de 2025 do IBGE a chave é única por UF (teste
-- em schema_territorial.yml), então o join não multiplica o museu. A grafia do
-- Ibram que não casa assim vai na correção abaixo, de chave para chave;
-- conferida em 10/12/2026 contra a publicação de 2025.
--
-- Não decide quem conta: museu fechado entra. Qual situação conta é regra, e
-- fica na Gold.
--
-- É ponte: só o id do museu, o município como veio e o do IBGE. A Gold junta
-- com silver_cadastro_museus por item_id para o resto das colunas; as de
-- contato (email, telefone, logradouro, cep, cnpj) não passam por aqui.
--
-- Em 10/12/2026: 4.159 museus, 4.152 casados e 7 sem_par, todos erro na origem
-- e deixados como estão:
-- • UF que não bate com o nome: Brasília/BA, Barretos/BA, Carazinho/GO,
-- Alegre/MT e São José do Sabugi/AC;
-- • 'São Luiz'/MA, provavelmente São Luís; não corrigido sem confirmação;
-- • um museu de MG sem município.
-- GRÃO: uma linha por museu de silver_cadastro_museus (item_id).
with
    museu as (
        select
            item_id,
            uf,
            municipio,
            upper(uf) as uf_chave,
            {{ chave_municipio("municipio") }} as nome_chave
        from {{ ref("silver_cadastro_museus") }}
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

    -- Chave do Ibram -> chave do IBGE, uma linha por grafia que não casa.
    correcao as (
        select *
        from
            (
                values
                    -- Arez: o cadastro usa a grafia antiga Arês.
                    ('RN', 'ares', 'arez')
            ) as grafia(uf_chave, nome_chave, nome_chave_ibge)  -- noqa: LT01
    ),

    chaveada as (
        select
            museu.*,
            coalesce(correcao.nome_chave_ibge, museu.nome_chave) as nome_chave_ibge,
            correcao.nome_chave_ibge is not null as corrigida
        from museu
        left join
            correcao
            on museu.uf_chave = correcao.uf_chave
            and museu.nome_chave = correcao.nome_chave
    )

select
    chaveada.item_id,
    chaveada.uf,
    chaveada.municipio,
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

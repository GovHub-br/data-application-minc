-- Intermediate — os Pontos de Cultura com o código IBGE do município.
--
-- Cruza três fontes e não decide nada (ADR 0010, regras 2 e 6; ADR 0015,
-- decisão 3):
-- • cultura_viva: silver_pontos_de_cultura, um ponto por linha, com o
-- geoMunicipio_cod da API pública (cod_municipio_geo) e o endereço público;
-- • mapas: silver_agent_meta, só as chaves En_Municipio e En_Estado. É o endereço
-- do cadastro, que a API esconde quando o ponto marca a localização como
-- privada (#279). A tabela tem CPF, telefone e autodeclaração: nenhuma outra
-- chave sai daqui, e o texto do endereço também não. O município que vem dele é
-- dado pessoal: as colunas de município levam a tag PII.Sensitive no schema.yml;
-- • ibge: a lista de municípios da macro municipios_ibge, para casar o nome com
-- o código.
--
-- O município vem do primeiro candidato que existir, nesta ordem, marcado em
-- origem_municipio:
-- 1. 'geo': cod_municipio_geo, se for um código do IBGE;
-- 2. 'endereco_cadastro': En_Municipio + En_Estado do banco do Mapas;
-- 3. 'endereco_api': en_municipio + en_estado da silver;
-- 4. 'sem_municipio': nenhum dos anteriores. O ponto não é descartado.
--
-- Os endereços casam com o IBGE pela UF (em sigla ou por extenso) e pela chave
-- do nome da macro chave_municipio, a regra única do projeto (#296). Agente com
-- mais de um valor na mesma chave do agent_meta não usa o endereço do cadastro.
--
-- Cada endereço é lido em variantes, tentadas nesta ordem; o que não é o nome
-- como veio marca nome_ajustado (medido em 15/12/2026 no banco de produção, com
-- a cópia do Mapas de 08/10/2026):
-- 0. sem a UF escrita no fim: "São Luís - MA", "Maceió/AL", "Embu (SP)",
-- "Castro-Pr". A sigla do fim vale como UF, mesmo que En_Estado diga outra,
-- e por isso vem antes do nome como veio: "Planaltina (DF)" com En_Estado GO
-- é do DF;
-- 1. sem a UF no fim separada só por espaço: "PLANALTINA DF";
-- 2. o nome como veio;
-- 3. o texto antes do parêntese ou da barra: "São Paulo (capital)";
-- 4. o texto dentro do parêntese ou depois da barra, que costuma ser o
-- município de um distrito: "Glaura (Ouro Preto)", "Caldas do Jorro/Tucano".
-- Em cada variante, o nome casa primeiro como está; só se não casar, passa pelo
-- de-para abaixo, de grafia conhecida para nome oficial. E se a UF da variante
-- é o DF, vale Brasília, o único município da UF: "Ceilândia", "Samambaia".
-- Distrito sem o município, UF errada e texto sem sentido ficam
-- 'sem_municipio': adivinhar seria inventar dado.
--
-- O banco do Mapas é a cópia da mapas_ingestion_trino: ponto certificado depois
-- do último run não está lá e cai em 'endereco_api' ou 'sem_municipio' (#280).
-- Quem conta e por qual município é regra, e fica na Gold.
-- GRÃO: uma linha por ponto (id) de silver_pontos_de_cultura.
with
    ponto as (select * from {{ ref("silver_pontos_de_cultura") }}),

    municipio as (select * from {{ municipios_ibge() }}),

    uf as (
        select distinct
            upper(nm_uf_sigla) as uf_chave,
            {{ chave_municipio("nm_uf") }} as nome_uf_chave
        from {{ ref("silver_areas_territoriais_mun") }}
    ),

    -- Grafia do cadastro -> nome oficial no IBGE, por UF.
    de_para_grafia as (
        select
            sigla_uf,
            {{ chave_municipio("grafia") }} as grafia_chave,
            {{ chave_municipio("oficial") }} as oficial_chave
        from
            (
                values
                    ('BA', 'Maragojipe', 'Maragogipe'),
                    ('BA', 'Santa Teresinha', 'Santa Terezinha'),
                    ('BA', 'Portp Seguro', 'Porto Seguro'),
                    ('GO', 'Cidade de Goiás', 'Goiás'),
                    ('MA', 'Santo Amaro', 'Santo Amaro do Maranhão'),
                    ('MA', 'So Luis', 'São Luís'),
                    ('MG', 'Vepasiano', 'Vespasiano'),
                    ('MG', 'São Thomé das Letras', 'São Tomé das Letras'),
                    ('MT', 'Santo Antônio do Leverger', 'Santo Antônio de Leverger'),
                    ('PA', 'Santa Isabel do Pará', 'Santa Izabel do Pará'),
                    ('RJ', 'Parati', 'Paraty'),
                    ('RN', 'Açu', 'Assú'),
                    ('RR', 'São Luiz', 'São Luiz do Anauá'),
                    ('SE', 'Amparo de São Francisco', 'Amparo do São Francisco'),
                    ('SE', 'Canindé do São Francisco', 'Canindé de São Francisco'),
                    ('SP', 'Embu', 'Embu das Artes'),
                    ('SP', 'São Luís do Paraitinga', 'São Luiz do Paraitinga')
            ) as grafia(sigla_uf, grafia, oficial)  -- noqa: LT01
    ),

    meta as (
        select
            object_id as id,
            key,
            nullif(
                btrim(regexp_replace(replace(value, chr(160), ' '), '\s+', ' ', 'g')), ''
            ) as valor
        from {{ ref("silver_agent_meta") }}
        where
            key in ('En_Municipio', 'En_Estado')
            and value is not null
            and object_id in (select p.id from ponto as p)
    ),

    cadastro as (
        select
            id,
            case
                when count(distinct valor) filter (where key = 'En_Municipio') = 1
                then max(valor) filter (where key = 'En_Municipio')
            end as municipio,
            case
                when count(distinct valor) filter (where key = 'En_Estado') = 1
                then max(valor) filter (where key = 'En_Estado')
            end as estado
        from meta
        group by id
    ),

    endereco as (
        select id, 'endereco_cadastro' as origem, 2 as prioridade, municipio, estado
        from cadastro
        union all
        select id, 'endereco_api' as origem, 3 as prioridade, en_municipio, en_estado
        from ponto
    ),

    -- As variantes 0 a 4 do topo.
    variante as (
        select
            id,
            origem,
            prioridade,
            0 as variante,
            substring(municipio from '^(.*\S)\s*[-/(]\s*[A-Za-z]{2}\)?$') as nome,
            substring(municipio from '[-/(]\s*([A-Za-z]{2})\)?$') as estado
        from endereco
        where municipio ~ '^.*\S\s*[-/(]\s*[A-Za-z]{2}\)?$'
        union all
        select
            id,
            origem,
            prioridade,
            1 as variante,
            substring(municipio from '^(.*\S)\s+[A-Za-z]{2}$') as nome,
            substring(municipio from '\s([A-Za-z]{2})$') as estado
        from endereco
        where municipio ~ '^.*\S\s+[A-Za-z]{2}$'
        union all
        select id, origem, prioridade, 2 as variante, municipio as nome, estado
        from endereco
        union all
        select
            id,
            origem,
            prioridade,
            3 as variante,
            substring(municipio from '^([^(/]*[^(/\s])\s*[(/]') as nome,
            estado
        from endereco
        where municipio ~ '[(/]'
        union all
        select
            id,
            origem,
            prioridade,
            4 as variante,
            coalesce(
                substring(municipio from '\(\s*([^)]*[^)\s])\s*\)'),
                substring(municipio from '/\s*(.*\S)\s*$')
            ) as nome,
            estado
        from endereco
        where municipio ~ '[(/]'
    ),

    variante_com_uf as (
        select
            variante.id,
            variante.origem,
            variante.prioridade,
            variante.variante,
            uf.uf_chave,
            {{ chave_municipio("variante.nome") }} as nome_chave
        from variante
        inner join
            uf
            on upper(variante.estado) = uf.uf_chave
            or {{ chave_municipio("variante.estado") }} = uf.nome_uf_chave
    ),

    -- O nome como está e, quando a grafia está no de-para, o nome oficial. O
    -- de-para perde para o nome como está na ordenação de escolhido.
    variante_uf as (
        select
            id, origem, prioridade, variante, uf_chave, nome_chave, false as usou_de_para
        from variante_com_uf
        union all
        select
            v.id,
            v.origem,
            v.prioridade,
            v.variante,
            v.uf_chave,
            de_para.oficial_chave as nome_chave,
            true as usou_de_para
        from variante_com_uf as v
        inner join
            de_para_grafia as de_para
            on v.uf_chave = de_para.sigla_uf
            and v.nome_chave = de_para.grafia_chave
    ),

    endereco_casado as (
        select
            variante_uf.id,
            variante_uf.origem,
            variante_uf.prioridade,
            variante_uf.variante,
            variante_uf.usou_de_para,
            false as regra_df,
            m.cd_mun
        from variante_uf
        inner join
            municipio as m
            on variante_uf.uf_chave = m.uf_chave
            and variante_uf.nome_chave = m.nome_chave
        union all
        -- O DF tem um município só: vale na própria variante, depois do nome.
        select
            variante_uf.id,
            variante_uf.origem,
            variante_uf.prioridade,
            variante_uf.variante,
            variante_uf.usou_de_para,
            true as regra_df,
            m.cd_mun
        from variante_uf
        inner join municipio as m on variante_uf.uf_chave = m.uf_chave
        where variante_uf.uf_chave = 'DF'
    ),

    candidato as (
        select
            ponto.id,
            'geo' as origem,
            1 as prioridade,
            2 as variante,
            false as usou_de_para,
            false as regra_df,
            municipio.cd_mun
        from ponto
        inner join municipio on ponto.cod_municipio_geo = municipio.cd_mun
        union all
        select id, origem, prioridade, variante, usou_de_para, regra_df, cd_mun
        from endereco_casado
    ),

    escolhido as (
        select distinct
            on (id)
            id,
            origem,
            cd_mun,
            variante <> 2 or usou_de_para or regra_df as nome_ajustado
        from candidato
        order by id, prioridade, variante, usou_de_para, regra_df
    ),

    por_cadastro as (
        select distinct on (id) id, cd_mun
        from endereco_casado
        where origem = 'endereco_cadastro'
        order by id, variante, usou_de_para, regra_df
    )

select
    ponto.id,
    ponto.tipo,
    ponto.status,
    ponto.parent,
    ponto.nome,
    ponto.criado_em,
    ponto.atualizado_em,
    ponto.cod_municipio_geo,
    ponto.en_municipio,
    ponto.en_estado,
    por_cadastro.cd_mun as cod_municipio_cadastro,
    escolhido.cd_mun as cod_municipio,
    municipio.nm_mun as nome_municipio_ibge,
    municipio.uf_chave as sigla_uf,
    ponto.dt_ingest,
    coalesce(escolhido.origem, 'sem_municipio') as origem_municipio,
    coalesce(escolhido.nome_ajustado, false) as nome_ajustado
from ponto
left join escolhido on ponto.id = escolhido.id
left join municipio on escolhido.cd_mun = municipio.cd_mun
left join por_cadastro on ponto.id = por_cadastro.id

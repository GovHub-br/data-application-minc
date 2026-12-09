-- Silver cultura_viva — pontos_de_cultura.
-- Origem: bronze_pontos_de_cultura, cópia fiel de seeds.cultura_viva_pontos_de_cultura,
-- onde tudo chega como text da cultura_viva_dag (API do Mapa da Cultura, ADR 0012).
-- Uma linha por Ponto de Cultura, pelo id do agente. A carga substitui todos os
-- pontos a cada run, então não há versões: a tabela é o retrato da última carga.
--
-- Tipa e limpa, lendo só a própria fonte:
-- * id e parent em bigint; status em smallint;
-- * type (JSON) vira tipo, o "name" do JSON (Coletivo ou Individual);
-- * create_timestamp e update_timestamp (JSON com "date" e "timezone") viram
-- timestamptz no fuso que o próprio JSON declara. 'Etc/GMT+3' é UTC−3 (o sinal
-- do padrão POSIX é invertido). Data ou fuso fora dos formatos conhecidos vira
-- NULL; o CASE aninhado garante que o texto só é lido como JSON se começar
-- com '{';
-- * nome só nos coletivos: no tipo Individual (18 agentes em 01/12/2026), name é
-- o nome da pessoa e fica nulo, como em cliente_cultura_viva.DADOS_SENSIVEIS;
-- * cod_municipio_geo é o geoMunicipio_cod do Mapa em bigint de 7 dígitos (macro
-- codigo_municipio_ibge). Cerca de um quarto dos pontos não tem. Completar o
-- município pelo endereço (banco do Mapas e casamento com o IBGE) cruza fontes e
-- é trabalho da Intermediate (ADR 0010, regra transversal 2);
-- * en_municipio e en_estado, o endereço público digitado, aparados e com espaço
-- repetido reduzido a um, para a Intermediate casar pelo nome.
-- Ficam na bronze _selo, _pagina e _posicao, que descrevem a carga, não o ponto.
{%- set data_do_json -%}
    case
        when {col} ~ '^\s*\{'
        then
            case
                when
                    ({col}::json ->> 'date')
                    ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?$'
                    and ({col}::json ->> 'timezone')
                    ~ '^(Etc/GMT[+-][0-9]{1,2}|UTC|America/[A-Za-z_]+)$'
                then
                    ({col}::json ->> 'date')::timestamp
                    at time zone ({col}::json ->> 'timezone')
            end
    end
{%- endset %}
{%- set nome_limpo -%}
    regexp_replace(replace({col}, chr(160), ' '), '\s+', ' ', 'g')
{%- endset %}

with
    bronze as (select * from {{ ref("bronze_pontos_de_cultura") }}),

    tipado as (
        select
            {{ bronze_inteiro("id", "bigint") }} as id,
            case
                when type ~ '^\s*\{' then {{ texto_limpo("type::json ->> 'name'") }}
            end as tipo,
            {{ texto_limpo(nome_limpo.replace("{col}", "name")) }} as nome_informado,
            {{ bronze_inteiro("status", "smallint") }} as status,
            {{ bronze_inteiro("parent", "bigint") }} as parent,
            {{ data_do_json.replace("{col}", "create_timestamp") }} as criado_em,
            {{ data_do_json.replace("{col}", "update_timestamp") }} as atualizado_em,
            {{ codigo_municipio_ibge("geo_municipio_cod") }} as cod_municipio_geo,
            {{ texto_limpo("geo_municipio") }} as geo_municipio,
            {{ texto_limpo("geo_estado") }} as geo_estado,
            {{ texto_limpo(nome_limpo.replace("{col}", "en_municipio")) }}
            as en_municipio,
            upper({{ texto_limpo("en_estado") }}) as en_estado,
            {{ bronze_texto("dt_ingest") }} as dt_ingest
        from bronze
    )

select
    id,
    tipo,
    status,
    parent,
    criado_em,
    atualizado_em,
    cod_municipio_geo,
    geo_municipio,
    geo_estado,
    en_municipio,
    en_estado,
    dt_ingest,
    case when tipo = 'Coletivo' then nome_informado end as nome
from tipado

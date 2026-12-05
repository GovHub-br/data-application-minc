{#-
  Campos do formulário Tainacan, para as silvers do iphan e do ibram.

  A tainacan_dag grava o formulário de cada item na coluna metadata, em JSON:
  uma chave por slug de metadado, com o valor em value_as_string (ver
  plugins/cliente_tainacan.py). As silvers leem dali, um campo por coluna.
  `formulario` é a expressão do JSON já convertido (metadata::jsonb), feita uma
  vez no CTE da silver.

  O valor passa pelo texto_limpo e, se for só o marcador de campo não
  preenchido que o cadastro grava ("- NÃO INFORMADO -"), vira NULL: é valor
  inválido, não resposta.
-#}
{% macro tainacan_texto(chave, formulario="formulario") -%}
    {%- set v = texto_limpo(formulario ~ " -> '" ~ chave ~ "' ->> 'value_as_string'") -%}
    case
        when {{ v }} ~* '^[[:space:]-]*n[ãaÃA]o informad[oaOA][[:space:]-]*$'
        then null
        else {{ v }}
    end
{%- endmacro %}

{#- Campo de múltipla escolha: a API junta os valores com ' | '. O valor de um
    campo que aponta para outro item é o título desse item, às vezes com
    tabulação e quebra de linha no fim; por isso a lista é separada pelo '|' e
    cada elemento passa pelo texto_limpo, mantendo a ordem do formulário. -#}
{% macro tainacan_lista(chave, formulario="formulario") -%}
    (
        select array_agg({{ texto_limpo("e.valor") }} order by e.ordem)
        from unnest(string_to_array({{ tainacan_texto(chave, formulario) }}, '|'))
        with ordinality as e(valor, ordem)
        where {{ texto_limpo("e.valor") }} is not null
    )
{%- endmacro %}

{% macro tainacan_inteiro(chave, formulario="formulario") -%}
    {{ bronze_inteiro(tainacan_texto(chave, formulario), "bigint") }}
{%- endmacro %}

{#- Data digitada como dd/mm/aaaa no formulário. -#}
{% macro tainacan_data(chave, formulario="formulario") -%}
    {{ data_texto(tainacan_texto(chave, formulario)) }}
{%- endmacro %}

{#- Campo de localização, "latitude, longitude" em graus decimais. parte é 1
    (latitude) ou 2 (longitude). -#}
{% macro tainacan_coordenada(chave, parte, formulario="formulario") -%}
    {%- set v = tainacan_texto(chave, formulario) -%}
    case
        when {{ v }} ~ '^-?[0-9]+(\.[0-9]+)?, *-?[0-9]+(\.[0-9]+)?$'
        then btrim(split_part({{ v }}, ',', {{ parte }}))::numeric
    end
{%- endmacro %}

{#- Data de criação e de modificação do item, que a API devolve no formato do
    idioma de cada instância: '21/09/2026' (Bem Brasileiro e Ibram),
    '19 de outubro de 2026' (INRC) e 'outubro 22, 2026' (INDL). O que não casa
    com nenhum vira NULL. -#}
{% macro tainacan_data_item(col) -%}
    {%- set t = texto_limpo(col) -%}
    {%- set meses = "array['janeiro','fevereiro','março','abril','maio','junho','julho','agosto','setembro','outubro','novembro','dezembro']" -%}
    case
        when {{ t }} ~ '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
        then {{ data_texto(t) }}
        when {{ t }} ~* '^[0-9]{1,2} de [a-zç]+ de [0-9]{4}$'
        then
            {{
                data_texto(
                    "split_part("
                    ~ t
                    ~ ", ' ', 1) || '/' || array_position("
                    ~ meses
                    ~ ", lower(split_part("
                    ~ t
                    ~ ", ' ', 3)))::text || '/' || split_part("
                    ~ t
                    ~ ", ' ', 5)"
                )
            }}
        when {{ t }} ~* '^[a-zç]+ [0-9]{1,2}, [0-9]{4}$'
        then
            {{
                data_texto(
                    "rtrim(split_part("
                    ~ t
                    ~ ", ' ', 2), ',') || '/' || array_position("
                    ~ meses
                    ~ ", lower(split_part("
                    ~ t
                    ~ ", ' ', 1)))::text || '/' || split_part("
                    ~ t
                    ~ ", ' ', 3)"
                )
            }}
    end
{%- endmacro %}

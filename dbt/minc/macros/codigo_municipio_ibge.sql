{% macro codigo_municipio_ibge(col) -%}
    {#- Código de município do IBGE com 7 dígitos, como bigint, a partir de texto.

        Com 7 dígitos (o primeiro é a grande região, de 1 a 5), o código está
        completo e só muda de tipo. Com 6 dígitos, é o código sem o dígito
        verificador, como ainda aparece em planilhas antigas e digitadas à mão:
        a macro calcula o verificador e devolve os 7. Qualquer outro valor vira
        NULL, como nas macros bronze_*.

        O verificador segue o algoritmo do IBGE: os 6 dígitos com pesos 1, 2, 1,
        2, 1, 2; produto de dois dígitos tem os dígitos somados; o verificador é
        (10 - soma % 10) % 10. Nove municípios fogem da regra e vão por tabela.
        A lista foi medida em 30/11/2026 contra os 5.573 códigos das áreas
        territoriais de 2025 (seeds.ibge_areas_territoriais_mun): são exatamente
        os nove abaixo, mais as duas áreas operacionais das lagoas do RS
        (4300001 e 4300002), que dividem o prefixo 430000 e por isso viram NULL.

        Não confere se o município existe nem se é da UF certa: isso cruza com
        outra fonte e é trabalho da intermediate. -#}
    {%- set c = "trim(" ~ col ~ ")" -%}
    {%- set termos = [] -%}
    {%- for posicao in range(1, 7) -%}
        {%- set peso = 1 if posicao % 2 == 1 else 2 -%}
        {%- set produto = "substr(" ~ c ~ ", " ~ posicao ~ ", 1)::integer * " ~ peso -%}
        {%- do termos.append("(" ~ produto ~ ") / 10 + (" ~ produto ~ ") % 10") -%}
    {%- endfor -%}
    case
        when {{ c }} ~ '^[1-5][0-9]{6}$'
        then {{ c }}::bigint
        when {{ c }} ~ '^[1-5][0-9]{5}$'
        then
            case
                {{ c }}
                when '220191'
                then 2201919
                when '220198'
                then 2201988
                when '220225'
                then 2202251
                when '261153'
                then 2611533
                when '311783'
                then 3117836
                when '315213'
                then 3152131
                when '430587'
                then 4305871
                when '520393'
                then 5203939
                when '520396'
                then 5203962
                when '430000'
                then null
                else
                    (
                        {{ c }} || ((10 - ({{ termos | join(" + ") }}) % 10) % 10)::text
                    )::bigint
            end
    end
{%- endmacro %}

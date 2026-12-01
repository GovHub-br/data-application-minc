{% macro data_iso(col) %}
    {#-
      Data em texto AAAA-MM-DD para date, sem derrubar o modelo. É o par da
      data_texto para o formato ISO.

      A bronze_data só confere o formato, e '2019-17-03' ou '2019-02-30' casam
      com o regex e estouram o ::date. Numa silver que é view, o erro sai em
      toda consulta, não só no dbt run. Aqui o que não é data de calendário
      vira NULL. Os ramos do CASE são avaliados em ordem, e é isso que garante
      que make_date só recebe mês e ano válidos.

      Fica separada da bronze_data para não mudar o comportamento das centenas
      de modelos do SALIC que a usam.
    -#}
    {%- set t = "trim(" ~ col ~ ")" -%}
    {%- set ano = "substr(" ~ t ~ ", 1, 4)::int" -%}
    {%- set mes = "substr(" ~ t ~ ", 6, 2)::int" -%}
    {%- set dia = "substr(" ~ t ~ ", 9, 2)::int" -%}
    case
        when {{ t }} !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
        then null
        when {{ mes }} not between 1 and 12 or {{ ano }} < 1
        then null
        when
            {{ dia }} not between 1
            and extract(
                day from make_date({{ ano }}, {{ mes }}, 1) + interval '1 month - 1 day'
            )
        then null
        else {{ t }}::date
    end
{%- endmacro %}

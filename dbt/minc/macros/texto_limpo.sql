{% macro texto_limpo(col) -%}
    {#- Como o bronze_texto: apara as pontas e transforma texto vazio em NULL.
        Além do espaço, tira das pontas o espaço não separável (U+00A0), a
        tabulação e a quebra de linha, que o trim do Postgres mantém.

        Planilha digitada à mão traz esses caracteres. Na de quilombos
        certificados da Palmares (versão de 11/11/2026), cerca de 40 valores
        têm U+00A0 nas pontas, inclusive datas em dd/mm/aaaa, que sem isso
        não casariam com nenhum formato. A célula que tem só U+00A0 já chega
        nula da ingestão (seeds_carga.linhas_para_registros).

        Fica separada do bronze_texto para não mudar o valor das centenas de
        silvers que já o usam. -#}
    nullif(btrim({{ col }}, chr(32) || chr(9) || chr(13) || chr(10) || chr(160)), '')
{%- endmacro %}

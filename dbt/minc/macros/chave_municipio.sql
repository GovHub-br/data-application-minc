{% macro chave_municipio(col) -%}
    {#- Nome de município reduzido a uma chave de casamento, para cruzar uma fonte
        que só traz o nome com silver_areas_territoriais_mun. A chave completa é
        a UF em maiúsculas mais esta; quem casa compara as duas.

        1. tira o sufixo entre parênteses no fim, que o Ibram usa para
           desambiguar ('Rio Negro (Paraná)' -> 'Rio Negro');
        2. sem_acento: minúsculas e sem acento;
        3. tira tudo que não é letra (espaço, hífen, apóstrofo, ponto).

        Nulo vira '' (o sem_acento faz coalesce): quem casa tem de exigir chave
        não vazia. É a regra dos notebooks eixo5/01 e eixo5/02 do analytics_minc;
        mudar aqui muda o casamento de int_ancine_ibge e int_ibge_ibram. -#}
    regexp_replace(
        {{ sem_acento("regexp_replace(" ~ col ~ ", '\\s*\\(.*\\)\\s*$', '')") }},
        '[^a-z]',
        '',
        'g'
    )
{%- endmacro %}

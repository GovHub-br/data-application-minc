{% macro chave_municipio(col) -%}
    {#- Nome de município reduzido a uma chave de casamento, para cruzar uma fonte
        que só traz o nome com silver_areas_territoriais_mun. A chave completa é
        a UF em maiúsculas mais esta; quem casa compara as duas.

        1. tira o sufixo entre parênteses no fim, que o Ibram usa para
           desambiguar ('Rio Negro (Paraná)' -> 'Rio Negro');
        2. sem_acento: minúsculas e sem acento;
        3. tira tudo que não é letra (espaço, hífen, apóstrofo, ponto).

        Nulo vira '' (o sem_acento faz coalesce): quem casa tem de exigir chave
        não vazia. É a regra dos notebooks eixo5/01 e eixo5/02 do analytics_minc,
        e a regra única do projeto (#296): toda intermediate que casa nome de
        município com o IBGE usa esta macro e a municipios_ibge abaixo. Mudar
        aqui muda o casamento de todas elas. -#}
    regexp_replace(
        {{ sem_acento("regexp_replace(" ~ col ~ ", '\\s*\\(.*\\)\\s*$', '')") }},
        '[^a-z]',
        '',
        'g'
    )
{%- endmacro %}

{% macro municipios_ibge() -%}
    {#- A lista oficial de municípios, pronta para casar por nome: uma
        subconsulta com alias, com cd_mun, nm_mun, a UF em maiúsculas
        (uf_chave) e a chave do nome (nome_chave, pela chave_municipio). Use
        como tabela no from: municipio as (select * from {{ municipios_ibge() }}).
        A forma de tabela é para o sqlfluff da CI, que não conhece as macros
        do projeto e lê a chamada como um nome de tabela.

        Lê silver_areas_territoriais_mun sem as duas áreas operacionais das
        lagoas do RS (4300001 e 4300002), que não são município. A exclusão
        mora só aqui. A chave é única por UF: teste singular
        ibge_territorial_chave_municipio_unica_por_uf. -#}
    (
        select
            cd_mun,
            nm_mun,
            upper(nm_uf_sigla) as uf_chave,
            {{ chave_municipio("nm_mun") }} as nome_chave
        from {{ ref("silver_areas_territoriais_mun") }}
        where cd_mun not in (4300001, 4300002)
    ) as municipios_ibge
{%- endmacro %}

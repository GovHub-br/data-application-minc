-- Silver ancine — salas_exibicao.
-- Origem: bronze_salas_exibicao, cópia fiel de seeds.ancine_salas_exibicao, onde
-- tudo chega como text da carga de fonte estática (ancine_salas_exibicao_dag,
-- ADR 0012). Tipar é o trabalho desta camada.
--
-- Uma linha por sala de exibição, na versão mais recente do arquivo. Sala não é
-- cinema: o complexo reúne várias salas, e as colunas dele se repetem em cada
-- uma. A origem guarda cada versão ao lado das anteriores, e a mesma sala aparece
-- uma vez em cada; ficar só com a mais recente é deduplicar a repetição da
-- extração (ADR 0015, decisão 3). É a versão inteira, e não a última linha de
-- cada sala: sala que sai do cadastro tem de sair daqui. A versão é AAAA-MM-DD (a
-- DAG não grava outro formato), então o max do texto é a mais recente.
--
-- Dentro da versão, quem identifica a sala é linha, o número da linha no arquivo:
-- registro_sala vem vazio nas salas NÃO ENCONTRADA.
--
-- Fica de fora o que não é preciso para contar salas e é dado de empresa que
-- pode ser de pessoa: o CNPJ da sala e do exibidor, o nome do exibidor (em
-- microempresa costuma ser o de uma pessoa) e o endereço do complexo (logradouro,
-- número, complemento, bairro e CEP). Seguem na bronze, como vieram. O exibidor
-- continua identificado por registro_exibidor e pelo grupo.
--
-- O arquivo não tem código IBGE: o município vem por nome e UF do complexo, em
-- maiúsculas, e casar com o cadastro do IBGE cruza fontes, o que é trabalho da
-- intermediate. Os tipos vêm do padrão medido no arquivo de 01/12/2026 (6.440
-- linhas), exigindo 100% dos valores preenchidos casando: datas dd/mm/aaaa,
-- registros e assentos inteiros, SIM/NÃO nas colunas de acessibilidade e de
-- itinerante. 'NAO INFORMADO' em operacao_usual e o 'HTTP://' sozinho na página
-- eletrônica marcam ausência e viram nulo (ADR 0010, regra 1).
--
-- Toda coluna passa pelo texto_limpo antes do cast, como na silver da Palmares.
with
    bronze as (select * from {{ ref("bronze_salas_exibicao") }}),

    ultima as (select max(versao) as versao from bronze),

    atual as (
        select b.* from bronze as b where b.versao = (select u.versao from ultima as u)
    )

    {% set sim_nao = [
        "acesso_assentos_com_rampa",
        "acesso_sala_com_rampa",
        "banheiros_acessiveis",
    ] %}

select
    {{ bronze_inteiro(texto_limpo("linha")) }} as linha,
    {{ bronze_inteiro(texto_limpo("registro_sala"), "bigint") }} as registro_sala,
    {{ texto_limpo("nome_sala") }} as nome_sala,
    {{ texto_limpo("situacao_sala") }} as situacao_sala,
    {{ data_texto(texto_limpo("data_situacao_sala")) }} as data_situacao_sala,
    {{ data_texto(texto_limpo("data_inicio_funcionamento_sala")) }}
    as data_inicio_funcionamento_sala,
    {{ bronze_inteiro(texto_limpo("assentos_sala")) }} as assentos_sala,
    {{ bronze_inteiro(texto_limpo("assentos_cadeirantes")) }} as assentos_cadeirantes,
    {{ bronze_inteiro(texto_limpo("assentos_mobilidade_reduzida")) }}
    as assentos_mobilidade_reduzida,
    {{ bronze_inteiro(texto_limpo("assentos_obesidade")) }} as assentos_obesidade,
    {% for coluna in sim_nao %}
        case
            {{ texto_limpo(coluna) }} when 'SIM' then true when 'NÃO' then false
        end as {{ coluna }},
    {% endfor %}
    {{ texto_limpo("nome_complexo") }} as nome_complexo,
    {{ bronze_inteiro(texto_limpo("registro_complexo"), "bigint") }} as registro_complexo,
    {{ texto_limpo("situacao_complexo") }} as situacao_complexo,
    {{ data_texto(texto_limpo("data_situacao_complexo")) }} as data_situacao_complexo,
    case
        when {{ texto_limpo("pagina_eletronica_complexo") }} !~* '^https?://$'
        then {{ texto_limpo("pagina_eletronica_complexo") }}
    end as pagina_eletronica_complexo,
    {{ texto_limpo("municipio_complexo") }} as municipio_complexo,
    {{ texto_limpo("uf_complexo") }} as uf_complexo,
    case
        {{ texto_limpo("complexo_itinerante") }}
        when 'SIM'
        then true
        when 'NÃO'
        then false
    end as complexo_itinerante,
    nullif({{ texto_limpo("operacao_usual") }}, 'NAO INFORMADO') as operacao_usual,
    {{ bronze_inteiro(texto_limpo("registro_exibidor"), "bigint") }} as registro_exibidor,
    {{ texto_limpo("situacao_exibidor") }} as situacao_exibidor,
    {{ texto_limpo("nome_grupo_exibidor") }} as nome_grupo_exibidor,
    {{ bronze_data("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from atual

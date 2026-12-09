-- Bronze cultura_viva — cópia fiel de seeds.cultura_viva_pontos_de_cultura, como a
-- cultura_viva_dag grava os Pontos de Cultura (agentes com o selo 6 da API do Mapa
-- da Cultura). Sem cast, filtro nem join (ADR 0010): tudo continua text. Inclui o
-- nome dos agentes do tipo Individual, que é nome de pessoa
-- (cliente_cultura_viva.DADOS_SENSIVEIS): a silver o anula.
select * from {{ source("cultura_viva", "pontos_de_cultura") }}  -- noqa: AM04

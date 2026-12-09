-- Bronze dados_cultura — cópia fiel de seeds.dados_cultura_snbp_bibliotecas, como
-- a dados_cultura_dag grava o cadastro de bibliotecas do SNBP do portal de dados
-- abertos. Sem cast, filtro nem join (ADR 0010): tudo continua text, com todas as
-- versões. Inclui as colunas de cliente_dados_cultura.DADOS_SENSIVEIS (endereço,
-- bairro e CEP), que não passam daqui: quem tipa, sem elas, é
-- silver_snbp_bibliotecas.
select * from {{ source("dados_cultura", "snbp_bibliotecas") }}  -- noqa: AM04

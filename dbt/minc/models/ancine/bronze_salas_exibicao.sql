-- Bronze ancine — cópia fiel de seeds.ancine_salas_exibicao, como a
-- ancine_salas_exibicao_dag grava o cadastro de salas de exibição e complexos
-- dos dados abertos da ANCINE: cada versão do arquivo ao lado das anteriores.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text, inclusive o CNPJ, o
-- nome do exibidor e o endereço do complexo, que a silver deixa de fora. Quem
-- tipa e fica só com a versão mais recente é silver_salas_exibicao.
select * from {{ source("ancine_dados_abertos", "salas_exibicao") }}  -- noqa: AM04

-- Bronze palmares — cópia fiel de seeds.palmares_quilombos_certificados, como a
-- palmares_quilombos_dag grava a aba CERTIFICADAS da planilha de comunidades
-- quilombolas certificadas da Fundação Palmares: cada versão da planilha ao lado
-- das anteriores.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text. Quem tipa e fica só
-- com a versão mais recente é silver_quilombos_certificados.
select * from {{ source("palmares", "quilombos_certificados") }}  -- noqa: AM04

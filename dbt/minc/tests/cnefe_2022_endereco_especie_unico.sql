-- Na silver do CNEFE 2022 (issue #214), o endereço junto com a espécie identifica
-- a linha: o mesmo cod_unico_endereco aparece uma vez por espécie. Falha se o
-- par se repete, que é a carga duplicando uma UF ou o IBGE mudando o arquivo.
select cod_unico_endereco, cod_especie, count(*) as linhas
from {{ ref("silver_cnefe_2022") }}
group by cod_unico_endereco, cod_especie
having count(*) > 1

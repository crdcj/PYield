# Novidades na versão 0.66.1

Os números-índice do IGP-M passam a ser obtidos no SGS do Banco Central e ficam disponíveis assim que a variação mensal é publicada. A versão também corrige a consulta intradia de derivativos, que gerava erro com o Polars 2.2.0.

Há uma mudança incompatível: em `yd.vna.contexto`, a coluna `origem_indice` da NTN-C passa de `"FGV/Ipeadata"` para `"SGS/BCB"`. Os valores dos índices, as assinaturas, as colunas e os tipos de `yd.igpm.indice` e `yd.igpm.indice_serie` não mudam.

## Números-índice do IGP-M pelo SGS/BCB

`yd.igpm.indice` e `yd.igpm.indice_serie` consultavam a série `IGP12_IGPM12` do Ipeadata. O índice de novembro de 2026 foi divulgado pela FGV em 27/11/2026 e, em 30/11/2026, o Ipeadata ainda terminava em outubro. Nesse intervalo, a consulta do índice retornava `Decimal("NaN")`, embora `yd.igpm.taxa` já informasse a variação do mês.

A fonte agora é a série 28655 do SGS/BCB, "variação mensal compatível com o número-índice", que o Banco Central publica com dez casas percentuais. O SGS não tem uma série com o número-índice do IGP-M. A biblioteca o reconstrói: parte de agosto de 1994 = 100 e, a cada mês, multiplica o índice anterior por `1 + variação / 100` e arredonda o resultado para três casas, em `Decimal`.

```python
yd.igpm.indice("30-11-2026")
# antes: Decimal('NaN')
# agora: Decimal('1259.360')
```

A série 189, usada em `yd.igpm.taxa`, não serve para esse cálculo, porque tem duas casas percentuais: com 1,24% em novembro, o resultado seria 1259,329 em vez de 1259,360.

Os valores retornados são os mesmos de antes. O encadeamento reproduz as 386 competências de agosto de 1994 a setembro de 2026 do JSON do Ipeadata preservado nos testes, e também outubro de 2026. O índice de novembro de 2026 coincide com o do comunicado da FGV. A cobertura continua começando em agosto de 1994; os valores anteriores seguem disponíveis diretamente no [Ipeadata](<https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO=> "IGP12_IGPM12")).

Como cada índice depende do anterior, um mês ausente ou fora de ordem na resposta do SGS deslocaria todos os índices seguintes. Nesse caso a consulta gera `ValueError`, que informa a competência esperada e a recebida, em vez de retornar valores incorretos.

## `origem_indice` da NTN-C em `yd.vna.contexto`

A coluna `origem_indice` identifica de onde vêm `indice_anterior` e `indice_atual`. Para a NTN-C, o valor acompanha a nova fonte:

```python
yd.vna.contexto("NTN-C", "30-11-2026", "01-01-2031")["origem_indice"].item()
# antes: 'FGV/Ipeadata'
# agora: 'SGS/BCB'
```

É o mesmo texto que `origem_inflacao` já usa para a taxa do IGP-M. As duas colunas apontam o SGS, em séries distintas: a 189 para a taxa e a 28655 para os números-índice. Quem compara ou filtra por `"FGV/Ipeadata"` deve trocar o texto:

```python
df.filter(pl.col("origem_indice") == "SGS/BCB")
```

Para a NTN-B, o valor continua `"IBGE"`.

## Consulta intradia de derivativos com Polars 2.2.0

`yd.futuro.intradia("DOL")` gerava `ComputeError` com o Polars 2.2.0, publicado em 24/11/2026. A resposta da B3 para o dólar reúne futuros e opções, e algumas chaves só aparecem depois da linha 2.000. O esquema era inferido pelas 100 primeiras linhas; até o Polars 2.1.0, as chaves seguintes eram descartadas em silêncio, e a partir do 2.2.0 passaram a gerar erro.

O esquema agora é inferido com a resposta inteira. As colunas de `yd.futuro.intradia` não mudam. Nas respostas preservadas nos testes, os valores dos contratos futuros são os mesmos de antes; a inferência parcial afetava linhas de opções, que essa função não retorna.

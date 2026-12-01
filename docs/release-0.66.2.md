# Novidades na versão 0.66.2

`yd.vna.valor` passa a calcular o VNA realizado da NTN-B e da NTN-C com uma
regra única, baseada nos números-índice, e deixa de depender do VNA do fim da
vigência. O valor fica disponível assim que o índice é divulgado, antes de o
Tesouro publicar a referência seguinte. A nova `yd.vna.realizado` faz o mesmo
cálculo com entradas fornecidas pela aplicação, sem consultar a rede.

Há uma mudança de resultado: na NTN-C, o pró-rata entre duas referências
publicadas pode diferir em `0,000001` do retornado pela 0.66.1. Na NTN-B, os
valores entre referências publicadas não mudam. Assinaturas e tipos não mudam.

## Regra única para o VNA realizado

O número-índice que determina o VNA mensal é o mesmo que determina o pró-rata
dentro da vigência. Em uma data de referência publicada, `yd.vna.valor`
continua retornando o valor do Tesouro. Nas demais datas:

```text
fator = T16(indice_atual / indice_anterior)
vna = T6(vna_base * fator ** T14(dias_corridos / dias_da_vigencia))
```

`indice_atual` é o número-índice do mês em que a vigência começa e
`indice_anterior`, o do mês anterior: IPCA do IBGE para a NTN-B e IGP-M da
série 28655 do SGS/BCB para a NTN-C. Depois da última referência publicada, o
VNA do início da vigência é calculado com `indice_anterior`, pela regra de
`yd.vna.calcular_base`.

Antes, as duas notas seguiam regras diferentes, e ambas esperavam o Tesouro:

| Título | 0.66.1 | 0.66.2 |
|---|---|---|
| NTN-B | Números-índice do IPCA, exigindo os VNAs do início e do fim publicados | Números-índice do IPCA, a partir do VNA do início |
| NTN-C | Razão entre os VNAs publicados do início e do fim | Números-índice do IGP-M, a partir do VNA do início |

## `yd.vna.realizado`

`yd.vna.realizado(titulo, data, vna_base, indice_anterior, indice_atual)` aplica
a fórmula acima a entradas fornecidas pela aplicação. Não consulta a rede: serve
a quem obtém o VNA-base e os números-índice de fontes ou caches próprios, ou
recebe a base do usuário.

```python
yd.vna.realizado("NTN-B", "13-08-2026", 4739.424756, 7652.37, 7657.73)
# Decimal('4742.530180')
yd.vna.realizado("NTN-C", "27-11-2026", 6769.735230, 1243.905, 1259.360)
# Decimal('6842.571445')
```

Os índices são os das colunas `indice_anterior` e `indice_atual` de
`yd.vna.contexto`. A função é o par de `yd.vna.projetado`: `realizado` recebe
números-índice e `projetado`, uma taxa de inflação. Passar a
taxa mensal realizada a `projetado` não reproduz o pró-rata realizado, porque a
taxa percentual arredondada perde precisão em relação à razão entre os índices:

```python
# NTN-C em 27/11/2026, com o IGP-M de novembro já divulgado (1,24%)
yd.vna.projetado("NTN-C", "27-11-2026", 6769.735230, "1.24%")
# Decimal('6842.427456')
yd.vna.realizado("NTN-C", "27-11-2026", 6769.735230, 1243.905, 1259.360)
# Decimal('6842.571445')
```

## Valor disponível antes da publicação do Tesouro

O IGP-M de novembro de 2026 foi divulgado em 27/11/2026. Em 01/12/2026, o
Tesouro ainda não havia publicado o VNA de 01/12/2026 da NTN-C:

```python
yd.vna.valor("NTN-C", "27-11-2026", "01-01-2031")
# antes: Decimal('NaN')
# agora: Decimal('6842.571445')

yd.vna.valor("NTN-C", "01-12-2026", "01-01-2031")
# antes: Decimal('NaN')
# agora: Decimal('6853.846363')
```

O segundo valor é o mesmo de
`yd.vna.calcular_base("NTN-C", yd.igpm.indice("01-11-2026"), "01-01-2031")`.
Quando o Tesouro publicar a referência, `valor` passa a retornar o número
publicado. No histórico publicado até novembro de 2026, a base calculada pelo
índice coincide com a publicada em todas as referências da NTN-C (série de
2031) e em todas as da NTN-B, exceto a de 15/02/2014, registrada na
[metodologia da STN](https://crdcj.github.io/PYield/referencias/metodologia-calculo-tpf-stn/#vna-base-mensal-da-ntn-b).

O mesmo vale para a NTN-B entre a divulgação do IPCA e a publicação do VNA do
dia 15 seguinte.

## `NaN` passa a indicar apenas a falta do índice

`yd.vna.valor` retorna `Decimal('NaN')` para NTN-B e NTN-C quando:

- o número-índice necessário ainda não foi divulgado. Não há valor realizado;
  a alternativa é `yd.vna.projetado`, com uma inflação informada;
- a data é anterior à primeira referência publicada da série;
- o início da vigência está ausente dentro do histórico publicado. Uma lacuna
  na planilha do Tesouro não é preenchida com valor calculado;
- o início da vigência não foi publicado e é posterior ao ano de vencimento
  informado para a NTN-C. Uma série encerrada, como a dos vencimentos de 2002
  e 2006, publicada até 01/12/2006, não recebe referências calculadas;
- não há série de NTN-C para o vencimento informado.

A falta do VNA do fim da vigência deixou de ser motivo para `NaN`.

## NTN-C: diferença na sexta casa entre referências publicadas

Cada VNA publicado já está truncado em seis casas. A razão entre dois deles
carrega esse truncamento, e o pró-rata calculado com ela nem sempre coincide
com o calculado pelos números-índice:

```python
yd.vna.valor("NTN-C", "07-07-2000", "01-01-2031")
# antes: Decimal('1003.024024')
# agora: Decimal('1003.024025')
```

Na série com vencimento em 2031, de julho de 2000 a novembro de 2026, o valor
muda em 1.555 dos 9.303 dias que não são data de referência (16,7%), sempre em
`0,000001`. Os exemplos da documentação, como
`yd.vna.valor("NTN-C", "16-12-2025", "01-01-2031")`, permanecem iguais.

Para a NTN-C, `valor` passa a consultar o SGS/BCB nas datas que não são de
referência, além da planilha do Tesouro, como a NTN-B já consultava o IBGE.
`yd.vna.calcular_vna` não muda: continua interpolando pela razão entre as
referências do DataFrame recebido, ou pelo `fator_variacao` informado.

# Novidades na versão 0.67.9

Os cálculos de títulos públicos passam a reproduzir o Excel também nas fronteiras
de arredondamento, inclusive no VNA projetado. Cotação e PU dos títulos com cupom
ficam até 5 vezes mais rápidos, e a taxa equivalente à curva zero, de 6 a 10 vezes.

Não há mudança incompatível: nenhuma função, assinatura, coluna ou tipo existente
foi alterado. Três resultados podem mudar:

- o VNA projetado com inflação em empate na segunda casa percentual, como `0,465%`;
- preços e cotações com taxa de -100% ou menos, que agora são sempre `NaN`;
- os últimos dígitos das medidas analíticas, como `taxa` e `rentabilidade`.

## VNA projetado com inflação em empate

A metodologia da STN arredonda a inflação projetada em duas casas percentuais. Até a
versão anterior, o empate ia para o dígito par; agora se afasta do zero, como no
`ROUND` do Excel:

```python
yd.ntnb.vna.projetado("30-06-2026", 4731.856412, "0.465%")
# antes: Decimal('4742.727194'), com 0,46%
# agora: Decimal('4742.963239'), com 0,47%
```

A mudança vale para `yd.ntnb.vna.projetado` e `yd.ntnc.vna.projetado` e só atinge
projeções informadas com três ou mais casas percentuais. As projeções da ANBIMA têm
duas casas e não são afetadas.

## Cálculos iguais aos do Excel

O Excel é a referência onde a regra da STN não basta para determinar o resultado,
porque ele depende do ponto flutuante. Todos os títulos passam a usar as mesmas
funções, que leem o número com 15 dígitos significativos antes de arredondar ou
truncar e calculam a potência do desconto como o Excel. `projetado` e `realizado`, do
VNA, também passam a usar essa conta, no lugar de `Decimal`.

As diferenças em relação à 0.67.8 são raras e de `0,000001`. Em sorteios com as duas
versões:

| Resultado | Casos | Mudaram |
|---|---:|---:|
| PU ou cotação de LTN, LFT, NTN-F, NTN-B, NTN-C e NTN-B1 | 1.040.000 | 0 |
| VNA projetado da LFT | 400.000 | 16 |
| VNA projetado da NTN-B e da NTN-C, com inflação de duas casas percentuais | 1.000.000 | 4 |

O PU calculado com o VNA é a exceção: `VNA * cotacao / 100` continua em `Decimal`,
porque a regra de truncar na sexta casa determina o resultado sozinha e é ela que
reproduz os preços publicados.

Os testes passam a comparar a biblioteca com três planilhas calculadas pelo Excel e
com os PUs da ANBIMA desde 2020. Casos, exceções e limites estão em
[Equivalência com o Excel](referencias/metodologia-calculo-tpf-stn.md#equivalencia-com-o-excel),
na metodologia.

## Taxa de -100% ou menos

Uma taxa menor ou igual a -100% não tem preço. O resultado dependia do título: LTN,
LFT e NTN-B Principal lançavam exceção, e os títulos com cupom devolviam `Infinity` com
a taxa exata de -100%. Agora todos devolvem `Decimal('NaN')`:

```python
yd.ltn.pu("31-05-2024", "01-01-2030", -1.0)
# antes: ZeroDivisionError
# agora: Decimal('NaN')
```

## Desempenho

Tempo por chamada, em microssegundos, medido na mesma máquina com a versão 0.67.8 e
com esta versão:

| Chamada | 0.67.8 | 0.67.9 | Ganho |
|---|---:|---:|---:|
| `yd.ntnc.taxa_curva_zero`, vencimento em 2031 | 2.434 | 231 | 10,5× |
| `yd.ntnb1.taxa_curva_zero`, Educa+ 2040 | 2.821 | 401 | 7,0× |
| `yd.ntnb1.taxa_curva_zero`, Renda+ 2084 | 2.867 | 456 | 6,3× |
| `yd.ntnc.cotacao`, vencimento em 2031 | 69 | 12 | 5,6× |
| `yd.ntnb.cotacao`, vencimento em 2035 | 70 | 16 | 4,3× |
| `yd.ntnf.pu`, vencimento em 2035 | 72 | 18 | 4,1× |
| `yd.ntnb1.cotacao`, Educa+ 2040 | 143 | 42 | 3,4× |
| `yd.ntnb.taxa`, vencimento em 2035 | 66 | 26 | 2,5× |
| `yd.ntnf.taxa`, vencimento em 2035 | 69 | 33 | 2,1× |
| `yd.ntnb.cotacao`, vencimento em 2060 | 83 | 49 | 1,7× |
| `yd.ntnf.taxas_zero_forwards` | 943 | 699 | 1,3× |

### Racional

Um título tem poucos fluxos, e criar séries do Polars para somá-los custava mais que a
própria conta. A soma passa a ser feita em listas.

A busca de taxa troca a bisseção pelo método de Ridders, que chega à raiz com menos
avaliações do preço e mantém a mesma tolerância, de `1e-12`. Por isso `taxa`,
`rentabilidade`, `premio_limpo` e as curvas zero podem mudar nos últimos dígitos.

## Documentação

- As páginas e docstrings de `yd.du` informam a fonte dos feriados: a
  [lista de feriados nacionais da ANBIMA](https://www.anbima.com.br/feriados/feriados.asp),
  na versão atual e na anterior a 26/12/2023. As datas não mudam.
- O [notebook do Colab](https://colab.research.google.com/github/crdcj/PYield/blob/main/examples/pyield_quickstart.ipynb)
  volta a rodar: ainda usava `yd.vna`, removido na 0.67.0.

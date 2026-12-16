# Novidades na versão 0.67.2

O truncamento de valores em `float` nos cálculos de títulos públicos passa a ler
o número com 15 dígitos significativos antes de truncar, como o `TRUNC` do
Excel. Uma taxa em `float` obtida por uma conta deixa de perder uma unidade da
oitava casa decimal.

Não há mudança incompatível: nenhuma função, assinatura, coluna ou tipo
existente foi alterado.

## Taxa em `float` obtida por uma conta

A metodologia da STN trunca a taxa em seis casas percentuais, ou oito casas na
forma decimal. Um `float` quase nunca representa um decimal de forma exata, e
uma conta simples pode cair no `float` vizinho:

```python
>>> 0.1004
0.1004
>>> 10.04 / 100
0.10039999999999999
```

Até a versão anterior, o segundo valor era truncado para `0.10039999`, e o PU
saía diferente na quinta casa:

```python
yd.ltn.pu("05-07-2024", "01-01-2030", 10.04 / 100)
# antes: Decimal('593.540586')
# agora: Decimal('593.540556'), igual ao resultado com "10.04%"
```

O caso atingia cerca de 13% das taxas de quatro casas percentuais obtidas por
`percentual / 100` e 22% das obtidas por `taxa + 0.0001`. Taxas informadas em
texto percentual, em `Decimal` ou digitadas diretamente como `float` já eram
truncadas corretamente e não mudam.

A correção vale para os cálculos de PU e cotação de LTN, LFT, NTN-B, NTN-C e
NTN-F, e para os demais truncamentos escalares de taxa, VNA, cotação e PU.

## Regra dos 15 dígitos significativos

Quinze dígitos significativos são a precisão que um `float` garante. A regra foi
conferida no Excel, e o critério de aplicação está descrito em
[Truncamento de valores em ponto flutuante](referencias/metodologia-calculo-tpf-stn.md#truncamento-de-valores-em-ponto-flutuante).

Entradas em `Decimal` ou em percentual textual continuam sendo truncadas
exatamente como informadas. Nenhum resultado dos testes e exemplos existentes
mudou.

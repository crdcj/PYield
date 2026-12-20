# Novidades na versão 0.67.4

As funções escalares de dias úteis e de títulos públicos ficam de dezenas a
centenas de vezes mais rápidas, e `yd.futuro.historico`, cerca de três vezes. A
versão também corrige a leitura de datas com ano de dois dígitos e de data e
hora com fuso, e passa a devolver `NaN` quando uma taxa fora do domínio leva o
desconto para fora do alcance do `float`.

Não há mudança incompatível: nenhuma função, assinatura, coluna ou tipo
existente foi alterado. Preços, cotações e taxas oficiais não mudam.

## Desempenho

Tempo por chamada, em microssegundos, medido na mesma máquina com a versão 0.67.3
e com esta versão:

| Chamada | 0.67.3 | 0.67.4 | Ganho |
|---|---:|---:|---:|
| `yd.du.contar` com duas datas | 850 | 1,8 | 466× |
| `yd.du.deslocar` com uma data | 767 | 2,1 | 365× |
| `yd.du.contar` com 11 mil datas | 34.488 | 524 | 66× |
| `yd.ltn.pu` | 868 | 5,8 | 150× |
| `yd.ntnf.pu` | 1.882 | 150 | 13× |
| `yd.ntnb.cotacao` | 1.884 | 150 | 13× |
| `yd.ntnf.taxa` | 78.742 | 115 | 687× |
| `yd.ntnb.taxa` | 75.449 | 110 | 687× |
| `yd.ntnb.duration` | 1.836 | 28 | 67× |
| `yd.ntnf.dv01` | 3.613 | 29 | 127× |
| `yd.futuro.historico` com uma data de DI1 | 7.968 | 2.513 | 3× |

O tempo de `yd.futuro.historico` não inclui o download do dataset, que é feito
uma vez por sessão.

### Racional

Um título tem poucos fluxos: dezenas, e no máximo cerca de 240 na NTN-B1. As
funções escalares montavam um DataFrame ou uma expressão do Polars para cada
data, cada contagem de dias úteis e cada fluxo. Nesse tamanho, o custo fixo de
cada operação do Polars domina o cálculo. A biblioteca passa a usar Python puro
nesses caminhos e mantém o Polars onde há colunas de verdade:

- **Dias úteis**: os feriados são montados uma vez, no import. Com datas
  escalares, `yd.du.contar`, `yd.du.deslocar` e `yd.du.eh_dia_util` contam em
  Python sobre os feriados em dia de semana, com a mesma semântica do Polars.
  Com coleções, o calendário `"auto"` calcula a operação com cada lista de
  feriados e escolhe o resultado por linha, em vez de montar uma lista por
  linha.
- **Conversão de datas**: o que já é `date` ou Series `Date` é devolvido
  direto, e texto exatamente em `DD-MM-YYYY`, `DD/MM/YYYY` ou `YYYY-MM-DD` é
  convertido sem passar pelo Polars.
- **Títulos**: fluxos e prazos são montados em listas, uma vez por chamada. As
  buscas de raiz de `taxa`, `rentabilidade` e `premio_limpo` deixam de refazer
  as datas de pagamento e a contagem de dias úteis a cada avaliação, e
  `duration` e `dv01` reaproveitam os mesmos fluxos nas duas reprecificações.
  O DataFrame público de `fluxos_caixa` continua com o mesmo esquema.
- **Histórico de futuros**: o dataset é filtrado primeiro pelas datas pedidas;
  o contrato é filtrado depois, sobre poucas linhas, e não por texto no dataset
  inteiro.

A regra de soma da STN, com o prazo truncado em 14 casas e cada valor presente
arredondado em 10, continua em Series do Polars, num lugar só. Por isso o preço
oficial é o mesmo: não houve diferença em 360.001 preços e cotações nem em
16.000 taxas, rentabilidades e prêmios conferidos contra a versão anterior.

### Diferenças no último bit

Cálculos analíticos, que não seguem a regra de arredondamento da STN, passam a
somar em Python em vez de no Polars. A ordem da soma muda o último bit de alguns
resultados:

```python
yd.ntnb.duration("23-08-2024", "15-08-2060", "6.1005%")
# antes: 15.08305431313046
# agora: 15.083054313130466
```

Em `yd.ntnf.taxas_zero`, 525 de 6.672 taxas conferidas mudam em até `4,4e-16`.
A `duration` e o `prazo_medio` das NTN-F em `yd.tpf.leiloes` mudam na mesma
ordem de grandeza.

## Datas com ano de dois dígitos

Datas em texto passam a aceitar ano de dois dígitos (`DD-MM-YY` e `DD/MM/YY`),
lido sempre como dia, mês e ano: `00` a `69` vira 2000 a 2069, e `70` a `99`,
1970 a 1999. Os formatos com ano de quatro dígitos deixam de aceitar ano mais
curto:

```python
yd.du.contar("05-07-24", "05-07-2024")
# antes: contava desde o ano 24
# agora: 0
```

Do mesmo modo, `"31-02-24"` era lido como 24/02/0031, no formato ISO, e
`"05-07-202"`, como o ano 202. Agora o primeiro é uma data inválida e o segundo
não é aceito.

## Data e hora com fuso

Data e hora valem pela data no horário de Brasília. Sem fuso, presume-se que já
estão em Brasília, e vale a data escrita, como antes. Com fuso explícito
(`datetime` com `tzinfo`, coluna `Datetime` com fuso ou texto com deslocamento),
o momento é levado ao horário de Brasília antes de tirar a data. Antes, um
`datetime` com deslocamento fixo era convertido para UTC: sexta-feira às 23:59
em `-03:00` virava sábado. As regras estão em
[Datas e ausência de dados](quickstart.md#datas-e-ausencia-de-dados).

## Deslocamento em dias úteis

`yd.du.deslocar` e `yd.du.deslocar_expr` aceitam todos os tipos inteiros. Antes,
`Int8`, `Int16`, `UInt8` e `UInt16` falhavam. Booleano, número decimal (mesmo
`1.0`) e texto geram `TypeError` com mensagem clara, em vez do erro interno do
Polars.

## `NaN` fora do alcance do `float`

A convenção das funções de cálculo é devolver `NaN` no escalar e `NaN` na linha
afetada da expressão. Com taxas fora do domínio (menores ou iguais a `-1`, ou
tão grandes que o fator de desconto estoura), algumas funções fugiam dela:

- `yd.ltn.dv01` devolvia número complexo com taxa abaixo de `-1` e levantava
  `ZeroDivisionError` ou `OverflowError`; `yd.ntnbp.dv01` devolvia número
  complexo, `1000.0` com taxa `-1` e levantava `OverflowError`;
- `yd.ltn.dv01_expr` levantava erro e derrubava a coluna inteira por causa de
  uma única linha;
- `duration` e `dv01` de NTN-F e NTN-B devolviam valores finitos sem sentido
  com taxa muito alta, como `0.0` no DV01 da NTN-F, e `inf` no DV01 da NTN-F
  com taxa `-1`;
- `yd.ntnf.rentabilidade` com taxa DI menor que `-1` levantava `SchemaError`;
- `yd.ntnf.taxas_zero` com taxa de LTN igual a `-1` devolvia `-1.0`.

Todos esses casos passam a devolver `NaN`, e numa expressão só a linha afetada
fica `NaN`. Resultados de entradas válidas não mudam.

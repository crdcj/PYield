::: pyield.lft

## VNA

O valor nominal atualizado (VNA) da LFT fica em `yd.lft.vna`. Parte de R$ 1.000
na data-base, 01/07/2000, e acumula a Selic a cada dia útil. O Banco Central
publica o VNA-base, que vige por um dia útil: do dia útil informado até o dia
útil seguinte, com início inclusivo e fim exclusivo. Fim de semana e feriado
pertencem à vigência aberta no dia útil anterior.

A data de vigência é o dia em que o VNA vige, o parâmetro `data` de `valor`. A
data a que os dados de uma fonte se referem, chamada data de referência no
restante da biblioteca, não é usada aqui. O arquivo do Banco Central gerado em
11/12/2026 traz o VNA com data de vigência em 14/12/2026; a consulta recebe a
data de vigência e localiza o arquivo.

`vigencia(data)` retorna o início inclusivo e o fim exclusivo da vigência do
VNA, sem consultar a rede.

```python
import pyield as yd

valor = yd.lft.vna.valor("03-06-2024")  # Decimal('14903.011480')
projecao = yd.lft.vna.projetado(vna_base=19905.773236, selic="13.65%")
```

A LFT não tem histórico mensal, último VNA-base, VNA realizado nem contexto da
vigência: o VNA vem de um arquivo diário do Banco Central e a projeção recebe a
Selic diretamente.

Os cálculos de VNA retornam `Decimal` e aplicam os truncamentos e
arredondamentos da metodologia. `calcular_base` faz a conta em `Decimal`, com 28
dígitos de precisão. `projetado` usa ponto flutuante e reproduz o Excel, como
descreve a [metodologia](referencias/metodologia-calculo-tpf-stn.md#equivalencia-com-o-excel).

### Consulta

`valor(data)` recebe a data de vigência e busca internamente o arquivo do dia
útil anterior. Em dia não útil, vale o VNA do dia útil seguinte: sábado
01/06/2024 retorna o mesmo valor de 03/06/2024. O VNA de hoje fica disponível
durante todo o dia, porque vem do arquivo do dia útil anterior. O do próximo
dia útil só existe depois que o BCB gera o arquivo de hoje, à noite; até lá, o
retorno é `Decimal('NaN')`. O mesmo vale para datas anteriores ao acervo do
BCB, que começa em 2004, e para lacunas do acervo. As datas até 09/05/2008
mantêm as oito casas publicadas pela fonte.

O cabeçalho do arquivo informa a data de vigência, conferida com a data
consultada. Se o calendário de dias úteis da biblioteca divergir do calendário
do BCB a ponto de selecionar o arquivo de outro dia, a consulta gera
`ValueError`, em vez de retornar o VNA errado.

As consultas não mantêm cache entre chamadas. Cada consulta realiza um novo
download; a aplicação decide se quer armazenar e reutilizar os resultados.

### Projeção

A projeção não recebe data: recebe o VNA-base, a Selic anual em `selic`, em
formato decimal ou percentual explícito, e a quantidade de dias úteis de
acruamento em `dias_uteis`, que por padrão é 1. Com mais de um dia útil, a taxa
é mantida constante, em base 252. O retorno é `Decimal`.

### Selic e fator diário

O VNA da LFT acumula, a cada dia útil, o fator diário da Selic Over. Esse fator
sai de uma única série, a SGS 1178, retornada por `yd.selic.over`: a taxa
anual em base 252, com duas casas, elevada a `1/252` e arredondada em oito
casas.

```text
fator_diario = A8((1 + selic_anual) ** (1 / 252))
```

| Série | Conteúdo | Papel no VNA da LFT |
|---|---|---|
| SGS 1178 | Selic Over anual, % a.a., duas casas | Dado primário: dela sai o fator diário |
| SGS 11 | Selic Over diária, % a.d., seis casas | O mesmo fator já convertido; não acrescenta informação |
| SGS 432 | Meta Selic definida pelo Copom | Não entra no VNA; serve a cenários (`yd.selic.meta`) |

`13,65%` ao ano corresponde ao fator `1,00050788`, exatamente a taxa de
`0,050788%` ao dia publicada pela SGS 11. De 03/07/2000 a 11/12/2026, o fator
da SGS 11 sempre coincidiu com a taxa anual da SGS 1178 convertida dessa forma.
O arredondamento em oito casas é obrigatório: capitalizar a taxa anual sem ele
não reproduz o VNA publicado.

A relação entre taxa e índice é a inversa da NTN-B e da NTN-C:

| Título | Dado primário | Dado derivado | Onde se perde precisão |
|---|---|---|---|
| NTN-B e NTN-C | Número-índice do IPCA ou do IGP-M | Taxa mensal arredondada | Na taxa, que não reconstrói o índice |
| LFT | Selic anual de duas casas | Fator diário de oito casas | No VNA publicado, truncado em seis casas |

Por isso há dois usos distintos:

- **Do VNA publicado ao dia útil seguinte:** `projetado` com a Over do dia.
  Como o VNA de partida já está truncado e o Banco Central acumula o fator
  desde a data-base sem truncar o VNA a cada dia, o resultado fica uma
  unidade abaixo do oficial na sexta casa em cerca de metade dos dias úteis,
  nunca acima nem por mais de uma unidade. Não é erro da fórmula: a fração
  descartada no truncamento não pode ser recuperada a partir do VNA
  publicado, de modo que nenhuma fórmula que parta dele acerta sempre.
  Partir do VNA oficial não acumula a perda, nem com `dias_uteis` maior que
  1, porque a função não trunca entre os dias; usar a projeção de um dia como
  VNA-base do dia seguinte acumula.
- **Reconstrução exata desde a origem:** `calcular_base` com o fator acumulado
  desde 01/07/2000, formado pelos fatores de todos os dias úteis, como em
  [Cálculo a partir da origem](#calculo-a-partir-da-origem). Encadear VNAs
  truncados acumula a perda.

```python
# VNA de 18/09/2026 e Selic Over de 18/09/2026 (SGS 1178)
yd.lft.vna.projetado(vna_base=19905.773236, selic="13.65%")
# Decimal('19915.882980'), o VNA publicado pelo BCB para 21/09/2026
```

O VNA de um dia útil acumula a Selic do dia útil anterior. Com a Over desse dia
já divulgada, `projetado` com `dias_uteis=1` reproduz o VNA oficial do dia útil
seguinte, salvo a unidade na sexta casa descrita acima. A projeção propriamente
dita existe apenas para taxas ainda não divulgadas: dias úteis futuros, sob a
hipótese de taxa constante, ou uma janela que atravessa uma reunião do Copom,
em que a taxa informada é um cenário.

### Cálculo a partir da origem

`calcular_base` calcula o VNA diário da LFT com o fator Selic acumulado desde
01/07/2000. A base original de R$ 1.000 é uma constante interna; o usuário
fornece apenas o fator acumulado, já pronto: a função não busca nem acumula as
taxas diárias e não consulta a rede. Aceita `float` ou `Decimal` e retorna
`Decimal` com seis casas.

O fator abaixo é o produtório dos fatores diários da Selic desde 01/07/2000
até 31/05/2024, inclusive. Os fatores obtidos da SGS 1178 e os da SGS 11
produzem o mesmo valor. Ele já incorpora toda a acumulação; uma taxa diária ou
anual isolada não é essa entrada.

```python
fator_acumulado = 14.903011480282196
nova_base = yd.lft.vna.calcular_base(fator_acumulado)
# Decimal('14903.011480')
assert nova_base == yd.lft.vna.valor("03-06-2024")
```

O arquivo APC238 gerado em 31/05/2024 informa o VNA válido para 03/06/2024,
próximo dia útil. A consulta `valor` recebe a data de vigência e busca o
arquivo do dia útil anterior; o fator acumulado para uma data de vigência
inclui as taxas até esse dia útil anterior. A função de cálculo não seleciona
datas nem consulta relatórios automaticamente.

A sequência é `T6(1000 * A16(fator_acumulado))`: arredonda o fator em dezesseis
casas (meio para cima) e trunca o VNA em seis. O registro da reconstrução e das
datas da LFT está na
[metodologia complementar](referencias/metodologia-calculo-letras-notas-stn.md#conferencia-da-reconstrucao-desde-a-origem).

### Referência

::: pyield.lft.vna
    options:
      heading_level: 4

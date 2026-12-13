# Valor nominal atualizado

## Vocabulário

| Termo | Significado |
|---|---|
| Data-base | Origem do título, quando o VNA era R$ 1.000: 15/07/2000 na NTN-B e 01/07/2000 na LFT e na NTN-C (03/12/1999 nas séries de 2002 e 2006). Não nomeia outra data neste módulo. |
| VNA-base | VNA publicado pela fonte, que abre uma vigência: Tesouro Nacional para NTN-B e NTN-C, Banco Central para LFT. |
| Vigência | Período em que um VNA-base vige: do dia 15 ao dia 15 seguinte na NTN-B, do primeiro dia do mês ao do mês seguinte na NTN-C e um dia útil na LFT. O início é inclusivo e o fim, exclusivo. |
| Data de vigência | Dia em que o VNA vige. É o parâmetro `data` de `valor`: qualquer dia na NTN-B e na NTN-C; na LFT, o dia útil informado no arquivo do Banco Central. |

A data a que os dados de uma fonte se referem, chamada data de referência no
restante da biblioteca, não faz parte desse vocabulário. O arquivo do Banco
Central gerado em 11/12/2026 traz o VNA da LFT com data de vigência em
14/12/2026; a consulta recebe a data de vigência e localiza o arquivo.

A função `yd.vna.vigencia(titulo, data)` retorna o início inclusivo e o fim
exclusivo da vigência do VNA, sem consultar a rede. Na NTN-B e na NTN-C, essas
datas permitem selecionar a base e a projeção mensal na aplicação, inclusive
quando operação e liquidação pertencem a vigências diferentes.

- NTN-B: dia 15 até o dia 15 seguinte.
- NTN-C: primeiro dia do mês até o primeiro dia do mês seguinte.
- LFT: um dia útil até o dia útil seguinte. Fim de semana e feriado pertencem
  à vigência aberta no dia útil anterior.

A aplicação fornece o VNA ao calcular o preço completo dos títulos indexados:

```python
cotacao = yd.ntnb.cotacao("14-08-2026", "15-08-2026", 0.132098)
pu = yd.ntnb.pu(4742.6373, cotacao)
# Decimal('4880.439369')
```

A seleção do VNA oficial ou projetado permanece explícita no consumidor.

## Consulta por título

```python
import pyield as yd

ultimo = yd.vna.ultimo("NTN-B")  # DataFrame com data e VNA publicados
historico = yd.vna.historico("NTN-C", vencimento="01-01-2031")
valor = yd.vna.valor("NTN-B", "15-12-2025")
projecao_ntnb = yd.vna.projetado("NTN-B", "30-06-2026", 4731.856412, "0.45%")
projecao_lft = yd.vna.projetado("LFT", vna_base=19905.773236, selic="13.65%")
```

`projetado` é a operação comum de projeção para todos os títulos. Para NTN-B e
NTN-C, `inflacao` representa a variação mensal e aceita `float` ou `Decimal`
em unidade decimal (`0.0045`) ou string percentual (`"0.45%"` ou `"0,45%"`).

Para LFT, a projeção não recebe data: recebe o VNA-base, a Selic anual em
`selic`, em formato decimal ou percentual explícito, e a quantidade de dias
úteis de acruamento em `dias_uteis`, que por padrão é 1. Com mais de um dia
útil, a taxa é mantida constante. O retorno é `Decimal`. A taxa a informar e
sua conversão no fator diário estão em
[Selic e fator diário da LFT](#selic-e-fator-diario-da-lft).

Todos os cálculos de VNA, inclusive o genérico `calcular_vna`, usam `Decimal`
com 28 dígitos de precisão e retornam `Decimal`, para aplicar exatamente os
truncamentos e arredondamentos da metodologia (fator do IPCA T-16, pró-rata
T-14, projeção A-2 percentual, equivalente a A-4 decimal, e VNA T-6).
Entradas `float` são convertidas pela sua
representação textual, de modo que `4731.856412` vira `Decimal('4731.856412')`.

`ultimo` retorna o último VNA-base de cada série; para NTN-C sem filtro de
vencimento, pode retornar mais de uma linha. Datas e valores permanecem juntos.
`historico` e `ultimo` retornam a coluna `vna` como `Decimal(18, 6)`,
preservando exatamente as seis casas publicadas pelo Tesouro Nacional. Uma
célula da planilha com data válida e valor ilegível gera erro, em vez de ser
descartada e alterar silenciosamente o pró-rata entre VNAs-base.
Não há projeção automática. A LFT não possui histórico mensal nem operação de
último VNA-base nessa API; sua projeção usa a quantidade de dias úteis
informada, base 252 e taxa anual constante dentro da mesma operação `projetado`.

Use apenas `yd.vna` para operações de VNA. Os aliases `vna`, `vnas`,
`vna_projetado` e `vigencia` foram removidos dos módulos dos títulos.
As implementações internas e suas metodologias foram preservadas.

### Selic e fator diário da LFT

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
  [LFT: VNA válido em 03/06/2024](#lft-vna-valido-em-03062024). Encadear VNAs
  truncados acumula a perda.

```python
# VNA de 18/09/2026 e Selic Over de 18/09/2026 (SGS 1178)
yd.vna.projetado("LFT", vna_base=19905.773236, selic="13.65%")
# Decimal('19915.882980'), o VNA publicado pelo BCB para 21/09/2026
```

O VNA de um dia útil acumula a Selic do dia útil anterior. Com a Over desse dia
já divulgada, `projetado` com `dias_uteis=1` reproduz o VNA oficial do dia útil
seguinte, salvo a unidade na sexta casa descrita acima. A projeção propriamente
dita existe apenas para taxas ainda não divulgadas: dias úteis futuros, sob a
hipótese de taxa constante, ou uma janela que atravessa uma reunião do Copom,
em que a taxa informada é um cenário.

## Cálculo do VNA a partir da origem

`yd.vna.calcular_base(titulo, indice_atual, vencimento=None)` calcula uma nova
base mensal da NTN-B ou NTN-C com o número-índice realizado do IPCA ou IGP-M,
respectivamente, ou o VNA diário da LFT com o fator Selic acumulado desde
01/07/2000. As bases originais e os índices iniciais são constantes internas.
O usuário fornece apenas o título e o índice ou fator novo; para NTN-C,
informa também o vencimento para selecionar a série.

A função não consulta a rede: pode ser usada assim que o IBGE ou a FGV divulgar
o índice, mesmo que o Tesouro ainda não tenha publicado o novo VNA. Aceita
`float` ou `Decimal` e retorna `Decimal` com seis casas. Para LFT, o fator
acumulado deve ser fornecido pronto; a função não busca nem acumula as taxas
diárias. `historico` e `ultimo` retornam apenas o que o Tesouro publicou, sem
preenchimento automático. `yd.vna.valor` usa essa mesma regra para a NTN-B e a
NTN-C depois do último VNA-base publicado, como descrito em
[VNA realizado](#vna-realizado).

O índice corresponde ao mês anterior ao início da nova vigência. Para NTN-B, a
vigência começa no dia 15; para NTN-C, no primeiro dia do mês. Os exemplos abaixo
conferem o cálculo com valores conhecidos publicados pelas fontes oficiais.

### NTN-B: base de 15/08/2026

```python
indice_atual = 7657.73  # Pode ser obtido com yd.ipca.indice("01-07-2026")
nova_base = yd.vna.calcular_base("NTN-B", indice_atual)  # 15/08/2026
# Decimal('4742.744422')
assert nova_base == yd.vna.valor("NTN-B", "15-08-2026")
```

### NTN-C: base de 01/10/2026, série de 2031

```python
indice_atual = 1225.846  # Pode ser obtido com yd.igpm.indice("01-09-2026")
# Base de 01/10/2026
nova_base = yd.vna.calcular_base("NTN-C", indice_atual, vencimento="01-01-2031")
# Decimal('6671.452284')
assert nova_base == yd.vna.valor("NTN-C", "01-10-2026", "01-01-2031")
```

Para NTN-C, o vencimento é obrigatório e a seleção usa seu ano. Os vencimentos
2005, 2008, 2011, 2017, 2021 e 2031 usam R$ 1.000 em 01/07/2000. Os de 2002 e
2006 incluem internamente o ajuste inicial da emissão de 03/12/1999, sem perda
de precisão intermediária. Um vencimento sem série conhecida retorna
`Decimal('NaN')`. Para NTN-B e LFT, omita o vencimento.

### LFT: VNA válido em 03/06/2024

O fator abaixo é o produtório dos fatores diários da Selic desde 01/07/2000
até 31/05/2024, inclusive. Os fatores obtidos da SGS 1178 e os da SGS 11
produzem o mesmo valor. Ele já incorpora toda a acumulação; uma taxa diária ou
anual isolada não é essa entrada.

```python
fator_acumulado = 14.903011480282196
nova_base = yd.vna.calcular_base("LFT", fator_acumulado)
# Decimal('14903.011480')
assert nova_base == yd.vna.valor("LFT", "03-06-2024")
```

O arquivo APC238 gerado em 31/05/2024 informa o VNA válido para 03/06/2024,
próximo dia útil. A consulta `valor` recebe a data de vigência e busca o
arquivo do dia útil anterior; o fator acumulado para uma data de vigência
inclui as taxas até esse dia útil anterior. A função de cálculo não seleciona
datas nem consulta relatórios automaticamente.

### Precisão e referências

Para NTN-B e NTN-C, a sequência é `T6(vna_base * T16(indice_atual / indice_base))`: trunca o
fator acumulado em dezesseis casas e o VNA em seis, com precisão interna de
28 dígitos. Não arredonda o fator nem usa a taxa mensal percentual arredondada.
O cálculo da base não tem pró-rata de dias nem arredondamento de projeção.
Para LFT, a sequência é `T6(1000 * A16(fator_acumulado))`: arredonda o fator
em dezesseis casas (meio para cima) e trunca o VNA em seis. A base original
de R$ 1.000 também fica embutida na biblioteca.

Usar o VNA do mês anterior já truncado pode perder uma unidade na sexta casa;
encadear essas bases acumula a perda. Por isso, a base de partida para
reconstrução exata deve ser a original, selecionada pela biblioteca. Consulte
o registro da fórmula, da
validação histórica e da divergência identificada em fevereiro de 2014 na
[metodologia da STN](referencias/metodologia-calculo-tpf-stn.md#vna-base-mensal-da-ntn-b).
O valor calculado não substitui o VNA publicado: no início de uma vigência já
publicada, `yd.vna.valor` retorna o valor do Tesouro.
O registro da reconstrução e das datas da LFT está na
[metodologia complementar](referencias/metodologia-calculo-letras-notas-stn.md#conferencia-da-reconstrucao-desde-a-origem).

## VNA realizado

`yd.vna.valor` aplica a mesma regra à NTN-B e à NTN-C. No início de uma
vigência publicada, retorna o VNA-base do Tesouro. Nas demais datas, calcula o
pró-rata do VNA do início da vigência com os números-índice realizados:

```text
fator = T16(indice_atual / indice_anterior)
vna = T6(vna_base * fator ** T14(dias_corridos / dias_da_vigencia))
```

`indice_atual` é o número-índice do mês em que a vigência começa e
`indice_anterior`, o do mês anterior: IPCA do IBGE para a NTN-B e IGP-M da
série 28655 do SGS/BCB para a NTN-C. São os mesmos índices de
`yd.vna.contexto`. O VNA do fim da vigência não participa do cálculo, de modo
que o valor fica disponível assim que o índice é divulgado, antes de o Tesouro
publicar o VNA-base seguinte.

Depois do último VNA-base publicado, o VNA do início da vigência é calculado
com `indice_anterior`, pela regra de `calcular_base`. É o mesmo número-índice
nas duas etapas: ele determina a base mensal e o pró-rata.

```python
# Em 01/12/2026, o Tesouro ainda não havia publicado o VNA de 01/12/2026;
# o IGP-M de novembro foi divulgado em 27/11/2026.
yd.vna.valor("NTN-C", "27-11-2026", "01-01-2031")
# Decimal('6842.571445')
yd.vna.valor("NTN-C", "01-12-2026", "01-01-2031")
# Decimal('6853.846363')
```

Sem o número-índice realizado, o retorno é `Decimal('NaN')`: não há valor
realizado, e a alternativa é `projetado`, com uma inflação informada. O retorno
também é `Decimal('NaN')` antes do primeiro VNA-base publicado e quando o
início da vigência está ausente dentro do histórico publicado; uma lacuna na
planilha não é preenchida com valor calculado. Na NTN-C, a base também não é
calculada depois do ano de vencimento informado: uma série encerrada não
recebe VNAs-base novos.

A razão entre dois VNAs publicados não substitui a razão entre os índices:
cada VNA já está truncado em seis casas, e o pró-rata calculado com essa razão
difere em uma unidade na sexta casa em cerca de um a cada seis dias.

### Cálculo com entradas próprias

`yd.vna.realizado(titulo, data, vna_base, indice_anterior, indice_atual)` faz o
mesmo cálculo sem consultar a rede. Use-a quando o VNA-base e os números-índice
vêm de fontes ou caches da aplicação, ou quando a base foi informada pelo
usuário. Os índices são os das colunas `indice_anterior` e `indice_atual` de
`yd.vna.contexto`.

```python
yd.vna.realizado("NTN-B", "13-08-2026", 4739.424756, 7652.37, 7657.73)
# Decimal('4742.530180')
yd.vna.realizado("NTN-C", "27-11-2026", 6769.735230, 1243.905, 1259.360)
# Decimal('6842.571445')
```

`realizado` recebe números-índice e `projetado` recebe uma taxa de inflação. A
escolha entre as duas é a escolha entre o valor realizado e um cenário: com o
índice da competência divulgado, use `realizado`; antes disso, `projetado`.

## Interpolação e projeção

`calcular_vna` recebe um DataFrame porque trabalha sobre uma série de pontos:
retorna o ponto publicado na data ou seleciona os dois pontos que a cercam
e calcula o pró-rata. Não exige ordenação prévia nem usa necessariamente o último
VNA da série. Para NTN-C, filtre o vencimento para não misturar séries.

```python
referencias = yd.vna.historico("NTN-C", vencimento="01-01-2031")
valor = yd.vna.calcular_vna(referencias, "16-12-2025")
# Decimal('6449.641358')
```

O VNA de entrada pode ser `float`; não é necessário construir objetos `Decimal`.
A data da consulta aceita os formatos brasileiros `DD-MM-YYYY` e `DD/MM/YYYY`,
além de `YYYY-MM-DD` e objetos de data. No DataFrame, a coluna `data` deve ser
do tipo Polars `Date`, como já vem de `historico`. O retorno permanece `Decimal`.

O parâmetro opcional `fator_variacao` substitui a razão entre os dois VNAs,
mas ainda exige os dois pontos para determinar o intervalo. É um fator
multiplicativo: `1.0045` representa alta de 0,45%. A função retorna
`Decimal('NaN')` fora do intervalo publicado, mesmo com esse fator informado.
Para NTN-B e NTN-C, prefira `yd.vna.valor` para obter o VNA realizado: ela usa
os números-índice do IPCA ou do IGP-M e os truncamentos próprios desse cálculo,
em vez de inferir o fator pela razão entre VNAs publicados.

Para projetar, use `projetado`, que já recebe um VNA-base escalar. Se a base vem
do histórico, selecione o VNA do **início da vigência da data-alvo**.
Ele só coincide com o último VNA publicado quando esse último VNA é
o do início da vigência desejada. Por exemplo, em um cenário de inflação de 0,45%:

```python
data = "30-06-2026"
inicio, fim = yd.vna.vigencia("NTN-B", data)
referencias = yd.vna.historico("NTN-B")
base = referencias.filter(pl.col("data") == inicio).item(0, "vna")
valor = yd.vna.projetado("NTN-B", data, base, "0.45%")
# Decimal('4742.491138')
```

O exemplo pressupõe que o VNA-base está disponível no histórico.
Se o VNA da próxima vigência já tiver sido publicado, os dias anteriores a
ela continuam pertencendo à vigência anterior. Para calcular esses dias com
a inflação realizada, use `yd.vna.valor`, que consulta os números-índice do
IPCA ou do IGP-M. `projetado` aplica as regras de arredondamento da inflação projetada
e não substitui esse cálculo realizado a partir dos números-índice.

## Migração da data da LFT

`yd.vna.valor("LFT", data)` recebia a data do arquivo diário do Banco Central,
que traz o VNA válido no dia útil seguinte. Agora recebe a data de vigência,
o dia em que o VNA vige, como nos demais títulos, e busca internamente o
arquivo do dia útil anterior.

A chamada antiga continua aceita e passa a retornar o VNA de um dia útil antes,
sem erro. Remova o deslocamento manual de quem consulta pela liquidação:

```python
# Antes: data do arquivo.
yd.vna.valor("LFT", yd.du.deslocar(data_liquidacao, -1))
yd.vna.valor("LFT", "31-05-2024")  # Decimal('14903.011480')

# Agora: data de vigência.
yd.vna.valor("LFT", data_liquidacao)
yd.vna.valor("LFT", "03-06-2024")  # Decimal('14903.011480')
```

Em dia não útil, vale o VNA do dia útil seguinte: sábado 01/06/2024 retorna o
mesmo valor de 03/06/2024. O VNA de hoje fica disponível durante todo o dia,
porque vem do arquivo do dia útil anterior. O do próximo dia útil só existe
depois que o BCB gera o arquivo de hoje, à noite; até lá, o retorno é
`Decimal('NaN')`. O mesmo vale para datas anteriores ao acervo do BCB, que
começa em 2004, e para lacunas do acervo: antes, a falta do arquivo gerava
`HTTPError`. As datas até 09/05/2008 mantêm as oito casas publicadas pela
fonte.

O cabeçalho do arquivo informa a data de vigência, conferida com a data
consultada. Se o calendário de dias úteis da biblioteca divergir do calendário
do BCB a ponto de selecionar o arquivo de outro dia, a consulta gera
`ValueError`, em vez de retornar o VNA errado.

## Migração da projeção da LFT

`yd.vna.projetado("LFT", ...)` recebia uma data, que não alterava o resultado:
a projeção sempre avançava um dia útil a partir do VNA-base. A data foi
removida e a quantidade de dias úteis passou a ser explícita em `dias_uteis`,
com padrão 1. Informar a data gera `ValueError`.

```python
# Antes
yd.vna.projetado("LFT", "21-09-2026", 19905.773236, selic="13.65%")
# Decimal('19915.882987')

# Agora
yd.vna.projetado("LFT", vna_base=19905.773236, selic="13.65%")
# Decimal('19915.882980')
yd.vna.projetado("LFT", vna_base=19905.773236, selic="13.65%", dias_uteis=3)
# Decimal('19936.117874')
```

O resultado muda na sexta casa porque a taxa anual passou a ser convertida no
fator diário arredondado em oito casas, como faz o Banco Central. Antes, a
capitalização usava a taxa anual sem esse arredondamento e não reproduzia o VNA
publicado. `selic` continua sendo a taxa anual. As projeções de NTN-B e NTN-C
não mudaram.

## Migração das entradas de inflação

O parâmetro `inflacao` de NTN-B e NTN-C em `yd.vna.projetado` recebia
números em percentual. Substitua `inflacao=0.45` por `inflacao="0.45%"`
ou `inflacao=0.0045` para manter a inflação mensal de 0,45%. Pelo contrato
atual, o número puro `0.45` representa 45%. Strings sem `%`, como `"0.45"`,
são rejeitadas. Os resultados e as regras de arredondamento do cálculo
permanecem iguais quando se informa a mesma inflação econômica.

## Contexto da vigência

As colunas de números-índice e as escalas decimais do contexto foram atualizadas
na [0.63.0](release-0.63.0.md#contexto-de-vna-com-numeros-indice).

`yd.vna.contexto` reúne os parâmetros disponíveis para uma vigência de NTN-B
ou NTN-C em um DataFrame com uma linha. Inclui as datas da vigência, os VNAs
publicados no início e no fim, os números-índice anterior e atual, a competência
da inflação, sua origem e situação (`realizado`, `projetado` ou `indisponivel`)
e uma lista de pendências.
Dados numéricos indisponíveis são nulos. Para NTN-C, informe `vencimento`.

```python
contexto = yd.vna.contexto("NTN-B", "30-06-2026")
contexto_ntnc = yd.vna.contexto(
    "NTN-C",
    "15-06-2026",
    vencimento="01-01-2031",
)
```

O contexto descreve os dados da vigência, incluindo a distinção entre taxa
mensal e nível do índice:

| Campo | Significado |
|---|---|
| `competencia_anterior` | Primeiro dia do mês anterior à `competencia` |
| `indice_anterior` | Número-índice de `competencia_anterior` |
| `indice_atual` | Número-índice de `competencia`, o mês do início da vigência |
| `origem_indice` | `IBGE` para IPCA ou `SGS/BCB` para IGP-M; nula se ambos os índices estiverem ausentes |
| `inflacao` | Taxa mensal publicada ou projeção informada, em unidade decimal |

Para NTN-B, uma data entre 15/07 e 14/08 seleciona os índices de junho e julho.
Para NTN-C, uma data de setembro seleciona os índices de agosto e setembro.
Os índices usam `Decimal(18, 2)` para IPCA e `Decimal(18, 3)` para IGP-M,
inclusive quando nulos. A cobertura dos números-índice do IGP-M começa em
agosto de 1994. Competências anteriores ficam nulas; no contexto de agosto
de 1994, `indice_anterior` é nulo e `indice_atual` pode trazer `100.000`.
Consulte o [corte histórico do IGP-M](igpm.md) para acessar o período anterior
diretamente na fonte.

```python
contexto = yd.vna.contexto("NTN-B", "30-06-2026")
indices = contexto.select(
    "competencia_anterior",
    "competencia",
    "indice_anterior",
    "indice_atual",
).row(0)
# (datetime.date(2026, 5, 1), datetime.date(2026, 6, 1),
#  Decimal('7640.15'), Decimal('7652.37'))
```

Os dois índices são consultados independentemente da taxa mensal e da publicação
do VNA final. Cada índice ausente fica nulo, sem estimativa por projeção ou por
razão entre VNAs. Na NTN-C, `origem_inflacao` e `origem_indice` identificam o
SGS/BCB, em séries distintas: a 189 para a taxa e a 28655 para os números-índice;
as séries podem ter disponibilidades diferentes.

A projeção opcional `inflacao_projetada` só é usada quando a taxa realizada
estiver indisponível. Esse parâmetro aceita as mesmas entradas de
`yd.vna.projetado`: `0.0045`, `Decimal("0.0045")`, `"0.45%"` ou `"0,45%"`
representam 0,45%. As entradas são convertidas para `Decimal` sem
arredondamento; a coluna `inflacao` permanece em unidade decimal e pode ser
passada diretamente a `yd.vna.projetado`. A inflação realizada usa quatro
casas decimais; a projeção preserva a escala informada. Sem inflação disponível,
a coluna usa escala 4. Essa compatibilidade de formato não torna os cálculos
equivalentes: `projetado` aplica o arredondamento de projeção e usa
`1 + inflacao`; o pró-rata realizado usa a razão entre os números-índice.
A taxa mensal arredondada pode perder precisão em relação a essa razão.
Para o VNA realizado, use `yd.vna.valor`, que aplica essa razão à NTN-B e à
NTN-C sem depender do VNA do fim da vigência.
O contexto não calcula o VNA nem busca projeções automaticamente.
Ele reflete os dados disponíveis no momento da consulta, sem reconstruir o
que era conhecido na data solicitada. Para comparar operação e liquidação,
consulte cada data e compare `inicio_vigencia`.

`situacao_inflacao` descreve somente a taxa mensal. `pendencias` mantém os
indicadores `vna_base_indisponivel` e `inflacao_indisponivel`, referentes à
projeção por taxa. Uma lista vazia não garante que os índices ou o VNA final
estejam disponíveis: verifique os campos correspondentes. Com os dois índices
disponíveis, `valor` calcula o VNA realizado sem aguardar o VNA final.
`calcular_vna` continua exigindo dois pontos para o pró-rata entre eles.

### Transição e atenção à divulgação

Cada data seleciona sua própria base, inclusive quando um fim de semana separa
operação e liquidação:

```python
d0 = yd.vna.contexto("NTN-B", "14-08-2026")
d1 = yd.vna.contexto("NTN-B", "17-08-2026")
mudou_vigencia = d0.item(0, "inicio_vigencia") != d1.item(0, "inicio_vigencia")
```

Os calendários permitem identificar projeções que merecem revisão, sem presumir
que o índice já foi publicado. Por exemplo, para NTN-C:

```python
data_operacao = yd.hoje()
contexto = yd.vna.contexto(
    "NTN-C",
    data_operacao,
    vencimento="01-01-2031",
    inflacao_projetada="0,45%",
)
agenda = yd.igpm.calendario(contexto.item(0, "competencia").year)
diagnostico = contexto.join(agenda, on="competencia", how="left").with_columns(
    revisar_projecao=(
        (pl.col("situacao_inflacao") == "projetado")
        & (pl.col("data_divulgacao") <= data_operacao)
    ).fill_null(False)
)
```

Compare a divulgação com a **data de operação**, mesmo quando o contexto descreve
a liquidação. D+1 não antecipa a publicação. Sem data oficial, o exemplo não
inventa um alerta. Mensagens, cores, janelas de proximidade e a decisão de impedir
uma precificação permanecem na aplicação. A inflação realizada pode estar
disponível antes do VNA final da vigência.

::: pyield.vna

## Atualização dos dados

As consultas às fontes externas não mantêm cache entre chamadas. Cada consulta
que precisa de dados externos realiza um novo download; a aplicação decide se
quer armazenar e reutilizar os resultados.

O parâmetro `atualizar` foi removido de `valor`, `historico`, `ultimo` e
`contexto`. Remova esse argumento das chamadas existentes.

A coluna `data` representa o início da vigência do VNA, não o horário do
download ou uma nova publicação. Um novo download pode retornar os mesmos dados.

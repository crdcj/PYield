::: pyield.ntnb

## VNA

O valor nominal atualizado (VNA) da NTN-B fica em `yd.ntnb.vna`. A NTN-B
Principal e a NTN-B1 usam o mesmo VNA, também exposto em `yd.ntnbp.vna` e
`yd.ntnb1.vna`.

| Termo | Significado |
|---|---|
| Data-base | Origem do título, 15/07/2000, quando o VNA era R$ 1.000. Não nomeia outra data nesta seção. |
| VNA-base | VNA publicado pelo Tesouro Nacional, que abre uma vigência. |
| Vigência | Período em que um VNA-base vige: do dia 15 ao dia 15 seguinte. O início é inclusivo e o fim, exclusivo. |
| Data de vigência | Dia em que o VNA vige. É o parâmetro `data` de `valor`: qualquer dia. |

A data a que os dados de uma fonte se referem, chamada data de referência no
restante da biblioteca, não faz parte desse vocabulário.

`vigencia(data)` retorna o início inclusivo e o fim exclusivo da vigência do
VNA, sem consultar a rede. Essas datas permitem selecionar a base e a projeção
mensal na aplicação, inclusive quando operação e liquidação pertencem a
vigências diferentes.

A aplicação fornece o VNA ao calcular o preço completo:

```python
cotacao = yd.ntnb.cotacao("14-08-2026", "15-08-2026", 0.132098)
pu = yd.ntnb.pu(yd.ntnb.vna.valor("14-08-2026"), cotacao)
# Decimal('4880.439369')
```

A seleção do VNA oficial ou projetado permanece explícita no consumidor.

O pró-rata do VNA segue a metodologia do Tesouro Nacional, em dias corridos. A
ANBIMA usa outra metodologia nos PUs indicativos: distribui a variação do IPCA
em dias úteis. Por isso, fora do início da vigência (dia 15), o PU
calculado com `yd.ntnb.vna` pode diferir do PU de `yd.tpf.taxas`, mesmo com a
mesma cotação.

### Consulta

```python
import pyield as yd

ultimo = yd.ntnb.vna.ultimo()  # DataFrame com data e VNA publicados
historico = yd.ntnb.vna.historico()
valor = yd.ntnb.vna.valor("15-12-2025")
projecao = yd.ntnb.vna.projetado("30-06-2026", 4731.856412, "0.45%")
```

Em `projetado`, `inflacao` representa a variação mensal e aceita `float` ou
`Decimal` em unidade decimal (`0.0045`) ou string percentual (`"0.45%"` ou
`"0,45%"`).

Os cálculos de VNA retornam `Decimal` e aplicam os truncamentos e
arredondamentos da metodologia: fator do IPCA T-16, pró-rata T-14, projeção A-2
percentual, equivalente a A-4 decimal, e VNA T-6. `calcular_base` faz a conta em
`Decimal`, com 28 dígitos de precisão. `realizado` e `projetado` usam ponto
flutuante e reproduzem o Excel, como descreve a
[metodologia](referencias/metodologia-calculo-tpf-stn.md#equivalencia-com-o-excel).

`ultimo` retorna o último VNA-base publicado. Datas e valores permanecem
juntos. `historico` e `ultimo` retornam a coluna `vna` como `Decimal(18, 6)`,
preservando exatamente as seis casas publicadas pelo Tesouro Nacional. Uma
célula da planilha com data válida e valor ilegível gera erro, em vez de ser
descartada e alterar silenciosamente o pró-rata entre VNAs-base. Não há
projeção automática.

As consultas às fontes externas não mantêm cache entre chamadas. Cada consulta
que precisa de dados externos realiza um novo download; a aplicação decide se
quer armazenar e reutilizar os resultados. A coluna `data` representa o início
da vigência do VNA, não o horário do download ou uma nova publicação. Um novo
download pode retornar os mesmos dados.

### Cálculo a partir da origem

`calcular_base` calcula uma nova base mensal com o número-índice realizado do
IPCA. A base original e o índice inicial são constantes internas; o usuário
fornece apenas o índice novo.

A função não consulta a rede: pode ser usada assim que o IBGE divulgar o
índice, mesmo que o Tesouro ainda não tenha publicado o novo VNA. Aceita
`float` ou `Decimal` e retorna `Decimal` com seis casas. `historico` e `ultimo`
retornam apenas o que o Tesouro publicou, sem preenchimento automático. `valor`
usa essa mesma regra depois do último VNA-base publicado, como descrito em
[VNA realizado](#vna-realizado).

O índice corresponde ao mês anterior ao início da nova vigência, que começa no
dia 15. O exemplo abaixo confere o cálculo com um valor publicado pelo Tesouro:

```python
indice_atual = 7657.73  # Pode ser obtido com yd.ipca.indice("01-07-2026")
nova_base = yd.ntnb.vna.calcular_base(indice_atual)  # 15/08/2026
# Decimal('4742.744422')
assert nova_base == yd.ntnb.vna.valor("15-08-2026")
```

A sequência é `T6(vna_base * T16(indice_atual / indice_base))`: trunca o fator
acumulado em dezesseis casas e o VNA em seis, com precisão interna de 28
dígitos. Não arredonda o fator nem usa a taxa mensal percentual arredondada. O
cálculo da base não tem pró-rata de dias nem arredondamento de projeção.

Usar o VNA do mês anterior já truncado pode perder uma unidade na sexta casa;
encadear essas bases acumula a perda. Por isso, a base de partida para
reconstrução exata deve ser a original, selecionada pela biblioteca. Consulte
o registro da fórmula, da validação histórica e da divergência identificada em
fevereiro de 2014 na
[metodologia da STN](referencias/metodologia-calculo-tpf-stn.md#vna-base-mensal-da-ntn-b).
O valor calculado não substitui o VNA publicado: no início de uma vigência já
publicada, `valor` retorna o valor do Tesouro.

### VNA realizado

No início de uma vigência publicada, `valor` retorna o VNA-base do Tesouro. Nas
demais datas, calcula o pró-rata do VNA do início da vigência com os
números-índice realizados do IPCA, divulgados pelo IBGE:

```text
fator = T16(indice_atual / indice_anterior)
vna = T6(vna_base * fator ** T14(dias_corridos / dias_da_vigencia))
```

`indice_atual` é o número-índice do mês em que a vigência começa e
`indice_anterior`, o do mês anterior. São os mesmos índices de `contexto`. O
VNA do fim da vigência não participa do cálculo, de modo que o valor fica
disponível assim que o índice é divulgado, antes de o Tesouro publicar o
VNA-base seguinte.

Depois do último VNA-base publicado, o VNA do início da vigência é calculado
com `indice_anterior`, pela regra de `calcular_base`. É o mesmo número-índice
nas duas etapas: ele determina a base mensal e o pró-rata.

Sem o número-índice realizado, o retorno é `Decimal('NaN')`: não há valor
realizado, e a alternativa é `projetado`, com uma inflação informada. O retorno
também é `Decimal('NaN')` antes do primeiro VNA-base publicado e quando o
início da vigência está ausente dentro do histórico publicado; uma lacuna na
planilha não é preenchida com valor calculado.

A razão entre dois VNAs publicados não substitui a razão entre os índices:
cada VNA já está truncado em seis casas, e o pró-rata calculado com essa razão
pode diferir em uma unidade na sexta casa.

`realizado(data, vna_base, indice_anterior, indice_atual)` faz o mesmo cálculo
sem consultar a rede. Use-a quando o VNA-base e os números-índice vêm de fontes
ou caches da aplicação, ou quando a base foi informada pelo usuário. Os índices
são os das colunas `indice_anterior` e `indice_atual` de `contexto`.

```python
yd.ntnb.vna.realizado("13-08-2026", 4739.424756, 7652.37, 7657.73)
# Decimal('4742.530180')
```

`realizado` recebe números-índice e `projetado` recebe uma taxa de inflação. A
escolha entre as duas é a escolha entre o valor realizado e um cenário: com o
índice da competência divulgado, use `realizado`; antes disso, `projetado`.

### Projeção a partir do histórico

Para projetar, use `projetado`, que já recebe um VNA-base escalar. Se a base vem
do histórico, selecione o VNA do **início da vigência da data-alvo**. Ele só
coincide com o último VNA publicado quando esse último VNA é o do início da
vigência desejada. Por exemplo, em um cenário de inflação de 0,45%:

```python
data = "30-06-2026"
inicio, fim = yd.ntnb.vna.vigencia(data)
referencias = yd.ntnb.vna.historico()
base = referencias.filter(pl.col("data") == inicio).item(0, "vna")
valor = yd.ntnb.vna.projetado(data, base, "0.45%")
# Decimal('4742.491138')
```

O exemplo pressupõe que o VNA-base está disponível no histórico. Se o VNA da
próxima vigência já tiver sido publicado, os dias anteriores a ela continuam
pertencendo à vigência anterior. Para calcular esses dias com a inflação
realizada, use `valor`, que consulta os números-índice do IPCA. `projetado`
aplica as regras de arredondamento da inflação projetada e não substitui esse
cálculo realizado a partir dos números-índice.

### Contexto da vigência

`contexto` reúne os parâmetros disponíveis para uma vigência em um DataFrame
com uma linha. Inclui as datas da vigência, os VNAs publicados no início e no
fim, os números-índice anterior e atual, a competência da inflação, sua origem
e situação (`realizado`, `projetado` ou `indisponivel`) e uma lista de
pendências. Dados numéricos indisponíveis são nulos.

```python
contexto = yd.ntnb.vna.contexto("30-06-2026")
```

O contexto descreve os dados da vigência, incluindo a distinção entre taxa
mensal e nível do índice:

| Campo | Significado |
|---|---|
| `competencia_anterior` | Primeiro dia do mês anterior à `competencia` |
| `indice_anterior` | Número-índice de `competencia_anterior` |
| `indice_atual` | Número-índice de `competencia`, o mês do início da vigência |
| `origem_indice` | `IBGE`; nula se ambos os índices estiverem ausentes |
| `inflacao` | Taxa mensal publicada ou projeção informada, em unidade decimal |

Uma data entre 15/07 e 14/08 seleciona os índices de junho e julho. Os índices
usam `Decimal(18, 2)`, inclusive quando nulos.

```python
contexto = yd.ntnb.vna.contexto("30-06-2026")
indices = contexto.select(
    "competencia_anterior",
    "competencia",
    "indice_anterior",
    "indice_atual",
).row(0)
# (datetime.date(2026, 5, 1), datetime.date(2026, 6, 1),
#  Decimal('7640.15'), Decimal('7652.37'))
```

Os dois índices são consultados independentemente da taxa mensal e da
publicação do VNA final. Cada índice ausente fica nulo, sem estimativa por
projeção ou por razão entre VNAs.

A projeção opcional `inflacao_projetada` só é usada quando a taxa realizada
estiver indisponível. Esse parâmetro aceita as mesmas entradas de `projetado`:
`0.0045`, `Decimal("0.0045")`, `"0.45%"` ou `"0,45%"` representam 0,45%. As
entradas são convertidas para `Decimal` sem arredondamento; a coluna `inflacao`
permanece em unidade decimal e pode ser passada diretamente a `projetado`. A
inflação realizada usa quatro casas decimais; a projeção preserva a escala
informada. Sem inflação disponível, a coluna usa escala 4. Essa compatibilidade
de formato não torna os cálculos equivalentes: `projetado` aplica o
arredondamento de projeção e usa `1 + inflacao`; o pró-rata realizado usa a
razão entre os números-índice. A taxa mensal arredondada pode perder precisão
em relação a essa razão. Para o VNA realizado, use `valor`, que aplica essa
razão sem depender do VNA do fim da vigência. O contexto não calcula o VNA nem
busca projeções automaticamente. Ele reflete os dados disponíveis no momento da
consulta, sem reconstruir o que era conhecido na data solicitada. Para comparar
operação e liquidação, consulte cada data e compare `inicio_vigencia`.

`situacao_inflacao` descreve somente a taxa mensal. `pendencias` mantém os
indicadores `vna_base_indisponivel` e `inflacao_indisponivel`, referentes à
projeção por taxa. Uma lista vazia não garante que os índices ou o VNA final
estejam disponíveis: verifique os campos correspondentes. Com os dois índices
disponíveis, `valor` calcula o VNA realizado sem aguardar o VNA final.

#### Transição e atenção à divulgação

Cada data seleciona sua própria base, inclusive quando um fim de semana separa
operação e liquidação:

```python
d0 = yd.ntnb.vna.contexto("14-08-2026")
d1 = yd.ntnb.vna.contexto("17-08-2026")
mudou_vigencia = d0.item(0, "inicio_vigencia") != d1.item(0, "inicio_vigencia")
```

O calendário do IPCA permite identificar projeções que merecem revisão, sem
presumir que o índice já foi publicado:

```python
data_operacao = yd.hoje()
contexto = yd.ntnb.vna.contexto(data_operacao, inflacao_projetada="0,45%")
agenda = yd.ipca.calendario(contexto.item(0, "competencia").year)
diagnostico = contexto.join(agenda, on="competencia", how="left").with_columns(
    revisar_projecao=(
        (pl.col("situacao_inflacao") == "projetado")
        & (pl.col("data_divulgacao") <= data_operacao)
    ).fill_null(False)
)
```

Compare a divulgação com a **data de operação**, mesmo quando o contexto
descreve a liquidação. D+1 não antecipa a publicação. Sem data oficial, o
exemplo não inventa um alerta. Mensagens, cores, janelas de proximidade e a
decisão de impedir uma precificação permanecem na aplicação. A inflação
realizada pode estar disponível antes do VNA final da vigência.

### Referência

::: pyield.ntnb.vna
    options:
      heading_level: 4

As funções `yd.ntnc.cotacao_curva_zero` e `yd.ntnc.taxa_curva_zero` recebem
uma curva fornecida pelo consumidor, com colunas `dias_uteis` e `taxa_zero`.
A primeira retorna a cotação em base 100 sem truncamento final; a segunda,
a TIR equivalente como `float`, sem arredondamento comercial. A biblioteca
não escolhe a curva de referência nem aplica piso de taxa ANBIMA.

::: pyield.ntnc

## VNA

O valor nominal atualizado (VNA) da NTN-C fica em `yd.ntnc.vna`. Cada série de
vencimento tem seu próprio VNA; por isso as funções recebem `data_vencimento`.

| Termo | Significado |
|---|---|
| Data-base | Origem do título, quando o VNA era R$ 1.000: 01/07/2000 (03/12/1999 nas séries de 2002 e 2006). Não nomeia outra data nesta seção. |
| VNA-base | VNA publicado pelo Tesouro Nacional, que abre uma vigência. |
| Vigência | Período em que um VNA-base vige: do primeiro dia do mês ao primeiro dia do mês seguinte. O início é inclusivo e o fim, exclusivo. |
| Data de vigência | Dia em que o VNA vige. É o parâmetro `data` de `valor`: qualquer dia. |

A data a que os dados de uma fonte se referem, chamada data de referência no
restante da biblioteca, não faz parte desse vocabulário.

`vigencia(data)` retorna o início inclusivo e o fim exclusivo da vigência do
VNA, sem consultar a rede. Essas datas permitem selecionar a base e a projeção
mensal na aplicação, inclusive quando operação e liquidação pertencem a
vigências diferentes.

O pró-rata do VNA segue a metodologia do Tesouro Nacional, em dias corridos. A
ANBIMA usa outra metodologia nos PUs indicativos: distribui a variação do IGP-M
em dias úteis. Por isso, fora do início da vigência (primeiro dia do mês), o PU
calculado com `yd.ntnc.vna` pode diferir do PU de `yd.tpf.taxas`, mesmo com a
mesma cotação.

### Consulta

```python
import pyield as yd

ultimo = yd.ntnc.vna.ultimo()  # DataFrame com data e VNA publicados
historico = yd.ntnc.vna.historico("01-01-2031")
valor = yd.ntnc.vna.valor("01-10-2026", "01-01-2031")
```

Em `projetado`, `inflacao` representa a variação mensal e aceita `float` ou
`Decimal` em unidade decimal (`0.0045`) ou string percentual (`"0.45%"` ou
`"0,45%"`).

Os cálculos de VNA retornam `Decimal` e aplicam os truncamentos e
arredondamentos da metodologia: fator do IGP-M T-16, pró-rata T-14, projeção A-2
percentual, equivalente a A-4 decimal, e VNA T-6. `calcular_base` faz a conta em
`Decimal`, com 28 dígitos de precisão. `realizado` e `projetado` usam ponto
flutuante e reproduzem o Excel, como descreve a
[metodologia](referencias/metodologia-calculo-tpf-stn.md#equivalencia-com-o-excel).

`ultimo` retorna o último VNA-base de cada série; sem filtro de vencimento,
pode retornar mais de uma linha. Datas e valores permanecem juntos.
`historico` e `ultimo` retornam a coluna `vna` como `Decimal(18, 6)`,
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
IGP-M. As bases originais e os índices iniciais são constantes internas; o
usuário fornece apenas o índice novo e o vencimento, que seleciona a série.

A função não consulta a rede: pode ser usada assim que a FGV divulgar o
índice, mesmo que o Tesouro ainda não tenha publicado o novo VNA. Aceita
`float` ou `Decimal` e retorna `Decimal` com seis casas. `historico` e `ultimo`
retornam apenas o que o Tesouro publicou, sem preenchimento automático. `valor`
usa essa mesma regra depois do último VNA-base publicado, como descrito em
[VNA realizado](#vna-realizado).

O índice corresponde ao mês anterior ao início da nova vigência, que começa no
primeiro dia do mês. O exemplo abaixo confere o cálculo com um valor publicado
pelo Tesouro, na série de 2031:

```python
indice_atual = 1225.846  # Pode ser obtido com yd.igpm.indice("01-09-2026")
# Base de 01/10/2026
nova_base = yd.ntnc.vna.calcular_base(indice_atual, "01-01-2031")
# Decimal('6671.452284')
assert nova_base == yd.ntnc.vna.valor("01-10-2026", "01-01-2031")
```

O vencimento é obrigatório e a seleção usa seu ano. Os vencimentos 2005, 2008,
2011, 2017, 2021 e 2031 usam R$ 1.000 em 01/07/2000. Os de 2002 e 2006 incluem
internamente o ajuste inicial da emissão de 03/12/1999, sem perda de precisão
intermediária. Um vencimento sem série conhecida retorna `Decimal('NaN')`.

A sequência é `T6(vna_base * T16(indice_atual / indice_base))`: trunca o fator
acumulado em dezesseis casas e o VNA em seis, com precisão interna de 28
dígitos. Não arredonda o fator nem usa a taxa mensal percentual arredondada. O
cálculo da base não tem pró-rata de dias nem arredondamento de projeção.

Usar o VNA do mês anterior já truncado pode perder uma unidade na sexta casa;
encadear essas bases acumula a perda. Por isso, a base de partida para
reconstrução exata deve ser a original, selecionada pela biblioteca. Consulte
o registro da fórmula e da validação histórica na
[metodologia da STN](referencias/metodologia-calculo-tpf-stn.md#vna-base-mensal-da-ntn-b).
O valor calculado não substitui o VNA publicado: no início de uma vigência já
publicada, `valor` retorna o valor do Tesouro.

### VNA realizado

No início de uma vigência publicada, `valor` retorna o VNA-base do Tesouro. Nas
demais datas, calcula o pró-rata do VNA do início da vigência com os
números-índice realizados do IGP-M, da série 28655 do SGS/BCB:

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

```python
# Em 01/12/2026, o Tesouro ainda não havia publicado o VNA de 01/12/2026;
# o IGP-M de novembro foi divulgado em 27/11/2026.
yd.ntnc.vna.valor("27-11-2026", "01-01-2031")
# Decimal('6842.571445')
yd.ntnc.vna.valor("01-12-2026", "01-01-2031")
# Decimal('6853.846363')
```

Sem o número-índice realizado, o retorno é `Decimal('NaN')`: não há valor
realizado, e a alternativa é `projetado`, com uma inflação informada. O retorno
também é `Decimal('NaN')` antes do primeiro VNA-base publicado e quando o
início da vigência está ausente dentro do histórico publicado; uma lacuna na
planilha não é preenchida com valor calculado. A base também não é calculada
depois do ano de vencimento informado: uma série encerrada não recebe
VNAs-base novos.

A razão entre dois VNAs publicados não substitui a razão entre os índices:
cada VNA já está truncado em seis casas, e o pró-rata calculado com essa razão
difere em uma unidade na sexta casa em cerca de um a cada seis dias.

`realizado(data, vna_base, indice_anterior, indice_atual)` faz o mesmo cálculo
sem consultar a rede. Use-a quando o VNA-base e os números-índice vêm de fontes
ou caches da aplicação, ou quando a base foi informada pelo usuário. Os índices
são os das colunas `indice_anterior` e `indice_atual` de `contexto`.

```python
yd.ntnc.vna.realizado("27-11-2026", 6769.735230, 1243.905, 1259.360)
# Decimal('6842.571445')
```

`realizado` recebe números-índice e `projetado` recebe uma taxa de inflação. A
escolha entre as duas é a escolha entre o valor realizado e um cenário: com o
índice da competência divulgado, use `realizado`; antes disso, `projetado`.

### Projeção a partir do histórico

Para projetar, use `projetado`, que já recebe um VNA-base escalar. Se a base vem
do histórico, selecione o VNA do **início da vigência da data-alvo**. Ele só
coincide com o último VNA publicado quando esse último VNA é o do início da
vigência desejada.

Se o VNA da próxima vigência já tiver sido publicado, os dias anteriores a ela
continuam pertencendo à vigência anterior. Para calcular esses dias com a
inflação realizada, use `valor`, que consulta os números-índice do IGP-M.
`projetado` aplica as regras de arredondamento da inflação projetada e não
substitui esse cálculo realizado a partir dos números-índice.

### Contexto da vigência

`contexto` reúne os parâmetros disponíveis para uma vigência em um DataFrame
com uma linha. Inclui as datas da vigência, os VNAs publicados no início e no
fim, os números-índice anterior e atual, a competência da inflação, sua origem
e situação (`realizado`, `projetado` ou `indisponivel`) e uma lista de
pendências. Dados numéricos indisponíveis são nulos. Informe
`data_vencimento`.

```python
contexto = yd.ntnc.vna.contexto("15-06-2026", "01-01-2031")
```

O contexto descreve os dados da vigência, incluindo a distinção entre taxa
mensal e nível do índice:

| Campo | Significado |
|---|---|
| `competencia_anterior` | Primeiro dia do mês anterior à `competencia` |
| `indice_anterior` | Número-índice de `competencia_anterior` |
| `indice_atual` | Número-índice de `competencia`, o mês do início da vigência |
| `origem_indice` | `SGS/BCB`; nula se ambos os índices estiverem ausentes |
| `inflacao` | Taxa mensal publicada ou projeção informada, em unidade decimal |

Uma data de setembro seleciona os índices de agosto e setembro. Os índices
usam `Decimal(18, 3)`, inclusive quando nulos. A cobertura dos números-índice
do IGP-M começa em agosto de 1994. Competências anteriores ficam nulas; no
contexto de agosto de 1994, `indice_anterior` é nulo e `indice_atual` pode
trazer `100.000`. Consulte o [corte histórico do IGP-M](igpm.md) para acessar o
período anterior diretamente na fonte.

Os dois índices são consultados independentemente da taxa mensal e da
publicação do VNA final. Cada índice ausente fica nulo, sem estimativa por
projeção ou por razão entre VNAs. `origem_inflacao` e `origem_indice`
identificam o SGS/BCB, em séries distintas: a 189 para a taxa e a 28655 para os
números-índice; as séries podem ter disponibilidades diferentes.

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

Cada data seleciona sua própria base. O calendário do IGP-M permite identificar
projeções que merecem revisão, sem presumir que o índice já foi publicado:

```python
data_operacao = yd.hoje()
contexto = yd.ntnc.vna.contexto(
    data_operacao,
    "01-01-2031",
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

Compare a divulgação com a **data de operação**, mesmo quando o contexto
descreve a liquidação. D+1 não antecipa a publicação. Sem data oficial, o
exemplo não inventa um alerta. Mensagens, cores, janelas de proximidade e a
decisão de impedir uma precificação permanecem na aplicação. A inflação
realizada pode estar disponível antes do VNA final da vigência.

### Referência

::: pyield.ntnc.vna
    options:
      heading_level: 4

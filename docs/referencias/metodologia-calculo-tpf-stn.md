# Metodologia de cálculo dos TPF — STN

Esta é a referência normativa adotada pelo PYield para a precificação dos
títulos públicos federais ofertados nos leilões primários.

## Documento

- Órgão: Secretaria do Tesouro Nacional (STN).
- Título: *Metodologia de Cálculo dos Títulos Públicos Federais Ofertados nos
  Leilões Primários*.
- [Publicação oficial no Tesouro Transparente](https://www.tesourotransparente.gov.br/publicacoes/metodologia-de-calculo-dos-titulos-da-divida-interna/2008/26).
- Data catalogada pelo Tesouro Transparente: 01/01/2008.
- Data editorial: não indicada no conteúdo do documento.
- Metadados do PDF: criado em 07/09/2008 e modificado em 24/04/2024.
- Nome do arquivo recebido: `Metodologia de Calculo - 290424.pdf`.
- [Baixar o PDF](metodologia-calculo-tpf-stn.pdf).
- SHA-256:
  `1dca58d55be1fadcfdd039faf83cbab429026c87c6f7bd31847f2ce8d3ae536d`.

O PDF é mantido no repositório sem alteração do conteúdo original. O hash
permite verificar que o arquivo usado na implementação e nos testes continua
sendo exatamente a mesma versão.

A cópia atualmente publicada pelo Tesouro possui o mesmo SHA-256 da cópia
preservada neste repositório.

## Documento complementar

O [Caderno de Fórmulas do SELIC](metodologia-calculo-letras-notas-stn.md)
complementa esta referência na formação de valores nominais, juros pró-rata,
amortizações e eventos dos mesmos títulos custodiados no SELIC.

Esta metodologia não é a referência de precificação da NTN-B1 (Tesouro Educa+
e Tesouro RendA+), que é vendida exclusivamente pelo Tesouro Direto e possui
documentação específica. Consulte a [metodologia de cálculo da NTN-B1 do
Tesouro Direto](metodologia-calculo-ntnb1.md).

O PYield implementa a LFT comum de código SELIC `210100`, não as séries `LFT-A`
ou `LFT-B`. Seu VNA é obtido diretamente do arquivo diário oficial do Banco
Central; o fator acumulado não é recalculado localmente. Portanto, diferenças
entre os documentos sobre a precisão desse fator não alteram o resultado atual
da biblioteca.

## Escopo

A metodologia se aplica aos títulos descritos no documento:

- LTN;
- LFT;
- NTN-B;
- NTN-C;
- NTN-F.

`ntnb1` e `ntnbp` são títulos vendidos exclusivamente pelo Tesouro Direto e não
estão no escopo desta referência. Suas regras devem ser verificadas em fontes
próprias antes de qualquer alteração de precificação.

A ANBIMA pode ser a fonte dos dados de mercado utilizados pela biblioteca, mas
não é a referência normativa adotada aqui para as fórmulas e precisões de
precificação dos títulos de leilão.

## Regras de precisão

`A` significa arredondar e `T` significa truncar.

| Variável | LTN | LFT | NTN-B | NTN-C | NTN-F |
| --- | ---: | ---: | ---: | ---: | ---: |
| Juros semestrais | — | — | A-6 | A-6 | A-5 |
| Projeções | — | — | A-2 | A-2 | — |
| Fator acumulado da Selic | — | A-16 | — | — | — |
| Fluxos descontados | — | — | A-10 | A-10 | A-9 |
| Fator pró-rata das projeções | — | — | T-14 | T-14 | — |
| Fator acumulado do índice de preços | — | — | T-16 | T-16 | — |
| Taxa de retorno em percentual | T-6 | T-6 | T-6 | T-6 | T-6 |
| VNA ou VNA projetado | — | T-6 | T-6 | T-6 | — |
| PU | T-6 | T-6 | T-6 | T-6 | T-6 |
| Exponencial de dias | T-14 | T-14 | T-14 | T-14 | T-14 |
| Cotação percentual | — | T-4 | T-4 | T-4 | — |
| Valor financeiro | T-2 | T-2 | T-2 | T-2 | T-2 |

As taxas da API são representadas em formato decimal. Por isso, truncar uma
taxa percentual em seis casas equivale a truncar a taxa decimal em oito casas.

As cotações de LFT, NTN-B e NTN-C são calculadas e retornadas em base 100,
truncadas em quatro casas, como no documento. Os cupons de NTN-B e NTN-C usam
seis casas e cada fluxo descontado é arredondado em dez casas antes da soma.
O PU é calculado como `VNA * cotacao / 100`, truncado em seis casas.

### Truncamento de valores em ponto flutuante

A metodologia descreve as regras sobre números decimais, e seus exemplos são
feitos em planilha. A biblioteca calcula em ponto flutuante, e um `float` quase
nunca representa um decimal de forma exata: `10.04 / 100` vale
`0.10039999999999999`. Truncado diretamente em oito casas, esse valor perderia
uma unidade da oitava casa, e o PU sairia diferente na quinta casa.

Por isso, um `float` é lido com 15 dígitos significativos antes de ser
truncado. É a precisão que um `float` garante e é como o `TRUNC` do Excel se
comporta. Entradas em `Decimal` ou em percentual textual, como `"10.04%"`, não
passam por essa leitura: são truncadas exatamente como informadas.

A regra se aplica aos valores que ficam sobre uma fronteira de truncamento, por
terem poucas casas decimais: taxa, VNA, cotação e PU. Uma consequência é que um
prazo a partir de dez anos só comporta 13 casas decimais em um `float`; o
truncamento em 14 casas devolve essas 13, como no Excel.

### Equivalência com o Excel

A metodologia da STN define as regras de cálculo. Onde ela não basta para
determinar o resultado, porque ele depende do ponto flutuante, a referência é o
Excel. Estes comportamentos dele são reproduzidos, com as mesmas funções em todos
os títulos:

- `TRUNC` lê o número com 15 dígitos significativos e depois corta;
- `ROUND` também lê 15 dígitos significativos, e o empate se afasta do zero. Por
  isso, o valor presente de cada fluxo não usa o `round` do Python nem o do
  Polars, que arredondam o valor binário;
- a potência do desconto, com prazo não inteiro, equivale a
  `exp(prazo * ln(1 + taxa))`. Calculada como `(1 + taxa) ** prazo`, ela difere
  em casos raros no último dígito, o que pode mudar um arredondamento na
  fronteira.

O PU por VNA é a exceção: `VNA * cotacao / 100` é calculado em `Decimal`, sem
ponto flutuante. VNA e cotação têm poucas casas decimais, e a regra da STN de
truncar o produto na 6ª casa determina o resultado sozinha. O Excel lê o produto
com 15 dígitos e fica `0,000001` acima quando ele está logo abaixo da 6ª casa. O
valor publicado segue o produto exato: em 28/09/2020, com VNA de `10707,773634` e
cotação de `99,6541`, o produto da LFT de 01/09/2023 é `10670,735444999994`. A
ANBIMA publicou `10670,735444`, e a conta do Excel leva a `10670,735445`.

A equivalência vale para os resultados truncados e arredondados. O fator de
desconto, antes do arredondamento, depende das funções `exp` e `log` do sistema
operacional e pode diferir do Excel no último dígito binário: no macOS, isso
ocorre em 4 dos 1.486 casos de prazo não inteiro da aba `potencia` da planilha
abaixo, sem mudar nenhum resultado arredondado.

A planilha `tests/tpf/data/precificacao_excel.xlsx` guarda as fórmulas e os
resultados calculados pelo Excel 16.0 para Windows, e `tests/tpf/test_excel.py`
compara a biblioteca com eles. Parte dos casos foi escolhida na fronteira do
truncamento ou do arredondamento, onde os métodos divergem:

| Verificação | Casos iguais ao Excel |
| --- | ---: |
| `TRUNC` do prazo `DU/252` em 14 casas, de 1 a 12.600 dias úteis | 12.600 de 12.600 |
| `ROUND` do valor presente de um fluxo | 1.420 de 1.420 |
| `ROUND` e `TRUNC` em torno do ponto de virada | 3.248 de 3.248 |
| PU da LTN | 318 de 318 |
| Potência com prazo em anos inteiro | 14 de 14 |
| PU por `VNA * cotacao / 100`, com a exceção acima | 380 de 403 |
| PU da NTN-F | 68 de 68 |
| Cotação da NTN-B | 45 de 45 |
| Cotação da NTN-C | 20 de 20 |

A mesma planilha foi calculada no Excel 16.118.1 para macOS. Os resultados
arredondados e truncados são iguais nas duas plataformas. Só 5 valores
intermediários, sem arredondamento, diferem nos últimos dígitos binários.

Quando o prazo em anos é inteiro, o Excel calcula a potência por multiplicações,
e não por exponencial e logaritmo: eleva a base ao quadrado sucessivas vezes e
multiplica os quadrados que correspondem aos bits do expoente, do menos para o
mais significativo. A biblioteca faz a mesma conta. Em 60 fluxos escolhidos
porque a exponencial com logaritmo arredonda para o outro lado, ela devolve o
valor do Excel em todos.

O fator, antes do arredondamento, é igual ao do Excel bit a bit em 1.511 de
1.514 casos de prazo inteiro, com expoentes de 1 a 60. Nos outros 3, difere em
até 8 unidades do último dígito binário, porque o Excel para Windows faz cada
multiplicação com 80 bits e só depois arredonda para o `float` de 64. Essa
diferença não é reproduzida: em 2.000.000 de simulações com prazo inteiro, ela
não mudou nenhum cupom arredondado nem PU de LTN, e reproduzi-la exigiria
refazer a multiplicação do `float` com inteiros.

### Planilha complementar

A planilha `tests/tpf/data/precificacao_excel_complemento.xlsx`, também calculada
pelo Excel 16.0 para Windows, estende a comparação ao prazo inteiro, aos títulos
que faltavam e aos cálculos de VNA. Cada aba traz as entradas, a fórmula do Excel
e o valor que a biblioteca devolvia quando a planilha foi gerada, e a aba `LEIA-ME`
descreve as fórmulas. As 72 diferenças que ela conta no VNA projetado são dessa
versão anterior, que arredondava o empate da inflação para o par.

| Verificação | Casos iguais ao Excel |
| --- | ---: |
| `ROUND` do valor presente com prazo inteiro | 300 de 300 |
| Cotação da LFT e da NTN-B Principal | 400 de 400 |
| Valor presente dos fluxos da NTN-B1 | 9.000 de 9.000 |
| Cotação da NTN-B1 (Renda+ e Educa+) | 60 de 60 |
| VNA-base mensal da NTN-B e da NTN-C, todos os meses publicados | 712 de 712 |
| VNA realizado dentro da vigência | 2.094 de 2.094 |
| VNA da LFT projetado pela Selic | 402 de 402 |
| VNA da LFT pelo fator acumulado | 201 de 201 |
| VNA projetado pela inflação | 336 de 336 |

O VNA projetado da LFT e os VNAs projetado e realizado da NTN-B e da NTN-C seguem as
mesmas regras: as contas são feitas em ponto flutuante, com a potência e a leitura
em 15 dígitos do Excel. A planilha `tests/tpf/data/vna_excel.xlsx`, calculada no Excel
16.118.1 para macOS, guarda 1.277 casos, todos iguais aos da biblioteca. O VNA-base
mensal é calculado em `Decimal` e reproduz tanto o Excel quanto os valores oficiais.
Até a versão 0.67.8, toda a conta era feita em `Decimal`, e o VNA projetado da LFT
diferia do Excel em `0,000001` em cerca de 1 a cada 20 mil casos sorteados. A
inflação projetada também era arredondada com empate para o par: `0,445%` virava
`0,44%`, e no Excel vira `0,45%`.

Até a versão 0.67.8, o prazo e o valor presente dos títulos com cupom eram
calculados em séries do Polars, sem a leitura em 15 dígitos. Em casos raros, na
fronteira, o PU da NTN-F podia diferir do Excel em `0,000001`.

Os PUs publicados de LTN e de NTN-F não distinguem as duas versões: a partir da
taxa indicativa, tanto a 0.67.8 quanto a atual reproduzem todos os divulgados pela
ANBIMA desde 2020, cerca de 30 mil.
`tests/tpf/test_historico_anbima.py` repete essa comparação.

## VNA-base mensal da NTN-B

A fórmula por razão de números-índice é explicitada na seção 7, item 1
(páginas impressas 20–21), do
[Caderno de Fórmulas do Selic](metodologia-calculo-letras-notas-stn.md).
Esse documento também determina seis casas sem arredondamento no VNA.
O truncamento T-16 do fator acumulado vem da tabela de precisões do manual
de leilões, reproduzida acima; são referências complementares.

`yd.ntnb.vna.calcular_base(indice_atual)` aplica a atualização acumulada
desde a base original, selecionada internamente. Para a série da NTN-B,
a base original é R$ 1.000 em
15/07/2000, associada ao número-índice do IPCA de junho de 2000, `1614,62`.
O VNA-base mensal do dia 15 usa o índice do mês anterior:

```text
fator_acumulado = T16(indice_atual / indice_base)
vna_base_atual = T6(vna_base * fator_acumulado)
```

São dois truncamentos, nesta ordem: dezesseis casas no fator acumulado e seis
no VNA resultante. Os números-índice não são substituídos pela taxa mensal
arredondada. Não há pró-rata de dias nem arredondamento da inflação projetada.
A implementação usa `Decimal` com precisão local de 28 dígitos.

Calcular pela razão desde a origem não pressupõe uma recalibração ocasional.
Sem truncamentos intermediários, o produto das razões mensais equivale à
razão entre os índices final e inicial. A equivalência deixa de ser exata
quando cada VNA mensal é truncado antes de alimentar o mês seguinte.

O VNA do mês anterior já sofreu truncamento. Usá-lo como nova base não preserva
toda a precisão do fator acumulado desde a origem. Por exemplo, em 15/10/2000,
partir da base original produz `1031,778375`, igual ao publicado; partir do
VNA de setembro produz `1031,778374`. Encadear todos os meses de julho de 2000
a outubro de 2026 termina em `4766,334768`, enquanto o VNA-base publicado é
`4766,335112`.

### Registro da validação histórica

Os testes em `tests/vna/test_calcular_base.py` usam as 316 referências da NTN-B
preservadas no Parquet do Tesouro, de 15/07/2000 a 15/10/2026, e a resposta
bruta do agregado 1737, variável 2266, do IBGE, capturada em 22/10/2026 para
junho de 2000 a setembro de 2026. O JSON está preservado byte a byte em
`tests/vna/data/ipca_indices_200006_202609.json`.

A fórmula desde a base original reproduz exatamente 315 das 316 referências,
incluindo a inicial. Há uma divergência registrada separadamente, sem tolerância
nem alteração da referência:

| Referência | VNA publicado pelo Tesouro | VNA calculado com o índice do IBGE |
| --- | ---: | ---: |
| 15/02/2014 | 2376,026557 | 2376,020363 |

O índice de janeiro de 2014 retornado atualmente pelo IBGE é `3836,37`.
Entretanto, o [fascículo de janeiro de 2014 do próprio IBGE](https://biblioteca.ibge.gov.br/visualizacao/periodicos/236/inpc_ipca_2014_jan.pdf),
na tabela "Série histórica do IPCA", página impressa 16 (página 17 do PDF),
registra `3836,38`. Com esse valor, a mesma fórmula retorna `2376,026557`,
exatamente o VNA publicado pelo Tesouro.

Já o [fascículo de fevereiro de 2014](https://biblioteca.ibge.gov.br/visualizacao/periodicos/236/inpc_ipca_2014_fev.pdf),
na mesma tabela, registra janeiro com `3836,37`. A diferença entre as duas
publicações explica numericamente a divergência encontrada. Não foi localizado
um comunicado formal que estabeleça o motivo e a data da alteração; não se
presume revisão metodológica nem acesso à implementação interna do Tesouro.
Os testes preservam a comparação com a série atual, sem modificar os índices
nem os VNAs de referência para eliminar a divergência.

A aderência histórica é evidência de compatibilidade com a fórmula, não acesso
à implementação interna do Tesouro. Tampouco identifica isoladamente a precisão
intermediária do fator; o T-16 é adotado da referência documental.

## Verificação do VNA-base da NTN-C

O teste em `tests/vna/test_calcular_base_ntnc.py` exercita a função pública
`yd.ntnc.vna.calcular_base` com os números-índice do IGP-M da FGV reconstruídos
com a série 28655 do SGS/BCB. Usa o JSON preservado em
`tests/igpm/data/igpm_sgs_28655_202609.json` e o Parquet oficial de NTN-C,
sem alterar os valores de referência. Complementa o teste de reconstrução
que já existia em `tests/igpm/test_indices.py`.

| Série por anos de vencimento | Referências verificadas | Origem do cálculo | Resultado |
| --- | ---: | --- | --- |
| 2005, 2008, 2011, 2017, 2021 e 2031 | 316, de 01/07/2000 a 01/10/2026 | R$ 1.000 em 01/07/2000; índice de junho de 2000 | Todas iguais ao publicado |
| 2002 e 2006 | 78, de 01/07/2000 a 01/12/2006 | Emissão de 03/12/1999, com ajuste inicial proporcional | Todas iguais ao publicado |

Na primeira série, o cálculo é diretamente
`T6(1000 * T16(indice_atual / indice_junho_2000))`. O índice de destino
corresponde ao mês anterior à referência do VNA, que ocorre no primeiro dia
do mês.

Na série de 2002/2006, o teste histórico existente considera 29 dias de
atualização em dezembro de 1999. A biblioteca prepara internamente a base sem
truncamento intermediário, usando os índices históricos constantes de novembro
(`174,939`) e dezembro (`178,099`) de 1999:

```text
expoente_inicial = T14(29 / 31)
base_ajustada = 1000 * (indice_dezembro_1999 / indice_novembro_1999) ** expoente_inicial
vna_mensal = T6(base_ajustada * T16(indice_atual / indice_dezembro_1999))
```

A base ajustada é mantida como `Decimal` com 28 dígitos de precisão.
Substituí-la pelo primeiro VNA mensal publicado, já truncado, perde precisão:
em 01/09/2000, usar o VNA de 01/07/2000 como base retorna `1091,045593`,
enquanto o publicado é `1091,045594`.

As 394 referências confirmam a aplicação do cálculo por razão de índices
à NTN-C, com a origem própria de cada série. O teste chama
`yd.ntnc.vna.calcular_base(indice_atual, data_vencimento=...)`: a seleção do
vencimento e a preparação da origem pertencem à implementação. A reconstrução
independente no teste verifica o resultado contra o Parquet e a fórmula
anteriormente validada. Os valores de referência permanecem inalterados.

## VNA realizado da NTN-B dentro da vigência

Em uma data posterior ao início da vigência, `yd.ntnb.vna.valor(data)` combina duas
fontes oficiais:

- o VNA no início da vigência vem da planilha do Tesouro Nacional ou, depois do
  último VNA-base publicado, é calculado pela regra de `calcular_base`;
- os números-índice do IPCA vêm do agregado 1737 do
  [SIDRA/IBGE](https://sidra.ibge.gov.br/tabela/1737).

Para uma data `d` na vigência que começa em `t0` e termina em `t1`, a sequência de
precisão é:

```text
fator_ipca = T16(indice_t1 / indice_t0)
pro_rata = T14((d - t0) / (t1 - t0))
vna_d = T6(vna_t0 * fator_ipca ** pro_rata)
```

`indice_t0` é o número-índice do mês anterior ao início da vigência, e `indice_t1`,
o do mês em que ela começa. Assim, na vigência de 15/07/2026 a 15/08/2026, são
usados os índices de junho e julho de 2026.

Não se deve obter `fator_ipca` dividindo os dois VNAs mensais. Esses VNAs já
foram truncados em seis casas, e sua razão perde parte da precisão do fator de
preços. O caso de 13/08/2026 evidencia a diferença:

```text
vna_t0 = 4739,424756
indice_t0 = 7652,37
indice_t1 = 7657,73
fator_ipca = 1,0007004365967667
pro_rata = 0,93548387096774
vna_13_08_2026 = 4742,530180
```

O cálculo exige os dois números-índice, mas não o VNA do fim da vigência. Sem um
dos índices, `yd.ntnb.vna.valor(data)` retorna `Decimal('NaN')`: a função não faz
projeção.

## Rastreabilidade no código

- A normalização da taxa de entrada está centralizada em
  `pyield/tpf/titulos/_utils.py`.
- As fórmulas de preço e cotação ficam em `pyield/tpf/titulos/`.
- O prazo, o desconto e o arredondamento de cada fluxo, comuns aos títulos, ficam
  em `pyield/tpf/titulos/_utils.py` e `pyield/tpf/titulos/_aritmetica.py`.
- O VNA de NTN-B e NTN-C fica em `pyield/tpf/titulos/_vna_ntnb_ntnc.py`, e o da LFT,
  em `pyield/tpf/titulos/_lft_vna.py`.
- Os exemplos numéricos das páginas 3 a 12 são executados como doctests nas
  funções públicas correspondentes.

Os fatores acumulados recebidos de fontes oficiais não são reconstruídos pela
precificação quando o VNA já é fornecido. O cálculo de valor financeiro também
não faz parte atualmente das funções escalares de PU.

## Atualização da referência

Uma nova edição identificada da metodologia deve ser adicionada como outro
arquivo, sem sobrescrever silenciosamente esta referência. Mudanças de regra
devem atualizar esta página, a implementação afetada e os testes de referência
no mesmo conjunto de alterações.

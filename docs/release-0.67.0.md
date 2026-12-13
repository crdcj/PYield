# Novidades na versão 0.67.0

O VNA passa a ser um subnamespace de cada título: `yd.ntnb.vna`, `yd.ntnc.vna` e
`yd.lft.vna`, também exposto em `yd.ntnbp.vna` e `yd.ntnb1.vna`. O namespace
`yd.vna` foi removido, e a página de VNA da documentação deu lugar a uma seção
em cada título. A consulta do VNA da LFT passa a receber a data de vigência, e
a projeção, a quantidade de dias úteis.

Esta versão tem mudanças incompatíveis; a correspondência entre as chamadas
antigas e as novas está abaixo.

## Migração para o namespace do título

O namespace `yd.vna` da raiz foi removido. O VNA passou a ser um subnamespace
de cada título, sem o parâmetro `titulo`. As metodologias e os resultados não
mudaram com essa mudança de endereço.

| Antes | Agora |
|---|---|
| `yd.vna.valor("NTN-B", data)` | `yd.ntnb.vna.valor(data)` |
| `yd.vna.valor("NTN-C", data, vencimento)` | `yd.ntnc.vna.valor(data, data_vencimento)` |
| `yd.vna.valor("LFT", data)` | `yd.lft.vna.valor(data)`, com a [data de vigência](#migracao-da-data-da-lft) |
| `yd.vna.historico("NTN-B")` | `yd.ntnb.vna.historico()` |
| `yd.vna.historico("NTN-C", vencimento)` | `yd.ntnc.vna.historico(data_vencimento)` |
| `yd.vna.ultimo("NTN-B")` | `yd.ntnb.vna.ultimo()` |
| `yd.vna.ultimo("NTN-C", vencimento)` | `yd.ntnc.vna.ultimo(data_vencimento)` |
| `yd.vna.vigencia(titulo, data)` | `yd.ntnb.vna.vigencia(data)`, `yd.ntnc.vna.vigencia(data)` ou `yd.lft.vna.vigencia(data)` |
| `yd.vna.contexto("NTN-B", data)` | `yd.ntnb.vna.contexto(data)` |
| `yd.vna.contexto("NTN-C", data, vencimento)` | `yd.ntnc.vna.contexto(data, data_vencimento)` |
| `yd.vna.calcular_base("NTN-B", indice_atual)` | `yd.ntnb.vna.calcular_base(indice_atual)` |
| `yd.vna.calcular_base("NTN-C", indice_atual, vencimento)` | `yd.ntnc.vna.calcular_base(indice_atual, data_vencimento)` |
| `yd.vna.calcular_base("LFT", fator)` | `yd.lft.vna.calcular_base(fator_acumulado)` |
| `yd.vna.realizado("NTN-B", data, ...)` | `yd.ntnb.vna.realizado(data, ...)` |
| `yd.vna.realizado("NTN-C", data, ...)` | `yd.ntnc.vna.realizado(data, ...)` |
| `yd.vna.projetado("NTN-B", data, vna_base, inflacao)` | `yd.ntnb.vna.projetado(data, vna_base, inflacao)` |
| `yd.vna.projetado("NTN-C", data, vna_base, inflacao)` | `yd.ntnc.vna.projetado(data, vna_base, inflacao)` |
| `yd.vna.projetado("LFT", vna_base=..., selic=...)` | `yd.lft.vna.projetado(vna_base, selic, dias_uteis=1)` |
| `yd.vna.calcular_vna(df, data)` | removida; use `valor`, `realizado` ou `projetado` do título |
| `yd.vna.TipoTitulo` | removido |

Outras mudanças de contrato:

- **`vencimento` virou `data_vencimento`** nas funções de `yd.ntnc.vna`, o
  mesmo nome usado nas demais funções de `yd.ntnc`.
- **`indice_atual` virou `fator_acumulado`** em `yd.lft.vna.calcular_base`.
- **Combinações inválidas deixaram de existir.** Não há mais `ValueError` por
  título desconhecido, por vencimento informado a NTN-B ou LFT, nem por `selic`,
  `dias_uteis` ou `data` informados ao título errado: cada função só tem os
  parâmetros do seu título.
- **`yd.lft.vna.projetado` exige `vna_base` e `selic`.** Omiti-los gera
  `TypeError`; valores nulos continuam retornando `Decimal('NaN')`.
- **`calcular_vna` foi removida.** Ela interpolava entre dois VNAs publicados
  pela razão entre eles, o que pode diferir em uma unidade na sexta casa do
  cálculo com os números-índice. Para o VNA realizado, use `valor`; com entradas
  próprias, `realizado`; para um cenário de inflação, `projetado`.

## Migração da data da LFT

`yd.vna.valor("LFT", data)` recebia a data do arquivo diário do Banco Central,
que traz o VNA válido no dia útil seguinte. `yd.lft.vna.valor(data)` recebe a
data de vigência, o dia em que o VNA vige, como nos demais títulos, e busca
internamente o arquivo do dia útil anterior.

Ao migrar a chamada, remova o deslocamento manual de quem consulta pela
liquidação. Sem essa remoção, a consulta retorna o VNA de um dia útil antes,
sem erro:

```python
# Antes: data do arquivo.
yd.vna.valor("LFT", yd.du.deslocar(data_liquidacao, -1))
yd.vna.valor("LFT", "31-05-2024")  # Decimal('14903.011480')

# Agora: data de vigência.
yd.lft.vna.valor(data_liquidacao)
yd.lft.vna.valor("03-06-2024")  # Decimal('14903.011480')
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
com padrão 1. `yd.lft.vna.projetado` não tem parâmetro de data.

```python
# Antes
yd.vna.projetado("LFT", "21-09-2026", 19905.773236, selic="13.65%")
# Decimal('19915.882987')

# Agora
yd.lft.vna.projetado(vna_base=19905.773236, selic="13.65%")
# Decimal('19915.882980')
yd.lft.vna.projetado(vna_base=19905.773236, selic="13.65%", dias_uteis=3)
# Decimal('19936.117874')
```

O resultado muda na sexta casa porque a taxa anual passou a ser convertida no
fator diário arredondado em oito casas, como faz o Banco Central. Antes, a
capitalização usava a taxa anual sem esse arredondamento e não reproduzia o VNA
publicado. `selic` continua sendo a taxa anual. As projeções de NTN-B e NTN-C
não mudaram.

## Outras mudanças

- **`yd.lft.vna.vigencia(data)`** retorna a vigência do VNA da LFT, sem
  consultar a rede: de um dia útil ao dia útil seguinte, com fim de semana e
  feriado na vigência aberta no dia útil anterior. `yd.vna.vigencia` não
  aceitava LFT.
- **`yd.lft.vna.valor`** retorna `Decimal('NaN')` sem consultar a rede para
  datas além do próximo dia útil. A leitura passa a aceitar os relatórios
  antigos do Banco Central, com várias páginas, e gera `ValueError` para um
  formato inesperado.
- **`dir()` dos namespaces públicos** lista apenas os membros de `__all__`,
  sem os imports internos nem os submódulos de implementação. Nenhum membro
  público foi removido.
- **Documentação:** a página de VNA deu lugar a uma seção `VNA` na página de
  cada título ([NTN-B](ntnb.md#vna), [NTN-C](ntnc.md#vna) e
  [LFT](lft.md#vna)), e o [mapa da API](api-map.md) mostra o `vna` dentro de
  cada título.

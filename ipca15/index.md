# IPCA-15

## Calendário de divulgação

`yd.ipca15.calendario(ano)` consulta o calendário oficial do IBGE e retorna as colunas `competencia` e `data_divulgacao`, ambas `Date`. O IPCA-15 de um mês é divulgado no próprio mês. A data prevista não comprova publicação do índice e datas ausentes não são estimadas.

A ANBIMA coleta a projeção do IPCA no dia da divulgação do IPCA-15 e no dia da divulgação do IPCA fechado. O calendário antecipa, portanto, o dia de uma nova coleta; a projeção coletada só é retornada por [`yd.ipca.taxa_projetada()`](<https://crdcj.github.io/PYield/ipca/index.md#projecao-vigente>) a partir da sua data de validade.

```python
calendario = yd.ipca15.calendario(2026)
```

Calendário de divulgação do IPCA-15.

Disponibiliza `calendario`.

## `calendario(ano)`

Consulta o calendário oficial de divulgação do IPCA-15 no IBGE.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ano` | `int` | Ano da competência. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | DataFrame ordenado por competência. Sem registros para o ano, retorna |
| `DataFrame` | vazio com o mesmo esquema. |

**Output Columns**

- competencia (Date): Primeiro dia do mês de referência do índice.
- data\_divulgacao (Date): Data de divulgação prevista pelo IBGE.

**Notes**

Fonte: API de calendário do IBGE, produto 9260. Percorre todas as páginas e seleciona divulgações de indicadores. O IPCA-15 de um mês é divulgado no próprio mês. A data prevista não comprova que o índice já foi publicado. Não estima datas ausentes. Erros de rede e payload inválido são propagados.

A ANBIMA coleta a projeção do IPCA no dia da divulgação do IPCA-15 e no dia da divulgação do IPCA fechado. A data deste calendário antecipa, portanto, o dia de uma nova coleta; a projeção coletada só é retornada por `yd.ipca.taxa_projetada` a partir da sua data de validade.

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Ano inválido, paginação inválida ou datas conflitantes. |

Examples:

Seleciona a divulgação do IPCA-15 de dezembro do ano atual. As datas e a disponibilidade dependem do calendário publicado pelo IBGE:

```pycon
>>> agenda = yd.ipca15.calendario(yd.hoje().year)
>>> dezembro = agenda.filter(pl.col("competencia").dt.month() == 12)
```

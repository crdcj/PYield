# Novidades na versão 0.66.3

A nova `yd.ipca15.calendario` consulta o calendário de divulgação do IPCA-15 no IBGE. O dia do IPCA-15 é um dos dois dias do mês em que a ANBIMA coleta a projeção do IPCA, usada na atualização do VNA dos títulos indexados ao índice.

Não há mudança incompatível: nenhuma função, assinatura, coluna ou tipo existente foi alterado.

## Calendário de divulgação do IPCA-15

`yd.ipca15.calendario(ano)` retorna as colunas `competencia` e `data_divulgacao`, ambas `Date`, no mesmo formato de `yd.ipca.calendario` e `yd.igpm.calendario`:

```python
yd.ipca15.calendario(2026)
# shape: (12, 2)
# ┌─────────────┬─────────────────┐
# │ competencia ┆ data_divulgacao │
# │ ---         ┆ ---             │
# │ date        ┆ date            │
# ╞═════════════╪═════════════════╡
# │ 2026-01-01  ┆ 2026-01-27      │
# │ 2026-02-01  ┆ 2026-02-27      │
# │ 2026-03-01  ┆ 2026-03-26      │
# │ 2026-04-01  ┆ 2026-04-28      │
# │ 2026-05-01  ┆ 2026-05-27      │
# │ …           ┆ …               │
# │ 2026-08-01  ┆ 2026-08-26      │
# │ 2026-09-01  ┆ 2026-09-25      │
# │ 2026-10-01  ┆ 2026-10-23      │
# │ 2026-11-01  ┆ 2026-11-26      │
# │ 2026-12-01  ┆ 2026-12-23      │
# └─────────────┴─────────────────┘
```

A fonte é a API de calendário do IBGE, produto 9260. A data é a prevista pelo IBGE e não comprova que o índice já foi publicado. Datas ausentes não são estimadas: um ano que o IBGE ainda não publicou retorna um DataFrame vazio com o mesmo esquema, como `yd.ipca15.calendario(2027)` em 10/12/2026.

### Relação com a projeção da ANBIMA

A ANBIMA coleta a projeção do IPCA no dia da divulgação do IPCA-15 e no dia da divulgação do IPCA fechado. O calendário antecipa, portanto, o dia de uma nova coleta. A projeção coletada só é retornada por [`yd.ipca.taxa_projetada()`](<https://crdcj.github.io/PYield/ipca/index.md#projecao-vigente>) a partir da sua data de validade.

### Por que um namespace próprio

O IPCA-15 fica em `yd.ipca15`, e não dentro de `yd.ipca`, por dois motivos:

- é um índice próprio do IBGE, com período de coleta e número-índice próprios, e não uma parcial do IPCA;
- a competência tem outro significado. O IPCA-15 de um mês é divulgado no próprio mês; o IPCA do mesmo mês, no mês seguinte:

```python
yd.ipca15.calendario(2026).row(-1)
# (datetime.date(2026, 12, 1), datetime.date(2026, 12, 23))
yd.ipca.calendario(2026).row(-1)
# (datetime.date(2026, 12, 1), datetime.date(2027, 1, 12))
```

Consulte a página [IPCA-15](<https://crdcj.github.io/PYield/ipca15/index.md>) para a referência completa.

## Mensagens de erro do calendário do IPCA

`yd.ipca.calendario` e `yd.ipca15.calendario` compartilham a mesma consulta ao IBGE. Por isso, as mensagens de `ValueError` de `yd.ipca.calendario` para paginação inválida, data ausente e datas conflitantes passam a citar o "calendário do IBGE", em vez do "calendário do IPCA". O tipo da exceção e as condições que a geram não mudam.

## Critério de numeração das versões

Enquanto a versão for `0.x`, mudança incompatível na API pública entra em uma versão `minor` (`0.67.0`) e nunca em uma `patch` (`0.66.3`). Versões `patch` trazem correções e adições compatíveis, como a desta versão. O critério está registrado em [Publicar uma versão](<https://crdcj.github.io/PYield/desenvolvimento/index.md#publicar-uma-versao>).

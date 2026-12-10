# IPCA-15

## Calendário de divulgação

`yd.ipca15.calendario(ano)` consulta o calendário oficial do IBGE e retorna as
colunas `competencia` e `data_divulgacao`, ambas `Date`. O IPCA-15 de um mês é
divulgado no próprio mês. A data prevista não comprova publicação do índice e
datas ausentes não são estimadas.

A ANBIMA coleta a projeção do IPCA no dia da divulgação do IPCA-15 e no dia da
divulgação do IPCA fechado. O calendário antecipa, portanto, o dia de uma nova
coleta; a projeção coletada só é retornada por
[`yd.ipca.taxa_projetada()`](ipca.md#projecao-vigente) a partir da sua data de
validade.

```python
calendario = yd.ipca15.calendario(2026)
```

::: pyield.ipca15

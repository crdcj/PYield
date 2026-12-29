# Novidades na versão 0.67.8

A nova `yd.igpm.ultima_divulgacao` obtém a última variação mensal do IGP-M
diretamente da FGV IBRE, sem esperar a carga do índice no SGS do Banco Central.

Não há mudança incompatível: nenhuma função, assinatura, coluna ou tipo existente
foi alterado. `yd.igpm.taxa` e `yd.igpm.taxa_serie` continuam no SGS/BCB.

## Última divulgação do IGP-M

O SGS/BCB pode receber o índice depois da divulgação pela FGV. Em 29/12/2026, dia
da divulgação do IGP-M de dezembro, a série 189 ainda terminava em novembro às
09:37, com o resultado já publicado pela FGV:

```python
yd.igpm.taxa("01-12-2026")
# Decimal('NaN')

yd.igpm.ultima_divulgacao()
# DivulgacaoIGPM(competencia=datetime.date(2026, 12, 1), taxa=Decimal('0.0043'))
```

`competencia` é o primeiro dia do mês de referência e `taxa` é a variação mensal em
unidade decimal, com quatro casas, como em `yd.igpm.taxa`.

A fonte é a planilha complementar do press release mais recente do IGP-M. A FGV pode
divulgar o índice sem anexar a planilha, como em junho de 2026. Nesse caso, a função
retorna o mês da planilha anterior: confira `competencia` antes de usar a taxa.

### Conferência com o SGS

Nas 11 planilhas de 2026 disponíveis, todas as taxas de setembro de 1994 em diante
são iguais às da série 189. Antes disso, diferem julho de 1989, março de 1990 e
julho e agosto de 1994.

Consulte a página [IGP-M](igpm.md) para a referência completa.

# Novidades na versão 0.67.7

A B3 não abre no último dia útil do ano, e não apenas em 31/12. Quando 31/12 caía
no fim de semana, a biblioteca tratava a sexta-feira anterior como dia de pregão,
como em 30/12/2022 e 29/12/2023. Isso foi corrigido em `yd.b3.eh_pregao`,
`yd.b3.pregao_anterior`, `yd.b3.proximo_pregao` e `yd.b3.ultimo_pregao`:

```python
yd.b3.eh_pregao("29-12-2023")
# antes: True
# agora: False

yd.b3.pregao_anterior("02-01-2024")
# antes: datetime.date(2023, 12, 29)
# agora: datetime.date(2023, 12, 28)
```

Nos anos em que 31/12 é dia útil, nada muda. O próximo ano afetado é 2028, em que o
último pregão é na quinta-feira, 28/12. Nenhuma função, assinatura, coluna ou tipo
foi alterado.

# Novidades na versão 0.67.1

`yd.tpf.leiloes` deixa de falhar quando a consulta da PTAX ao SGS do BCB falha.
Os leilões são retornados normalmente, e apenas as colunas que dependem da PTAX
ficam nulas.

Não há mudança incompatível: nenhuma função, assinatura, coluna ou tipo
existente foi alterado.

## Leilões sem a PTAX

A PTAX só é usada para converter o DV01 em dólares. Até a versão anterior, uma
falha na consulta ao SGS, como um erro HTTP 503 ou um tempo limite esgotado,
interrompia toda a chamada de `yd.tpf.leiloes`, tanto com `fonte="tn"` quanto
com `fonte="bc"`.

Agora a falha gera um aviso no log, e as colunas `ptax` e `dv01_*_usd` ficam
nulas, como já acontecia quando o SGS não tinha PTAX para a data. As demais
colunas não mudam.

Para identificar as linhas sem a conversão em dólares:

```python
df = yd.tpf.leiloes(data="23-10-2025")
df.filter(pl.col("ptax").is_null())
```

Erros da consulta principal dos leilões, no Tesouro Nacional ou no BCB,
continuam sendo propagados.

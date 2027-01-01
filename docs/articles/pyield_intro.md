---
title: "Introdução ao PYield"
description: "Biblioteca Python para análise de renda fixa brasileira com dados de ANBIMA, BCB e B3"
---

<meta property="og:title" content="Introdução ao PYield - Análise de Renda Fixa em Python">
<meta property="og:description" content="Biblioteca Python para análise de renda fixa brasileira com dados de ANBIMA, BCB e B3. Retorna Polars DataFrames para pipelines rápidos e type-safe.">
<meta property="og:image" content="https://crdcj.github.io/PYield/images/thumbnail.jpg">
<meta property="og:url" content="https://crdcj.github.io/PYield/articles/pyield_intro/">
<meta property="og:type" content="article">

# PYield: Análise de Renda Fixa Brasileira em Python

## Introdução

Qualquer pessoa que trabalhe com análise de renda fixa no Brasil sabe que a obtenção de dados de fontes como ANBIMA, B3 e Banco Central pode ser uma tarefa trabalhosa. É preciso lidar com diferentes APIs, formatos de dados variados e, frequentemente, processar informações diretamente de sites. Para quem não tem acesso a terminais pagos como Bloomberg, esse desafio se torna ainda maior.

Além disso, há a complexidade do calendário de dias úteis brasileiro. Os feriados nacionais, na lista publicada pela ANBIMA, entram em praticamente todos os cálculos financeiros - desde a apuração de taxas até a precificação de títulos. Essa é uma funcionalidade básica, mas essencial para qualquer análise de renda fixa.

PYield foi criado para resolver esses problemas. É uma biblioteca Python que centraliza a obtenção e processamento de dados de instrumentos de renda fixa brasileiros, oferecendo uma API unificada e consistente.

## O que é PYield?

PYield é uma biblioteca Python especializada em análise de renda fixa brasileira. Ela busca e processa dados de múltiplas fontes:

- **ANBIMA**: Taxas indicativas de títulos públicos e dados de estoque (IMA-Q)
- **Banco Central (BCB)**: SELIC, PTAX, taxas de repositório, VNA
- **B3**: Futuros de DI, DDI, cupom cambial e outros contratos
- **IBGE**: Dados de inflação (IPCA)

O tipo do retorno depende do caso. Um resultado escalar volta como tipo nativo do Python, como `int`, `float`, `Decimal` ou `datetime.date`. Tabelas e coleções voltam como **Polars DataFrame** ou **Series**, com alto desempenho e segurança de tipos para pipelines de dados modernos.

## Características Principais

- **Coleta unificada de dados**: Uma única biblioteca para acessar ANBIMA, BCB, B3 e IBGE
- **API consistente**: Todos os módulos seguem as mesmas convenções de nomenclatura e assinaturas de função
- **Retorno em Polars**: DataFrames e Series do Polars para pipelines rápidos e type-safe
- **Calendário de dias úteis**: Funções completas para contagem e geração de dias úteis com a lista de feriados nacionais da ANBIMA
- **Precificação de títulos**: Cálculo de cotações, preços e spreads de títulos públicos
- **Interpolação de taxas**: Suporte para interpolação linear e flat forward (padrão de mercado) usando convenção 252 dias úteis/ano
- **Conversão flexível de datas**: Aceita diversos formatos de entrada (strings DD-MM-YYYY, DD/MM/YYYY, YYYY-MM-DD, objetos datetime, etc.)

## Instalação

A instalação é simples via pip:

```sh
pip install pyield
```

**Requisitos**: Python >= 3.12

## Exemplos Práticos

### 1. Dias úteis

O módulo `du` é a base de todos os cálculos na biblioteca. Ele já traz a [lista de feriados nacionais da ANBIMA](https://www.anbima.com.br/feriados/feriados.asp), a atual e a anterior a 26/12/2023. Feriados estaduais e municipais não entram nos cálculos.

```python
import pyield as yd

# Contar dias úteis entre duas datas (início inclusivo, fim exclusivo)
yd.du.contar("29-12-2023", "02-01-2024")  # -> 1

# Avançar N dias úteis a partir de uma data
yd.du.deslocar("29-12-2023", 1)  # -> datetime.date(2024, 1, 2)

# Ajustar data para o próximo dia útil (se não for dia útil)
yd.du.deslocar("30-12-2023", 0)  # -> datetime.date(2024, 1, 2)

# Como 29-12-2023 já é dia útil, retorna a mesma data
yd.du.deslocar("29-12-2023", 0)  # -> datetime.date(2023, 12, 29)

# Gerar série de dias úteis entre duas datas
yd.du.gerar("22-12-2023", "02-01-2024")
# -> Polars Series: [2023-12-22, 2023-12-26, 2023-12-27, 2023-12-28, 2023-12-29, 2024-01-02]

# Verificar se é dia útil
yd.du.eh_dia_util("25-12-2023")  # -> False (Natal)
```

Por padrão, `calendario="auto"` seleciona a lista de feriados com base na data de
referência de cada operação. Em entradas vetorizadas, a seleção ocorre por
elemento; em `yd.du.gerar`, ela usa `inicio`. Use `calendario="anterior"` para
forçar o regime anterior a 26/12/2023 ou `calendario="atual"` para forçar a
lista vigente na versão instalada:

```python
yd.du.contar("20-11-2024", "21-11-2024", calendario="anterior")  # -> 1
yd.du.contar("20-11-2024", "21-11-2024", calendario="atual")  # -> 0
```

Os parâmetros opcionais usam termos em português. `ajuste` define como tratar uma
data inicial não útil, enquanto `limites_inclusivos` controla quais extremos de um
intervalo gerado são incluídos:

```python
yd.du.deslocar("23-12-2023", 0, ajuste="anterior")
# -> datetime.date(2023, 12, 22)

yd.du.gerar(
    "08-01-2024",
    "10-01-2024",
    limites_inclusivos="inicio",
).to_list()
# -> [datetime.date(2024, 1, 8), datetime.date(2024, 1, 9)]
```

As principais funções de cálculo suportam operações vetorizadas com listas,
Series ou arrays.

### 2. Futuros de DI (B3)

Obtenha dados de contratos futuros negociados na B3:

```python
# Dados de Futuro de DI em uma data específica
df = yd.futuro.historico("31-05-2024", "DI1")

# DataFrame retornado contém colunas:
# data_referencia, codigo_negociacao, data_vencimento, dias_uteis, taxa_ajuste, ...

# Outros contratos disponíveis: DDI, FRC, FRO, DAP, DOL, WDO, IND, WIN
df_dap = yd.futuro.historico("31-05-2024", "DAP")  # Cupom de IPCA
```

### 3. Títulos Públicos (Tesouro Nacional)

Acesse taxas indicativas da ANBIMA e dados de títulos públicos:

```python
# LTN (Letras do Tesouro Nacional - pré-fixado)
df_ltn = yd.ltn.dados("23-08-2024")
# Colunas: data_referencia, titulo, codigo_selic, data_base, data_vencimento, taxa_indicativa, ...

# NTN-B (Notas do Tesouro Nacional série B - IPCA+)
df_ntnb = yd.ntnb.dados("23-08-2024")
# Colunas: data_referencia, titulo, codigo_selic, data_base, data_vencimento, taxa_indicativa, ...

# NTN-F (Notas do Tesouro Nacional série F - pré-fixado com cupom)
df_ntnf = yd.ntnf.dados("23-08-2024")
```

### 4. Precificação de Títulos

Calcule cotações e preços de títulos públicos:

```python
import polars as pl

# Cotação de NTN-B (base 100)
yd.ntnb.cotacao("31-05-2024", "15-05-2035", 0.061490)  # -> 99.3651

# Cotação para vencimento mais longo
yd.ntnb.cotacao("31-05-2024", "15-08-2060", 0.061878)  # -> 99.5341

# Prêmio sobre DI para títulos pré-fixados (em pontos-base)
df_premios = yd.ltn.dados("30-05-2024").with_columns(
    premio=pl.col("premio") * 10_000,
)

# Prêmio para NTN-F
df_premios_ntnf = (
    yd.tpf.premios_pre("30-05-2024")
    .filter(pl.col("titulo") == "NTN-F")
    .with_columns(premio=pl.col("premio") * 10_000)
)
```

### 5. Interpolação de Taxas

Interpolar taxas de juros usando convenção de mercado (252 dias úteis/ano):

```python
import polars as pl

# Obter curva de DI Futuro
df = yd.futuro.historico("31-05-2024", "DI1")

# Criar interpolador flat forward (padrão de mercado)
flat_forward = yd.Interpolador(
    df["dias_uteis"], df["taxa_ajuste"], metodo="flat_forward"
)

# Interpolar para 45 dias úteis
flat_forward(45)  # -> Taxa interpolada (ex: 0.1037)

# Em um pipeline Polars
df_alvos = pl.DataFrame({"du": [30, 60, 90]})
df_alvos.with_columns(taxa=flat_forward.interpolar_expr("du"))

# Interpolação linear (alternativa)
linear = yd.Interpolador(df["dias_uteis"], df["taxa_ajuste"], metodo="linear")
linear(45)  # -> Taxa interpolada linearmente
```

### 6. Indicadores do Banco Central

Acesse indicadores econômicos do BCB:

```python
# SELIC Over (taxa anualizada)
yd.selic.over("31-05-2024")  # Decimal: taxa ao ano em base 252
yd.selic.over("31-05-2024", anualizada=False)  # Decimal: taxa ao dia útil

# PTAX (taxa de câmbio oficial)
yd.ptax("31-05-2024")  # Decimal: cotação de venda em R$/US$, com quatro casas

# Taxa SELIC meta (definida pelo COPOM)
yd.selic.meta("31-05-2024")  # Decimal: meta anual

# VNA da LFT (Valor Nominal Atualizado)
yd.lft.vna.valor("03-06-2024")  # -> 14903.011480
```

Selic Over, Selic Meta, DI Over e PTAX preservam os valores publicados pelo
Banco Central usando `Decimal`, sem passagem por `float`. As séries retornam
colunas Polars `Decimal`; escalares sem dados retornam `Decimal("NaN")`.
Para análises com ponto flutuante, a conversão é explícita com `float(valor)`
ou `pl.col("taxa").cast(pl.Float64)`. Consulte as
[notas da 0.62.0](../release-0.62.0.md#indicadores-sgs-com-decimal).

### 7. Inflação (IPCA)

Obtenha dados de inflação do IBGE:

```python
# Taxas mensais de IPCA
df_ipca = yd.ipca.taxa_serie("01-01-2024", "01-03-2024")
# Colunas: competencia, taxa

# Índices de IPCA
df_indices = yd.ipca.indice_serie("01-01-2024", "01-03-2024")
# Colunas: competencia, indice

# Projeção vigente da ANBIMA; None quando não há projeção vigente
projecao = yd.ipca.taxa_projetada()
```

## Conversão para Pandas

Embora PYield retorne Polars DataFrames por padrão (desde a versão 0.40.0), é fácil converter para Pandas quando necessário:

```sh
pip install pandas pyarrow
```

```python
import pyield as yd

# Obter DataFrame Polars
df_polars = yd.ltn.dados("23-08-2024")

# Converter para Pandas
df_pandas = df_polars.to_pandas(use_pyarrow_extension_array=True)
```

A conversão com `use_pyarrow_extension_array=True` mantém a compatibilidade de tipos e oferece melhor desempenho.

## Manuseio de Datas

PYield aceita formatos flexíveis de data (`DateLike`):

- **Strings**: `"31-05-2024"`, `"31/05/2024"`, `"2024-05-31"`
- **Objetos Python**: `datetime.date`, `datetime.datetime`

Datas escalares são convertidas para `datetime.date`. Quando a função admite
ausência, `None` ou uma string vazia representam uma data não informada. Uma
data escalar malformada levanta `ValueError`.

Em operações vetorizadas, elementos ausentes ou malformados tornam-se `null`
para preservar o pipeline Polars:

```python
# Exemplo com null
yd.ntnb.cotacao(None, "15-05-2035", 0.06149)  # -> Decimal('NaN')
yd.du.contar(["01-01-2024", None], "01-02-2024")  # -> Series: [22, null]
```

## Recursos Adicionais

### Colab Notebook

Um notebook interativo com exemplos práticos está disponível no Google Colab:

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/crdcj/PYield/blob/main/examples/pyield_quickstart.ipynb)

### Documentação Completa

A documentação completa com referência da API está disponível em:
[https://crdcj.github.io/PYield/](https://crdcj.github.io/PYield/)

### Código-Fonte

O código da biblioteca é open source e está hospedado no GitHub:
[https://github.com/crdcj/PYield](https://github.com/crdcj/PYield)

## Conclusão

PYield oferece uma solução integrada para análise de renda fixa brasileira em Python. Com uma API unificada, suporte para múltiplas fontes de dados e retorno em Polars DataFrames, a biblioteca permite que você foque na análise em vez de se preocupar com a obtenção e processamento de dados.

Se você trabalha com renda fixa no Brasil - seja como analista, pesquisador ou desenvolvedor - PYield pode acelerar significativamente seu fluxo de trabalho.

Contribuições são bem-vindas! Entre em contato: cr.cj@outlook.com

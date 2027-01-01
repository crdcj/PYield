# Validação dos preços

Em 21/12/2026, a PYield 0.67.5 recalculou todos os PUs indicativos da ANBIMA
disponíveis no histórico de `yd.tpf.taxas_historicas`, de 02/01/2020 a
18/12/2026. Cada PU foi calculado a partir da taxa indicativa e comparado com o
publicado nas seis casas decimais, sem tolerância.

| Título | PUs conferidos | Iguais | Diferentes |
|---|---:|---:|---:|
| LTN | 19.874 | 19.874 | 0 |
| NTN-F | 9.653 | 9.653 | 0 |
| LFT | 23.752 | 23.740 | 12 |
| NTN-B | 24.951 | 24.951 | 0 |
| NTN-C | 2.045 | 2.045 | 0 |
| **Total** | **80.275** | **80.263** | **12** |

As 12 diferenças são de R$ 0,000001 e estão todas em 30/06/2021, nas 12 LFTs do
dia. Os PUs publicados correspondem a um VNA de 10.896,408603. O arquivo do
Banco Central informa 10.896,408604, valor que a biblioteca também obtém ao
acumular a Selic.

## O que foi conferido em cada título

- **LTN e NTN-F**: o PU depende só da taxa e das datas. A conferência cobre o
  cálculo completo da biblioteca.
- **LFT**: o VNA foi calculado com `yd.lft.vna.calcular_base` e a Selic
  acumulada desde 01/07/2000. Em uma amostra de 43 datas, ele foi igual ao
  publicado pelo Banco Central em todas.
- **NTN-B e NTN-C**: a cotação e o PU são os da biblioteca, mas o VNA fora do
  início da vigência foi calculado à parte, com pró-rata em dias úteis, a
  metodologia da ANBIMA. As funções de VNA da biblioteca seguem o Tesouro
  Nacional, em dias corridos, e não reproduzem esses PUs.

Enquanto o índice do mês não é divulgado, a ANBIMA usa a sua projeção de
inflação, que não consta do histórico. Nesses dias, a projeção foi deduzida dos
próprios PUs: 19.563 da NTN-B e 1.753 da NTN-C. A conferência ali é menos
independente, mas uma única projeção, com duas casas percentuais, reproduz todos
os vencimentos de cada dia. As quatro projeções de dezembro de 2026 deduzidas
são iguais às publicadas pela ANBIMA. Os outros 5.388 PUs da NTN-B e 292 da
NTN-C usam só índices realizados.

## Como repetir

O trecho abaixo refaz a conferência da LTN e da NTN-F:

```python
import polars as pl
import pyield as yd

precos = {"LTN": yd.ltn.pu, "NTN-F": yd.ntnf.pu}
colunas = ["data_referencia", "data_vencimento", "taxa_indicativa", "pu"]

for titulo, calcular_pu in precos.items():
    df = yd.tpf.taxas_historicas(fim="18-12-2026", titulo=titulo).select(colunas)
    iguais = sum(
        f"{calcular_pu(data, vencimento, taxa)}" == f"{pu:.6f}"
        for data, vencimento, taxa, pu in df.iter_rows()
    )
    print(titulo, iguais, "de", df.height)
# LTN 19874 de 19874
# NTN-F 9653 de 9653
```

No repositório, `tests/tpf/test_historico_anbima.py` repete a comparação dos cinco
títulos com a versão atual do código e todo o histórico disponível. Como o histórico
não traz o VNA, o teste da LFT, da NTN-B e da NTN-C deduz dos PUs publicados um único
VNA por dia e exige que ele reproduza todos os PUs desse dia.

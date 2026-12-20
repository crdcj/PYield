# Novidades na versão 0.67.5

`duration` e `dv01` dos títulos com vários fluxos ficam cerca de duas vezes mais
rápidas, e cotação, PU e taxa levam de 9% a 21% menos tempo, conforme o número
de fluxos. As versões em expressão (`duration_expr` e `dv01_expr`) ganham na
mesma proporção.

Não há mudança incompatível, e os resultados não mudam: os prazos em dias úteis
de cada fluxo são os mesmos inteiros de antes.

## Desempenho

Tempo por chamada, em microssegundos, medido na mesma máquina com a versão 0.67.4
e com esta versão, para liquidação em 18-12-2026:

| Chamada | 0.67.4 | 0.67.5 | Ganho |
|---|---:|---:|---:|
| `yd.ntnb.duration`, vencimento em 2060 | 77 | 38 | 2,0× |
| `yd.ntnb.dv01`, vencimento em 2060 | 81 | 40 | 2,0× |
| `yd.ntnb.duration_expr`, 1.000 linhas | 77.892 | 37.386 | 2,1× |
| `yd.ntnf.duration`, vencimento em 2037 | 27 | 15 | 1,9× |
| `yd.ntnf.dv01`, vencimento em 2037 | 27 | 15 | 1,8× |
| `yd.ntnb.cotacao`, vencimento em 2060 | 197 | 155 | 1,3× |
| `yd.ntnb.taxa`, vencimento em 2060 | 279 | 240 | 1,2× |
| `yd.ntnf.pu`, vencimento em 2037 | 151 | 138 | 1,1× |
| `yd.ntnf.taxa`, vencimento em 2037 | 109 | 97 | 1,1× |

### Racional

Para montar os prazos de um título, a biblioteca contava os dias úteis da
liquidação até cada pagamento com uma chamada de `yd.du.contar` por fluxo. Cada
chamada convertia e validava as duas datas, escolhia a lista de feriados e
recontava os dias úteis até a liquidação, que são os mesmos em todos os fluxos.
Numa NTN-B com vencimento em 2060, isso se repetia 68 vezes e respondia por
cerca de 60% do tempo de `duration` e `dv01`.

Agora a lista de feriados é escolhida e o lado da liquidação é contado uma vez
por título; cada pagamento custa uma única avaliação da mesma fórmula de
contagem. `yd.du.contar` não muda.

O ganho é menor em cotação, PU e taxa porque a contagem de dias úteis pesava
menos nessas funções: de 6% a 26% do tempo. NTN-C e NTN-B1 usam o mesmo caminho
da NTN-B e da NTN-F medidas acima. LTN, LFT e NTN-B Principal têm um único
fluxo e não mudam.

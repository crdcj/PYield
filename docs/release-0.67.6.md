# Novidades na versão 0.67.6

Consultas seguidas à mesma fonte ficam mais rápidas, porque a biblioteca passa a
reaproveitar a conexão entre elas. A versão também contorna um erro do SGS do
Banco Central e devolve em ordem crescente de data as séries consultadas por
`ultimos`.

Nenhuma função, assinatura, coluna ou tipo foi alterado. Se o seu código lê uma
linha pela posição em `yd.selic.over_serie(ultimos=n)` ou
`yd.di_over_serie(ultimos=n)`, veja
[Ordem das séries por `ultimos`](#ordem-das-series-por-ultimos).

## Conexões reaproveitadas

Tempo por chamada, em milissegundos, a partir da segunda chamada seguida, medido
na mesma máquina com a versão 0.67.5 e com esta versão:

| Chamada | 0.67.5 | 0.67.6 |
|---|---:|---:|
| `yd.selic.over` | 229 | 73 |
| `yd.selic.over_serie` desde 2001 | 910 | 457 |
| `yd.ptax` | 152 | 67 |
| `yd.lft.vna.valor` | 188 | 97 |
| `yd.ipca.taxa` | 137 | 64 |
| `yd.tpf.estoque` | 215 | 161 |
| `yd.b3.boletim.buscar` | 160 | 149 |

Os valores dependem da rede e do momento da consulta. A primeira chamada a cada
fonte continua pagando a abertura da conexão. Uma única chamada também ganha
quando faz várias requisições à mesma fonte, como as séries longas do SGS.

### Racional

Cada consulta abria uma conexão e a descartava em seguida, o que repetia a
resolução do endereço e a negociação da criptografia. Agora cada thread mantém uma
sessão HTTP e reaproveita as conexões abertas.

Só a conexão é reaproveitada. As respostas não são guardadas: cada chamada
continua buscando os dados na fonte, conforme a
[política adotada na versão 0.62.0](release-0.62.0.md#por-que-a-politica-mudou).
Os cookies são descartados entre as consultas, e a sessão é trocada depois de 60
segundos sem uso e em processos criados por `fork`. O calendário do IGP-M continua
com uma conexão própria a cada consulta, porque o servidor da FGV exige uma
configuração específica.

## Resposta 304 do SGS

Para algumas combinações de série e quantidade, o SGS responde HTTP 304 com corpo
vazio, como se quem consulta já tivesse os dados. A consulta falhava com
`requests.HTTPError`, embora o dado existisse:

```python
yd.igpm.taxa_serie(ultimos=12)
# antes: HTTPError: 304 Not Modified sem requisição condicional
# agora: as 12 taxas mais recentes
```

Nesse caso, a biblioteca repete a consulta uma única vez com outra forma da mesma
URL, que traz os mesmos dados. Se as duas falharem, a exceção é propagada como
antes. A regra vale para todas as consultas ao SGS: Selic, DI Over, PTAX e IGP-M.

## Ordem das séries por `ultimos`

Com `ultimos`, o SGS envia a Selic Over e a DI Over da data mais recente para a
mais antiga, e a biblioteca mantinha essa ordem. As consultas por intervalo já
vinham em ordem crescente. Agora todas as séries do SGS saem em ordem crescente de
data.

Quem lia a primeira linha para obter a taxa mais recente deve ler a última:

```python
df = yd.selic.over_serie(ultimos=5)

df["taxa"].first()  # antes: a mais recente; agora: a mais antiga
df["taxa"].last()  # agora: a mais recente
```

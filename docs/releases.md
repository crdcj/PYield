# Notas de versão

Cada versão tem uma página com as mudanças, o racional das decisões e as
orientações de migração. Consulte também as
[releases do GitHub](https://github.com/crdcj/PYield/releases) para as publicações.

| Versão | Principais mudanças |
|---|---|
| [0.67.9](release-0.67.9.md) | Cálculos de títulos e VNA projetado iguais aos do Excel nas fronteiras de arredondamento; inflação projetada em empate arredondada para longe do zero; `NaN` com taxa de -100% ou menos em todos os títulos; cotação e PU dos títulos com cupom até 5 vezes mais rápidos, e taxa equivalente à curva zero, de 6 a 10 vezes. |
| [0.67.8](release-0.67.8.md) | Última variação mensal do IGP-M divulgada pela FGV em `yd.igpm.ultima_divulgacao`, disponível antes da carga do índice no SGS/BCB. |
| [0.67.7](release-0.67.7.md) | Último dia útil do ano deixa de contar como pregão também quando 31/12 cai no fim de semana, em `yd.b3.eh_pregao`, `yd.b3.pregao_anterior`, `yd.b3.proximo_pregao` e `yd.b3.ultimo_pregao`. |
| [0.67.6](release-0.67.6.md) | Consultas seguidas à mesma fonte mais rápidas, com a conexão reaproveitada e sem guardar respostas; resposta 304 do SGS contornada; `yd.selic.over_serie` e `yd.di_over_serie` com `ultimos` em ordem crescente de data. |
| [0.67.5](release-0.67.5.md) | `duration` e `dv01` dos títulos com vários fluxos cerca de duas vezes mais rápidas, e cotação, PU e taxa com 9% a 21% menos tempo, com os dias úteis dos fluxos contados de uma vez; resultados não mudam. |
| [0.67.4](release-0.67.4.md) | Funções escalares de dias úteis e de títulos dezenas a centenas de vezes mais rápidas, sem mudar preços, cotações e taxas oficiais; `yd.futuro.historico` cerca de três vezes mais rápido; datas com ano de dois dígitos; data e hora com fuso lidas no horário de Brasília; `NaN` com taxas fora do domínio. |
| [0.67.3](release-0.67.3.md) | Cotação da NTN-B, NTN-B1 e NTN-C soma os valores presentes no Polars, sem o laço em `Decimal`; resultados conferidos com o Excel não mudam. |
| [0.67.2](release-0.67.2.md) | Truncamento de `float` nos cálculos de títulos lê 15 dígitos significativos, como o Excel; taxa em `float` obtida por uma conta deixa de perder uma unidade da oitava casa. |
| [0.67.1](release-0.67.1.md) | `yd.tpf.leiloes` mantém os leilões quando a consulta da PTAX ao SGS falha, com `ptax` e `dv01_*_usd` nulos. |
| [0.67.0](release-0.67.0.md) | VNA no namespace de cada título (`yd.ntnb.vna`, `yd.ntnc.vna`, `yd.lft.vna`) e remoção de `yd.vna`; VNA da LFT consultado pela data de vigência e projetado por `dias_uteis`, com o fator diário arredondado como no BCB; `dir()` dos namespaces públicos restrito à API pública. |
| [0.66.3](release-0.66.3.md) | Calendário de divulgação do IPCA-15 em `yd.ipca15.calendario`, dia em que a ANBIMA coleta a projeção do IPCA; mensagens de erro de `yd.ipca.calendario` passam a citar o calendário do IBGE. |
| [0.66.2](release-0.66.2.md) | `yd.vna.valor` calcula o VNA realizado da NTN-B e da NTN-C com os números-índice, sem depender do VNA do fim da vigência; depois da última referência publicada, a base é calculada pelo índice; nova `yd.vna.realizado`, com o mesmo cálculo sem consultar a rede; na NTN-C, o pró-rata entre referências pode diferir em `0,000001`. |
| [0.66.1](release-0.66.1.md) | Números-índice do IGP-M pelo SGS/BCB (série 28655), disponíveis junto com a variação mensal; `origem_indice` da NTN-C em `yd.vna.contexto` passa a `SGS/BCB`; correção de `ComputeError` em `yd.futuro.intradia` com Polars 2.2.0. |
| [0.66.0](release-0.66.0.md) | `yd.interpolar` dedicada ao cálculo em lote, com datas e método obrigatórios e parâmetros nomeados; `Interpolador` aceita sequência de prazos; prazo negativo sem taxa e prazo de tipo não inteiro com erro no interpolador. |
| [0.65.0](release-0.65.0.md) | Projeção vigente de IPCA e IGP-M pela página de projeções da ANBIMA, com data de coleta e de validade, em `yd.ipca.taxa_projetada` e no novo `yd.igpm.taxa_projetada`; mês de referência das séries mensais como `competencia` (`Date`). |
| [0.64.1](release-0.64.1.md) | Timeout de leitura menor na primeira tentativa e dobrado na retentativa, com limites revistos por fonte; correção de `ComputeError` em `yd.cpm.contratos`. |
| [0.64.0](release-0.64.0.md) | Fonte explícita em `yd.tpf.leiloes` (`fonte="tn"` ou `fonte="bc"`) e remoção de `yd.tpf.leiloes_bcb`; taxas de `yd.tpf.secundario.mensal` em decimal; `nome_comercial` obrigatório em `yd.ntnb1.dv01`; erro para prazos conflitantes na curva zero e no interpolador; duration sem truncamento; ofertas de compra e venda de `yd.futuro.historico` na convenção da B3; correções em prêmio limpo, curvas zero e leilões. |
| [0.63.0](release-0.63.0.md) | Escalas decimais por modalidade, série histórica de DI Over, números-índice no contexto de VNA e índices do IGP-M desde agosto de 1994. |
| [0.62.0](release-0.62.0.md) | Consultas externas sem cache, remoção de `atualizar`, retry leve, indicadores SGS com `Decimal`, taxas Over diárias e Polars 2.0 como mínimo. |
| [0.61.0](release-0.61.0.md) | Calendário de pregões da B3 e exposição de `futuro.dv01_expr`. |
| [0.60.1](release-0.60.1.md) | Correção de consultas de um dia no SGS. |
| [0.60.0](release-0.60.0.md) | Contratos com `Decimal` e migração da API. |
| [0.59.0](release-0.59.0.md) | Taxas e DV01 analíticos; taxas retornam `float`. |
| [0.58.2](release-0.58.2.md) | Documentação e avisos no cálculo interno de projeção da LFT. |
| [0.58.1](release-0.58.1.md) | DV01 sem PU de referência, projeção da LFT e curvas zero de NTN-C. |
| [0.58.0](release-0.58.0.md) | Cotações em base 100 e taxas percentuais explícitas. |

## Sobre a recuperação do histórico

As notas de `0.58.0`, `0.58.1`, `0.58.2`, `0.59.0` e `0.60.1` foram
reconstituídas dos READMEs e diffs locais, com links para os commits usados.
O repositório local não contém tags dessas versões: os limites foram definidos
pelos incrementos de versão no `pyproject.toml`. Não foram inferidas datas de
publicação nem reconstruído um changelog completo.

O quadro de migração acumulada desde a `0.56.0`, que constava no README da
`0.58.0`, foi preservado naquela nota com seu escopo original. As orientações
históricas devem ser lidas em sequência com as notas seguintes para migrar até
a API atual.

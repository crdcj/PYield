# AGENTS.md

Instruções operacionais para agentes de IA neste repositório. Este arquivo não é
documentação do usuário; ele existe para melhorar decisões de implementação,
revisão e manutenção.

O diretório `dev/`, na raiz do projeto, é uma área de exploração e teste. Ele
pode conter scripts auxiliares que não pertencem ao código principal; preserve
esses arquivos nessa área para evitar poluir os demais diretórios do projeto.
Não crie, mova ou remova arquivos nessa área sem solicitação explícita.

## Prioridade Máxima

Reduza complexidade. Toda alteração deve ficar menor, mais coesa ou mais clara do
que a situação anterior. Só aumente a complexidade quando isso for necessário para
preservar contrato público, corrigir ambiguidade real ou evitar empurrar
complexidade para o usuário.

Antes de editar:
- entenda o padrão local antes de criar um novo;
- explicite incertezas quando elas afetarem API pública ou semântica de dados;
- prefira mudanças pequenas, verificáveis e diretamente ligadas ao pedido;
- não refatore código adjacente por gosto;
- não reverta mudanças existentes que você não fez.

No início da conversa, antes da primeira alteração no código, rode `git fetch` e
confira se a `main` local está atualizada com `origin/main`. Se estiver atrás,
traga os commits antes de mexer em qualquer arquivo: o `git status` sozinho não
consulta o GitHub. Depois disso, não é preciso repetir a conferência.

## Comandos Essenciais

Use `uv run` para comandos de projeto:
- `uv run pytest ...` para testes;
- `uv run ruff format ...` para formatação (inclui blocos de código em Markdown);
- `uv run ruff check ...` para lint;
- `uv run ty check` para tipos;
- `uv run zensical build --clean --strict` para gerar e validar a documentação.

Para visualizar e publicar a documentação, siga a seção
[Documentação](docs/desenvolvimento.md#documentação), que mantém o procedimento e a
configuração do GitHub Pages.

Para escolher o incremento de versão, siga o critério de
[Publicar uma versão](docs/desenvolvimento.md#publicar-uma-versão): quebra de
API pública entra em `minor` e nunca em `patch`.

Toda alteração em `.py` ou `.md` deve terminar com `uv run ruff format` e
`uv run ruff check` limpos nos arquivos tocados. Isso é padrão do projeto, não
etapa opcional.

Rode verificações focadas no que você alterou. Amplie para a suíte inteira quando
a mudança afetar contratos transversais, API pública ou parsing compartilhado.

Ao encaminhar valores opcionais para funções que exigem um valor não nulo, faça
o narrowing explícito com `is None` antes de helpers como `any_is_empty`. Esses
helpers validam valores vazios, mas não necessariamente são reconhecidos pelo
`ty` como type guards. Rode `uv run ty check` após refatorações que alterem
assinaturas ou fluxos condicionais.

## Fronteira Pública

Considere público o que é exportado em `pyield/__init__.py`, documentado em
`docs/` ou exposto por namespace público de objeto. Caminhos importáveis que não
fazem parte dessa fronteira são implementação, mesmo que tecnicamente acessíveis.

A API pública deve ser orientada ao objeto financeiro ou conceito usado pelo
usuário, não à fonte de dados. A fonte continua importante internamente e deve
aparecer na docstring pública, mas não deve forçar ergonomia ruim.

O namespace público deve refletir a autonomia semântica do conceito e a
ergonomia necessária para usá-lo, não apenas a fonte dos dados ou sua relação
temática com outro domínio. Conceitos com identidade, linguagem e fluxo de uso
próprios podem ser expostos na raiz quando o usuário consegue entendê-los sem
conhecer outro namespace. É o caso de `yd.ltn`, `yd.ntnb` e `yd.rmd`,
mesmo que estejam relacionados a TPF ou usem implementações agrupadas em
`pyield/tpf/`. Use um namespace de família quando o contexto da família for
necessário para interpretar a operação ou quando as funções formarem uma API
coesa desse domínio.

Conceitos de mesmo nome com metodologias distintas ficam no namespace de cada
objeto, não numa função única com um parâmetro que escolhe o objeto (como
`titulo`): isso gera parâmetros que só valem para um caso e validações
cruzadas. É o caso do VNA: `yd.ntnb.vna`, `yd.ntnc.vna` e `yd.lft.vna`. Quando
o conceito é de fato o mesmo, o mesmo módulo aparece em cada objeto que o usa:
`yd.ntnb1.vna` e `yd.ntnbp.vna` são o VNA da NTN-B.

Depois de uma migração, o caminho antigo sai; não mantenha o caminho legado
ao lado do novo.

Padrão atual:
- namespaces de objeto para famílias coesas: `yd.futuro.*`, `yd.tpf.*`,
  `yd.di1.*`, `yd.lft.*`, `yd.ipca.*`, `yd.du.*`, `yd.selic.*`,
  `yd.cpm.*`;
- indicadores simples e muito diretos podem ficar na raiz: `yd.ptax`,
  `yd.ptax_serie`, `yd.di_over`, `yd.di_over_serie`;
- `yd.selic` agrupa os indicadores diretamente relacionados à política
  monetária: `yd.selic.over`, `yd.selic.over_serie`, `yd.selic.meta` e
  `yd.selic.meta_serie`. O produto CPM e suas análises ficam em
  `yd.cpm.*`;
- namespaces de fonte (`b3`, `bc`, `anbima`, `ibge`) devem concentrar APIs
  técnicas, específicas da fonte ou infraestrutura interna. Evite duplicar neles
  aliases públicos que já foram migrados para objeto;
- use `intradia` como termo público padrão, não `intradiario`;
- mantenha testes de API pública enquanto a migração estiver em andamento. Eles
  podem proteger ausências temporárias de aliases legados, mas devem ser
  simplificados depois da migração estabilizar.

Padrão de exposição pública — único:

A docstring canônica fica **sempre na função de implementação**, onde está o
código que faz o trabalho. Módulos públicos (`tpf/__init__.py`, `selic/__init__.py`,
`__init__.py` raiz) apenas re-exportam — com `import X as Y` ou com `def` sem
docstring. `help(yd.tpf.taxas)` e mkdocstrings seguem o objeto e exibem a
docstring da implementação automaticamente.

Regras derivadas:
- nunca duplique docstring entre módulo público e implementação;
- se um módulo público precisar de `def`, ele só existe para adicionar
  comportamento (despacho condicional, transformação, validação). Sem
  comportamento extra, use alias direto;
- módulos públicos podem ter docstring de **módulo** descrevendo os membros
  disponíveis (ex: `selic/__init__.py` lista `over`, `over_serie`, `meta` e
  `meta_serie`), mas não docstrings de função;
- todo namespace público declara `__all__`. Quando `dir()` mostraria algo além
  dele (imports do próprio módulo ou submódulos do pacote), acrescente
  `def __dir__(): return __all__`. `tests/test_api_publica.py` verifica isso
  em todos os namespaces públicos.

Ao migrar API pública:
- mova a docstring canônica para a implementação se ela estiver no módulo
  público (é o caso comum de legado);
- atualize exports no namespace de objeto e na raiz quando aplicável;
- remova aliases duplicados dos namespaces de fonte quando essa for a decisão
  de arquitetura;
- atualize docs, README, notas de versão (com os exemplos de migração) e testes
  de fronteira pública.

## Nomenclatura

API pública, parâmetros públicos e colunas retornadas devem estar em português,
em `snake_case`, salvo termos técnicos realmente consolidados no domínio.

Use nomes canônicos da biblioteca na camada pública. Nomes da fonte são aceitáveis
na camada bruta/intermediária quando o código opera diretamente no payload da
fonte.

Colunas retornadas por funções públicas devem ser em português e estáveis. Se a
fonte alterna semântica entre taxa e preço, modele isso explicitamente para o
usuário; não esconda a diferença em uma coluna genérica que transfere a
interpretação para quem consome a biblioteca.

O mês de referência de um dado mensal se chama `competencia` e é `Date` (ou
`dt.date`) no primeiro dia do mês. Não use inteiro `YYYYMM` nem string na
camada pública: inteiro induz aritmética errada (`202612 + 1`) e ambos exigem
conversão para comparar ou cruzar com datas.

Ao nomear parâmetro, coluna ou texto de data, distinga de quando é o dado de
quando o valor vale:
- data de referência (`data_referencia`): o dia a que os dados da fonte se
  referem, como o dia do arquivo, da negociação ou da consulta;
- vigência: o período em que um valor vige, com início inclusivo e fim
  exclusivo; pode durar um único dia. A data de vigência é o dia em que o
  valor vige;
- data-base: apenas a origem do título, quando o VNA vale R$ 1.000. Não use
  para o início de uma vigência nem para o dia em que um valor vale.

A API pública recebe a data que interessa ao usuário; qual arquivo da fonte
contém o dado é detalhe interno. Exemplo: o arquivo do BCB com data de
referência em 11/12/2026 traz o VNA da LFT com data de vigência em 14/12/2026,
e `yd.lft.vna.valor` recebe a data de vigência.

## Docstrings

Docstrings devem estar em português e respeitar `line-length = 88`.

Docstring pública é contrato de API e documentação do usuário. Trate como dado
valioso: nunca apague, resuma, mova ou substitua uma docstring pública sem
preservar integralmente o conteúdo original e confirmar que o novo destino é o
correto. Em migrações, primeiro copie a docstring canônica para o destino
pretendido; só depois considere encurtar a origem.

Funções públicas usam estilo Google com as seções relevantes:
- `Args:`
- `Returns:`
- `Output Columns:`
- `Notes:`
- `Examples:`

Para funções públicas que retornam DataFrame, liste as colunas em
`Output Columns:` com tipo Polars e descrição. Inclua a fonte dos dados na
docstring pública quando a função buscar ou representar dado externo.

A docstring fica em um lugar só, a função de implementação, conforme o padrão
de exposição pública descrito em [Fronteira Pública](#fronteira-pública). Se
houver dúvida sobre qual é a implementação canônica, pare e pergunte antes de
editar.

Doctests devem usar dados reais e são validados pelo `pytest` configurado no
projeto. O namespace de doctest já fornece `yd` e `pl`.

## Dados e ETL

Módulos que buscam dados externos devem seguir o fluxo:
1. `_buscar_*`: fetch bruto, cache/retry quando aplicável, sem parsing;
2. `_parsear_*`: transforma bruto em estrutura inicial, sem conversões de domínio;
3. `_processar_*`: renomeia, tipa, calcula colunas e define ordem final;
4. função pública: orquestra, filtra e ordena.

Não use `try/except Exception` genérico para mascarar erro operacional. Erros
inesperados devem aparecer.

Datas válidas sem dados não são erro. Funções públicas de consulta devem retornar
DataFrame vazio, `None` ou `nan`, conforme o contrato. Reserve `ValueError` para
entrada malformada ou violação clara de domínio.

Use os conversores internos de data quando existirem. Entradas escalares devem
normalizar para `datetime.date`; coleções devem virar `pl.Series` com dtype
`Date`; formatos aceitos incluem `DD-MM-YYYY`, `DD/MM/YYYY` e `YYYY-MM-DD`.

## Polars

Todas as funções públicas tabulares retornam `polars.DataFrame` ou
`polars.Series`.

Em `with_columns`, prefira sintaxe de keyword:
`with_columns(coluna=expr)` em vez de `expr.alias("coluna")`.

Quando o encadeamento for simples, prefira um único `return (...)` com quebras por
método. Evite variáveis intermediárias que só repetem o pipeline.

Use parsers e expressões estruturadas do Polars em vez de manipulação manual de
strings quando houver suporte razoável.

## Testes

Valores de teste só podem ser alterados com autorização explícita do usuário.
Isso inclui entradas e resultados esperados de testes e doctests, fixtures e
arquivos de referência (como Parquet). Autorizar uma mudança na implementação
não autoriza automaticamente atualizar esses valores. Quando houver divergência,
apresente o valor anterior, o novo valor e a causa antes de pedir autorização.
Não regenere referências apenas para fazer os testes passarem.

Doctests devem verificar os valores brutos retornados. Não acrescente `round`,
formatação, tolerâncias ou normalizações para esconder diferenças ou reduzir a
precisão de uma verificação existente sem autorização explícita do usuário.

Teste a superfície que o usuário chama, não apenas helpers internos. Para ETL com
rede, substitua apenas a camada de fetch com `monkeypatch`, execute o fluxo
público e compare com Parquet de referência quando houver.

Dados brutos de referência devem ser salvos byte a byte como vieram da fonte.
Não normalize encoding, quebras de linha ou separadores em fixtures brutas.

Doctests são suficientes para funções escalares simples e pipelines triviais.
Crie testes dedicados para parsing complexo, múltiplos cenários, ZIP/HTML/CSV
não triviais ou DataFrames com transformações relevantes.

## Estilo de Mudança

Mantenha o diff cirúrgico:
- não reformate arquivos inteiros sem necessidade;
- não altere nomes públicos sem atualizar docs e testes;
- não crie abstração para uso único;
- remova apenas código morto criado pela sua alteração;
- registre no comentário final o que foi verificado e o que não foi possível
  verificar.

Se a árvore Git já estiver suja, trabalhe com as mudanças existentes. Elas podem
ser do usuário ou de outro passo da migração.

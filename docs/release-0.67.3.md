# Novidades na versão 0.67.3

A cotação da NTN-B, da NTN-B1 e da NTN-C passa a somar os valores presentes dos
fluxos diretamente no Polars, sem o laço de soma em `Decimal`. O resultado segue
a metodologia da STN: cada valor presente é arredondado em 10 casas e a soma é
truncada em 4.

Não há mudança incompatível: nenhuma função, assinatura, coluna ou tipo
existente foi alterado.

## Soma dos valores presentes

A soma em `float` do Polars bateu bit a bit com a do Excel nas 601 taxas
conferidas da NTN-B 2060, e nenhum resultado dos testes e exemplos existentes
mudou.

O truncamento do prazo em anos úteis, `n / 252` em 14 casas, também foi
conferido no Excel: o `TRUNCAR(n/252;14)` é igual ao truncamento escalar da
biblioteca em 12.600 prazos. A versão vetorial usa o truncamento nativo do
Polars, sem a leitura em 15 dígitos significativos, e a diferença na 14ª casa
não mudou nenhum de 79.722 preços conferidos de LTN, NTN-B e NTN-F.

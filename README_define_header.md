# `Pesquisar.define_header()`

Define **quais colunas** serão retornadas por [`search()`](README_search.md). Primeiro passo de qualquer pesquisa.

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.Pesquisar.define_header(header: list[list]) -> DbDriverSearch   # retorna self
```

## Formato

Matriz de **2 linhas × N colunas**:

| Linha | Conteúdo                       |
| ----- | ------------------------------ |
| 0     | Nome da tabela de cada coluna  |
| 1     | Nome da coluna                 |

```python
header = [
    ["users", "orders", "orders"],
    ["name",  "product","status"],
]
```

## O que o método grava

| Atributo                    | Conteúdo                                                                  |
| --------------------------- | ------------------------------------------------------------------------- |
| `Pesquisar.header`          | Header só com as colunas **válidas**                                      |
| `Pesquisar.header_positions`| Posições (no header original) das colunas válidas                         |
| `Pesquisar.table`           | Tabela da 1ª coluna válida — é a tabela base do `FROM`                    |
| `Pesquisar._original_header`| Header original, usado por `search(complete=True)`                        |

## Exemplos

### Uma tabela

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]).search()
# → [["users", "users"], ["id", "name"], [1, "Ana"], [2, "Bruno"], [3, "Carla"]]
```

### Várias tabelas (exige [`define_relationships`](README_define_relationships.md))

```python
(db.Pesquisar
   .define_header([["users", "orders"], ["name", "product"]])
   .define_relationships([["orders", "users", "user_id", "id", 1]])
   .search())
# → [["users", "orders"], ["name", "product"], ["Ana", "Mouse"], ["Bruno", "Teclado"], ["Ana", "Monitor"]]   (ordem das linhas não garantida)
```

### Coluna repetida e ordem livre

```python
db.Pesquisar.define_header([["users", "users"], ["id", "id"]]).search()
# → [["users", "users"], ["id", "id"], [1, 1], [2, 2], [3, 3]]
```

A ordem das colunas na saída é a ordem do header.

## Casos excepcionais

| Caso                                                         | Comportamento                                                                                                         |
| ------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------- |
| Coluna inexistente **misturada** com colunas válidas         | É **descartada** em silêncio: `[["users","users"],["zzz","id"]]` → saída só com `id`. Com `search(complete=True)` volta preenchida com `default` |
| Mesma coluna repetida                                        | Permitido                                                                                                             |
| Colunas de tabelas diferentes                                | Exigem `define_relationships` cobrindo todas as tabelas (erro no `search()`, não no `define_header`)                  |
| Primeira coluna define a tabela base                         | `[["orders","users"],["id","id"]]` usa `orders` como `FROM`                                                           |
| Chamar de novo antes do `search()`                           | Substitui o header anterior                                                                                           |
| `debug` (via `search(debug=True)`)                           | O `define_header` em si não imprime nada                                                                              |

## Erros

Todos são `ValueError`.

| Situação                                              | Mensagem                                                                                          |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| Menos de 2 linhas (`[["users"]]`, `[]`, `None`)       | `Matriz inválida. É necessário ter ao menos 2 linhas.`                                            |
| Linha de tabelas e de colunas com tamanhos diferentes | `Matriz inválida. O número de colunas na linha de tabelas e na linha de colunas deve ser o mesmo.`|
| Tabela inexistente (`[["x"],["id"]]`)                 | `Tabela x não encontrada no schema.`                                                              |
| **Nenhuma** coluna válida (`[["users"],["zzz"]]`)     | `Nenhuma coluna válida foi encontrada na matriz.`                                                 |
| Argumento não é matriz (ex.: `"abc"`)                 | `Tabela a não encontrada no schema.` (a string é lida caractere a caractere)                      |

Erros no `search()` relacionados ao header: `Header não definido. Use define_header antes de pesquisar.` (sem chamar `define_header`) e `Relacionamentos insuficientes para conectar as tabelas do select: orders` (tabelas sem relacionamento).

## Veja também

[README_search.md](README_search.md) · [README_define_filter.md](README_define_filter.md) · [README_define_relationships.md](README_define_relationships.md) · [README_reset.md](README_reset.md)

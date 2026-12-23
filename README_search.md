# `Pesquisar.search()`

Monta e executa o `SELECT` definido por `define_header` (+ `define_filter` / `define_relationships`) e devolve uma matriz (ou CSV).

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.Pesquisar.search(
    reset: bool = True, complete: bool = False, default: Any = None,
    approximate: bool = False, only_stmt: bool = False, debug: bool = False,
    csv: bool = False, csv_sep: str = ";", csv_newline: str = "\r\n",
) -> list[list] | str
```

## Parâmetros

| Parâmetro      | Padrão   | Descrição                                                                                                  |
| -------------- | -------- | ---------------------------------------------------------------------------------------------------------- |
| `reset`        | `True`   | Limpa header/filter/relationships após a busca (ver [README_reset.md](README_reset.md))                    |
| `complete`     | `False`  | Mantém no resultado **todas** as colunas do header original, inclusive as inexistentes no schema           |
| `default`      | `None`   | Valor das colunas inexistentes quando `complete=True`                                                      |
| `approximate`  | `False`  | Transforma textos simples do filtro em `LIKE '%valor%'`                                                    |
| `only_stmt`    | `False`  | Devolve só o SQL gerado, sem executar                                                                      |
| `debug`        | `False`  | Imprime o processamento do filtro e o `SELECT` gerado                                                      |
| `csv`          | `False`  | Devolve `str` CSV. Ver [README_csv.md](README_csv.md)                                                      |
| `csv_sep`      | `";"`    | Separador do CSV (1 caractere)                                                                             |
| `csv_newline`  | `"\r\n"` | Quebra de linha do CSV                                                                                     |

## Retorno

`[tabelas, colunas, *registros]` (listas). Ex.: `[["users","users"], ["id","name"], [1,"Ana"], ...]`.
Com `only_stmt=True`: `[[sql]]`. Com `csv=True`: `str`.

## Exemplos

### Básico

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]).search()
# → [["users","users"], ["id","name"], [1,"Ana"], [2,"Bruno"], [3,"Carla"]]
```

### Com filtro e JOIN

```python
(db.Pesquisar
   .define_header([["users", "orders", "orders"], ["name", "product", "status"]])
   .define_relationships([["orders", "users", "user_id", "id", 1]])
   .define_filter([["orders"], ["status"], ["OPEN"]])
   .search())
# → [["users","orders","orders"], ["name","product","status"], ["Ana","Mouse","OPEN"], ["Ana","Monitor","OPEN"]]
```

### `complete` + `default`

```python
(db.Pesquisar
   .define_header([["users", "users", "users"], ["id", "nome_inexistente", "name"]])
   .search(complete=True, default="-"))
# → [["users","users","users"], ["id","nome_inexistente","name"],
#    [1,"-","Ana"], [2,"-","Bruno"], [3,"-","Carla"]]
```

Sem `complete`, a coluna inexistente some: `[["users","users"], ["id","name"], ...]`.

### `approximate`

```python
(db.Pesquisar
   .define_header([["users", "users"], ["id", "name"]])
   .define_filter([["users"], ["name"], ["ar"]])
   .search(approximate=True))
# → [["users","users"], ["id","name"], [3,"Carla"]]      (name LIKE '%ar%')
```

### `only_stmt`

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]).search(only_stmt=True)
# → [["SELECT users.id, users.name \nFROM users"]]
```

Com filtro o SQL traz parâmetros: `WHERE users.id = :id_1` (os valores não aparecem).

### `reset=False`

```python
db.Pesquisar.define_header([["users"], ["id"]]).search(reset=False)
db.Pesquisar.search()        # reutiliza o header (e reseta no fim)
```

### `debug`

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]) \
    .define_filter([["users"], ["id"], [">1"]]).search(debug=True)
# imprime:
#   Processing filter row: ['>1']
#     Column: users.id (type: NUMBER), Raw value: >1, Parsed value: 1
#     operation: > on column users.id with value 1 (parsed from '>1')
#     Condition added: users.id > :id_1
#   SELECT statement: SELECT users.id, users.name FROM users WHERE users.id > :id_1
```

### `csv`

```python
db.Pesquisar.define_header([["users"]*3, ["id", "name", "active"]]).search(csv=True)
# → "\ufefflinhas:3, colunas:3, colunas_dummy:, colunas_ok:users.id/users.name/users.active\r\nN;T;B\r\nusers;users;users\r\nid;name;active\r\n1;Ana;1\r\n2;Bruno;0\r\n3;Carla;1\r\n"
```

## Casos excepcionais

| Caso                                              | Comportamento                                                                                                                                  |
| ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Coluna inexistente (tabela existe)                | Tratada como *dummy*: ignorada no SELECT; com `complete=True` volta preenchida com `default`; em CSV aparece em `colunas_dummy`               |
| **Nenhuma** coluna válida no header               | `ValueError: Nenhuma coluna válida foi encontrada na matriz.` — mesmo com `complete=True` ou `csv=True`                                        |
| Nenhum registro encontrado                        | Só as 2 linhas de cabeçalho: `[["users"], ["id"]]`. Em CSV, resumo (`linhas:0`) + as 3 linhas de cabeçalho                                                        |
| `complete=True` sem colunas inválidas             | Resultado idêntico ao normal. `complete` **não** adiciona colunas que não estavam no header                                                    |
| `complete=True` + `csv=True`                      | Colunas inexistentes têm tipo inferido pelo `default` (ex.: `default=0` → `N`; `None` → `T`)                                                   |
| `approximate=True`                                | Só colunas de **texto**; só `str` não vazia que **não** comece com `!= >= <= > < *` nem termine com `*`. Números/datas e valores já com operador/curinga ficam como estão. Evite valores iniciados por `=`/`==` (viram `*==valor*`) |
| `only_stmt=True`                                  | Retorna **antes** do `reset`: o estado é mantido. `csv` é ignorado (volta `[[sql]]`)                                                           |
| Ordem das linhas                                  | Sem `ORDER BY`; depende do banco. Para ordenar use `execute_stmt`                                                                              |
| Erro durante a busca                              | O estado **não** é resetado; chame `db.Pesquisar.reset()` antes de nova consulta                                                               |
| Linhas duplicadas por JOIN                        | Não há `DISTINCT`                                                                                                                              |
| Transação                                         | Somente leitura; não faz `commit`                                                                                                              |

## Erros

| Situação                                             | Exceção                        | Mensagem / observação                                                                  |
| ---------------------------------------------------- | ------------------------------ | -------------------------------------------------------------------------------------- |
| `search()` sem `define_header`                       | `ValueError`                   | `Header não definido. Use define_header antes de pesquisar.`                           |
| Header com coluna(s) inexistente(s) e **nenhuma** válida | `ValueError`           | `Nenhuma coluna válida foi encontrada na matriz.`                                      |
| Header com tabela inexistente                        | `ValueError`                   | `Tabela nada não encontrada no schema.` (tabela inexistente **não** vira dummy; só coluna)  |
| Header/filtro com tabelas não ligadas                | `ValueError`                   | `Relacionamentos insuficientes para conectar as tabelas do select: orders`             |
| Erros de `define_*` (matriz inválida, tabela inexistente...) | `ValueError`           | Ver [header](README_define_header.md), [filter](README_define_filter.md), [relationships](README_define_relationships.md) |
| Erro do banco (valor incompatível, SQL inválido)     | `sqlalchemy.exc.*`             | Propagado do SQLAlchemy                                                                |
| `csv=True` com `csv_sep` de 0 ou 2+ caracteres       | `TypeError`                    | `"delimiter" must be a 1-character string`                                             |
| Linha de filtro mais curta que as colunas            | `IndexError`                   | `list index out of range`, já no `define_filter` (ver [filter](README_define_filter.md)) |

## Veja também

[README_define_header.md](README_define_header.md) · [README_define_filter.md](README_define_filter.md) · [README_define_relationships.md](README_define_relationships.md) · [README_csv.md](README_csv.md) · [README_reset.md](README_reset.md)

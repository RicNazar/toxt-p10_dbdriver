# `define_filter()`

Define o critério `WHERE` de uma pesquisa ([`Pesquisar`](README_search.md)) ou o filtro extra de uma atualização ([`Atualizar`](README_update.md)). Disponível nos dois sub-objetos (herdado de `DbDriverCore`).

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.Pesquisar.define_filter(filter: list[list], debug: bool = False) -> self
db.Atualizar.define_filter(filter: list[list], debug: bool = False) -> self
```

| Parâmetro | Descrição                                                                                                 |
| --------- | --------------------------------------------------------------------------------------------------------- |
| `filter`  | Matriz ≥ 3 linhas × N colunas (abaixo)                                                                     |
| `debug`   | `True` imprime as colunas inválidas ignoradas. (Para ver como cada valor é interpretado use `search(debug=True)`) |

## Formato

| Linha | Conteúdo                       |
| ----- | ------------------------------ |
| 0     | Nome da tabela de cada coluna  |
| 1     | Nome da coluna                 |
| 2+    | Valores de filtro              |

- **Mesma linha** → `AND` entre colunas diferentes.
- **Linhas diferentes** → `OR` entre as linhas.
- **Mesma coluna (tabela+coluna) repetida na mesma linha** → `OR` entre esses valores, depois `AND` com o resto.

## Sintaxe dos valores

| Valor                        | Significado                                                                                           | Exemplo (`users`)                    |
| ---------------------------- | ----------------------------------------------------------------------------------------------------- | ------------------------------------ |
| literal                      | Igualdade, convertendo para o tipo da coluna                                                          | `2`, `"Ana"`, `"2026-01-05"`         |
| `">"` `">="` `"<"` `"<="`    | Comparação (colunas numéricas/data)                                                                   | `">=2"`                              |
| `"!="`                       | Diferente; em texto com `*` vira `NOT LIKE`                                                           | `"!=Ana"`, `"!=*r*"`                 |
| `"=="`                       | Numérico/data: igualdade. Texto: `LIKE` com o valor (`%` e `_` valem como curinga SQL)                | `"==ana"`                            |
| `"=="` sozinho               | Texto: `IS NULL OR = ''`. Outros tipos: `IS NULL`                                                     | `"=="`                               |
| `*` no início/fim (texto)    | `LIKE` (`"Ana*"` começa, `"*na"` termina, `"*r*"` contém)                                             | `"*r*"`                              |
| `null` / `=null` / `==null`  | `IS NULL` (ignora espaços e maiúsculas)                                                               | `"null"`                             |
| `!=null`                     | `IS NOT NULL`                                                                                         | `"!=null"`                           |

Conversões automáticas: inteiros (`"2"` → `2`), decimais, booleanos (`"1"`, `"true"`, `"t"`, `"y"`, `"yes"` → verdadeiro; qualquer outro texto → falso), datas (`YYYY-MM-DD`, `DD/MM/YYYY`, ISO 8601) e data-hora.

## Exemplos

### AND entre colunas

```python
(db.Pesquisar.define_header([["users", "users"], ["id", "name"]])
   .define_filter([["users", "users"], ["id", "name"], [">=2", "*r*"]])
   .search())
# → [["users","users"], ["id","name"], [2, "Bruno"], [3, "Carla"]]
```

### OR entre linhas

```python
.define_filter([["users"], ["name"], ["Ana"], ["Carla"]])
# → [1, "Ana"], [3, "Carla"]
```

### OR dentro da mesma linha (coluna repetida)

```python
db.Pesquisar.define_header([["orders"], ["id"]]).define_filter([
    ["orders", "orders", "orders"],
    ["id",     "id",     "status"],
    ["100",    "102",    "OPEN"],
]).search()
# → [["orders"], ["id"], [100], [102]]   (id = 100 OR id = 102) AND status = 'OPEN'
```

### NULL

```python
.define_filter([["users"], ["created_on"], ["null"]])      # → [2, "Bruno"]
.define_filter([["users"], ["created_on"], ["!=null"]])    # → [1, "Ana"], [3, "Carla"]
```

### Texto e curingas

```python
.define_filter([["users"], ["name"], ["Ana*"]])     # → [1, "Ana"]
.define_filter([["users"], ["name"], ["!=*r*"]])    # → [1, "Ana"]
.define_filter([["users"], ["name"], ["==ana"]])    # → [1, "Ana"] (LIKE; maiúsc./minúsc. depende do banco)
```

### Booleano e data

```python
.define_filter([["users"], ["active"], ["true"]])             # → Ana, Carla
.define_filter([["users"], ["created_on"], [">=2026-02-01"]]) # → Carla
.define_filter([["users"], ["created_on"], ["01/02/2026"]])   # → Carla
```

### Filtro extra em `Atualizar`

```python
(db.Atualizar.define_data([["orders"]*4, ["id","user_id","status","MD"], [100, 1, "CLOSED", "U"]])
   .define_filter([["orders"], ["status"], ["OPEN"]])
   .update())
```

### Filtrar por tabela do JOIN

```python
(db.Pesquisar.define_header([["users"], ["name"]])
   .define_relationships([["orders", "users", "user_id", "id", 1]])
   .define_filter([["orders"], ["status"], ["CLOSED"]])
   .search())
# → [["users"], ["name"], ["Bruno"]]
```

## Casos excepcionais

| Caso                                                              | Comportamento                                                                                                                  |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Valores **falsy**: `None`, `0`, `False`, `""`                     | **Ignorados** (o filtro não é aplicado). `[0]` devolve todas as linhas. Use `"0"` (texto) para filtrar zero e `"false"` para booleano falso |
| Linha só com `None`, ou só 2 linhas (sem valores)                 | Sem filtro (todas as linhas)                                                                                                   |
| Coluna inexistente **misturada** com válidas                      | A coluna **e o seu valor** são descartados em silêncio (`debug=True` avisa)                                                    |
| Operador de nulo não suportado (`">null"`, `"<null"`)             | Condição ignorada em silêncio                                                                                                  |
| `>`, `>=`, `<`, `<=` em coluna de **texto**                       | **Não** viram comparação: o texto inteiro (`">B"`) é comparado por igualdade                                                   |
| `"=Ana"` (um só `=`)                                              | Tratado como texto literal `"=Ana"`; só `"=null"` é reconhecido                                                                |
| `*` em coluna não-texto (`["*"]` em `id`)                         | Sem curinga; tenta converter e cai para comparação literal (sem resultados)                                                    |
| Valor que não converte (`"abc"` em `id`, `"xx"` em data)          | Compara como texto; no SQLite devolve 0 linhas, outros bancos podem levantar erro do banco                                     |
| Tupla `(">=", 2)`                                                 | **Não suportada** — vira parâmetro inválido (`sqlalchemy.exc.ProgrammingError` no SQLite). Use `">=2"`                         |
| Linha de valores **maior** que o nº de colunas                    | Valores extras ignorados                                                                                                       |
| Linha de valores **menor** que o nº de colunas (`[1]` p/ 2 colunas)| `IndexError: list index out of range` — complete com `None`                                                                   |
| Filtro em tabela fora do header/relationships                     | `ValueError: Relacionamentos insuficientes...` no `search()` (o `define_filter` valida só o schema)                            |
| Não existe escape para a string literal `"null"`                  | Use um statement SQLAlchemy ([`execute_stmt`](README_execute_stmt.md))                                                         |
| `approximate=True` no `search`                                    | Envolve textos simples com `*...*`. Ver [README_search.md](README_search.md)                                                   |

## Erros

Todos `ValueError`, na hora do `define_filter`:

| Situação                                              | Mensagem                                                                                           |
| ----------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Menos de 2 linhas                                     | `Matriz inválida. É necessário ter ao menos 2 linhas.`                                             |
| Tabelas e colunas com tamanhos diferentes             | `Matriz inválida. O número de colunas na linha de tabelas e na linha de colunas deve ser o mesmo.` |
| Tabela inexistente                                    | `Tabela x não encontrada no schema.`                                                               |
| Nenhuma coluna válida                                 | `Nenhuma coluna válida foi encontrada na matriz.`                                                  |

## Veja também

[README_search.md](README_search.md) · [README_update.md](README_update.md) · [README_define_relationships.md](README_define_relationships.md)

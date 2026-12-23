# `Atualizar.define_data()`

Define os dados de escrita (insert / update / delete) que serão executados por [`update()`](README_update.md).

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.Atualizar.define_data(data: list[list]) -> DbDriverUpdate   # retorna self
```

## Formato

Matriz **≥ 3 linhas × N colunas**; a **última coluna é sempre `"MD"`** (marcador da operação):

| Linha | Conteúdo                                       |
| ----- | ---------------------------------------------- |
| 0     | Nome da tabela de cada coluna                  |
| 1     | Nome da coluna (a última obrigatoriamente `"MD"`) |
| 2+    | Valores + marcador na coluna `MD`              |

```python
data = [
    ["users", "users", "users",     "users"],
    ["id",    "name",  "email",     "MD"   ],
    [1,       "Ana R.","ana@x.com", "U"    ],
    [5,       "Novo",  "novo@x.com","U"    ],
    [3,       None,    None,        "D"    ],
]
```

### Marcadores (`MD`)

| Marcador            | Operação                                                                                         |
| ------------------- | ------------------------------------------------------------------------------------------------ |
| `"U"` / `"A"`       | Upsert (equivalentes). Com PK nos dados: atualiza se existir, senão insere                       |
| `"U<n>"` / `"A<n>"` | Sem PK nos dados: as **n primeiras colunas** são o `WHERE`, as demais o `SET`. Ex.: `"U1"`        |
| `"D"`               | Remove (por PK ou, sem PK, pelas colunas informadas com valor)                                   |

Os marcadores são **maiúsculos**: `"u"`, `"X"`, `None` e `""` são inválidos.

## O que o método grava

| Atributo                  | Conteúdo                                                        |
| ------------------------- | --------------------------------------------------------------- |
| `Atualizar.data`          | Data só com as colunas válidas + `MD`                           |
| `Atualizar.data_positions`| Posições (na data original) das colunas mantidas                |

## Exemplos

### Upsert com PK

```python
db.Atualizar.define_data([
    ["users", "users",  "users",     "users"],
    ["id",    "name",   "email",     "MD"   ],
    [1,       "Ana R.", "ana@x.com", "U"    ],   # atualiza
    [5,       "Novo",   "novo@x.com","U"    ],   # insere
]).update()
# → [1, 5]
```

### Delete

```python
db.Atualizar.define_data([["orders", "orders"], ["id", "MD"], [101, "D"]]).update()   # → []
```

### Sem PK: `U1` (WHERE na 1ª coluna, SET nas demais)

```python
db.Atualizar.define_data([
    ["users", "users",      "users"],
    ["name",  "email",      "MD"   ],
    ["Ana",   "novo@x.com", "U1"   ],   # UPDATE users SET email='novo@x.com' WHERE name='Ana'
]).update()
# → [None]    (sem PK nos dados o ID não é conhecido)
```

### Linha mais curta que o header

```python
db.Atualizar.define_data([
    ["users", "users", "users", "users"],
    ["id",    "name",  "email", "MD"   ],
    [7,       "Zé"],                      # completada com None → MD = None → erro no update()
])
```

Linhas curtas são completadas com `None`; como o `MD` fica `None`, o `update()` falha com `Valor inválido na coluna MD:`. Informe sempre o marcador.

## Casos excepcionais

| Caso                                                    | Comportamento                                                                                                                       |
| ------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| Colunas inexistentes **misturadas** com válidas         | Descartadas em silêncio (com os respectivos valores)                                                                                |
| Várias tabelas na matriz                                | Só valida que cada tabela existe; o `update()` usa a **tabela da 1ª coluna** para tudo. Use uma tabela por `data`                   |
| Primeira coluna inteira com `None` (ex.: `id`)          | No `update()` recebe automaticamente `max(id)+1` (linhas não `D`)                                                                   |
| `data` com cabeçalho e nenhuma linha                    | `define_data` aceita; o `update()` falha                                                                                            |
| Chamar de novo                                          | Substitui o `data` anterior                                                                                                         |
| Valores                                                 | Convertidos para o tipo da coluna no `update()` (`"300"` → `300`, datas `YYYY-MM-DD`/`DD/MM/YYYY`, booleanos `"true"`, etc.)        |

## Erros

Todos `ValueError`, em `define_data`:

| Situação                                                           | Mensagem                                                                  |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------- |
| `data` vazio / `None` / com menos de 2 linhas                      | `A coluna "MD" deve ser a última coluna e não pode ser a única.`          |
| Sem `"MD"`, `"MD"` fora da última posição, ou `"MD"` como única coluna | `A coluna "MD" deve ser a última coluna e não pode ser a única.`      |
| Nenhuma coluna/tabela válida (ex.: `[["users","users"],["zzz","MD"]]`) | `Nenhuma coluna válida encontrada na data.`                           |

Os erros de conteúdo (marcador inválido, colunas obrigatórias ausentes...) aparecem em [`update()`](README_update.md).

## Veja também

[README_update.md](README_update.md) · [README_define_filter.md](README_define_filter.md) · [README_get_schema.md](README_get_schema.md)

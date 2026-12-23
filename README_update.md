# `Atualizar.update()`

Executa as operações definidas em [`define_data`](README_define_data.md) (insert, update, delete) e devolve os IDs afetados/inseridos.

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.Atualizar.update(reset: bool = True, csv: bool = False,
                    csv_sep: str = ";", csv_newline: str = "\r\n") -> list | str
```

## Parâmetros

| Parâmetro      | Padrão   | Descrição                                                                                      |
| -------------- | -------- | ---------------------------------------------------------------------------------------------- |
| `reset`        | `True`   | Limpa `data`/`filter` após executar (ver [README_reset.md](README_reset.md))                   |
| `csv`          | `False`  | Devolve os IDs em `str` CSV                                                                    |
| `csv_sep`      | `";"`    | Separador do CSV (1 caractere)                                                                 |
| `csv_newline`  | `"\r\n"` | Quebra de linha do CSV                                                                         |

## Retorno

Lista simples com o ID (valor da PK) de cada linha `U`/`A` processada, na ordem dos dados. Linhas `D` **não** geram ID.

Com `csv=True`: `"\ufefflinhas:2, colunas:1, colunas_dummy:, colunas_ok:__result__.id\r\nN\r\n__result__\r\nid\r\n1\r\n5\r\n"` (resumo, tipo, tabela `__result__`, cabeçalho `id`, um ID por linha). Tipo `N` se os IDs forem números, `T` caso contrário; sem IDs, `T`. Ver [README_csv.md](README_csv.md).

## Regras por marcador

| Marcador | Regra                                                                                                                                                                  |
| -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `U`/`A` com PK | `UPDATE ... WHERE pk = valor`. Se 0 linhas mudaram e o registro **existe**, devolve o ID mesmo assim. Se **não existe**, faz `INSERT` (exige colunas `NOT NULL` sem default) |
| `U<n>`/`A<n>` sem PK | `UPDATE` com as `n` primeiras colunas no `WHERE` e as demais no `SET` (valores `None` do `SET` são ignorados). Se nada for atualizado, faz `INSERT`. O ID devolvido é o do `INSERT`, ou `None` se atualizou |
| `D` com PK | `DELETE ... WHERE pk = valor`                                                                                                                                  |
| `D` sem PK | `DELETE` por todas as colunas informadas com valor (linha sem nenhum valor é ignorada)                                                                               |
| Filtro extra (`define_filter`) | Acrescenta `AND filtro` aos `UPDATE`/`DELETE`                                                                                                  |
| 1ª coluna inteira `None` | Recebe `max(coluna)+1` (considera o banco e os valores da própria data)                                                                                  |

## Batch automático

Com **mais de 20 linhas**, todas `U`/`A` (sem `D` nem `U<n>`) e a PK presente no `data`, o driver agrupa os `UPDATE`/`INSERT` em lote e lê as PKs existentes em blocos de até **900 IDs**. Caso contrário, processa linha a linha. O resultado é o mesmo.

## Exemplos

### Upsert

```python
db.Atualizar.define_data([
    ["users", "users",  "users",     "users"],
    ["id",    "name",   "email",     "MD"   ],
    [1,       "Ana R.", "ana@x.com", "U"    ],
    [5,       "Novo",   "novo@x.com","U"    ],
]).update()
connection.commit()
# → [1, 5]
```

### Insert com ID automático

```python
db.Atualizar.define_data([
    ["users", "users", "users", "users"],
    ["id",    "name",  "email", "MD"   ],
    [None,    "N",     "n@x.com","U"   ],
    [None,    "M",     "m@x.com","A"   ],
]).update()
# → [4, 5]
```

### Delete

```python
db.Atualizar.define_data([["orders", "orders"], ["id", "MD"], [101, "D"]]).update()            # → []
db.Atualizar.define_data([["orders", "orders"], ["product", "MD"], ["Mouse", "D"]]).update()   # → [] (por coluna)
```

### UPDATE sem PK (`U1`)

```python
db.Atualizar.define_data([
    ["users", "users",      "users"],
    ["name",  "email",      "MD"   ],
    ["Ana",   "novo@x.com", "U1"   ],
]).update()
# → [None]
```

### Com filtro extra

```python
(db.Atualizar
   .define_data([["orders"]*4, ["id", "user_id", "status", "MD"], [100, 1, "CLOSED", "U"]])
   .define_filter([["orders"], ["status"], ["OPEN"]])   # só atualiza se status atual = OPEN
   .update())
# → [100]
```

### Em CSV

```python
db.Atualizar.define_data([["users"]*4, ["id", "name", "email", "MD"], [1, "Ana R.", "a@x.com", "U"]]).update(csv=True)
# → "\ufefflinhas:1, colunas:1, colunas_dummy:, colunas_ok:__result__.id\r\nN\r\n__result__\r\nid\r\n1\r\n"
```

### `reset=False`

```python
db.Atualizar.define_data(data).update(reset=False)   # data continua definido
db.Atualizar.update()                                 # repete a operação
```

## Casos excepcionais

| Caso                                                          | Comportamento                                                                                                                                  |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| **Sem commit**                                                | O driver não faz `commit`/`rollback`. Chame `connection.commit()` (ou use `with engine.begin()`)                                               |
| Filtro extra impede o `UPDATE`, mas o registro existe         | **O ID é devolvido assim mesmo** (a existência é checada sem o filtro); nada foi alterado. Confira com uma pesquisa se precisar                |
| `D` de registro inexistente                                   | Sem erro; retorna `[]`                                                                                                                         |
| `D` por colunas sem nenhum valor                              | Linha ignorada                                                                                                                                 |
| `U` só com a PK (`[1, "U"]`) e registro existente             | Devolve o ID sem alterar nada                                                                                                                  |
| Linhas misturando `U`, `A` e `D`                              | Processadas em ordem; só `U`/`A` aparecem no retorno                                                                                           |
| Tipos                                                         | Convertidos pelo tipo da coluna (`"300"` → `300`). Valor não convertível (`"abc"` em coluna inteira) segue ao banco e falha lá                 |
| Erro no meio da operação                                      | Linhas anteriores já foram enviadas ao banco; faça `connection.rollback()` e `db.Atualizar.reset()`                                            |
| Várias tabelas no `data`                                      | Usa a tabela da 1ª coluna para todas                                                                                                           |
| `FOREIGN KEY`                                                 | Depende do banco (SQLite só valida com `PRAGMA foreign_keys=ON`)                                                                               |

## Erros

| Situação                                                       | Exceção                            | Mensagem                                                                                   |
| -------------------------------------------------------------- | ---------------------------------- | ------------------------------------------------------------------------------------------ |
| `update()` sem `define_data`                                   | `ValueError`                       | `Data não definida. Use define_data antes de atualizar.`                                   |
| `data` só com cabeçalho (sem linhas)                           | `ValueError`                       | `Data inválida. É necessário ao menos uma linha de dados.`                                 |
| Marcador inválido (`"X"`, `"u"`, `None`, `""`, linha curta)    | `ValueError`                       | `Valor inválido na coluna MD: X`                                                           |
| `U`/`A` sem PK e sem número                                    | `ValueError`                       | `Marcador 'U' sem PK nos dados requer número de colunas where (ex: A2, U2).`               |
| `U0`, ou `U<n>` com `n` ≥ nº de colunas                        | `ValueError`                       | `Número de colunas where inválido em 'U0'.`                                                |
| Insert sem colunas obrigatórias                                | `ValueError`                       | `Insert inválido: faltam colunas obrigatórias sem default: name, email`                    |
| `NOT NULL` violado com valor `None` explícito                  | `sqlalchemy.exc.IntegrityError`    | `NOT NULL constraint failed: users.name`                                                   |
| PK/UNIQUE duplicada, tipo incompatível                         | `sqlalchemy.exc.IntegrityError`    | Erro do banco                                                                              |
| `csv_sep` de 0 ou 2+ caracteres com `csv=True`                 | `TypeError`                        | `"delimiter" must be a 1-character string` (a escrita no banco **já ocorreu**)             |
| Batch com `None` explícito em coluna `NOT NULL`                | `sqlalchemy.exc.IntegrityError`    | `NOT NULL constraint failed: users.email`                                                  |

Erros de `define_data` (`MD` ausente, nenhuma coluna válida) estão em [README_define_data.md](README_define_data.md).

## Veja também

[README_define_data.md](README_define_data.md) · [README_define_filter.md](README_define_filter.md) · [README_csv.md](README_csv.md) · [README_reset.md](README_reset.md)

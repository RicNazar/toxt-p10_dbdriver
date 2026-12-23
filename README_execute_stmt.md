# `DbDriver.execute_stmt()`

Executa um *statement* do SQLAlchemy (`select`, `insert`, `update`, `delete`, `text(...)`) e devolve o resultado como matriz (ou CSV).

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.execute_stmt(stmt, csv: bool = False, csv_sep: str = ";",
                csv_newline: str = "\r\n") -> list[list] | str
```

## Parâmetros

| Parâmetro      | Tipo                  | Padrão   | Descrição                                                                      |
| -------------- | --------------------- | -------- | ------------------------------------------------------------------------------ |
| `stmt`         | statement SQLAlchemy  | —        | Objeto executável (`select(...)`, `insert(...)`, `text(...)`...). **Não** é `str`. |
| `csv`          | `bool`                | `False`  | `True` devolve `str` CSV. Ver [README_csv.md](README_csv.md).                  |
| `csv_sep`      | `str`                 | `";"`    | Separador do CSV (1 caractere).                                                |
| `csv_newline`  | `str`                 | `"\r\n"` | Quebra de linha do CSV.                                                        |

## Retorno

Igual a [`execute()`](README_execute.md): `[["__result__", ...], [colunas], *registros]` quando há linhas, ou `[["__meta__"], ["rowcount"], [n]]` quando não há.

## Exemplos

### SELECT

```python
from sqlalchemy import select
stmt = select(users.c.id, users.c.name).where(users.c.id >= 2)
db.execute_stmt(stmt)
# → [["__result__", "__result__"], ["id", "name"], [2, "Bruno"], [3, "Carla"]]
```

### INSERT

```python
db.execute_stmt(users.insert().values(id=9, name="Zé", email="ze@x.com"))
# → [["__meta__"], ["rowcount"], [1]]
connection.commit()
```

### SQL com parâmetros

```python
from sqlalchemy import text
db.execute_stmt(text("SELECT id, name FROM users WHERE id = :id").bindparams(id=2))
# → [["__result__", "__result__"], ["id", "name"], [2, "Bruno"]]
```

### Em CSV (tipos inferidos por amostra)

```python
db.execute_stmt(select(users.c.active), csv=True)
# → "\ufefflinhas:3, colunas:1, colunas_dummy:, colunas_ok:__result__.active\r\nB\r\n__result__\r\nactive\r\n1\r\n0\r\n1\r\n"
```

## Casos excepcionais

| Caso                                  | Comportamento                                                                                                  |
| ------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| Nome da tabela na saída               | Sempre `"__result__"` (o driver não mapeia as colunas do statement para tabelas)                               |
| `csv=True`                            | Tipos (`N/T/B/D/DH`) inferidos pelos valores (amostra de até 2000 linhas); coluna sem valores vira `T`         |
| Transação                             | Sem `commit`/`rollback` automático                                                                             |
| SELECT sem registros                  | Só as 2 linhas de cabeçalho                                                                                    |

## Erros

| Situação                                      | Exceção                                    | Mensagem / observação                                         |
| --------------------------------------------- | ------------------------------------------ | ------------------------------------------------------------- |
| `stmt` é `str` (`"select 1"`)                 | `sqlalchemy.exc.ObjectNotExecutableError`  | `Not an executable object: 'select 1'`. Use `execute()` ou `text()` |
| Violação de constraint                        | `sqlalchemy.exc.IntegrityError`            | Erro do banco                                                 |
| Parâmetro obrigatório sem valor em `text()`   | `sqlalchemy.exc.StatementError`            | `A value is required for bind parameter 'id'`                 |
| `csv=True` com `csv_sep` de 0 ou 2+ caracteres| `TypeError`                                | `"delimiter" must be a 1-character string`                    |

## Veja também

[README_execute.md](README_execute.md) · [README_csv.md](README_csv.md)

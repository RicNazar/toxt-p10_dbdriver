# `DbDriver.execute()`

Executa SQL puro (texto) e devolve o resultado como matriz (ou CSV).

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.execute(query: str, dialect: str = "", csv: bool = False,
           csv_sep: str = ";", csv_newline: str = "\r\n") -> list[list] | str
```

## Parâmetros

| Parâmetro      | Tipo   | Padrão   | Descrição                                                                                   |
| -------------- | ------ | -------- | ------------------------------------------------------------------------------------------- |
| `query`        | `str`  | —        | SQL a executar. Passado a `sqlalchemy.text()`.                                              |
| `dialect`      | `str`  | `""`     | Mantido por compatibilidade. **Ignorado**.                                                  |
| `csv`          | `bool` | `False`  | `True` devolve `str` CSV em vez de matriz. Ver [README_csv.md](README_csv.md).              |
| `csv_sep`      | `str`  | `";"`    | Separador do CSV (1 caractere). Só vale com `csv=True`.                                     |
| `csv_newline`  | `str`  | `"\r\n"` | Quebra de linha do CSV. Só vale com `csv=True`.                                             |

## Retorno

| Situação                          | Retorno                                                                  |
| --------------------------------- | ------------------------------------------------------------------------ |
| Comando devolve linhas (SELECT)   | `[["__result__", ...], [colunas...], *registros]`                        |
| Comando sem linhas (INSERT/UPDATE/DELETE/DDL) | `[["__meta__"], ["rowcount"], [n]]`                          |
| `csv=True`                        | `str` CSV (resumo + 3 linhas de cabeçalho). Ver [README_csv.md](README_csv.md)    |

## Exemplos

### SELECT

```python
db.execute("SELECT id, name FROM users ORDER BY id")
# → [["__result__", "__result__"], ["id", "name"], [1, "Ana"], [2, "Bruno"], [3, "Carla"]]
```

### Comando sem retorno de linhas

```python
db.execute("UPDATE orders SET status = 'OPEN' WHERE id = 101")
# → [["__meta__"], ["rowcount"], [1]]
connection.commit()   # o driver NÃO faz commit
```

### Em CSV

```python
db.execute("SELECT id, name FROM users", csv=True, csv_sep=",", csv_newline="\n")
# → "\ufefflinhas:3, colunas:2, colunas_dummy:, colunas_ok:__result__.id/__result__.name\nN,T\n__result__,__result__\nid,name\n1,Ana\n2,Bruno\n3,Carla\n"
```

## Casos excepcionais

| Caso                                              | Comportamento                                                                                   |
| ------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| SELECT sem registros                              | Devolve só as 2 linhas de cabeçalho: `[["__result__", "__result__"], ["id", "name"]]`           |
| `query=""` (vazia)                                | Não falha: `[["__meta__"], ["rowcount"], [-1]]` (o `rowcount` vem do driver; `-1` = desconhecido) |
| Colunas com o mesmo nome (`SELECT 1 AS a, 2 AS a`)| Mantidas: cabeçalho `["a", "a"]`                                                                |
| `dialect="mssql"` (qualquer valor)                | Sem efeito                                                                                      |
| Transação                                         | O driver nunca faz `commit`/`rollback`. Use `connection.commit()` após escrever                 |
| Sem `reset`                                       | `execute` não usa nem altera o estado de `Pesquisar`/`Atualizar`                                |

## Erros

| Situação                                         | Exceção                                   | Mensagem / observação                                                                 |
| ------------------------------------------------ | ----------------------------------------- | ------------------------------------------------------------------------------------- |
| SQL inválido (`"SELEC 1"`)                       | `sqlalchemy.exc.OperationalError`         | Erro do banco (`near "SELEC": syntax error` no SQLite)                                |
| Violação de constraint (PK duplicada, NOT NULL…) | `sqlalchemy.exc.IntegrityError`           | Ex.: `UNIQUE constraint failed: users.id`                                             |
| Texto com `:nome` (parâmetro nomeado)            | `sqlalchemy.exc.StatementError`           | `A value is required for bind parameter 'x'`. `text()` interpreta `:x` como parâmetro; `execute` não aceita parâmetros. Use `execute_stmt` com `text(...).bindparams(...)` |
| `query=None` ou não-`str`                        | `TypeError`                               | `expected string or bytes-like object, got 'NoneType'`                                |
| `csv=True` e `csv_sep` com 0 ou 2+ caracteres    | `TypeError`                               | `"delimiter" must be a 1-character string`                                            |

> Após um erro do banco, a transação da conexão fica inválida: faça `connection.rollback()` antes de continuar.

## Veja também

[README_execute_stmt.md](README_execute_stmt.md) · [README_csv.md](README_csv.md) · [README_get_schema.md](README_get_schema.md)

# pyEasyMatrixDb

Biblioteca Python para consultar e modificar bancos de dados usando **matrizes bidimensionais** como interface.
Abstrai SELECT, INSERT, UPDATE e DELETE via SQLAlchemy Core — funciona com qualquer banco suportado (SQLite, PostgreSQL, MySQL, etc.).

## Instalação

```bash
pip install pyeasymatrixdb
```

## GitHub

https://github.com/RicNazar/toxt-p10_dbdriver

## Início Rápido

```python
from datetime import date
from decimal import Decimal

from sqlalchemy import create_engine, MetaData, Table, Column, Integer, String, ForeignKey, Boolean, Date, Numeric

# Cria uma engine em memória
engine = create_engine("sqlite+pysqlite:///:memory:")
metadata = MetaData()

users = Table("users", metadata,
    Column("id", Integer, primary_key=True),
    Column("name", String(100), nullable=False),
    Column("email", String(150), nullable=False),
    Column("active", Boolean),
    Column("created_on", Date),
)

orders = Table("orders", metadata,
    Column("id", Integer, primary_key=True),
    Column("user_id", ForeignKey("users.id"), nullable=False),
    Column("product", String(100), nullable=False),
    Column("status", String(20), nullable=False),
    Column("total", Numeric(10, 2)),
)

# Cria as tabelas caso não existam
metadata.create_all(engine)

from pyeasymatrixdb import DbDriver
connection = engine.connect()
db = DbDriver(metadata, connection)

# Dados de exemplo usados em toda a documentação
connection.execute(users.insert(), [
    dict(id=1, name="Ana",   email="ana@x.com", active=True,  created_on=date(2026, 1, 5)),
    dict(id=2, name="Bruno", email="b@x.com",   active=False, created_on=None),
    dict(id=3, name="Carla", email="c@x.com",   active=True,  created_on=date(2026, 2, 1)),
])
connection.execute(orders.insert(), [
    dict(id=100, user_id=1, product="Mouse",   status="OPEN",   total=Decimal("25.90")),
    dict(id=101, user_id=2, product="Teclado", status="CLOSED", total=Decimal("120.00")),
    dict(id=102, user_id=1, product="Monitor", status="OPEN",   total=Decimal("899.99")),
])
```

> O driver **não faz `commit`**: após escrever, chame `connection.commit()`.

## Conceitos

| Conceito          | Descrição                                                                               |
| ----------------- | --------------------------------------------------------------------------------------- |
| Matriz de entrada | Listas de listas: linha 0 = tabelas, linha 1 = colunas, demais linhas = valores         |
| Matriz de saída   | Mesmo formato: `[tabelas, colunas, *registros]` (`"__result__"` em SQL puro)            |
| API fluente       | Os métodos `define_*` retornam `self`; `search()` / `update()` executam                 |
| Reset             | Após `search()` / `update()` o estado é limpo (`reset=True`)                            |

| Matriz            | Linhas | Descrição                                                             |
| ----------------- | ------ | --------------------------------------------------------------------- |
| **header**        | 2      | `[tabelas, colunas]` — define as colunas do SELECT                    |
| **filter**        | ≥ 3    | `[tabelas, colunas, valores...]` — AND entre colunas, OR entre linhas |
| **data**          | ≥ 3    | `[tabelas, colunas, valores...]` — última coluna = `"MD"`             |
| **relationships** | N      | `[[tabelaA, tabelaB, colA, colB, inner?], ...]`                       |

## Funções

Cada função tem uma página completa com parâmetros, exemplos, casos excepcionais e erros.

| Função                                  | Para que serve                                            | Documentação completa                                   |
| --------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------- |
| `db.execute(query)`                     | SQL puro                                                  | [README_execute.md](README_execute.md)                  |
| `db.execute_stmt(stmt)`                 | Statement SQLAlchemy                                      | [README_execute_stmt.md](README_execute_stmt.md)        |
| `db.get_schema()`                       | Tabelas e colunas conhecidas                              | [README_get_schema.md](README_get_schema.md)            |
| `db.Pesquisar.define_header(header)`    | Colunas retornadas                                        | [README_define_header.md](README_define_header.md)      |
| `define_filter(filter)`                 | `WHERE` (pesquisa ou filtro extra de atualização)         | [README_define_filter.md](README_define_filter.md)      |
| `define_relationships(rel)`             | `JOIN`s                                                   | [README_define_relationships.md](README_define_relationships.md) |
| `db.Pesquisar.search(...)`              | Executa o SELECT                                          | [README_search.md](README_search.md)                    |
| `db.Atualizar.define_data(data)`        | Dados de insert/update/delete                             | [README_define_data.md](README_define_data.md)          |
| `db.Atualizar.update(...)`              | Executa a escrita                                         | [README_update.md](README_update.md)                    |
| `reset()`                               | Limpa o estado                                            | [README_reset.md](README_reset.md)                      |
| `csv=True`                              | Saída em CSV (todas as funções de execução)               | [README_csv.md](README_csv.md)                          |

---

### `execute()` / `execute_stmt()` — SQL puro

```python
db.execute("SELECT id, name FROM users ORDER BY id")
# → [["__result__", "__result__"], ["id", "name"], [1, "Ana"], [2, "Bruno"], [3, "Carla"]]

from sqlalchemy import select
db.execute_stmt(select(users.c.id, users.c.name).where(users.c.id >= 2))
# → [["__result__", "__result__"], ["id", "name"], [2, "Bruno"], [3, "Carla"]]
```

Detalhes: [execute](README_execute.md) · [execute_stmt](README_execute_stmt.md)

### `get_schema()`

```python
list(db.get_schema()["users"])   # → ["id", "name", "email", "active", "created_on"]
```

Detalhes: [README_get_schema.md](README_get_schema.md)

### `define_header()` + `search()` — pesquisa

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]).search()
# → [["users", "users"], ["id", "name"], [1, "Ana"], [2, "Bruno"], [3, "Carla"]]
```

Detalhes: [define_header](README_define_header.md) · [search](README_search.md)

### `define_filter()` — filtros

```python
(db.Pesquisar
   .define_header([["users", "users"], ["id", "name"]])
   .define_filter([["users", "users"], ["id", "name"], [">=2", "*r*"]])   # id >= 2 AND name LIKE '%r%'
   .search())
# → [["users", "users"], ["id", "name"], [2, "Bruno"], [3, "Carla"]]
```

Operadores `> >= < <= != ==`, curingas `*`, `null`/`!=null`, OR entre linhas. Detalhes: [README_define_filter.md](README_define_filter.md)

### `define_relationships()` — JOIN

```python
(db.Pesquisar
   .define_header([["users", "orders"], ["name", "product"]])
   .define_relationships([["orders", "users", "user_id", "id", 1]])   # 1 = INNER JOIN, 0 = LEFT JOIN
   .search())
```

Detalhes: [README_define_relationships.md](README_define_relationships.md)

### `define_data()` + `update()` — escrita

```python
db.Atualizar.define_data([
    ["users", "users",  "users",     "users"],
    ["id",    "name",   "email",     "MD"   ],   # MD: "U"/"A" = upsert, "D" = delete
    [1,       "Ana R.", "ana@x.com", "U"    ],
    [5,       "Novo",   "novo@x.com","U"    ],
]).update()
connection.commit()
# → [1, 5]
```

Detalhes: [define_data](README_define_data.md) · [update](README_update.md)

### `csv=True` — saída em CSV

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]).search(csv=True)
# → "\ufefflinhas:3, colunas:2, colunas_dummy:, colunas_ok:users.id/users.name\r\nN;T\r\nusers;users\r\nid;name\r\n1;Ana\r\n2;Bruno\r\n3;Carla\r\n"
```

Detalhes: [README_csv.md](README_csv.md)

### `reset()` — estado

```python
db.Pesquisar.define_header([["users"], ["id"]]).search(reset=False)  # mantém o header
db.Pesquisar.search()                                                 # reutiliza
db.Pesquisar.reset()                                                  # limpeza manual
```

Detalhes: [README_reset.md](README_reset.md)

---

## Estrutura do Projeto

```
src/
  pyeasymatrixdb/
    DbDriver.py        — Classe principal (execute, execute_stmt, get_schema)
    subclasses/
      DbDriverCore.py   — Classe base (reset, define_filter, define_relationships)
      DbDriverSearch.py — Pesquisa (define_header, search)
      DbDriverUpdate.py — Escrita (define_data, update)
      DbDriverUtils.py  — Utilitários estáticos (builders, validações, CSV)
```

## Testes

```bash
pip install sqlalchemy
PYTHONPATH=src python -m unittest discover -s test -p "test_*.py"
```

## Licença

Consulte o arquivo de licença do repositório.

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

# Dados de exemplo usados em todos os exemplos abaixo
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

> Todas as saídas mostradas neste README foram geradas com os dados acima.

## Conceitos

| Conceito          | Descrição                                                                                  |
| ----------------- | ------------------------------------------------------------------------------------------ |
| Matriz de entrada | Listas de listas: linha 0 = tabelas, linha 1 = colunas, demais linhas = valores            |
| Matriz de saída   | Mesmo formato: `[tabelas, colunas, *registros]` (`"__result__"` em SQL puro)               |
| API fluente       | Os métodos `define_*` retornam `self`; `search()` / `update()` executam                    |
| Reset             | Após `search()` / `update()` o estado (header, filter, data...) é limpo (`reset=True`)      |

## Funcionalidades

### 1. SQL puro — `execute()` / `execute_stmt()`

```python
# SQL como texto
resultado = db.execute("SELECT id, name FROM users ORDER BY id")
# → [["__result__", "__result__"], ["id", "name"], [1, "Ana"], [2, "Bruno"], [3, "Carla"]]

# Statement SQLAlchemy
from sqlalchemy import select
stmt = select(users.c.id, users.c.name).where(users.c.id >= 2)
resultado = db.execute_stmt(stmt)
# → [["__result__", "__result__"], ["id", "name"], [2, "Bruno"], [3, "Carla"]]
```

Comandos sem retorno de linhas (INSERT/UPDATE/DELETE) devolvem `[["__meta__"], ["rowcount"], [n]]`:

```python
db.execute("UPDATE orders SET status = 'OPEN' WHERE id = 101")
# → [["__meta__"], ["rowcount"], [1]]
```

O parâmetro `dialect` de `execute()` existe apenas por compatibilidade e é ignorado.

#### Consultar o schema

```python
schema = db.get_schema()
list(schema["users"].keys())
# → ["id", "name", "email", "active", "created_on"]
schema["users"]["id"]["primary"]   # → True
```

---

### 2. Pesquisa — `db.Pesquisar`

#### Pesquisa simples

```python
resultado = (
    db.Pesquisar
    .define_header([
        ["users", "users"],
        ["id",    "name"],
    ])
    .search()
)
# → [["users", "users"], ["id", "name"], [1, "Ana"], [2, "Bruno"], [3, "Carla"]]
```

#### Pesquisa com JOIN + filtro

```python
resultado = (
    db.Pesquisar
    .define_header([
        ["users",  "orders",  "orders"],
        ["name",   "product", "status"],
    ])
    .define_relationships([
        ["orders", "users", "user_id", "id", 1],  # INNER JOIN
    ])
    .define_filter([
        ["orders"],
        ["status"],
        ["OPEN"],
    ])
    .search()
)
# → [["users", "orders", "orders"], ["name", "product", "status"],
#    ["Ana", "Mouse", "OPEN"], ["Ana", "Monitor", "OPEN"]]
```

O 5º item de cada relationship define o tipo de JOIN: `1` (padrão) = INNER JOIN, `0` = LEFT JOIN:

```python
resultado = (
    db.Pesquisar
    .define_header([["users", "orders"], ["name", "product"]])
    .define_relationships([["orders", "users", "user_id", "id", 0]])  # LEFT JOIN
    .search()
)
# → [["users", "orders"], ["name", "product"],
#    ["Ana", "Monitor"], ["Ana", "Mouse"], ["Bruno", "Teclado"], ["Carla", None]]
#   (a ordem das linhas não é garantida sem ORDER BY)
```

#### Filtro com OR (múltiplas linhas)

```python
resultado = (
    db.Pesquisar
    .define_header([["users", "users"], ["id", "name"]])
    .define_filter([
        ["users"],
        ["name"],
        ["Ana"],     # OR
        ["Carla"],
    ])
    .search()
)
# → [["users", "users"], ["id", "name"], [1, "Ana"], [3, "Carla"]]
```

Na matriz de filtros, valores na mesma linha normalmente são combinados com `AND`. Linhas diferentes continuam sendo alternativas completas combinadas com `OR`.

Quando a mesma combinação de tabela e coluna aparece mais de uma vez na mesma linha, os valores dessa coluna são agrupados com `OR` antes de combinar com as demais colunas:

```python
.define_filter([
    ["orders", "orders", "orders"],
    ["id",     "id",     "status"],
    ["10",     "20",     "OPEN"],
])
# equivale a: (orders.id = 10 OR orders.id = 20) AND orders.status = 'OPEN'
```

Exemplo executável com os dados de exemplo:

```python
db.Pesquisar.define_header([["orders"], ["id"]]).define_filter([
    ["orders", "orders", "orders"],
    ["id",     "id",     "status"],
    ["100",    "102",    "OPEN"],
]).search()
# → [["orders"], ["id"], [100], [102]]
```

O agrupamento considera a chave completa `(tabela, coluna)`. Colunas com o mesmo nome em tabelas diferentes são agrupadas separadamente.

#### Filtro com operadores

```python
.define_filter([
    ["users", "users", "users"],
    ["id",    "name",  "name" ],
    [">=2",   "!=Ana", "*r*"],  # >, >=, <, <=, !=, == e curingas com *
])
# → id >= 2 AND name != 'Ana' AND name LIKE '%r%'
# → [["users", "users"], ["id", "name"], [2, "Bruno"], [3, "Carla"]]  (com header id, name)
```

Curinga `*` em texto: `"Ana*"` (começa com), `"*silva"` (termina com), `"*ana*"` (contém):

```python
.define_filter([["users"], ["name"], ["Ana*"]])   # → [1, "Ana"]
```

#### Filtro para valores SQL NULL

Use `null` como palavra reservada de filtro para gerar operadores SQL nativos de nulo, em qualquer tipo de coluna:

| Sintaxe  | SQLAlchemy gerado     |
| -------- | --------------------- |
| `null`   | `column.is_(None)`    |
| `=null`  | `column.is_(None)`    |
| `==null` | `column.is_(None)`    |
| `!=null` | `column.is_not(None)` |

```python
# usuários sem data de criação
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]) \
    .define_filter([["users"], ["created_on"], ["null"]]).search()
# → [["users", "users"], ["id", "name"], [2, "Bruno"]]

# usuários com data de criação
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]) \
    .define_filter([["users"], ["created_on"], ["!=null"]]).search()
# → [["users", "users"], ["id", "name"], [1, "Ana"], [3, "Carla"]]
```

O reconhecimento ignora espaços e maiúsculas/minúsculas, por exemplo `" NULL "`, `"==NULL"` e `"!= Null"`.

Compatibilidade: por essa convenção, o texto `"null"` no filtro passa a significar SQL `NULL` também em colunas de texto. A sintaxe atual de filtros não possui escape explícito para buscar a string literal `"null"`; use outra condição SQLAlchemy via API de statement quando precisar distinguir esse texto literal de um valor nulo.

#### Formatos aceitos em `define_filter(...)`

- Valor literal: `"OPEN"`, `10`, `"2026-01-01"` (comparação por igualdade)
- Operador inline em string: `">=2"`, `"<10"`, `"!=OPEN"`, `"==Ana"`
- Valor nulo SQL: `"null"`, `"=null"`, `"==null"`, `"!=null"`
- Texto com curinga `*`: `"Ana*"`, `"*silva"`, `"*ana*"` (vira `LIKE`)

Observações importantes:

- Tuplas como `[(">=", 2)]` não são interpretadas como operador + valor no código atual.
- Para colunas de texto, `"=="` vazio (`"=="`) gera condição para vazio/nulo.
- Valores "falsy" literais no filtro (ex.: `0`, `False`, `""`, `None`) são ignorados pelo parser de filtro atual.

#### Pesquisa completa (`complete` / `default`)

Com `complete=True` a saída mantém **todas** as colunas do header original, inclusive as que não existem no schema, preenchidas com `default`:

```python
resultado = (
    db.Pesquisar
    .define_header([
        ["users", "users",            "users"],
        ["id",    "nome_inexistente", "name" ],
    ])
    .search(complete=True, default="-")
)
# → [["users", "users", "users"], ["id", "nome_inexistente", "name"],
#    [1, "-", "Ana"], [2, "-", "Bruno"], [3, "-", "Carla"]]
```

Sem `complete`, colunas inexistentes são simplesmente descartadas da saída.

#### Pesquisa aproximada (`approximate`)

Com `approximate=True`, valores de texto simples do filtro viram `LIKE '%valor%'`:

```python
resultado = (
    db.Pesquisar
    .define_header([["users", "users"], ["id", "name"]])
    .define_filter([["users"], ["name"], ["ar"]])
    .search(approximate=True)
)
# → [["users", "users"], ["id", "name"], [3, "Carla"]]
```

#### Ver apenas o SQL (`only_stmt`)

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]]).search(only_stmt=True)
# → [["SELECT users.id, users.name \nFROM users"]]
```

#### Manter o estado (`reset=False`)

```python
db.Pesquisar.define_header([["users"], ["id"]]).search(reset=False)  # header preservado
db.Pesquisar.search()                                                 # reutiliza o header
```

Sem header definido, `search()` levanta `ValueError("Header não definido. Use define_header antes de pesquisar.")`.

#### Depuração (`debug`)

`search(debug=True)` imprime informações de montagem da consulta.

---

### 3. Atualização — `db.Atualizar`

A coluna `MD` (última) controla a operação por linha:

- `"U"` / `"A"` → upsert
- `"D"` → delete

`update()` retorna uma lista simples com os IDs afetados ou inseridos. O `data` precisa ter ao menos 3 linhas e `"MD"` como última coluna, senão é levantado `ValueError`.

#### Upsert (update + insert)

```python
resultado = (
    db.Atualizar
    .define_data([
        ["users", "users", "users",     "users"],
        ["id",    "name",  "email",     "MD"   ],
        [1,       "Ana R.","ana@x.com", "U"    ],  # atualiza id=1
        [5,       "Novo",  "novo@x.com","U"    ],  # insere id=5
    ])
    .update()
)

# → [1, 5]
```

Se a PK não for informada, o registro é inserido (colunas `NOT NULL` sem default são obrigatórias; caso contrário há `ValueError`).

#### Delete

```python
resultado = (
    db.Atualizar
    .define_data([
        ["orders", "orders",  "orders"],
        ["id",     "product", "MD"    ],
        [101,      "Mouse",   "D"    ],
    ])
    .update()
)

# → []
```

Sem PK no `data`, o delete usa as colunas informadas com valor como critério (`WHERE product = 'Mouse'`).

#### Atualização com filtro extra

```python
resultado = (
    db.Atualizar
    .define_data([
        ["orders", "orders", "orders",  "orders"],
        ["id",     "user_id","status",  "MD"    ],
        [100,      1,        "CLOSED",  "U"     ],
    ])
    .define_filter([
        ["orders"],
        ["status"],
        ["OPEN"],       # só atualiza se status = "OPEN"
    ])
    .update()
)

# → [100]
```

Mantendo o estado (`reset=False`) o `data` continua definido para uma nova chamada de `update()`.

#### Batch automático

```python
resultado = db.Atualizar.define_data(data).update()
```

Quando há mais de 20 linhas e todas usam `"U"` ou `"A"` com PK presente no `data`, o driver agrupa updates e inserts em lote automaticamente.

Para evitar limites grandes de parâmetros no banco, a leitura prévia das PKs existentes é feita em blocos de até 900 IDs.

---

### 4. Saída em CSV — `csv=True`

`execute()`, `execute_stmt()`, `Pesquisar.search()` e `Atualizar.update()` aceitam, opcionalmente:

| Parâmetro      | Padrão   | Descrição                                       |
| -------------- | -------- | ----------------------------------------------- |
| `csv`          | `False`  | `True` retorna uma `str` CSV em vez de matriz   |
| `csv_sep`      | `";"`    | Separador de campos                             |
| `csv_newline`  | `"\r\n"` | Quebra de linha                                 |

O CSV é UTF-8 (a string começa com BOM `\ufeff`, para abrir direto no Excel), usa `.` como separador decimal e tem **3 linhas de cabeçalho**:

| Linha | Conteúdo                                                                      |
| ----- | ----------------------------------------------------------------------------- |
| 1     | Tipo: `N` número, `T` texto, `B` booleano, `D` data, `DH` data-hora           |
| 2     | Tabela (`__result__` / `__meta__` em SQL puro e `update`)                     |
| 3     | Nome da coluna                                                                |
| 4+    | Registros                                                                     |

Formatos: `None` → vazio · booleano → `1`/`0` · data → `YYYY-MM-DD` · data-hora → `YYYY-MM-DD HH:MM:SS`.

#### `search()` — tipos pelo metadata do SQLAlchemy

```python
csv_texto = (
    db.Pesquisar
    .define_header([
        ["users"] * 5,
        ["id", "name", "active", "created_on", "email"],
    ])
    .search(csv=True)
)
print(csv_texto.lstrip("\ufeff"))
# N;T;B;D;T
# users;users;users;users;users
# id;name;active;created_on;email
# 1;Ana;1;2026-01-05;ana@x.com
# 2;Bruno;0;;b@x.com
# 3;Carla;1;2026-02-01;c@x.com
```

#### Separador e quebra de linha personalizados

```python
db.Pesquisar.define_header([["users", "orders", "orders"], ["name", "product", "total"]]) \
    .define_relationships([["orders", "users", "user_id", "id", 1]]) \
    .search(csv=True, csv_sep=",", csv_newline="\n")
# "\ufeffT,T,N\nusers,orders,orders\nname,product,total\nAna,Mouse,25.90\nBruno,Teclado,120.00\nAna,Monitor,899.99\n"
```

Campos que contenham o separador, aspas ou quebra de linha são escapados com aspas (`"a;b"`).

#### `execute()` / `execute_stmt()` — tipos inferidos por amostra

Em SQL puro não há metadata de colunas; o tipo é inferido pelos primeiros valores não nulos, em uma amostra de até 2000 linhas (sem valores, assume `T`):

```python
db.execute("SELECT id, name, 1.5 AS x FROM users", csv=True)
# "\ufeffN;T;N\r\n__result__;__result__;__result__\r\nid;name;x\r\n1;Ana;1.5\r\n2;Bruno;1.5\r\n3;Carla;1.5\r\n"
```

Comando sem linhas de retorno:

```python
db.execute("UPDATE users SET name = name", csv=True)
# "\ufeffN\r\n__meta__\r\nrowcount\r\n3\r\n"
```

#### `update()` — IDs em CSV

```python
db.Atualizar.define_data([
    ["users", "users",  "users",     "users"],
    ["id",    "name",   "email",     "MD"   ],
    [1,       "Ana R.", "ana@x.com", "U"    ],
    [5,       "Novo",   "novo@x.com","U"    ],
]).update(csv=True)
# "\ufeffN\r\n__result__\r\nid\r\n1\r\n5\r\n"
```

#### Observações

- Com `search(only_stmt=True)` o `csv` é ignorado e retorna `[[sql]]`.
- `search(complete=True, csv=True)`: colunas inexistentes no schema (preenchidas com `default`) têm tipo inferido por amostra.
- Para gravar em arquivo: `open("saida.csv", "w", encoding="utf-8", newline="").write(csv_texto)` (o BOM é preservado).

---

### 5. Encadeamento (fluent API)

Todos os métodos `define_*` retornam `self`, permitindo encadeamento:

```python
db.Pesquisar.define_header(h).define_relationships(r).define_filter(f).search()
db.Atualizar.define_data(d).define_filter(f).update()
```

### 6. Reset automático

Por padrão, `search()` e `update()` executam `reset()` após a operação, limpando header/filter/data para a próxima chamada. Passe `reset=False` para manter o estado.

```python
db.Pesquisar.define_header(h).search(reset=False)  # mantém header
db.Pesquisar.search()                              # reutiliza header; agora reseta
db.Pesquisar.reset()                               # limpeza manual
```

---

## Formato das Matrizes

| Modelo            | Linhas | Descrição                                                             |
| ----------------- | ------ | --------------------------------------------------------------------- |
| **header**        | 2      | `[tabelas, colunas]` — define colunas do SELECT                       |
| **filter**        | ≥ 3    | `[tabelas, colunas, valores...]` — AND entre colunas, OR entre linhas |
| **data**          | ≥ 3    | `[tabelas, colunas, valores...]` — última coluna = `"MD"`             |
| **relationships** | N      | `[[tabelaA, tabelaB, colA, colB, inner?], ...]`                       |

## Estrutura do Projeto

```
src/
  pyeasymatrixdb/
    DbDriver.py        — Classe principal (execute, execute_stmt, get_schema)
    subclasses/
      DbDriverCore.py   — Classe base (reset, define_filter, define_relationships)
      DbDriverSearch.py — Pesquisa (define_header, search)
      DbDriverUpdate.py — Escrita (define_data, update)
      DbDriverUtils.py  — Utilitários estáticos (builders, validações)
```

## Testes

```bash
pip install sqlalchemy
PYTHONPATH=src python -m unittest discover -s test -p "test_*.py"
```

## Licença

Consulte o arquivo de licença do repositório.

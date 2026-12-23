# Saída CSV — `csv=True`

`execute()`, `execute_stmt()`, `Pesquisar.search()` e `Atualizar.update()` aceitam um parâmetro opcional `csv` que devolve o resultado como **string CSV** em vez de matriz.

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Parâmetros

| Parâmetro      | Padrão   | Descrição                                                          |
| -------------- | -------- | ------------------------------------------------------------------ |
| `csv`          | `False`  | `True` → retorna `str` CSV; `False` → matriz (comportamento antigo) |
| `csv_sep`      | `";"`    | Separador de campos (exatamente **1 caractere**)                   |
| `csv_newline`  | `"\r\n"` | Quebra de linha (qualquer string)                                  |

## Formato

- Codificação **UTF-8**; a string começa com BOM (`"\ufeff"`) para o Excel reconhecer os acentos.
- Separador decimal `.`.
- **Linha de resumo** + **3 linhas de cabeçalho**, depois os registros. A linha de resumo **não segue o padrão CSV** (é só texto `descricao:info, descricao:info...` terminado pela quebra de linha), portanto leitores CSV devem pulá-la:

| Linha | Conteúdo                                                                       |
| ----- | ------------------------------------------------------------------------------ |
| 0     | Resumo (fora do padrão CSV): `linhas:N, colunas:N, colunas_dummy:..., colunas_ok:...` |
| 1     | Tipo: `N` número · `T` texto · `B` booleano · `D` data · `DH` data-hora        |
| 2     | Tabela (`__result__` em SQL puro/`update`, `__meta__` em `rowcount`)           |
| 3     | Nome da coluna                                                                 |
| 4+    | Registros                                                                      |

### Linha de resumo

Formato `descricao:info`, itens separados por `", "` (sempre vírgula+espaço, independente de `csv_sep`):

| Item             | Conteúdo                                                                                                      |
| ---------------- | ------------------------------------------------------------------------------------------------------------- |
| `linhas`         | Nº de registros (total de linhas do texto − 4: resumo + 3 de cabeçalho)                                       |
| `colunas`        | Nº total de colunas pedidas (válidas + dummy), mesmo as ausentes do CSV                                       |
| `colunas_dummy`  | `tabela.coluna` pedidas no header mas **inexistentes no schema**, separadas por `/` (vazio se não houver)     |
| `colunas_ok`     | `tabela.coluna` existentes, separadas por `/`                                                                 |

`colunas_dummy` só é preenchido em `search`. `colunas` conta todas as colunas pedidas (válidas + dummy). Com `complete=True` as dummy aparecem no CSV (preenchidas com `default`); sem `complete` ficam de fora do CSV, mas continuam contadas em `colunas` e listadas em `colunas_dummy`. Em `execute`, `execute_stmt` e `update` a tabela é `__result__` (ou `__meta__`) e não há dummy.

| Tipo de valor     | Formato no CSV                         |
| ----------------- | -------------------------------------- |
| `None`            | vazio                                  |
| booleano          | `1` / `0`                              |
| data              | `YYYY-MM-DD`                           |
| data-hora         | `YYYY-MM-DD HH:MM:SS` (sem microssegundos) |
| `Decimal`         | notação decimal sem expoente (`25.90`) |
| texto             | como está; aspas duplas se tiver separador, `"` ou quebra de linha (`"` vira `""`) |

### Como o tipo é definido

| Origem                                  | Regra                                                                                                    |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `search`                                | Tipo da coluna no `MetaData` (`Boolean`→`B`, `DateTime`→`DH`, `Date`→`D`, `Integer/Numeric/Float`→`N`, demais→`T`) |
| `search(complete=True)`, coluna inexistente | Inferido pelos valores (`default`)                                                                   |
| `execute` / `execute_stmt`              | Inferido pelo 1º valor não nulo de cada coluna, numa amostra de **até 2000 linhas**                      |
| `update`                                | Inferido dos IDs (`N` ou `T`)                                                                            |
| Sem valores na amostra                  | `T`                                                                                                      |

Inferência por valor Python: `bool`→`B`, `datetime`→`DH`, `date`→`D`, `int/float/Decimal`→`N`, outros→`T`.

## Exemplos

### `search` (tipos do metadata)

```python
db.Pesquisar.define_header([["users"]*5, ["id", "name", "active", "created_on", "email"]]).search(csv=True)
# "\ufefflinhas:3, colunas:5, colunas_dummy:, colunas_ok:users.id/users.name/users.active/users.created_on/users.email\r\n"
# "N;T;B;D;T\r\n"
# "users;users;users;users;users\r\n"
# "id;name;active;created_on;email\r\n"
# "1;Ana;1;2026-01-05;ana@x.com\r\n"
# "2;Bruno;0;;b@x.com\r\n"
# "3;Carla;1;2026-02-01;c@x.com\r\n"
```

### Separador `,` e quebra `\n`

```python
(db.Pesquisar
   .define_header([["users", "orders", "orders"], ["name", "product", "total"]])
   .define_relationships([["orders", "users", "user_id", "id", 1]])
   .search(csv=True, csv_sep=",", csv_newline="\n"))
# "\ufefflinhas:3, colunas:3, colunas_dummy:, colunas_ok:users.name/orders.product/orders.total\nT,T,N\nusers,orders,orders\nname,product,total\nAna,Mouse,25.90\nBruno,Teclado,120.00\nAna,Monitor,899.99\n"
```

### `execute` (tipos por amostra)

```python
db.execute("SELECT id, name, 1.5 AS x FROM users", csv=True)
# "\ufefflinhas:3, colunas:3, colunas_dummy:, colunas_ok:__result__.id/__result__.name/__result__.x\r\nN;T;N\r\n__result__;__result__;__result__\r\nid;name;x\r\n1;Ana;1.5\r\n2;Bruno;1.5\r\n3;Carla;1.5\r\n"
```

No SQL puro, booleanos do SQLite chegam como inteiros (`0`/`1`) e viram `N`; com `execute_stmt(select(users.c.active))` chegam como `bool` e viram `B`.

### Comando sem linhas

```python
db.execute("UPDATE users SET name = name", csv=True)
# "\ufefflinhas:1, colunas:1, colunas_dummy:, colunas_ok:__meta__.rowcount\r\nN\r\n__meta__\r\nrowcount\r\n3\r\n"
```

### `update`

```python
db.Atualizar.define_data([["users"]*4, ["id","name","email","MD"], [1,"Ana R.","a@x.com","U"], [5,"Novo","n@x.com","U"]]).update(csv=True)
# "\ufefflinhas:2, colunas:1, colunas_dummy:, colunas_ok:__result__.id\r\nN\r\n__result__\r\nid\r\n1\r\n5\r\n"
```

### Texto com separador, aspas e quebra de linha

```python
db.execute("SELECT 'a\"b' AS a, 'l1\nl2' AS b", csv=True)
# '\ufefflinhas:1, colunas:2, colunas_dummy:, colunas_ok:__result__.a/__result__.b\r\nT;T\r\n__result__;__result__\r\na;b\r\n"a""b";"l1\nl2"\r\n'
```

### Gravar em arquivo

```python
texto = db.Pesquisar.define_header([["users"], ["id"]]).search(csv=True)
with open("saida.csv", "w", encoding="utf-8", newline="") as f:
    f.write(texto)        # o BOM é preservado
```

### Ler de volta (resumo + 3 linhas de metadados)

```python
import csv, io
resumo, corpo = texto.lstrip("\ufeff").split("\r\n", 1)          # 1ª linha não é CSV
resumo = dict(item.split(":", 1) for item in resumo.split(", "))   # {"linhas": "3", ...}
tipos, tabelas, colunas, *registros = csv.reader(io.StringIO(corpo), delimiter=";")
```

### Colunas dummy

```python
db.Pesquisar.define_header([["users", "users", "users"], ["id", "zzz", "name"]]).search(csv=True)
# "\ufefflinhas:3, colunas:3, colunas_dummy:users.zzz, colunas_ok:users.id/users.name\r\nN;T\r\n..."

db.Pesquisar.define_header([["users", "users", "users"], ["id", "zzz", "name"]]).search(csv=True, complete=True, default=0)
# "\ufefflinhas:3, colunas:3, colunas_dummy:users.zzz, colunas_ok:users.id/users.name\r\nN;N;T\r\n..."
```

## Casos excepcionais

| Caso                                              | Comportamento                                                                                                      |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Resultado sem linhas                              | Resumo (`linhas:0`) + as 3 linhas de cabeçalho (tipos `T` em SQL puro; do metadata em `search`)                                   |
| `search(only_stmt=True, csv=True)`                | `csv` ignorado: devolve `[[sql]]`                                                                                  |
| Comando sem linhas (`execute`)                    | `N` / `__meta__` / `rowcount` / valor                                                                              |
| `update` sem IDs (só deletes)                     | `\ufefflinhas:0, colunas:1, colunas_dummy:, colunas_ok:__result__.id\r\nT\r\n__result__\r\nid\r\n`                                                                                  |
| Colunas com o mesmo nome                          | Mantidas (e repetidas em `colunas_ok`)                                                                             |
| Resumo e separador                                | A linha de resumo usa sempre `", "` e `:`; `csv_sep` só vale para as linhas de tipos, tabelas, cabeçalho e registros |
| `csv_newline` personalizado (`"\n"`, `"@@"`...)   | Usada como terminador de **cada** linha, inclusive a última                                                        |
| Valores `bytes`, JSON, UUID...                    | Convertidos com `str(valor)` e tipo `T`                                                                            |
| Data em coluna `DH` (ou o inverso)                | Formatada conforme o tipo da coluna: `date` em `DH` → `YYYY-MM-DD 00:00:00`; `datetime` em `D` → `YYYY-MM-DD`     |
| Coluna `N` com texto (ex.: SQLite)                | Escrita como texto                                                                                                 |
| `csv=False` (padrão)                              | Nada muda: matriz como antes                                                                                       |
| Escrita no banco em `update(csv=True)`            | Já aconteceu mesmo que a formatação do CSV falhe                                                                   |

## Erros

| Situação                                                  | Exceção     | Mensagem                                           |
| --------------------------------------------------------- | ----------- | -------------------------------------------------- |
| `csv_sep` vazio (`""`) ou com 2+ caracteres (`";;"`)      | `TypeError` | `"delimiter" must be a 1-character string`         |
| `csv_sep` / `csv_newline` que não são `str`               | `TypeError` | Erro do módulo `csv`                               |
| Demais erros                                              | —           | Os mesmos do método original (ver cada documento)  |

## Veja também

[README_execute.md](README_execute.md) · [README_execute_stmt.md](README_execute_stmt.md) · [README_search.md](README_search.md) · [README_update.md](README_update.md)

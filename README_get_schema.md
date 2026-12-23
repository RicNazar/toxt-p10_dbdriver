# `DbDriver.get_schema()`

Devolve a descrição das tabelas/colunas lidas do `MetaData` do SQLAlchemy. É o mapa que o driver usa para validar `header`, `filter`, `relationships` e `data`.

> Os exemplos usam o schema de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.get_schema() -> dict[str, dict[str, ColumnDefinition]]
```

Sem parâmetros.

## Retorno

```
tabela → coluna → {
    "type":       <tipo SQLAlchemy>,
    "primary":    bool,
    "unique":     bool,
    "default":    valor | None,
    "nullable":   bool,
    "table_obj":  <Table>,
    "column_obj": <Column>,
}
```

## Exemplos

```python
schema = db.get_schema()

list(schema)                       # → ["users", "orders"]
list(schema["users"])              # → ["id", "name", "email", "active", "created_on"]
schema["users"]["id"]["primary"]   # → True
schema["users"]["name"]["nullable"]# → False
str(schema["orders"]["total"]["type"])  # → "NUMERIC(10, 2)"
```

### Checar se uma coluna existe antes de montar um header

```python
def tem(tabela, coluna):
    return coluna in db.get_schema().get(tabela, {})

tem("users", "email")   # → True
tem("users", "zzz")     # → False
tem("x", "id")          # → False
```

## Casos excepcionais

| Caso                                      | Comportamento                                                                                           |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| Tabela criada depois de `DbDriver(...)`   | Os sub-objetos `Pesquisar`/`Atualizar` leem o schema **na criação**; recrie o `DbDriver` após mudar o `MetaData` |
| Tabela sem PK                             | `primary` é `False` em todas as colunas; `update()` só consegue operar com marcadores `U<n>`/`A<n>`/`D` por colunas |
| Chamadas repetidas                        | Cada chamada recalcula o dicionário a partir do `MetaData`                                              |
| Alterar o dicionário devolvido            | Não afeta `Pesquisar`/`Atualizar` (cada um guarda a sua cópia)                                          |

## Erros

`get_schema()` não levanta exceções próprias.

## Veja também

[README_define_header.md](README_define_header.md) · [README_define_filter.md](README_define_filter.md) · [README_define_data.md](README_define_data.md)

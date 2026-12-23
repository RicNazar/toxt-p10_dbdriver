# `reset()`

Limpa o estado (header, filter, relationships, data...) guardado em `Pesquisar` / `Atualizar` entre o `define_*` e a execução.

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.Pesquisar.reset() -> None
db.Atualizar.reset() -> None
```

Sem parâmetros. O mesmo comportamento é acionado por `search(reset=True)` e `update(reset=True)` (padrão).

## O que é limpo

Todos os atributos **públicos** (não iniciados por `_`) do sub-objeto:

| Sub-objeto  | Atributos removidos                                                                         |
| ----------- | ------------------------------------------------------------------------------------------- |
| `Pesquisar` | `header`, `header_positions`, `table`, `filter`, `filter_positions`, `relationships`, `_original_header` |
| `Atualizar` | `data`, `data_positions`, `filter`, `filter_positions`, `relationships`                      |

O schema lido do `MetaData` (`_columns_definitions`, `_primary_keys`) e a conexão **não** são afetados. `Pesquisar` e `Atualizar` têm estados **independentes**.

## Exemplos

### Reset automático (padrão)

```python
db.Pesquisar.define_header([["users"], ["id"]]).search()   # executa e limpa
db.Pesquisar.search()
# ValueError: Header não definido. Use define_header antes de pesquisar.
```

### Manter o estado

```python
db.Pesquisar.define_header([["users"], ["id"]]).search(reset=False)
db.Pesquisar.search()   # reutiliza o header → [["users"], ["id"], [1], [2], [3]]
```

### Reaproveitar o header mudando só o filtro

```python
db.Pesquisar.define_header([["users", "users"], ["id", "name"]])
db.Pesquisar.define_filter([["users"], ["id"], [1]]).search(reset=False)
db.Pesquisar.define_filter([["users"], ["id"], [3]]).search(reset=False)
db.Pesquisar.reset()
```

### Limpeza manual após erro

```python
try:
    db.Pesquisar.define_header([["users"], ["id"]]).define_relationships([["x", "users", "a", "b"]])
except ValueError:
    db.Pesquisar.reset()    # remove o header já definido
```

## Casos excepcionais

| Caso                                              | Comportamento                                                                                              |
| ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `reset()` sem nada definido / chamado 2 vezes     | Sem efeito e sem erro                                                                                      |
| Erro durante `search()` / `update()`              | O reset automático **não** roda; chame `reset()` manualmente                                               |
| `search(only_stmt=True)`                          | Não reseta (retorna antes)                                                                                 |
| `define_filter` / `define_relationships` persistem| Até o próximo `reset()`; com `reset=False` valem para as próximas execuções                                |
| Transação do banco                                | `reset()` não faz `rollback`/`commit`                                                                      |

## Erros

`reset()` não levanta exceções. Chamar `search()`/`update()` depois de resetar sem redefinir levanta `ValueError` (`Header não definido...` / `Data não definida...`).

## Veja também

[README_search.md](README_search.md) · [README_update.md](README_update.md)

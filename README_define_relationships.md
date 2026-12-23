# `define_relationships()`

Define os `JOIN`s entre tabelas usados por [`Pesquisar.search()`](README_search.md). Necessário sempre que o header ou o filtro envolve **mais de uma tabela**. Também existe em `Atualizar` (herdado de `DbDriverCore`).

> Os exemplos usam o schema e os dados de [Início Rápido](README.md#início-rápido).
> Índice da documentação: [README](README.md).

## Assinatura

```python
db.Pesquisar.define_relationships(relationships: list[list] | None) -> self
```

## Formato

Lista de relacionamentos; cada um é uma lista:

| Índice  | Campo    | Descrição                                                      |
| ------- | -------- | -------------------------------------------------------------- |
| 0       | Tabela A | Tabela que **complementa** a tabela B                          |
| 1       | Tabela B | Tabela já presente                                             |
| 2       | Coluna A | Coluna de A na condição `A.col_a = B.col_b`                    |
| 3       | Coluna B | Coluna de B na condição                                        |
| 4 (opc.)| `inner`  | `1`/`True` = `INNER JOIN` · `0`/`False` = `LEFT OUTER JOIN`    |

```python
relationships = [["orders", "users", "user_id", "id", 1]]
# orders.user_id = users.id  (INNER JOIN)
```

A lista é lida **de baixo para cima**: o último relacionamento fornece a tabela base do `FROM` (Tabela B) e os anteriores vão sendo adicionados por JOIN.

## Exemplos

### INNER JOIN

```python
(db.Pesquisar
   .define_header([["users", "orders"], ["name", "product"]])
   .define_relationships([["orders", "users", "user_id", "id", 1]])
   .search(only_stmt=True))
# → [["SELECT users.name, orders.product \nFROM users JOIN orders ON orders.user_id = users.id"]]
```

Resultado de `.search()`: só usuários **com** pedidos (Carla não aparece).

### LEFT JOIN

```python
(db.Pesquisar
   .define_header([["users", "orders"], ["name", "product"]])
   .define_relationships([["orders", "users", "user_id", "id", 0]])
   .search())
# → [["users","orders"], ["name","product"], ["Ana","Monitor"], ["Ana","Mouse"], ["Bruno","Teclado"], ["Carla", None]]
#   (a ordem das linhas não é garantida sem ORDER BY)
```

### Vários relacionamentos (encadeados)

```python
# pedidos → usuários → perfis → países (cada item liga uma nova tabela à anterior)
relationships = [
    ["profiles", "users",    "user_id",    "id", 1],
    ["countries","profiles", "country_id", "id", 0],
]
```

### Sem relacionamentos (`None`)

```python
db.Pesquisar.define_header([["users"], ["id"]]).define_relationships(None).search()
# → [["users"], ["id"], [1], [2], [3]]   (None equivale a lista vazia)
```

## Casos excepcionais

| Caso                                                          | Comportamento                                                                                                                      |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| 5º item **omitido**                                           | Gera **LEFT OUTER JOIN** (igual a `0`). Para `INNER JOIN` informe `1` explicitamente                                               |
| 5º item `None`                                                | Também LEFT OUTER JOIN                                                                                                             |
| Relacionamento **não necessário** ao header/filtro            | É aplicado mesmo assim e pode **duplicar/remover linhas**: `users` + relação com `orders` devolve `id` 1, 2, 1 (Ana tem 2 pedidos) |
| Relação duplicada ou sem tabelas usadas                       | Não é validada; o resultado é o do SQL gerado                                                                                      |
| Tabela do header/filtro sem relacionamento                    | `ValueError` no `search()` (ver abaixo)                                                                                            |
| Chamar de novo                                                | Substitui os relacionamentos anteriores                                                                                            |
| Itens além do 5º                                              | Ignorados                                                                                                                          |
| Mesma tabela com dois papéis (auto-relacionamento)            | Não há suporte a *alias*; use `execute_stmt`                                                                                       |

## Erros

Todos `ValueError`.

| Situação                                              | Mensagem                                                                            | Quando       |
| ----------------------------------------------------- | ----------------------------------------------------------------------------------- | ------------ |
| Relacionamento com menos de 4 itens                   | `Relacionamento inválido. Esperado ao menos 4 colunas.`                             | `define_relationships` |
| Tabela A ou B inexistente                             | `Tabela inválida em relacionamento: zzz`                                            | `define_relationships` |
| Coluna A inexistente em A                             | `Coluna inválida em relacionamento: orders.zzz`                                     | `define_relationships` |
| Coluna B inexistente em B                             | `Coluna inválida em relacionamento: users.zzz`                                      | `define_relationships` |
| Header/filtro usa tabela não coberta                  | `Relacionamentos insuficientes para conectar as tabelas do select: orders`          | `search`     |

## Veja também

[README_search.md](README_search.md) · [README_define_header.md](README_define_header.md) · [README_define_filter.md](README_define_filter.md)

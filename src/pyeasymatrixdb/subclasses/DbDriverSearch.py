from __future__ import annotations

from typing import Any, List

from .DbDriverCore import DbDriverCore
from .DbDriverUtils import DbDriverUtils


class DbDriverSearch(DbDriverCore):
    def reset(self):
        super().reset()
        for attr in ("table", "header", "filter", "_original_header"):
            if hasattr(self, attr):
                delattr(self, attr)

    def define_header(self, header: List[List[Any]]):
        positions, valid_header = DbDriverUtils.get_valid_columns(self._columns_definitions, header)
        self.header_positions = positions
        self.header = valid_header
        self._original_header = header
        self.table = valid_header[0][0] if valid_header and valid_header[0] else None
        return self


    def search(self, reset: bool = True, complete: bool = False, default: Any = None,approximate: bool = False,only_stmt: bool = False,debug: bool = False, csv: bool = False, csv_sep: str = ";", csv_newline: str = "\r\n") -> List[List[Any]] | str:
        # reset: limpa o estado após a busca
        # complete: retorna todas as colunas do header original (incluindo inválidas), preenchendo ausentes com `default`
        # default: valor para colunas ausentes no resultado da query quando `complete=True`
        # approximate: se True, adiciona * no início e fim das colunas não vazias do filtro para busca aproximada (LIKE '%valor%')
        # only_stmt: se True, retorna apenas a instrução SQL sem executá-la
        # debug: se True, imprime informações de depuração
        # csv: se True, retorna string CSV (UTF-8 com BOM; linhas: resumo, tipos, tabelas, cabeçalho, registros); ignorado com only_stmt
        # csv_sep / csv_newline: separador de campos e quebra de linha do CSV

        if not hasattr(self, "header"):
            raise ValueError("Header não definido. Use define_header antes de pesquisar.")

        relationships = getattr(self, "relationships", [])
        filters = getattr(self, "filter", [])

        # Se `approximate` for True, envolve valores string simples com * para busca aproximada
        if approximate and filters and len(filters) >= 3:
            modified = [filters[0], filters[1]]
            for row in filters[2:]:
                new_row = []
                for idx, val in enumerate(row):
                    # verifica se existe a tabela e coluna
                    valid_table = idx < len(filters[0]) and filters[0][idx] in self._columns_definitions
                    valid_column = idx < len(filters[1]) and filters[1][idx] in self._columns_definitions.get(filters[0][idx], {})

                    # coleta o tipo de self._columns_definitions e verifica se é string não vazia sem operadores de comparação
                    if valid_table and valid_column:
                        column_type = str(self._columns_definitions[filters[0][idx]][filters[1][idx]]["column_obj"].type).upper()
                        is_text =  any(t in column_type for t in ("VARCHAR", "CHAR", "TEXT", "CLOB", "STRING", "NCHAR", "NVARCHAR", "UNICODE", "ENUM"))
                        if isinstance(val, str) and is_text and val.strip() and not val.startswith(("!=", ">=", "<=", ">", "<", "*")) and not val.endswith("*"):
                            new_row.append(f"*{val.strip()}*")
                        else:
                            new_row.append(val)
                    else:
                        new_row.append(val)
                modified.append(new_row)
            filters = modified


        # monta e executa o SELECT com apenas as colunas válidas
        stmt = DbDriverUtils.buid_select(
            columns_definitions= self._columns_definitions,
            headers=self.header,
            relationships=relationships,
            filters=filters,
            debug=debug
        )

        if only_stmt:
            return [[str(stmt)]]

        result = self._connection.execute(stmt)
        records = [list(row) for row in result]

        if complete:
            # usa o header original (pode conter colunas inválidas/ausentes no schema)
            full_header = getattr(self, "_original_header", self.header)
            # mapeia posição original → índice no resultado da query
            pos_to_result_idx = {pos: idx for idx, pos in enumerate(self.header_positions)}
            n_cols = len(full_header[0])
            output_rows = []
            for record in records:
                row = []
                for i in range(n_cols):
                    result_idx = pos_to_result_idx.get(i, -1)
                    # coluna inexistente no schema recebe `default`
                    row.append(record[result_idx] if result_idx != -1 and result_idx < len(record) else default)
                output_rows.append(row)
            output = [full_header[0], full_header[1], *output_rows]
        else:
            # retorna apenas as colunas válidas buscadas
            output = [self.header[0], self.header[1], *records]

        if csv:
            column_types = []
            for table, column in zip(output[0], output[1]):
                definition = self._columns_definitions.get(table, {}).get(column)
                column_types.append(DbDriverUtils._csv_type_from_column(definition["column_obj"].type) if definition else None)
            original = getattr(self, "_original_header", self.header)
            valid_positions = set(self.header_positions)
            dummy_columns = [
                f"{original[0][i]}.{original[1][i]}" for i in range(len(original[1])) if i not in valid_positions
            ]
            output = DbDriverUtils.to_csv(
                output, column_types=column_types, sep=csv_sep, newline=csv_newline, dummy_columns=dummy_columns
            )

        if reset:
            self.reset()

        return output

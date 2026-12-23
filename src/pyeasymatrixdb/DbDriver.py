from __future__ import annotations

from sqlalchemy import text, MetaData, Connection

from .subclasses.DbDriverSearch import DbDriverSearch
from .subclasses.DbDriverUpdate import DbDriverUpdate
from .subclasses.DbDriverUtils import DbDriverUtils, ColumnDefinition
from typing import Any

class DbDriver:
	def __init__(self, metadata: MetaData, connection: Connection):
		self._metadata = metadata
		self._connection = connection
		self.Pesquisar = DbDriverSearch(metadata, connection)
		self.Atualizar = DbDriverUpdate(metadata, connection)

	def execute(self, query: str, dialect: str = "", csv: bool = False, csv_sep: str = ";", csv_newline: str = "\r\n") -> list[list[Any]] | str:
		# Mantido o parâmetro dialect para compatibilidade com o descritivo.
		del dialect
		result = self._connection.execute(text(query))
		if result.returns_rows:
			columns = list(result.keys())
			records = [list(row) for row in result]
			matrix = DbDriverUtils.to_matrix_from_records(columns, records)
		else:
			matrix = DbDriverUtils.to_meta_matrix(result.rowcount or 0)
		return DbDriverUtils.to_csv(matrix, sep=csv_sep, newline=csv_newline) if csv else matrix

	def execute_stmt(self, stmt, csv: bool = False, csv_sep: str = ";", csv_newline: str = "\r\n") -> list[list[Any]] | str:
		result = self._connection.execute(stmt)
		if result.returns_rows:
			columns = list(result.keys())
			records = [list(row) for row in result]
			matrix = DbDriverUtils.to_matrix_from_records(columns, records)
		else:
			matrix = DbDriverUtils.to_meta_matrix(result.rowcount or 0)
		return DbDriverUtils.to_csv(matrix, sep=csv_sep, newline=csv_newline) if csv else matrix

	def get_schema(self) -> dict[str, dict[str, ColumnDefinition]]:
		return DbDriverUtils.get_columns_definitions(self._metadata)
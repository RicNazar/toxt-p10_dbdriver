from __future__ import annotations

import unittest
from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import Boolean, Column, Date, DateTime, Integer, MetaData, Numeric, String, Table, create_engine

from pyeasymatrixdb import DbDriver


class CsvOutputTests(unittest.TestCase):
    def setUp(self):
        engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
        metadata = MetaData()
        items = Table(
            "items",
            metadata,
            Column("id", Integer, primary_key=True),
            Column("name", String(50)),
            Column("created_on", Date),
            Column("updated_at", DateTime),
            Column("active", Boolean),
            Column("amount", Numeric(10, 2)),
        )
        metadata.create_all(engine)
        self.connection = engine.connect()
        self.connection.execute(
            items.insert(),
            [
                {"id": 1, "name": None, "created_on": None, "updated_at": None, "active": None, "amount": None},
                {
                    "id": 2,
                    "name": "a;b",
                    "created_on": date(2026, 1, 2),
                    "updated_at": datetime(2026, 1, 2, 3, 4, 5),
                    "active": True,
                    "amount": Decimal("10.50"),
                },
            ],
        )
        self.driver = DbDriver(metadata, self.connection)

    def tearDown(self):
        self.connection.close()

    def test_search_csv_uses_column_types(self):
        header = [["items"] * 6, ["id", "name", "created_on", "updated_at", "active", "amount"]]
        out = self.driver.Pesquisar.define_header(header).search(csv=True)
        self.assertEqual(
            out,
            "\ufeffN;T;D;DH;B;N\r\n"
            "items;items;items;items;items;items\r\n"
            "id;name;created_on;updated_at;active;amount\r\n"
            "1;;;;;\r\n"
            '2;"a;b";2026-01-02;2026-01-02 03:04:05;1;10.50\r\n',
        )

    def test_execute_csv_infers_types_and_custom_separator(self):
        out = self.driver.execute("select id, name, active from items", csv=True, csv_sep=",", csv_newline="\n")
        self.assertEqual(
            out,
            "\ufeffN,T,N\n__result__,__result__,__result__\nid,name,active\n1,,\n2,a;b,1\n",
        )

    def test_execute_csv_meta_and_update_csv(self):
        out = self.driver.execute("update items set name = 'x' where id = 1", csv=True)
        self.assertEqual(out, "\ufeffN\r\n__meta__\r\nrowcount\r\n1\r\n")

        data = [["items", "items", "items"], ["id", "name", "MD"], [5, "n", "U"]]
        out = self.driver.Atualizar.define_data(data).update(csv=True)
        self.assertEqual(out, "\ufeffN\r\n__result__\r\nid\r\n5\r\n")


if __name__ == "__main__":
    unittest.main()

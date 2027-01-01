"""A local in-memory Arrow Flight server for trying out the Flight connector.

Run it with: python -m mock_services.flight_server
"""

import pyarrow as pa
from pyarrow import flight


class MemoryFlightServer(flight.FlightServerBase):
    """Stores uploaded tables and serves each one as two parallel streams."""

    def __init__(self, location: str = "grpc://127.0.0.1:8815"):
        super().__init__(location)
        self.tables: dict[str, pa.Table] = {"numbers": pa.table({"n": list(range(1000))})}

    def _info(self, name: str) -> flight.FlightInfo:
        if name not in self.tables:
            raise flight.FlightServerError(f"No dataset {name!r}")
        table = self.tables[name]
        endpoints = [flight.FlightEndpoint(f"{part}:{name}".encode(), []) for part in range(2)]
        descriptor = flight.FlightDescriptor.for_path(name)
        return flight.FlightInfo(table.schema, descriptor, endpoints, table.num_rows, table.nbytes)

    def list_flights(self, context, criteria):
        return iter([self._info(name) for name in self.tables])

    def get_flight_info(self, context, descriptor):
        return self._info(descriptor.path[0].decode())

    def do_get(self, context, ticket):
        part, name = ticket.ticket.decode().split(":", 1)
        table = self.tables[name]
        half = table.num_rows // 2
        table = table.slice(0, half) if part == "0" else table.slice(half)
        return flight.RecordBatchStream(table)

    def do_put(self, context, descriptor, reader, writer):
        self.tables[descriptor.path[0].decode()] = reader.read_all()


if __name__ == "__main__":
    MemoryFlightServer().serve()

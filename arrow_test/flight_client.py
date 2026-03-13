import pyarrow as pa
import pyarrow.flight

if __name__ == '__main__':
    # client = pa.flight.connect("grpc://192.168.153.10:8815")
    client = pa.flight.connect("grpc://0.0.0.0:8815")

    data_table = pa.table([["Mario", "Luigi", "Peach"]], names=["Character"])
    upload_descriptor = pa.flight.FlightDescriptor.for_path("uploaded.parquet")
    writer, _ = client.do_put(upload_descriptor, data_table.schema)
    writer.write_table(data_table)
    writer.close()
    #
    # flight = client.get_flight_info(upload_descriptor)
    # descriptor = flight.descriptor
    # print("Path:", descriptor.path[0].decode('utf-8'), "Rows:", flight.total_records, "Size:", flight.total_bytes)
    # print("=== Schema ===")
    # print(flight.schema)
    # print("==============")
    #
    # reader = client.do_get(flight.endpoints[0].ticket)
    # read_table = reader.read_all()
    # # print(read_table.to_pandas().head())
    #
    # client.do_action(pa.flight.Action("drop_dataset", "uploaded.parquet".encode('utf-8')))
    #
    # # List existing data_juicer_test.
    # for flight in client.list_flights():
    #     descriptor = flight.descriptor
    #     print("Path:", descriptor.path[0].decode('utf-8'), "Rows:", flight.total_records, "Size:", flight.total_bytes)
    #     print("=== Schema ===")
    #     print(flight.schema)
    #     print("==============")
    #     print("")


    # client.do_action(pa.flight.Action("stop", "uploaded.parquet".encode('utf-8')))
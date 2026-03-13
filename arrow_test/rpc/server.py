import pyarrow as pa
import pyarrow.flight as flight
import pandas as pd
import threading
from typing import Optional
import time


class FlightServer(flight.FlightServerBase):
    """Flight RPC服务端实现"""

    def __init__(self, location="grpc://0.0.0.0:8815"):
        """初始化服务器"""
        super().__init__(location)
        # 存储数据的内存表
        self.tables = {}
        print(f"Flight服务器启动在: {location}")

    def do_put(self, context, descriptor, reader, writer):
        """
        处理客户端的数据上传请求
        - descriptor: 数据描述符，包含数据的标识信息
        - reader: 用于读取客户端发送的数据
        - writer: 用于向客户端写回响应
        """
        # 从描述符获取数据表名称
        table_name = descriptor.path[0].decode('utf-8')
        print(f"接收上传请求: {table_name}")

        # 读取上传的数据
        data_table = reader.read_all()
        print(f"接收到 {data_table.num_rows} 行数据")

        # 存储数据
        self.tables[table_name] = data_table
        print(f"数据表 '{table_name}' 已存储")

        # 发送成功响应
        writer.write(pa.py_buffer(b"success"))

    def do_get(self, context, ticket):
        """
        处理客户端的数据下载请求
        - ticket: 包含请求信息的票据
        """
        # 解析票据，获取请求的表名
        table_name = ticket.ticket.decode('utf-8')
        print(f"接收下载请求: {table_name}")

        # 查找数据表
        if table_name not in self.tables:
            raise flight.FlightServerError(f"表 '{table_name}' 不存在")

        data_table = self.tables[table_name]
        print(f"返回 {data_table.num_rows} 行数据")

        # 返回数据流
        return flight.RecordBatchStream(data_table)

    def list_flights(self, context, criteria):
        """
        列出所有可用的数据流
        """
        print("列出所有数据表")
        flights = []
        for name, table in self.tables.items():
            # 创建Flight信息
            schema = table.schema
            descriptor = flight.FlightDescriptor.for_path(name)

            # 创建端点
            endpoints = [flight.FlightEndpoint(
                ticket=flight.Ticket(name.encode('utf-8')),
                locations=[]
            )]

            # 创建FlightInfo对象
            info = flight.FlightInfo(
                schema=schema,
                descriptor=descriptor,
                endpoints=endpoints,
                total_records=table.num_rows,
                total_bytes=table.nbytes
            )
            flights.append(info)

        return flights

    def get_flight_info(self, context, descriptor):
        """
        获取特定数据流的信息
        """
        table_name = descriptor.path[0].decode('utf-8')
        print(f"查询数据表信息: {table_name}")

        if table_name not in self.tables:
            raise flight.FlightServerError(f"表 '{table_name}' 不存在")

        table = self.tables[table_name]

        return flight.FlightInfo(
            schema=table.schema,
            descriptor=descriptor,
            endpoints=[flight.FlightEndpoint(
                ticket=flight.Ticket(table_name.encode('utf-8')),
                locations=[]
            )],
            total_records=table.num_rows,
            total_bytes=table.nbytes
        )

    def do_action(self, context, action):
        """
        处理自定义动作
        """
        action_type = action.type
        print(f"执行动作: {action_type}")

        if action_type == "ping":
            yield pa.py_buffer(b"pong")
        elif action_type == "list_tables":
            # 返回所有表名
            table_list = ",".join(self.tables.keys())
            yield pa.py_buffer(table_list.encode('utf-8'))
        elif action_type == "delete_table":
            # 删除指定表
            table_name = action.body.to_pybytes().decode('utf-8')
            if table_name in self.tables:
                del self.tables[table_name]
                yield pa.py_buffer(f"表 '{table_name}' 已删除".encode('utf-8'))
            else:
                yield pa.py_buffer(f"表 '{table_name}' 不存在".encode('utf-8'))
        else:
            raise flight.FlightServerError(f"未知动作: {action_type}")


def serve():
    """启动服务器"""
    # 创建服务器实例，监听所有网络接口的8815端口
    location = "grpc://0.0.0.0:8815"
    server = FlightServer(location)

    print("=" * 50)
    print("Flight RPC 服务器已启动")
    print(f"监听地址: {location}")
    print("可用操作:")
    print("  - do_put: 上传数据")
    print("  - do_get: 下载数据")
    print("  - list_flights: 列出所有数据")
    print("  - do_action: 执行自定义动作")
    print("    * ping: 测试连接")
    print("    * list_tables: 列出所有表")
    print("    * delete_table: 删除表")
    print("=" * 50)

    # 保持服务器运行
    try:
        server.serve()
    except KeyboardInterrupt:
        print("\n服务器正在关闭...")
        server.shutdown()
        print("服务器已关闭")


if __name__ == "__main__":
    serve()
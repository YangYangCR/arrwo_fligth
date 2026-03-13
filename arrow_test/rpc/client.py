import pyarrow as pa
import pyarrow.flight as flight
import pandas as pd
import numpy as np


class FlightClient:
    """Flight RPC客户端"""

    def __init__(self, location="grpc://localhost:8815"):
        """初始化客户端连接"""
        self.client = flight.FlightClient(location)
        print(f"连接到Flight服务器: {location}")

    def upload_data(self, table_name, data):
        """
        上传数据到服务器
        - table_name: 数据表名称
        - data: 可以是Pandas DataFrame或PyArrow Table
        """
        print(f"\n上传数据到表: {table_name}")
        # 转换为PyArrow Table
        if isinstance(data, pd.DataFrame):
            data_table = pa.Table.from_pandas(data)
        elif isinstance(data, pa.Table):
            data_table = data
        else:
            raise ValueError("数据必须是DataFrame或Table")

        # 创建描述符
        descriptor = flight.FlightDescriptor.for_path(table_name)
        # 创建上传writer
        writer, reader = self.client.do_put(descriptor, data_table.schema)
        # 写入数据
        with writer:
            writer.write_table(data_table)

        print(f"✓ 成功上传 {data_table.num_rows} 行数据")
        # 读取服务器响应
        try:
            response = reader.read()
            if response:
                print(f"服务器响应: {response.to_pybytes().decode('utf-8')}")
        except:
            pass

    def download_data(self, table_name):
        """
        从服务器下载数据
        """
        print(f"\n从表下载数据: {table_name}")
        # 创建票据
        ticket = flight.Ticket(table_name.encode('utf-8'))
        # 获取数据流
        reader = self.client.do_get(ticket)
        # 读取所有数据
        data_table = reader.read_all()
        print(f"✓ 成功下载 {data_table.num_rows} 行数据")
        return data_table

    def list_tables(self):
        """
        列出服务器上的所有数据表
        """
        print("\n列出所有数据表:")

        flights = self.client.list_flights()
        tables = []
        for flight_info in flights:
            table_name = flight_info.descriptor.path[0]
            tables.append({
                'name': table_name,
                'rows': flight_info.total_records,
                'bytes': flight_info.total_bytes
            })
            print(f"  - {table_name}: {flight_info.total_records} 行, "
                  f"{flight_info.total_bytes} 字节")
        return tables

    def get_table_info(self, table_name):
        """
        获取特定表的信息
        """
        print(f"\n查询表信息: {table_name}")
        descriptor = flight.FlightDescriptor.for_path(table_name)
        info = self.client.get_flight_info(descriptor)
        print(f"  行数: {info.total_records}")
        print(f"  大小: {info.total_bytes} 字节")
        print(f"  模式: {info.schema}")

        return info

    def ping(self):
        """
        测试服务器连接
        """
        try:
            action = flight.Action("ping", b"")
            results = list(self.client.do_action(action))
            if results and results[0].body:
                response = results[0].body.to_pybytes().decode('utf-8')
                print(f"✓ Ping成功: {response}")
                return True
        except Exception as e:
            print(f"✗ Ping失败: {e}")
            return False

    def delete_table(self, table_name):
        """
        删除服务器上的表
        """
        print(f"\n删除表: {table_name}")
        action = flight.Action("delete_table", table_name.encode('utf-8'))
        results = list(self.client.do_action(action))
        if results:
            response = results[0].body.to_pybytes().decode('utf-8')
            print(f"✓ {response}")
            return True

        return False


def generate_sample_data():
    """生成示例数据"""
    np.random.seed(42)
    n_rows = 100
    data = pd.DataFrame({
        'id': range(n_rows),
        'name': [f'User_{i}' for i in range(n_rows)],
        'age': np.random.randint(20, 60, n_rows),
        'score': np.random.randn(n_rows) * 10 + 50,
        'active': np.random.choice([True, False], n_rows)
    })
    return data


def main():
    """主函数：演示客户端功能"""
    # 1. 创建客户端
    client = FlightClient("grpc://172.23.28.11:8815")
    # 2. 测试连接
    if not client.ping():
        print("无法连接到服务器，请确保服务器已启动")
        return
    # 3. 生成示例数据
    print("\n生成示例数据...")
    df1 = generate_sample_data()
    df2 = pd.DataFrame({
        'date': pd.date_range('2024-01-01', periods=50),
        'value': np.random.randn(50).cumsum(),
        'category': np.random.choice(['A', 'B', 'C'], 50)
    })
    print(f"数据集1: {df1.shape}")
    print(f"数据集2: {df2.shape}")
    # 4. 上传数据
    client.upload_data("users", df1)
    client.upload_data("timeseries", df2)
    # 5. 列出所有表
    client.list_tables()
    # 6. 获取特定表信息
    client.get_table_info("users")
    # 7. 下载数据
    downloaded_df = client.download_data("users")
    print(f"\n下载的数据预览:")
    print(downloaded_df.to_pandas().head())
    # 8. 删除一个表
    client.delete_table("timeseries")
    # 9. 再次列出表确认删除
    client.list_tables()
    print("\n✓ 所有操作完成！")


if __name__ == "__main__":
    main()
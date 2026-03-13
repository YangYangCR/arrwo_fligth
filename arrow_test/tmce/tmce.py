# Monkeypatch: 非官方性修复 进度条 计算 BUG
import tqdm.std as _std

# 备份原始 format_meter
_original_format_meter = _std.tqdm.format_meter


def _patched_format_meter(n, total, elapsed, ncols=None, prefix='', ascii=False, unit='it',
                          unit_scale=False, rate=None, bar_format=None, postfix=None,
                          unit_divisor=1000, initial=0, colour=None, **extra_kwargs):
    # 如果 total 是个可调用对象（method），先把它调用成数值
    if callable(total):
        try:
            total = total()
        except Exception:
            total = None
    # 调用原来的格式化逻辑
    return _original_format_meter(n, total, elapsed,
                                  ncols=ncols, prefix=prefix, ascii=ascii, unit=unit,
                                  unit_scale=unit_scale, rate=rate, bar_format=bar_format,
                                  postfix=postfix, unit_divisor=unit_divisor,
                                  initial=initial, colour=colour, **extra_kwargs)


# 用静态方法替换掉原来的
_std.tqdm.format_meter = staticmethod(_patched_format_meter)

import argparse
import pyarrow as pa
import pyarrow.flight as flight
import os
import sys
import time
import traceback
import json
import base64
from adapter.stream_dj_worker import DataJuicerWorker
from data_juicer.config import init_configs
from data_juicer.core.exporter import Exporter
from data_juicer.format.load import load_formatter
from data_juicer.ops import load_ops
from hermes_wrapper.hermes_ops.hermes_minhash_mapper import calculate_min_hash
from hermes_wrapper.hermes_ops.hermes_minhash_reducer import construct_union_find


class TMCEFlightServer(flight.FlightServerBase):
    def __init__(self, location):
        super().__init__(location=location)
        self.__action_functions = {
            "init": self.init,
            "shutdown": self.shutdown
        }
        self.__doget_functions = {

        }

    def do_get(self, context, ticket):
        try:
            # params = json.loads(ticket.ticket.decode("utf-8"))
            # java_b64 = UTF8Deserializer().loads(infile)
            java_b64 = ticket.ticket.decode("utf-8")
            decoded_bytes = base64.b64decode(java_b64)
            configStr = decoded_bytes.decode('utf-8').split("#####")
            print(configStr)
            if ("--multi_modal_deduplicator" in configStr):
                exit_code, message = _deduplicator(configStr)
            else:
                params = init_configs(configStr)
                exit_code, message = _call_operators(params)

            confirmation_msg = {
                "return_code": exit_code,
                "message": message
            }
            json_str = json.dumps(confirmation_msg, ensure_ascii=False)

            schema = pa.schema([
                ('result', pa.string())
            ])
            data = {
                "result": [f"{json_str}"]
            }
            table = pa.Table.from_pydict(data, schema=schema)
            return flight.RecordBatchStream(table)
        except Exception as e:
            raise flight.FlightInternalError(f"Failed in do_get: {e}")

    # 自定义 Action 接口
    def do_action(self, context, action):
        func_name = action.type
        print(func_name)
        if func_name not in self.__action_functions:
            raise KeyError(f"No such function {func_name}")
        yield from self.__action_functions[func_name](context, action)

    def init(self, context, action):
        import base64
        config_bytes = base64.b64decode(action.body.to_pybytes())
        configStr = config_bytes.decode('utf-8').split("#####")
        self.datajuicer_worker = DataJuicerWorker(configStr)
        reply = "datajuicer init"
        print(reply)
        yield flight.Result(reply.encode("utf-8"))

    def shutdown(self, context, action):
        yield flight.Result("shutdown stream daemon...".encode("utf-8"))
        # 3秒后关闭，后续可以改为更优雅的方式
        import threading
        threading.Timer(3, lambda: shutdown(0)).start()


def shutdown(code):
    import platform
    import sys
    if platform.system() == "Windows":
        # Windows 不支持 SIGHUP，直接退出即可
        print("exit")
        os._exit(code)
    else:
        import signal
        from signal import SIGHUP, SIGTERM, SIGCHLD, SIG_DFL, SIG_IGN, SIGINT
        signal.signal(signal.SIGTERM, SIG_DFL)
        os.kill(0, SIGHUP)  # Notify workers of shutdown
        sys.exit(code)


def _deduplicator(params, probe_res=None):
    if ("deduplicator_min_hash" in configStr):
        return _calculate_min_hash(configStr)
    elif ("deduplicator_union_find" in configStr):
        return _construct_union_find(configStr)


def _calculate_min_hash(params, probe_res=None):
    def parse_deduplicator_configs(custom_args=None):
        parser = argparse.ArgumentParser(description='Hermes MinHash Mapper')

        # 需要调度器传入唯一的mapper ID, 方便输出结果到 指定目录下 {mapper_id}_merged_results.pkl
        parser.add_argument("--mapper_id", type=str, default="mapper1", )
        parser.add_argument('--data_file_list_path', required=True, help='指定了文件路径的文件')
        parser.add_argument('--output_path', required=True, help='输出目录路径')
        # 其他参数可以不设置, 使用默认值
        parser.add_argument('--window_size', type=int, default=5)
        # AI研究院使用10个Hash函数, DJ算子默认256, 暂时设置默认为10
        parser.add_argument('--num_permutation', type=int, default=10)
        parser.add_argument('--jaccard_threshold', type=float, default=0.9)
        parser.add_argument('--ignore_pattern', type=str, default=None)
        parser.add_argument('--workers', type=int, default=None,
                            help='并行工作进程数，默认为CPU核心数')
        parser.add_argument("--text_key", type=str, default="text", help='文本字段的键名, 默认text')
        parser.add_argument("--multi_modal_deduplicator", type=str, default=None, help='标识计算min_hash还是unio_find')
        parser.add_argument('--log_path', type=str, required=True, help='日志输出文件路径，支持本地或hdfs')

        if custom_args is not None:
            args = parser.parse_args(custom_args)
        else:
            args = parser.parse_args()

        return args

    try:
        # Setting up data formatter
        print('calculate min hash...')
        args = parse_deduplicator_configs(params)
        calculate_min_hash(
            mapper_id=args.mapper_id,
            data_file_list_path=args.data_file_list_path,
            output_path=args.output_path,
            window_size=args.window_size,
            num_permutation=args.num_permutation,
            jaccard_threshold=args.jaccard_threshold,
            ignore_pattern=args.ignore_pattern,
            workers=args.workers,
            text_key=args.text_key,
            log_path=args.log_path)

        exit_code = 0
        message = "Task was successfully executed."
    except Exception:
        exit_code = 1
        message = "Task execution failed, Exception: " + traceback.format_exc()
    finally:
        pass
    return exit_code, message


def _construct_union_find(params, probe_res=None):
    def parse_deduplicator_configs(custom_args=None):
        parser = argparse.ArgumentParser(description='Hermes MinHash Reducer')
        parser.add_argument("--reducer_id", type=str, required=True, default="reducer1",
                            help="ReducerID, 主要收集日志使用")
        parser.add_argument('--input_directory', required=True, help='指定了文件路径的文件')
        parser.add_argument('--output_directory', required=True, help='输出文件的目录')
        parser.add_argument('--original_file_list_path', required=True, help='指定了原始文件路径的文件')
        parser.add_argument("--multi_modal_deduplicator", type=str, default=None, help='标识计算min_hash还是unio_find')
        parser.add_argument('--log_path', type=str, required=True, help='日志输出文件路径，支持本地或hdfs')

        if custom_args is not None:
            args = parser.parse_args(custom_args)
        else:
            args = parser.parse_args()

        return args

    try:
        # Setting up data formatter
        print('calculate union find...')
        args = parse_deduplicator_configs(params)
        construct_union_find(args.input_directory, args.original_file_list_path, args.output_directory, args.reducer_id,
                             args.log_path)

        exit_code = 0
        message = "Task was successfully executed."
    except Exception:
        exit_code = 1
        message = "Task execution failed, Exception: " + traceback.format_exc()
    finally:
        pass
    return exit_code, message


def _call_operators(params, probe_res=None):
    try:
        # Setting up data formatter
        print('Preparing formatter...')
        formatter = load_formatter(
            dataset_path=params.dataset_path,
            text_keys=params.text_keys,
            suffixes=params.suffixes,
            add_suffix=params.add_suffix)

        # load import dataset
        print('Loading dataset...')
        dataset = formatter.load_dataset()

        # init operators
        print('Initializing operators...')
        ops = load_ops(params.process)
        # ops = fuse_operators(ops, probe_res)

        # prepare exporter and check export path suffix
        print('Preparing exporter...')
        exporter = Exporter(
            params.export_path,
            params.export_shard_size,
            params.export_in_parallel,
            params.np,
            keep_stats_in_res_ds=params.keep_stats_in_res_ds,
            keep_hashes_in_res_ds=params.keep_hashes_in_res_ds)

        # data process
        print('Processing data...')
        dataset = dataset.process(
            ops,
            work_dir=params.work_dir,
            exporter=exporter,
            open_monitor=False)

        print('Exporting dataset to disk...')
        exporter.export(dataset)
        exit_code = 0
        message = "Task was successfully executed."
    except Exception:
        exit_code = 1
        message = "Task execution failed, Exception: " + traceback.format_exc()
    finally:
        pass
    return exit_code, message


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8889, help="Port to run Flight server on")
    args = parser.parse_args()
    location = f"grpc://0.0.0.0:{args.port}"
    server = TMCEFlightServer(location)
    print(f"Starting TMCEFlightServer on port {args.port} ...")
    server.serve()

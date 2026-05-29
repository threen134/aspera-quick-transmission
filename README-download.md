# Aspera SDK Download 使用指南

从 IBM Cloud Object Storage (COS) 高速下载文件到本地，支持多 session 并发和断点续传。

## 前置条件

```bash
# Python 依赖
pip install grpcio grpcio-tools ibm-cos-sdk

# Aspera Transfer SDK 已安装在 /opt/aspera-sdk/
# gRPC stubs 已生成（transferd_pb2.py, transferd_pb2_grpc.py 在同一目录）
```

## 基本用法

```bash
# 下载某个前缀下的所有对象
python3 aspera_sdk_download.py -b <bucket> -p <prefix> -d <本地目录> \
    --api-key <API_KEY> --cos-instance-id <COS_INSTANCE_ID>

# 下载单个对象
python3 aspera_sdk_download.py -b <bucket> -k <object_key> -d <本地目录> \
    --api-key <API_KEY> --cos-instance-id <COS_INSTANCE_ID>
```

## 常用示例

```bash
# 下载 backup/2026/ 前缀下所有文件到本地 /data/restore/
python3 aspera_sdk_download.py -b my-bucket -p backup/2026/ -d /data/restore/ \
    --api-key-file ~/cos-key.txt --cos-instance-id 6ee91a97-xxxx-xxxx

# 多 session 并发下载（3 个并发）
python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/ --sessions 3 \
    --api-key-file ~/cos-key.txt --cos-instance-id 6ee91a97-xxxx-xxxx

# 预览要下载的文件（不实际下载）
python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/ --dry-run \
    --api-key-file ~/cos-key.txt --cos-instance-id 6ee91a97-xxxx-xxxx

# 中断后重新运行，自动跳过已完成文件
python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/ --sessions 3 \
    --api-key-file ~/cos-key.txt --cos-instance-id 6ee91a97-xxxx-xxxx

# 清除进度记录，全部重新下载
python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/ --reset \
    --api-key-file ~/cos-key.txt --cos-instance-id 6ee91a97-xxxx-xxxx

# 指定区域和速率
python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/ \
    -r eu-de --target-rate 5000000 --sessions 3 \
    --api-key-file ~/cos-key.txt --cos-instance-id 6ee91a97-xxxx-xxxx
```

## 参数说明

| 参数 | 缩写 | 默认值 | 说明 |
|------|------|--------|------|
| `--bucket` | `-b` | (必填) | COS 存储桶名称 |
| `--prefix` | `-p` | | 下载该前缀下所有对象（与 `-k` 二选一） |
| `--key` | `-k` | | 下载单个对象 key（与 `-p` 二选一） |
| `--dest` | `-d` | (必填) | 本地目标目录 |
| `--region` | `-r` | `us-east` | COS 区域 |
| `--api-key-file` | | | 从文件读取 API Key（推荐） |
| `--api-key` | | `$IBMCLOUD_API_KEY` | IBM Cloud API Key |
| `--cos-instance-id` | | `$IBMCLOUD_COS_INSTANCE` | COS 服务实例 ID |
| `--target-rate` | | `10000000` | 目标速率 Kbps（默认 10 Gbps） |
| `--min-rate` | | `100000` | 最低速率 Kbps（默认 100 Mbps） |
| `--retries` | | `3` | 每文件最大重试次数 |
| `--sessions` | | `1` | 并发 session 数 |
| `--dry-run` | | | 仅列出要下载的文件，不实际传输 |
| `--resume-log` | | `<dest>/.aspera_download_done.log` | 断点续传日志路径 |
| `--reset` | | | 清除续传日志，重新下载所有文件 |

## 认证方式

API Key 优先级：`--api-key-file` > `--api-key` > 环境变量 `$IBMCLOUD_API_KEY`

```bash
# 方式 1：从文件读取（推荐，避免 ps 泄露）
--api-key-file ~/cos-key.txt

# 方式 2：命令行参数
--api-key YOUR_API_KEY

# 方式 3：环境变量
export IBMCLOUD_API_KEY=YOUR_API_KEY
export IBMCLOUD_COS_INSTANCE=YOUR_INSTANCE_ID
python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/
```

## 断点续传

- 下载中断后（Ctrl+C 或网络断开），重新运行相同命令即可
- 已完成的文件自动跳过，只下载剩余文件
- 续传日志默认存在目标目录：`<dest>/.aspera_download_done.log`
- 使用 `--reset` 清除日志后会重新下载所有文件

## 输出示例

```
[13:28:00] Found 6 object(s), total size: 6.0 GiB
[13:28:00] Region:      us-east (https://s3.us-east.cloud-object-storage.appdomain.cloud)
[13:28:00] Bucket:      aspera-poc-wdc
[13:28:00] Prefix:      multi-sess-full/
[13:28:00] Dest:        /tmp/aspera-download
[13:28:00] Target rate: 10.00 Gbps
[13:28:00] Sessions:    3
[13:28:00] To download: 6/6 file(s), 6.0 GiB

[13:28:03] Multi-session mode: 3 concurrent sessions, 6 file(s)
[13:28:03] [S1] 2 file(s) (2.0 GiB): data-1g-d.bin, data-1g-g.bin
[13:28:03] [S2] 2 file(s) (2.0 GiB): data-1g-e.bin, data-1g-h.bin
[13:28:03] [S3] 2 file(s) (2.0 GiB): data-1g-f.bin, data-1g-i.bin
[13:29:18] [S2] [1/2] done — 151.33Mbps in 56.76s
[13:29:18] >>> Overall: 1/6 files (16.7%) | 1.0 GiB/6.0 GiB | Avg 115 Mbps
[13:29:18] [S2] [2/2] done — 151.33Mbps in 56.76s
[13:29:18] >>> Overall: 2/6 files (33.3%) | 2.0 GiB/6.0 GiB | Avg 230 Mbps
[13:29:18] [S2] OK: all 2 files — 235.8 Mbps in 72.9s
...
[13:29:27] >>> Overall: 6/6 files (100.0%) | 6.0 GiB/6.0 GiB | Avg 613 Mbps
[13:29:27] ============================================================
[13:29:27] Download complete in 84.0s
[13:29:27]   Success: 6/6 file(s) (6.0 GiB)
[13:29:27]   Avg throughput: 613.2 Mbps (73.1 MiB/s)
[13:29:27] ============================================================
```

## 支持的区域

`us-south` | `us-east` | `eu-de` | `eu-gb` | `jp-tok` | `au-syd`

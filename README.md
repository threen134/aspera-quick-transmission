# Aspera Transfer SDK Upload to IBM Cloud COS

使用 IBM Aspera Transfer SDK (FASP 协议) 高速上传文件/文件夹到 IBM Cloud Object Storage。

支持多 session 并发、断点续传、自动重试、卡死自动恢复。

## 环境准备

### 1. 安装 Aspera Transfer SDK

SDK 下载页（需 IBM ID 登录）：https://developer.ibm.com/apis/catalog/aspera--aspera-transfer-sdk/downloads

快捷下载（无需登录，含所有平台）：
```bash
curl -L -o /tmp/aspera-sdk.zip "https://ibm.biz/aspera_transfer_sdk"
```

解压到 `/opt/aspera-sdk/`（推荐）或 `~/aspera-sdk/`：
```bash
# --- Linux 服务器 ---
sudo mkdir -p /opt/aspera-sdk
cd /opt/aspera-sdk && sudo unzip -qo /tmp/aspera-sdk.zip

# --- macOS ---
mkdir -p ~/aspera-sdk
cd ~/aspera-sdk && unzip -qo /tmp/aspera-sdk.zip
```

解压后目录结构（新版 SDK）：
```
/opt/aspera-sdk/          # 或 ~/aspera-sdk/
├── linux-x86_64/         # Linux 平台二进制（ascp, asperatransferd 等）
├── osx-arm64/            # macOS Apple Silicon
├── osx-x86_64/           # macOS Intel
├── noarch/               # 配置、许可证、proto 文件
│   ├── aspera-license
│   ├── aspera.conf
│   └── connectors/grpc/transfer.proto
└── ...
```

**安装后必须创建 daemon 依赖的目录结构**（ascp 需要从固定路径读取许可证）：
```bash
SDK_ROOT=/opt/aspera-sdk   # macOS 改为 ~/aspera-sdk
PLATFORM=linux-x86_64     # macOS Apple Silicon 改为 osx-arm64，Intel 改为 osx-x86_64

# 创建 daemon 期望的目录结构
sudo mkdir -p ${SDK_ROOT}/aspera/bin ${SDK_ROOT}/etc
sudo ln -sf ${SDK_ROOT}/${PLATFORM}/ascp  ${SDK_ROOT}/aspera/bin/ascp
sudo ln -sf ${SDK_ROOT}/${PLATFORM}/ascp4 ${SDK_ROOT}/aspera/bin/ascp4
sudo ln -sf ${SDK_ROOT}/${PLATFORM}/async ${SDK_ROOT}/aspera/bin/async
sudo cp ${SDK_ROOT}/noarch/aspera-license ${SDK_ROOT}/etc/
sudo cp ${SDK_ROOT}/noarch/aspera.conf    ${SDK_ROOT}/etc/
# 链接共享库
for lib in ${SDK_ROOT}/${PLATFORM}/lib*.so*; do
    sudo ln -sf "$lib" ${SDK_ROOT}/aspera/bin/ 2>/dev/null
done
```

脚本会自动检测平台和 SDK 路径（搜索 `/opt/aspera-sdk/` 和 `~/aspera-sdk/`）。
也可以通过环境变量手动指定：`export ASPERA_SDK_BASE=/path/to/sdk`

### 2. 安装 Python 依赖

```bash
pip install grpcio grpcio-tools
```

### 3. 生成 gRPC stubs（在脚本目录下）

```bash
cd aspera-multi-session

# 自动检测 SDK proto 文件路径
PROTO=$(find ~/aspera-sdk /opt/aspera-sdk -name "transfer.proto" -path "*/grpc/*" 2>/dev/null | head -1)
PROTO_DIR=$(dirname "$PROTO")

python3 -m grpc_tools.protoc -I${PROTO_DIR} \
    --python_out=. --grpc_python_out=. ${PROTO}
```

### 4. 配置环境变量

```bash
# 加载配置（API Key、COS Instance ID、默认 bucket/region）
source .env
```

`.env` 文件包含：

| 变量 | 说明 |
|------|------|
| `IBMCLOUD_API_KEY` | IBM Cloud API Key |
| `IBMCLOUD_COS_INSTANCE` | COS 服务实例 GUID (`k8s-cos-wdc`, One-Rate Active) |
| `ASPERA_BUCKET` | 默认目标桶 (`aspera-test-wdc`) |
| `ASPERA_REGION` | COS 区域 (`us-east`) |
| `ASPERA_SDK_BASE` | SDK 路径（可选，默认自动检测） |

COS Endpoint：
- 公网: `s3.us-east.cloud-object-storage.appdomain.cloud`
- VPC 内网: `s3.direct.us-east.cloud-object-storage.appdomain.cloud`

## 快速上传（在源文件所在节点运行）

```bash
source .env

# 多 session 并发上传（推荐，充分利用带宽）
python3 aspera_sdk_upload.py -s /path/to/folder \
    -b $ASPERA_BUCKET -r $ASPERA_REGION --sessions 3

# 上传文件夹并添加前缀
python3 aspera_sdk_upload.py -s /path/to/folder \
    -b $ASPERA_BUCKET -r $ASPERA_REGION -p models/llama/ --sessions 3

# 上传单个文件
python3 aspera_sdk_upload.py -s /path/to/file \
    -b $ASPERA_BUCKET -r $ASPERA_REGION

# 上传整个文件夹（单 session）
python3 aspera_sdk_upload.py -s /path/to/folder \
    -b $ASPERA_BUCKET -r $ASPERA_REGION
```

## 认证

脚本从环境变量读取认证信息（`source .env` 即可），也支持命令行参数覆盖：

```bash
# 从文件读取 API Key（覆盖 .env）
--api-key-file /path/to/api-key.txt

# 命令行直接指定
--api-key <YOUR_API_KEY>
--cos-instance-id <INSTANCE_ID>
```

## 更多示例

```bash
source .env

# 仅预览，不实际上传
python3 aspera_sdk_upload.py -s /data/folder -b $ASPERA_BUCKET --dry-run

# 断点续传：中断后重新运行，自动跳过已完成文件
python3 aspera_sdk_upload.py -s /data/folder -b $ASPERA_BUCKET

# 清除进度记录，全部重新上传
python3 aspera_sdk_upload.py -s /data/folder -b $ASPERA_BUCKET --reset

# 不稳定环境：每个文件传完后重启 transferd
python3 aspera_sdk_upload.py -s /data/folder -b $ASPERA_BUCKET --restart-transferd-each-batch
```

## 参数说明

### 基础参数

| 参数 | 缩写 | 默认值 | 说明 |
|------|------|--------|------|
| `--source` | `-s` | (必填) | 源文件或目录 |
| `--bucket` | `-b` | (必填) | COS 存储桶 |
| `--prefix` | `-p` | `""` | 对象 key 前缀 |
| `--region` | `-r` | `us-east` | COS 区域 |
| `--api-key-file` | | | 从文件读取 API Key |
| `--api-key` | | `$IBMCLOUD_API_KEY` | IBM Cloud API Key |
| `--cos-instance-id` | | `$IBMCLOUD_COS_INSTANCE` | COS 服务实例 ID |
| `--target-rate` | | `10000000` | 目标速率 Kbps（10 Gbps） |
| `--min-rate` | | `100000` | 最低速率 Kbps（100 Mbps） |
| `--retries` | | `3` | 最大重试次数 |
| `--sessions` | | `1` | 并发 session 数 |
| `--dry-run` | | | 预览模式 |
| `--resume-log` | | `<源目录>/.aspera_upload_done.log` | 断点续传日志路径 |
| `--reset` | | | 清除续传日志，重新上传 |

### 高级参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--start-timeout` | `120` | StartTransfer gRPC 超时秒数 |
| `--no-progress-timeout` | `300` | 无进度超时秒数，超时自动重试 |
| `--sub-batch-max-files` | `1` | 每次 StartTransfer 最大文件数 |
| `--sub-batch-max-gib` | `10` | 每次 StartTransfer 最大 GiB |
| `--batch-cooldown` | `10` | 大文件传完后冷却秒数 |
| `--small-batch-cooldown` | `0.5` | 小文件 (≤1 MiB) 传完后冷却秒数 |
| `--zero-byte-cooldown` | `0.5` | 零字节文件传完后冷却秒数 |
| `--restart-transferd-every-small` | `100` | 每 N 个小文件后重启 transferd；0 禁用 |
| `--restart-transferd-each-batch` | | 每个文件传完后都重启 transferd（最稳定） |

## 支持的区域

`us-south` | `us-east` | `eu-de` | `eu-gb` | `jp-tok` | `au-syd`

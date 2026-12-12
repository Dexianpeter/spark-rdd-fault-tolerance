# Apache Spark RDD Fault Tolerance

使用 PySpark、Docker 與 Spark Standalone 建立多節點運算叢集，展示 Worker 失效後，Spark 如何透過 RDD Lineage 重新計算遺失的快取分區，並驗證運算結果的正確性。

## 系統架構

```mermaid
flowchart TD
    M[Master VM / Spark Master + Driver] --> W1[Worker 1 / Executor]
    M --> W2[Worker 2 / Executor]
```

| 項目 | 設定 |
|---|---|
| Spark | 3.5.9 / Standalone |
| Docker 基礎映像 | `spark:3.5.9-scala2.12-java17-python3-ubuntu` |
| 自建映像 | `spark-rdd:1.0` |
| 網路 | Docker Host Network |
| Master RPC / Web UI | 7077 / 8080 |
| Worker Web UI | 8081 |
| 每台 Worker | 1 core / 2 GiB memory |
| 每個 Executor | 1 core / 1 GiB memory |
| Application 核心上限 | 2 cores |

## 專案結構

```text
spark-rdd-project/
├── Dockerfile
├── .gitignore
├── README.md
├── src/
│   ├── test.py             # 多節點運算驗證
│   ├── demo.py             # Narrow 容錯展示
│   └── demo_wide.py        # Wide 容錯展示
└── scripts/
    ├── start_master.sh     # 啟動 Master
    ├── start_worker.sh     # 啟動 Worker
    ├── run_demo.sh         # 提交 Narrow
    └── run_wide.sh         # 提交 Wide
```

## 環境建置

在 GCP 上準備三台 Linux VM，安裝 Docker，並確保節點間可透過私人網路進行 Spark 通訊。不要將 Spark RPC 或 Web UI 直接暴露於公網。

以下是腳本使用的範例配置，請依實際環境調整：

| 節點 | 內部 IP |
|---|---|
| Master | `10.140.0.2` |
| Worker 1 | `10.140.0.3` |
| Worker 2 | `10.140.0.4` |

在三台 VM 上執行以下指令（以 Ubuntu 為例）：

```bash
sudo apt update
sudo apt install -y docker.io git curl python3
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
```

重新登入 SSH，使 Docker 群組權限生效。Docker 群組具有高權限，僅應授予受信任的使用者。

將專案上傳到每台 VM 的 `~/spark-rdd-project`，或從 GitHub 下載。若 Wide 檔案尚未推送，請另將 `scripts/run_wide.sh` 和 `src/demo_wide.py` 上傳到 Master 的對應目錄，並確認腳本有執行權限。

```bash
git clone https://github.com/Dexianpeter/spark-rdd-fault-tolerance.git ~/spark-rdd-project
cd ~/spark-rdd-project
chmod +x scripts/*.sh
```

腳本使用 `$HOME/spark-rdd-project` 作為專案路徑。若 Master IP 不同，請修改四份 Shell Script 中的 `MASTER_IP`，並在啟動 Worker 時傳入正確的 Worker IP。

### 啟動 Spark Master

在 Master VM 執行：

```bash
./scripts/start_master.sh
```

### 啟動 Spark Workers

在 Worker 1 VM 執行：

```bash
./scripts/start_worker.sh 1 10.140.0.3
```

在 Worker 2 VM 執行：

```bash
./scripts/start_worker.sh 2 10.140.0.4
```

啟動腳本會在本機沒有 `spark-rdd:1.0` 時依 Dockerfile 建置映像，並建立或啟動對應 Container。

Master 和兩台 Worker 都使用 `spark.worker.timeout=10`。Worker 每 2.5 秒傳送一次心跳。Master 每 10 秒檢查一次，若距離上次心跳已超過 10 秒，就會判定該 Worker 失聯。

### 確認叢集狀態

在 Master VM 執行：

```bash
curl -fsS http://10.140.0.2:8080/json/ | python3 -m json.tool
```

確認 `aliveworkers` 為 2，且兩台 Worker 各提供 1 core。每台 Worker VM 應只執行一個對應的 Spark Worker Container。

## 多節點運算測試

在 Master VM 執行：

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
    --master spark://10.140.0.2:7077 \
    --deploy-mode client \
    --conf spark.driver.host=10.140.0.2 \
    --conf spark.driver.bindAddress=0.0.0.0 \
    --executor-memory 1g \
    --executor-cores 1 \
    --total-executor-cores 2 \
    /app/test.py
```

`test.py` 將 0 至 99 分成 8 個分區，計算各分區總和，並檢查總和是否為 4950、是否有兩個不同 hostname 參與計算。每個分區加入 3 秒延遲，程式成功時輸出 `Multi-VM Cluster Test Passed!`，並等待 60 秒後停止 SparkContext。若只觀察到一個 hostname，請確認兩個 Executor 均已就緒，再重新測試。

## RDD 容錯程式

### Narrow（`demo.py`）

```python
base = sc.parallelize(range(N), PARTITIONS)
rdd = base.mapPartitionsWithIndex(compute_partition)
rdd.persist(StorageLevel.MEMORY_ONLY)
```

`N = 80000`、`PARTITIONS = 8`。每個分區計算元素總和 `s1` 與平方和 `s2`，回傳 `(index, host, generation, s1, s2)`。Generation ID 為每次執行 `compute_partition()` 時產生的 UUID 前八碼。

首次 `collect()` 觸發實際計算並建立快取（Cache Warmup）；程式保留此次結果作為後續比較基準。`MEMORY_ONLY` 不額外建立快取副本。

```mermaid
flowchart TD
    A[Base RDD] --> B[mapPartitionsWithIndex]
    B --> C[Cached RDD / MEMORY_ONLY]
    C --> D[map evaluate]
    D --> E[collect]
```

### Wide（`demo_wide.py`）

Wide 在快取前以 `x % 8` 分組，透過 `partitionBy` 觸發 shuffle。每個輸出分區從 8 個來源分區各取得 1,250 筆。例如 P0 包含 0、8、16、…、79,992。可在 Lineage 中查看 `ShuffledRDD`。

快取遺失時，Spark 可以沿用仍存在的 shuffle 輸出。若部分輸出也隨 Worker 遺失，可能需要重跑相關的上游 map tasks。可在 Spark Application UI（預設 4040）的 Stages 頁面查看 Round 2 的任務與 Shuffle Read、Shuffle Write。

### 三輪運算與正確性驗證

每輪使用同一份 RDD，透過 `evaluate()` 計算 `s2 + k * s1`，其中 `k` 為 1、2、3。每次呼叫 `evaluate()` 會等待 3 秒，以便觀察運算流程。

各輪預期總和為：

$$S_k = \sum_{x=0}^{79999}(x^2+kx)$$

Wide 每輪驗證分區是否齊全、各區筆數及計算結果。Narrow 的 Driver 使用 Python 獨立計算期望值，透過 `assert total == expected` 驗證正確性。每輪時間使用 `time.monotonic()` 記錄 `map`、`collect` 與排序所在區間，不含人工等待 Enter 或後續正確性驗證。

### 分區重建判斷

以下為 Narrow 的判讀方式。

| 輸出 | 意義 |
|---|---|
| `REUSED` | Generation ID 與 Warmup 相同 |
| `RECOMPUTED` | Generation ID 與 Warmup 不同 |
| `Correctness: PASS` | 該輪數值驗證通過 |

Generation ID 是程式自訂的觀測標記，並非 Spark 內建 ID 或資料雜湊。`RECOMPUTED` 始終以 Warmup 為基準，不代表該分區在當輪再次重算。Host 欄位表示該筆快取資料生成時的 hostname，而不是當輪 Task 的實際執行位置。

Wide 的 `REUSED` 和 `RECOMPUTED` 則與上一輪比較，第一輪比較 Warmup。`Changed since previous round` 列出 ID 改變的分區與數量。若 Round 2 重建的分區在 Round 3 沿用，Wide 會顯示 `REUSED`，Narrow 仍顯示 `RECOMPUTED`。

## 執行容錯實驗

在 Master VM 的專案根目錄開啟互動式終端機，選一組執行。切換實驗前，請先恢復叢集並確認兩台 Worker 都是 ALIVE。

**Narrow**

```bash
./scripts/run_demo.sh
```

**Wide**

```bash
./scripts/run_wide.sh
```

兩組操作步驟如下。

1. 確認 `RDD LINEAGE` 與 `CACHE WARMUP` 輸出，記錄分區的 Host 及 Generation ID。
2. 觀察 Round 1，預期正常快取情況下各分區為 `REUSED`，且數值驗證通過。
3. Round 1 結束出現 `[Demo]: Stop Worker 1, then press Enter...` 時，停止 Worker 1 VM（或停止該 VM 上的 `spark-worker-1` Container）。保持 Master 與 Worker 2 運行。
4. 等待 Master VM 的 Demo 終端機顯示 `Lost executor`，再按 Enter 開始 Round 2。
5. 觀察缺失分區是否出現新的 Generation ID、存活分區是否保留原 ID，並確認 `Correctness: PASS`。
6. Round 2 結束按 Enter 進入 Round 3；不需再次停止 Worker。Round 3 結束時，Narrow 需再按一次 Enter，Wide 自動結束。兩組程式輸出 `EXPERIMENT FINISHED` 並停止 SparkContext。

Narrow 每輪結束均印出相同的停止 Worker 提示，實際上只需在第一輪後執行一次故障注入。程式以 `/dev/tty` 讀取輸入，需使用互動式終端機及 `docker exec -it`。

### 預期觀察結果

- 無故障時，快取可被後續運算重用。
- Worker 1 失效後，其遺失的快取分區可由 Spark 根據 Lineage 重新計算。
- 仍可取得的快取分區可以繼續重用。
- 三輪數值結果均應通過正確性驗證。

Spark 不保證分區平均分配至兩台 Worker，因此每次實驗的 Host、Generation ID、重建分區數量與耗時都可能不同。若 Warmup 僅使用一台 Worker，建議重新執行，以便觀察遺失分區與存活分區的差異。故障偵測、排程及可用核心減少也會影響執行時間。

本實驗展示輪次之間的 Worker 故障與 RDD Cache Recovery，不涵蓋 Master/Driver 高可用性或執行中 Task Retry，也不是 CPU 效能基準測試。

### 選擇性保存紀錄

如需保存自己此次執行的輸出，可使用互動式終端機的 `script` 工具：

```bash
mkdir -p results
script -q -c './scripts/run_demo.sh' results/demo.log
# 恢復兩台 Worker 後再執行
script -q -c './scripts/run_wide.sh' results/wide.log
```

Log 為每次執行產生的紀錄，非程式執行必要檔案。

## 恢復叢集

重新啟動 Worker 1 VM，再執行原本的 Worker 啟動指令。確認 Master UI 有兩台 ALIVE Workers 後，即可重新提交 Demo。若只停止 Container，可直接執行對應啟動腳本。實驗完成後可停止不再使用的 VM。

## 參考資料

- [Apache Spark — RDD Programming Guide](https://spark.apache.org/docs/3.5.9/rdd-programming-guide.html)
- [Apache Spark — Standalone Mode](https://spark.apache.org/docs/3.5.9/spark-standalone.html)
- [Apache Spark — Configuration](https://spark.apache.org/docs/3.5.9/configuration.html)

# Apache Spark RDD Fault Tolerance

Apache Spark RDD 容錯機制：基於 Lineage 的分區重算與故障復原

## 1. 專題簡介

本專題於 Google Cloud Compute Engine 建立三台獨立的虛擬機，使用 Docker 統一執行環境，並以 Spark Standalone 模式建立分散式運算叢集。透過停止其中一台 Worker VM，觀察 Spark 如何偵測 Executor 遺失、重新排程任務，以及利用 RDD Lineage 重建遺失的快取分區。

實驗目標：

- 驗證跨 VM 的 RDD 分散式運算。
- 驗證 Worker 故障後的 Partition Recomputation。
- 比較故障前後的運算耗時及結果正確性。

## 2. 系統架構

```text
                Google Cloud VPC
                        |
           spark-master (10.140.0.2)
             Docker: spark-master
                Master + Driver
                    :7077
                  /       \
                 /         \
  spark-worker-1             spark-worker-2
    10.140.0.3                 10.140.0.4
  Docker + Executor          Docker + Executor
    1 core / 1 GiB             1 core / 1 GiB
```

| 元件              | 設定                                        |
| --------------- | ----------------------------------------- |
| Cloud platform  | Google Cloud Compute Engine               |
| Region / Zone   | asia-east1 / asia-east1-b                 |
| VM              | e2-medium，2 vCPU（共用核心）、4 GB RAM           |
| OS              | Ubuntu 24.04 LTS Minimal（部署時選用）           |
| Spark           | 3.5.9，Standalone mode                     |
| Java / Python   | Java 17 / Python 3                        |
| Container image | `spark-rdd:1.0`                           |
| Network         | Docker Host Network、同一 VPC                |
| Worker 資源       | 每台宣告 1 core、2 GiB RAM                     |
| Application 資源  | 每個 Executor 1 core、1 GiB RAM，合計最多 2 cores |

Master 管理叢集資源；Driver 建立 RDD Lineage 與排程 Tasks；Worker 啟動 Executor，Executor 負責執行 Tasks 與保存 RDD Cache。Master 和 Driver 位於同一台 VM，但扮演不同角色。

## 3. 專案結構

```text
spark-rdd-project/
├── Dockerfile
├── .gitignore
├── src/
│   ├── test.py
│   └── demo.py
├── scripts/
│   ├── start_master.sh
│   ├── start_worker.sh
│   └── run_demo.sh
├── results/
│   └── failure.log
├── deployment/             # 保留目錄
├── docs/                   # 簡報與文件
└── README.md
```

`test.py` 用於驗證兩台 Worker 的運算；`demo.py` 是手動控制的 Live Demo；`failure.log` 是先前含人工延遲的正式故障實驗紀錄，並非目前 Demo 版本的效能紀錄。

## 4. 環境部署

### 4.1 建立 VM

在同一 VPC 建立一台 Master 及兩台 Worker。腳本固定使用上述內部 IP，若實際 IP 不同，須修改三份腳本中的 `MASTER_IP`，並於啟動 Worker 時傳入實際 IP。

僅允許受信任的叢集節點進行 Spark 網路通訊。不要將 Spark RPC 或 Web UI 直接開放至公網。除了 Master RPC 7077，Executor、Driver 與 Block Manager 亦需要內部通訊；只測試 ICMP 不代表 TCP 服務已可連線。

### 4.2 安裝 Docker（三台 VM）

```bash
sudo apt update
sudo apt install -y docker.io curl python3 iputils-ping
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
```

重新登入 SSH，使群組權限生效，然後執行 `docker --version` 及 `docker ps`。Docker 群組具有高權限，僅授予受信任的使用者。

### 4.3 上傳專案

將解壓縮後的專案放在每台 VM 的 `~/spark-rdd-project`。ZIP 原始目錄名稱為 `spark-rdd-demo`，請在部署時重新命名，或將其內容複製到指定路徑。若目錄已存在，請先備份、比較，不要直接覆寫。

Master 需要 Dockerfile、src 和 scripts；Worker 只需要 Dockerfile 和 `scripts/start_worker.sh`。透過 Google Cloud 瀏覽器 SSH 的上傳檔案功能即可傳輸檔案。

```bash
cd ~/spark-rdd-project
chmod +x scripts/*.sh
```

### 4.4 啟動 Master

於 Master VM：

```bash
cd ~/spark-rdd-project
./scripts/start_master.sh
```

### 4.5 啟動 Workers

於 Worker 1 VM：

```bash
cd ~/spark-rdd-project
./scripts/start_worker.sh 1 10.140.0.3
```

於 Worker 2 VM：

```bash
cd ~/spark-rdd-project
./scripts/start_worker.sh 2 10.140.0.4
```

腳本會在 Image 不存在時建置 Image，在 Container 不存在時建立 Container，否則啟動既有 Container。既有 Container 的掛載與網路設定不會因此更新。

### 4.6 驗證叢集

於 Master VM：

```bash
docker ps
curl -fsS http://10.140.0.2:8080/json/ | python3 -m json.tool
```

預期：`status` 為 `ALIVE`，`aliveworkers` 為 2，`cores` 為 2，`memory` 為 4096 MiB。兩台 Worker 各只應有一個運行中的 Spark Worker Container。

確認 Bind Mount：

```bash
docker inspect spark-master --format '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{println}}{{end}}'
docker exec spark-master ls -l /app
```

`~/spark-rdd-project/src` 應對應至 `/app`。修改 VM 上的原始碼後，Container 即可讀取新內容，不必重新 Build Image。

## 5. 分散式運算測試

於 Master VM 執行：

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

程式將 0 至 99 分為八個 Partition，收集各分區總和與主機名稱，驗證總和為 4950，且兩個不同 hostname 都有參與運算。成功時顯示 `Multi-VM Cluster Test Passed!`。程式最後保留 60 秒供觀察 UI。

## 6. 容錯程式設計

### 6.1 RDD 與 Lineage

```python
base = sc.parallelize(range(80000), 8)
rdd = base.mapPartitionsWithIndex(compute_partition)
rdd.persist(StorageLevel.MEMORY_ONLY)
```

原始 RDD 包含 80,000 個整數，分為八個 Partition，每區 10,000 筆。`compute_partition()` 將每區轉換成一筆 `(index, host, generation, s1, s2)`，其中 `s1` 為總和、`s2` 為平方和。

```text
ParallelCollectionRDD (base)
           |
   mapPartitionsWithIndex
           |
      PythonRDD (rdd)
      MEMORY_ONLY cache
           |
       map(evaluate)
           |
         collect
```

相依關係屬於 Narrow Dependency，因此每個輸出分區只依賴相對應的上游分區。Spark 可針對缺失分區執行必要的 Transformation，而不必重新建立所有健康分區。

### 6.2 Cache Warmup

```python
initial = sorted(rdd.collect())
```

`persist()` 只設定儲存策略；`collect()` 是觸發實際計算的 Action。首次運算後，八筆 Tuple 可快取於 Executor 記憶體中。Driver 同時保留 `initial` 作為驗證基準，但不使用該 List 恢復資料。`MEMORY_ONLY` 的 replication factor 為 1，沒有額外副本。

### 6.3 Generation ID

每次呼叫 `compute_partition()` 都會生成新的 `uuid.uuid4().hex[:8]`。與 Warmup ID 比較，可辨識資料是否曾重新產生。此 ID 是實驗觀測標記，並非 Spark 內建的 Partition ID；數值計算仍是確定性的。

### 6.4 每輪運算與正確性驗證

第 k 輪使用相同的 Cached RDD，對每個分區計算 `s2 + k * s1`，再由 Driver 加總，得到：

$$S_k = \sum_{x=0}^{79999}(x^2+kx)$$

程式利用本機 Python 直接計算期望值，透過 `assert total == expected` 確認結果正確。各輪重複使用同一份中間 RDD，而非將上一輪輸出作為下一輪輸入。

## 7. Live Demo 操作流程（目前 src/demo.py）

1. 啟動三台 VM 及各 Container，確認 Master 有兩個 ALIVE Workers。
2. 在 Master 的互動式 SSH Terminal 執行：

   ```bash
   cd ~/spark-rdd-project
   ./scripts/run_demo.sh
   ```

3. 觀察 `RDD LINEAGE`、`CACHE WARMUP` 與 Round 1 結果。確認兩台 Worker 都有產生快取，且所有分區皆顯示 `REUSED`。
4. 出現 `[Demo]: Stop Worker 1, then press Enter...` 時，使用 Google Cloud Console 停止 **spark-worker-1 VM**，不要停止 Master 或 Worker 2。
5. 等待 Driver 出現 `Lost executor` 或確認 Master 已將 Worker 1 標記失效，再於原本 Terminal 按 Enter。
6. Round 2 應在存活的 Executor 上讀取仍有效的 Cache，並重算所需的缺失分區。觀察 Generation ID 變化與 `Correctness: PASS`。
7. Round 2、Round 3 結束後皆需再按 Enter；不必重複關閉 Worker。第三輪可觀察重建後的資料是否維持相同 ID。最後顯示 `EXPERIMENT FINISHED`。

目前版本使用 `/dev/tty` 讀取鍵盤輸入，因此需保留 `docker exec -it` 及可用的控制終端機。不要以非互動式背景方式直接執行此 Demo。若要記錄終端畫面，可在互動式終端使用 `script` 工具（若已安裝）：

```bash
mkdir -p results
script -q -c './scripts/run_demo.sh' results/live_demo.log
```

此展示於兩輪之間注入故障，著重於 RDD Cache 遺失與 Lineage Recomputation，不宣稱能觀察到執行中 Task Retry。停止 VM 後仍可能需要等待 Worker Heartbeat Timeout。

## 8. 正式實驗結果

### 8.1 實驗條件

正式實驗先於 2026-12-07 執行無故障對照組，於 2026-12-10 執行故障組；兩組使用先前含 `compute_partition()` 的 3 秒延遲及 `evaluate()` 的 8 秒延遲之版本，共三輪運算。故障組在 Round 2 執行期間停止 Worker 1。

目前 ZIP 只包含精簡版 `demo.py` 與故障組原始 `results/failure.log`；無故障數據來自先前保存於對話中的執行輸出，並未附有獨立 `baseline.log`。含延遲的正式實驗原始碼亦未隨 ZIP 附上。若要重現相同條件，應另行保存該版本，而非修改目前已測試的 Demo。

### 8.2 執行時間

| Round | Baseline (s) | Worker Failure (s) | Fault / Baseline |
|---|---:|---:|---:|
| 1 | 32.97 | 32.97 | 1.00x |
| 2 | 32.73 | 99.11 | 3.03x |
| 3 | 32.90 | 74.89 | 2.28x |
| 合計 | 98.60 | 206.97 | 2.10x |

時間為各輪 `collect()` 與排序的量測區間，不包含 Warmup、結束等待及期望值計算。

### 8.3 分區重算證據

故障組 Log 顯示 Worker 1 的 Executor 因 60 秒未收到 Heartbeat 而被判定失效，且 `rdd_1_1`、`rdd_1_3`、`rdd_1_5`、`rdd_1_7` 無可用副本。

| Partition | Warmup Host | Warmup ID | Round 2 ID | Round 3 ID |
|---|---|---|---|---|
| P0 | Worker 2 | b411f2f3 | b411f2f3 | b411f2f3 |
| P1 | Worker 1 | 8bc11b5c | 8bc11b5c | ea9b280f |
| P2 | Worker 2 | d8e24028 | d8e24028 | d8e24028 |
| P3 | Worker 1 | ea9c4e48 | ea9c4e48 | be5075bc |
| P4 | Worker 2 | cc461fcc | cc461fcc | cc461fcc |
| P5 | Worker 1 | b6b6e52d | b6b6e52d | 77fb50b5 |
| P6 | Worker 2 | 81d1a2b9 | 81d1a2b9 | 81d1a2b9 |
| P7 | Worker 1 | 121b7fa2 | f0aee4da | f0aee4da |

P7 在 Round 2 出現新 ID，P1、P3、P5 於 Round 3 出現新 ID；到 Round 3 結束時，原本由 Worker 1 產生的四個分區皆已由 Worker 2 重建，而 Worker 2 原先的四個分區 ID 保持不變。

`RECOMPUTED` 標記以 Warmup 為比較基準，因此 Round 3 的 P7 雖顯示 `RECOMPUTED`，並不表示該輪再次重算。Host 欄位也是產生快取資料時的 hostname，而非每輪 Task 的實際執行位置。

### 8.4 正確性

| Round | 預期及實測結果 | 驗證 |
|---|---:|---|
| 1 | 170666666640000 | PASS |
| 2 | 170669866600000 | PASS |
| 3 | 170673066560000 | PASS |

兩組各輪皆通過正確性檢查。故障發生後不必由使用者重新提交 Application，即可完成運算。

## 9. 實驗限制與結論

-Generation ID 用於辨識重建，不是資料完整性雜湊；數值正確性由獨立計算及 assertion 驗證。

本專題成功於跨 VM Spark 叢集中觀察 Worker 故障後的 RDD 分區重算。Spark 藉由保留 Lineage，在存活節點上恢復缺失的中間資料，同時重用仍可取得的快取，並維持運算結果正確。這展示了 RDD 以相依關係重建資料的容錯設計。

## 10. References

- Apache Spark 3.5.9, RDD Programming Guide: https://spark.apache.org/docs/3.5.9/rdd-programming-guide.html
- Apache Spark 3.5.9, Spark Standalone Mode: https://spark.apache.org/docs/3.5.9/spark-standalone.html
- Apache Spark 3.5.9, Configuration: https://spark.apache.org/docs/3.5.9/configuration.html
- Zaharia et al., *Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing*, NSDI 2012.
- Docker, Host network driver: https://docs.docker.com/engine/network/drivers/host/

# Linux 云端手动测试流程（首批生产化重构验收）

- 日期: 2026-11-30（修订：改用 Visual Studio 2026 远程同步，不再打包源码）
- 测试对象: 首批改动（阶段 A 全部 + B.1/B.2/B.5/B.6 + 跳表对齐修复）的**当前工作区源码**。
  注意：这批改动尚未 git 提交，仓库 HEAD（411ce1c）是 P1 基线，**不含首批改动**。
  源码经 VS2026「连接到远程计算机」自动同步（本机工作区 → 远程
  `/root/.vs/lsm-tree/`），同步的是工作区当前内容、含全部未提交改动，口径正确。
  **每次本地改码后先让 VS 重新同步/构建，再跑测试**，避免测到旧二进制。
- 进度: 远程 Release 全量编译已通过（61/61，2026-11-30）；GCC 对 padding_ 的
  -Wmissing-field-initializers 告警已在本地修复（显式补 0，语义不变，本地 ctest 11/11
  复验通过），同步后重编应无此告警。
- 对应计划: `docs/生产化重构计划-下一阶段.md` A.3（Linux 性能基线）/ A.4（sanitizer 例行）。
- 结果回填: 测完按 §7 把结果文件取回本机项目目录，我来汇总进验收报告并判定门槛。

---

## 0. 测试范围总览

| # | 项目 | 手段 | 预计耗时 | 优先级 |
|---|------|------|---------|--------|
| 1 | 功能回归 11 项（含 5 个首批新专项 + 崩溃矩阵） | Release 构建 + ctest | 分钟级 | 必做 |
| 2 | ASan + UBSan 全回归 | `scripts/linux_sanitizers.sh` 第一段 | 十几分钟 | 必做 |
| 3 | TSan 并发专项 | 同脚本第二段 | 分钟级 | 必做 |
| 4 | 性能基线三基准 × 5 轮（A/B 口径） | `scripts/linux_baseline.sh` | 半小时级 | 必做 |
| 5 | lsm_soak 长稳 60s × 3 + 1h 档 | 手动命令 | 1h+ | 必做（1h 档可后台挂） |
| 6 | install + find_package 集成示例 | 手动命令 | 分钟级 | 建议 |
| 7 | lsm_tune quick 冒烟 | 手动命令 | 分钟级 | 建议 |

---

## 1. 环境准备

### 1.1 服务器要求

- 架构: **x86_64**（ARM 服务器也能编译运行，但 CRC/哈希走软件回退，性能数据只能作软件路径参考，需注明）。
- 内存 ≥ 4GB（TSan 影子内存开销大，8GB 更稳）；磁盘空余 ≥ 10GB（三套构建目录 + 基准库目录）。
- 发行版不限（Ubuntu 20.04+/Debian 11+/CentOS Stream 8+/AlmaLinux 8+ 均可）。
- **性能测量纪律**：跑基准和 soak 时服务器不要同时跑其他重负载；基准之间不穿插别的任务。
  云端虚拟机性能有漂移，**跨时段/跨机器的绝对值不可直比**，A/B 必须同窗口紧邻交错。

### 1.2 依赖安装

工具链要求：**GCC ≥ 11（推荐 12/13，C++20 必须，用到 atomic::wait）**、CMake ≥ 3.20、make 或 ninja。

Ubuntu / Debian:
```bash
sudo apt update
sudo apt install -y build-essential cmake git
# GCC 版本不足 11 时（如 Ubuntu 20.04 默认 9）:
sudo apt install -y gcc-12 g++-12
export CC=gcc-12 CXX=g++-12
# 可选：io_uring 后端（强烈建议装，见 §4.1）
sudo apt install -y liburing-dev
```

CentOS / RHEL / AlmaLinux:
```bash
sudo dnf install -y cmake make git
# 系统自带 GCC 8 不支持 C++20。CMakeLists 已内置探测：
# 装了 gcc-toolset-13 会自动选用 /opt/rh/gcc-toolset-13/root/usr/bin 下的编译器。
sudo dnf install -y gcc-toolset-13
# io_uring（可选，EPEL 源）:
sudo dnf install -y liburing-devel
```

验证:
```bash
${CXX:-g++} --version   # ≥ 11
cmake --version         # ≥ 3.20
```

### 1.3 源码同步（VS2026 远程连接，已就绪）

源码由 Visual Studio 2026 的 Linux 远程连接自动 rsync 同步，**无需手动打包/上传**：

- 远程项目根: `/root/.vs/lsm-tree/`（下文所有命令以此为工作目录）
- VS 已配置的远程构建目录: `/root/.vs/lsm-tree/out/build/release`（Release，已编译通过）
- 同步范围含工作区未提交改动；本地每次修改后由 VS 重新同步再构建。

SSH 登录服务器后：
```bash
cd /root/.vs/lsm-tree
ls   # 应能看到 CMakeLists.txt、src/、include/、tests/、benchmarks/、scripts/、examples/
```

**换行符说明**：仓库 .gitattributes 对 *.sh 强制 LF；若同步后脚本执行报
`bad interpreter` 或 `$'\r'` 类错误，先 `sed -i 's/\r$//' scripts/*.sh` 再执行。

**目录约定**：VS 的 `out/build/release` 用于功能回归（§2）；性能基线与 sanitizer
脚本自建 `build-linux/`、`build-asan/`、`build-tsan/`（同在项目根下），互不干扰。
若不想重复编译，§2 可直接复用 VS 构建目录（见该节备注）。

---

## 2. 第一步：Release 构建 + 功能回归（必做）

方式一（复用 VS 已编译的远程构建目录，最快）：
```bash
cd /root/.vs/lsm-tree
ctest --test-dir out/build/release --output-on-failure
```

方式二（独立干净构建，与脚本口径一致）：
```bash
cd /root/.vs/lsm-tree
cmake -S . -B build-linux -DCMAKE_BUILD_TYPE=Release
cmake --build build-linux --parallel "$(nproc)"
ctest --test-dir build-linux --output-on-failure
```

（后续 §4/§5/§6 的命令默认方式二的 `build-linux/`；若选方式一，把命令中的
`./build-linux/` 替换为 `./out/build/release/` 即可。）

**通过标准：11/11 全绿**。用例清单（与 Windows 侧完全同名同口径）:

| ctest 名 | 覆盖内容 |
|----------|---------|
| unit | 核心功能 + 故障注入 + 恢复不变量 |
| crc32c | 已知向量 / 软硬一致 / 增量 / 并发 |
| hash_avx2 | 标量/SIMD 一致、Bloom 无假阴性 |
| concurrent_write | 组提交 / 轮转交错 / 并发删除 |
| p1_write_path | **SST/WAL 磁盘格式逐字节守护**（格式零变化的硬证据） |
| advanced | 高级功能 |
| wal_recovery | B.1 三恢复模式专项 |
| write_options | B.2 按批 sync 专项 |
| manifest_recovery | B.5 MANIFEST 尾部半写修复专项 |
| read_only | B.6 只读打开专项 |
| crash | A.5 崩溃注入矩阵（fork+execv 拉起 worker，注入点 _exit(3)） |

注意事项:
- 构建日志里确认两行探测结果并记录: `liburing found ...` 或 `liburing not found ...`；
  `RocksDB not found ...`（无 RocksDB 属正常，对比目标可选）。
- **crash 用例若失败**：先单独重跑 `ctest --test-dir build-linux -R crash --output-on-failure`
  （方式一构建则用 `--test-dir out/build/release`），
  保留完整输出。该用例在 Windows 已验证，POSIX 分支（fork+execv）是首次在真 Linux 上跑，
  失败时把输出原样带回，不要自行改代码。
- 任何用例失败都**停止后续步骤**，把失败输出带回——正确性优先于性能（计划分级原则）。

---

## 3. 第二步：Sanitizer 例行（必做，A.4）

```bash
bash scripts/linux_sanitizers.sh
```

脚本做两件事（独立构建目录，ASan 与 TSan 不能同开）:
1. `build-asan`（RelWithDebInfo + `-fsanitize=address,undefined`）跑**全部 11 项回归**，
   开启泄漏检测（detect_leaks=1）；
2. `build-tsan`（`-fsanitize=thread`）跑 concurrent_write 专项 + 直跑小规模
   lsm_bench_write_contention（TSAN_OPTIONS=halt_on_error=0，收集全部报告不首错即停）。

产物: `baseline/p2-linux/sanitizers/{asan_ubsan.txt, tsan.txt, tsan_write_contention.txt, 汇总.md}`。

**通过标准**：三份输出中无 `ERROR: AddressSanitizer` / `runtime error:`（UBSan）/
`WARNING: ThreadSanitizer` 数据竞争报告。快速自检:
```bash
grep -E "ERROR: |runtime error: |WARNING: ThreadSanitizer" baseline/p2-linux/sanitizers/*.txt
# 无输出 = 干净
```

排障提示:
- **配置阶段即失败：`cannot find libasan_preinit.o` / `cannot find -lasan`**（本机已遇到）:
  gcc-toolset-13 的编译器包默认不含 sanitizer 运行库，需补装三个 devel 包（一次装齐，
  避免 TSan 阶段二次失败）:
  `dnf install -y gcc-toolset-13-libasan-devel gcc-toolset-13-libubsan-devel gcc-toolset-13-libtsan-devel`
  装完删除失败配置的 `build-asan/` 目录再重跑脚本（失败缓存不可复用）。
  若包名不匹配，用 `dnf list available 'gcc-toolset-13-lib*san*'` 查实际名称。
  运行期若报 `libasan.so.8: cannot open shared object file`，先执行
  `export LD_LIBRARY_PATH=/opt/rh/gcc-toolset-13/root/usr/lib64:$LD_LIBRARY_PATH`。
  此问题只影响 sanitizer 构建；Release 构建不用 sanitizer，不受影响。
- **TSan 报 `unexpected memory mapping` 或启动即崩**：多为内核 ASLR 与 TSan 影子区冲突。
  先试 `sudo sysctl vm.mmap_rnd_bits=28`（临时生效，测完可改回）；或在脚本 cmake 命令里
  追加 `-DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread -no-pie"` 重新配置 build-tsan。
- **ASan 在 crash 用例上报泄漏**：worker 子进程被 _exit(3) 故意杀死，泄漏检测对 worker
  不适用属预期噪声；关注驱动进程 lsm_crash_test 本身是否干净。若有疑问原样带回。
- 编译内存不足（小内存云主机）：把 `--parallel "$(nproc)"` 改 `--parallel 2`。
- 发现任何真实数据竞争/越界/UB：**记录完整报告带回，正确性类问题优先级最高**，
  不要继续性能测量（带缺陷的性能数据无意义）。

---

## 4. 第三步：性能基线（必做，A.3）

### 4.1 io_uring 说明（本机已确认：运行时被禁，走回退口径）

异步 I/O 有三种情形，**功能等价、性能口径需分别记录**：

1. **io_uring 主路径**：编译期装了 liburing（HAS_LIBURING=1）且运行期内核允许
   `io_uring_setup` → 日志 `[io_uring] initialized successfully`。
2. **运行时回退（本机情形）**：编译期有 liburing，但运行期 `io_uring_setup` 被
   内核/seccomp 拦截 → 日志 `[io_uring] queue_init failed: Operation not permitted,
   using thread-pool fallback`。引擎惰性建环失败后永久标记不可用，回退线程池并行 pread。
   **这不是故障**，是云主机常见安全策略；每个线程实例只告警一次，属正常噪声。
3. **编译期回退**：没装 liburing（HAS_LIBURING 未定义）→ 直接走线程池并行 pread。

情形 2 与 3 落到**同一条 ThreadPoolFallback 路径**，功能与性能口径一致。
**本机（iZc515xxgw7daaZ）已确认是情形 2**：第一步回归日志反复出现 EPERM 回退告警，
全部测试照常通过。因此 §4 性能基线即"线程池 pread 回退口径"，是合法基线，
如实标注即可，**无需卸载 liburing 或换机器**。

- 脚本探测写入 `baseline/p2-linux/io_uring探测.txt`；请在基线报告里注明
  "运行时 io_uring 被禁（EPERM），线程池 pread 回退口径"。
- 若日后换到允许 io_uring 的机器想测主路径对照，另建目录重配置即可，两份数据分开归档；
  本机不必做。

### 4.2 跑基线脚本

```bash
cd /root/.vs/lsm-tree
# 确保库目录落原生盘（ext4/xfs），不要指向 NFS/网络盘/容器 overlay 的可疑挂载
mkdir -p /root/benchroot
export TMPDIR=/root/benchroot    # 影响默认临时目录的基准
bash scripts/linux_baseline.sh 5
```

（脚本会在项目根自建 `build-linux/` Release 构建；§2 已用方式二则直接增量复用。）

脚本依次跑 lsm_bench / lsm_bench_mt / lsm_bench_write_contention 各 5 轮，
原始输出存 `baseline/p2-linux/<基准名>_r<轮>.txt`。

**口径注意（重要）**：
- `lsm_bench_mt` 与 `lsm_bench_write_contention` 接 `LSM_P1` 环境变量注入。
  **验收口径 = P1 全开**，脚本本身不设环境变量，所以跑之前先:
  ```bash
  export LSM_P1=1
  ```
  每轮输出头部有 `P1 tuning: P1-ALL-ON ...` 字样，核对确认生效。
- `LSM_WIN_LOCKFREE_READ` 是 Windows 专属开关，Linux 的 env_posix 读路径本来就是
  pread 无锁并发语义，**不需要也不要设**这个变量。
- `lsm_bench`（单线程）不接 P1 注入，保持历史口径，直接跑即可。
- db-root 建议显式传原生盘目录。脚本内基准用默认参数（mt: 8 线程/50 万键/每线程 20 万 ops，
  与 Windows 验收同负载）；如需手动单跑:
  ```bash
  LSM_P1=1 ./build-linux/lsm_bench_mt 8 500000 200000 0 /root/benchroot
  ```

### 4.3 A/B 对照（可选但推荐）

Linux 侧没有历史基线，首批门槛数值以本次实测建立（计划明确：Linux 数值独立，不沿用
Windows 门槛）。若要验证 P1 开关收益，同窗口紧邻交错:
```bash
cd /root/.vs/lsm-tree
for i in 1 2 3 4 5; do
  LSM_P1=1 ./build-linux/lsm_bench_mt 8 500000 200000 0 /root/benchroot \
      > baseline/p2-linux/mt_p1_r$i.txt 2>&1
  ./build-linux/lsm_bench_mt 8 500000 200000 0 /root/benchroot \
      > baseline/p2-linux/mt_base_r$i.txt 2>&1
done
```

### 4.4 数据提取

每轮 mt 输出含 MT-WRITE / MT-MIXED / MT-READ 吞吐（ops/s）与写/混合 p95、p99 延迟。
5 轮排序取中位数填进 `baseline/p2-linux/基线报告.md`（脚本已生成骨架）。
原始 txt 全部保留带回，中位数我来复核。

---

## 5. 第四步：lsm_soak 长稳（必做）

soak 用**默认引擎参数**（生产口径），不注入 LSM_P1；跑之前 `unset LSM_P1` 或开新 shell。

### 5.1 冒烟档 60s × 3（先确认框架在 Linux 正常）

```bash
cd /root/.vs/lsm-tree
for i in 1 2 3; do
  ./build-linux/lsm_soak --seconds 60 --dir /root/benchroot/soak60_$i \
      --report baseline/p2-linux/soak60_r$i.txt
  echo "round $i exit=$?"
done
```

**通过标准**：每轮末行 `[soak] RESULT: PASS`，退出码 0。PASS 含义 =
运行期 0 错误 + 静止态 10 万键精确终值校验 0 坏 + 关库重开再校验 0 坏 +
RSS/句柄趋势无增长（弃前 1/4 预热，后半均值 > 前半 ×1.20 且绝对增量超阈才判增长）。

**Linux 云端实测判读口径（2026-11-30，60s×3 已跑）**：三轮均报
`handles=LEAKING`，经句柄分类诊断（`[fd]` / `[fd-post]` 行）定案为
**非泄漏**——deleted 分量全程 0，句柄数与存活 SST 数逐点吻合，负载结束
收敛后回落至 15~21 个句柄。成因是默认 leveled 下 flush 产文件快于
compaction 消化，存活 SST 锯齿式堆积（峰值≈780 fd），属吞吐/写放大问题，
详见 baseline/p2-linux/基线报告.md。因此 60s 档的通过标准细化为：
- **硬门槛不变**：errors=0、静止态/重启校验 0 坏、RSS 趋势 OK、无段错误；
- `handles=LEAKING` 单项：看 `[fd-post]`——deleted 分量为 0 且 post-load
  handles 回落到几十 → 判读为文件堆积（记录不阻塞，进 1h 档）；
  deleted 分量持续增长或 post-load 仍数百 → 真滞留，停下带回报告。

背景：Windows 侧此框架曾捕获跳表 next 指针 4 字节对齐跨缓存行撕裂读 P0 缺陷，
修复后 60s×5 全 PASS。**Linux 是修复后首次长稳验证**，若出现段错误：
```bash
ulimit -c unlimited
# 重跑复现；core 文件用 gdb 看栈:
gdb ./build-linux/lsm_soak core -batch -ex "thread apply all bt" > soak_crash_bt.txt
```
把完整 stdout + 栈带回。

### 5.2 完整 1h 档（Windows 侧按指示推迟的档位，在云端补上）

**跑前必做 fd 上限预检**（60s 档实测存活 SST 峰值≈780 fd，1h 档堆积
可能更高；上限不足会触发 EMFILE 打开失败，表现为运行期 errors>0）：
```bash
ulimit -n            # 查看当前进程 fd 上限
ulimit -n 65536      # 不足 65536 时在本 shell 抬高（root 可直接抬软限）
```

```bash
# 建议 tmux/screen 里挂后台，防 SSH 断线（tmux 新窗口里也要先设 ulimit -n）:
tmux new -s soak
cd /root/.vs/lsm-tree
ulimit -n 65536
./build-linux/lsm_soak --seconds 3600 --dir /root/benchroot/soak1h \
    --report baseline/p2-linux/soak1h.txt
# 观察点: 每 5s 一行 [sample]，rss_MiB 与 handles 列应平稳；
# imm/peak 与 fq/cq 队列深度不应持续爬升；slowdowns/stops 偶发属正常背压。
```

1h 档 PASS 后有余力可加 24h 档（`--seconds 86400`，采样建议 `--sample-secs 30`），
非必须。**soak 期间不要同时跑基准**（互相污染性能与趋势判定）。

**1h 档停摆缺陷已修复（2026-11-30），云端须用修复后代码重跑**：首轮 1h 档
sst_live 从 51 线性爬到 ≈37,000 不回落、compactions 约 1000s 后冻结在 24；
600s --keep 受控复现同构且 load done 后卡死不退出（CPU 45%）。根因定案：
①默认线性 k 路归并 O(k²)（k 达数千时单轮跑不完）②clean-cut 全量扩张放大 k
③版本提交/恢复逐文件排序刷新 O(n² log n)。修复：堆归并转默认开
（compaction_heap_merge=true，输出逐字节一致有 test_p1 守护，
LSM_HEAP_MERGE=0 可显式关回退）+ 版本批量登记（批末一次排序刷新）。
修复属算法级根因修复（O(k²)→O(k log k)、O(n² log n)→O(n log n)），
未调任何策略/背压/尺寸参数，输出逐字节一致、吞吐无降级。
Windows 侧 ctest 11/11 全绿；soak 60s 与 600s 均 PASS（600s 档 compactions
6→645 持续增长、收尾自然收敛退出，对照修复前同档冻结 24 且卡死强杀）。
详见 baseline/p2-linux/基线报告.md 第六节与 compaction停摆修复记录.md。

**云端复测步骤（VS2026 重新同步并远程生成后执行）**：
```bash
cd /root/.vs/lsm-tree
ulimit -n 65536
# ① 先 600s 受控档：确认 compactions 列持续增长、load done 后能自然走完尾段退出
./build-linux/lsm_soak --seconds 600 --dir /root/benchroot/soakfix600 \
    --report baseline/p2-linux/soakfix600.txt
# ② 通过后再重跑 1h 档（tmux 挂后台）：
./build-linux/lsm_soak --seconds 3600 --dir /root/benchroot/soakfix1h \
    --report baseline/p2-linux/soakfix1h.txt
```
旧数据目录 /root/benchroot/soak1h（55G）与 soak600k 确认无需留证后可清理。
此后跑长档必须核对报告尾段完整性（load done / live verify / post-load /
reopen verify / RESULT 五行缺一不可），并观察 compactions 列是否持续增长；
只爬到某值后停增即异常信号。60s 短窗 sst_live 锯齿仍可能出现（flush 快于
归并消化属吞吐特性），判定以 compactions 持续增长 + 收尾收敛 + 长档不失控为准。

---

## 6. 第五步：集成与工具冒烟（建议）

### 6.1 install + find_package 全链路（A.6 验收）

```bash
cd /root/.vs/lsm-tree
cmake --install build-linux --prefix /root/lsm-install
# 独立工程配置（真实下游集成路径）:
cmake -S examples -B /root/example-build -DCMAKE_PREFIX_PATH=/root/lsm-install
cmake --build /root/example-build
/root/example-build/hello_lsm /root/benchroot/hello_db
# 期望输出: hello_lsm: OK
```

### 6.2 lsm_tune quick 冒烟

```bash
./build-linux/lsm_tune --mode quick --db-root /root/benchroot/tune_db \
    --out baseline/p2-linux/tune_smoke.json
# 期望: 正常完成搜索并写出 JSON；随后可用 --verify 复测:
./build-linux/lsm_tune --verify baseline/p2-linux/tune_smoke.json \
    --db-root /root/benchroot/tune_verify
```

---

## 7. 结果回填清单（测完取回本机）

结果都在远程项目根 `/root/.vs/lsm-tree/baseline/p2-linux/` 下（脚本自动写入）。
取回方式二选一：

方式一（推荐，与源码同步同通道）：VS2026「工具 → 选项 → 跨平台 → 连接管理器」
确认连接后，用 VS 的远程文件浏览/或直接在服务器打包后 scp：
```bash
# 服务器:
cd /root/.vs/lsm-tree
tar czf /root/lsm-linux-results.tar.gz \
    baseline/p2-linux \
    build-linux/CMakeCache.txt \
    build-linux/Testing/Temporary/LastTest.log
# 若有失败: 追加对应构建目录的 ctest 输出、core 栈文件

# 本机（Git Bash，项目根执行；按你的云端登录方式替换 user@server）:
scp user@server:/root/lsm-linux-results.tar.gz out/
tar xzf out/lsm-linux-results.tar.gz   # 解到本机项目根，baseline/p2-linux 就位
```

方式二（零散文件直接 scp）：
```bash
scp -r user@server:/root/.vs/lsm-tree/baseline/p2-linux baseline/
```

带回后我做的事:
1. 核对 11/11 回归 + sanitizer 三份报告 → 更新验收报告 §5；
2. 提取三基准 5 轮中位 → 建立 **Linux 独立门槛基线**（归档 baseline/p2-linux/基线报告.md）；
3. soak 60s×3 + 1h 档结果 → 补验收报告 §3 的完整长稳档；
4. A.3/A.4 从"交付未实跑"转为"已验收"，B 阶段前置缺口清零。

## 8. 判定分级（与计划一致）

- **正确性类**（回归失败 / ASan 越界 / UBSan / TSan 数据竞争 / soak FAIL / 段错误）:
  立即停止后续测量，完整现场带回，修复优先——进度让路。
- **性能类**（吞吐低于预期、延迟偏高）: 记录数据不阻塞，Linux 首轮以建立基线为目标，
  不设跨平台硬门槛。
- **环境类**（编译器太旧、TSan 映射失败、liburing 缺失）: 按 §1/§3/§4 排障提示处理，
  处理不了就记录环境信息带回，换口径测（如 pread 回退），如实标注。
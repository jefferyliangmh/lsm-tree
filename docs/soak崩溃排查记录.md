# A.7 soak 偶发段错误排查记录（2026-11-27）

## 现象
- lsm_soak 60s 档（keys=100000 threads=4 read-pct=20 sample-secs=5）约半数概率段错误（exit 139）；10s/20s/30s 档通过；纯写档（read-pct 0）60s 通过；sample-secs=30 的 60s 档通过。崩溃发生在负载中段（读者线程）。
- 与 --report 无关（带/不带都崩过也都过）。

## 取证手段（已落地）
- lsm_soak.cpp 已加 Windows 崩溃转储钩子：CrashDumpFilter（SetUnhandledExceptionFilter + MiniDumpWriteDump 全内存转储到 cwd 的 lsm_soak_crash.dmp），include <dbghelp.h> + pragma comment(lib,"dbghelp.lib")。★保留该钩子（长稳工具崩溃取证有用）。
- out/soak/parse_dump.js：node 写的 minidump 解析器（头偏移 NumberOfStreams=8/StreamDirectoryRva=12；MINIDUMP_THREAD 48B：Stack.Start=+24/DataSize=+32/Rva=+36；EXCEPTION_RECORD64.Address=+16；AMD64 CONTEXT Rip=+0xF8 Rsp=+0x98，寄存器从 +0x78 起 Rax Rcx Rdx Rbx Rsp Rbp Rsi Rdi R8..R15 Rip；全内存转储线程栈 DataRva=0 须按地址从 Memory64List 区间取）。
- build-dbginfo/：RelWithDebInfo 配置（cmake -S . -B build-dbginfo 已配好），out/soak/build_dbginfo.bat 编译 lsm_soak（VsDevCmd 环境）。dumpbin 反汇编在 out/soak/disasm.txt（283212 行）。
- 崩溃转储 lsm_soak_crash.dmp 在项目根（~226MB，RelWithDebInfo 版）。

## 根因（已确认）
崩溃指令 lsm_soak.exe+0x5680c = MemTable::Get 内联 FindGE 返回后读 n->key_size：`mov eax,[rbx+4]`，rbx=0x19900000000（未映射）。
寄存器：Rsi=0x1991ed70930（节点 x），next[0] 槽地址=rsi+0xC=0x1991ed7093c。
**撕裂读**：读到的 next 指针 0x00000199_00000000 = 高 32 位来自新值（0x199…）、低 32 位来自旧值 nullptr(0)。
机制：skiplist.h Node 头 12 字节（height int + key_size u32 + value_size u32），NextArray 在 +12；NewNode 用 `AllocateAligned(total, alignof(Node))` 而 alignof(Node)=4 → 8 字节 atomic 指针只有 4 字节对齐。当槽地址 mod 64 = 60 时跨缓存行，x64 普通 mov 的 8 字节读写跨缓存行不保证原子 → release store/acquire load 撕裂。
文件头注释声称「头 12 字节，对齐到 16」但代码从未实现——修复=让代码符合既定设计。
★这是引擎真实正确性 bug（P0 级），soak 框架首战即捕获；修复属首批验收必要项，磁盘格式零影响（纯内存布局）。

## 修复方案（待实施，include/lsm/skiplist.h）
1. Node 结构加填充字段使头 16 字节：`uint32_t padding_;`（注释说明：补齐到 16 字节，保证 next 数组 8 字节对齐；聚合初始化缺省成员值初始化为 0）。KeyData/ValueData 用 sizeof(Node) 自动适应。
2. NewNode：`arena_->AllocateAligned(total, 16)`（注释：节点头 16B + next 指针 8B 对齐，杜绝跨缓存行撕裂；alignof(Node)=4 不够）。
3. 同步更新文件头布局注释（[Node 头 16 字节: height, key_size, value_size, padding]）与 NewNode/Node 相关注释。
4. 检查 include/lsm/memtable.h 与其他引用 Node 布局处是否有硬编码 12/sizeof 假设（Grep "sizeof(Node)" 与 "+ 12"）。
5. flat_memtable 不受影响（独立路径）。

## 验证计划
1. build_p1.bat 全量重编译（Release）+ build_dbginfo.bat 重编 RelWithDebInfo soak。
2. Release lsm_soak 60s 档连跑 5 次全 PASS（此前约半数崩）。
3. ctest 11/11 复验（cwd build-msvc，require_escalated）。
4. 1h 基线档后台跑：lsm_soak --seconds 3600 --keys 1000000 --threads 4 --read-pct 20 --sample-secs 30 --report out/soak/soak_1h.txt（run_in_background，完成后收报告归档）。
5. 笔记记录修复 + #37 完成条件：60s×5 全绿 + 1h 档 PASS + 报告归档。
6. 性能影响评估：每节点多 ≤15B 填充，写路径分配量略增，#40 性能门槛复测兜底。

## A.7 其余现状
- benchmarks/lsm_soak.cpp 已完成（~500 行）：确定性负载（键 k<id>，写者 t 只碰 id%threads==t，seq=n/keys+1，值=8B 小端 seq+'a'+seq%26 填充，长度 seq%4 四档）；读线程只读校验格式自洽；周期采样 GetStats+RSS(GetProcessMemoryInfo)+句柄(GetProcessHandleCount，需 _WIN32_WINNT=0x0A00)；静止态 VerifyAll 精确重建终值（seq=(nt-1-l)/keys+1，l=id/threads，nt=每线程实际 ops）；Flush+Compact 后关库重开再校验；趋势判定 halves 均值（弃前 1/4 预热，后半>前半×1.20 且 RSS 增量>64MiB/句柄>64 判 FAIL；采样<8 只给均值不判定）；参数 --seconds/--keys/--threads/--read-pct/--vmin/--vmax/--sample-secs/--dir/--report/--sync/--keep；缺省 60s/100000 键/4 线程/读 20%/值 64..1024/采样 5s/临时目录 lsm_soak_db。
- CMakeLists 已注册 lsm_soak（lsm_tune 段后、RocksDB 段前，MSVC _CRT_SECURE_NO_WARNINGS，不注册 ctest）；build_p1.bat 目标列表已含 lsm_soak。
- 20s 档实测：写 57107 ops/s 读 380035 ops/s，live/reopen 校验 0 错。
- 报告/日志在 out/soak/（soak_60s.txt、smoke10.log、s40.log、w60.log、r60*.log、loop*.log、dbgloop*.log）。

## 命令备忘
- 构建：cmd //d //s //c "build-msvc\build_p1.bat"（项目根，require_escalated）；dbginfo：cmd //d //s //c "out\soak\build_dbginfo.bat"。
- soak：build-msvc/Release/lsm_soak.exe --seconds 60 --keys 100000 --threads 4 --read-pct 20 --sample-secs 5（require_escalated）。
- dumpbin："D:/Program Files/Microsoft Visual Studio/18/Enterprise/VC/Tools/MSVC/14.52.37025/bin/Hostx64/x64/dumpbin.exe" //DISASM //NOLOGO <exe>。
- 解析：node out/soak/parse_dump.js lsm_soak_crash.dmp。
- 无 cdb/windbg/gdb；DIA SDK dll 存在但未用。
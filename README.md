# lsm-tree

一个 C++20 实现的 LSM-Tree KV 存储引擎（静态库），支持 Windows（MSVC/MinGW）与
Linux/macOS。核心特性：WAL 组提交（leader/follower）、跳表 memtable、分层
compaction、MANIFEST 版本管理、SuperVersion 无锁读、分片 LRU 块缓存、
可配置的恢复策略（WAL/MANIFEST）与只读打开模式。

## 构建与测试

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

Windows/MSVC 下仓库提供了现成脚本 `build-msvc/build_p1.bat`（自动定位 VS 环境）。
库本体为 C++20，MSVC 需 `/utf-8`（构建脚本已配置）。

## 下游集成（find_package）

### 1. 安装

```bash
cmake --install build --config Release --prefix /path/to/prefix
```

安装布局（GNUInstallDirs）：

| 内容 | 位置 |
|---|---|
| 公共头文件 | `<prefix>/include/lsm/*.h` |
| 静态库 | `<prefix>/lib/lsm.lib`（Windows）/ `liblsm.a`（POSIX） |
| CMake 包配置 | `<prefix>/lib/cmake/lsm/`（lsmConfig / lsmConfigVersion / lsmTargets） |

版本兼容策略为 SameMajorVersion：`find_package(lsm 2.0)` 接受任何 2.x。

### 2. 在你的工程里链接

```cmake
find_package(lsm 2.0 REQUIRED)
add_executable(app main.cpp)
target_link_libraries(app PRIVATE lsm::lsm)
```

配置时把安装前缀告诉 CMake：

```bash
cmake -S . -B build -DCMAKE_PREFIX_PATH=/path/to/prefix
cmake --build build --config Release
```

POSIX 上线程库依赖由包配置自动 `find_dependency(Threads)` 补齐；Windows 无额外
系统依赖。完整可运行的最小示例见 `examples/hello_lsm.cpp`（建库 → Put/Get/Delete
→ Flush → 重开验证）。

### 3. 源码内嵌（add_subdirectory）

不想安装时，也可以把本仓库作为子目录直接引入，别名目标同名可用：

```cmake
add_subdirectory(third_party/lsm-tree)
target_link_libraries(app PRIVATE lsm::lsm)
```

### 4. 独立示例工程验收

`examples/` 自带独立 CMakeLists，模拟真实第三方集成：

```bash
cmake --install build --config Release --prefix out/install-test
cmake -S examples -B out/example-build -DCMAKE_PREFIX_PATH=<out/install-test 的绝对路径>
cmake --build out/example-build --config Release
# 运行 hello_lsm，期望输出 "hello_lsm: OK"
```

主工程内也可用 `-DLSM_BUILD_EXAMPLES=ON` 直接冒烟构建 hello_lsm。

## 最小用法

```cpp
#include "lsm/db.h"
#include "lsm/options.h"

lsm::Options opt;
opt.db_path = "./mydb";
lsm::DB db(opt);                       // 目录不存在自动创建；同目录禁止双开
db.Put("key", "value");                // 返回 lsm::Status
std::string v;
db.Get("key", &v);                     // OK 命中 / NotFound 不存在
db.Flush();                            // memtable 刷成 SSTable
// 只读快照（不取目录锁、零文件改动，可与读写实例并存）：
auto ro = lsm::DB::OpenReadOnly(opt);
```

更多配置项（恢复策略、按批 sync、compaction 阈值等）见 `include/lsm/options.h`
与 `include/lsm/write_options.h` 的中文注释。

## 目录结构

- `include/lsm/` —— 公共头文件（安装交付物）
- `src/` —— 引擎实现
- `port/` —— 平台判断与原子/字节序原语
- `tests/` —— 单元/专项/崩溃注入测试（ctest 注册）
- `benchmarks/` —— 性能基准与调参工具（lsm_tune）
- `examples/` —— 下游集成示例
- `docs/` —— 设计指南与重构计划
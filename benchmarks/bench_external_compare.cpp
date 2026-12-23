// ============================================================================
// 文件: benchmarks/bench_external_compare.cpp
// 模块: 外部引擎同口径对比基准（LevelDB / RocksDB / 本地 LSM 三选一编译）
// 职责: 用同一份负载代码、同一组参数对三个引擎做端到端对比：
//       写/命中读/未命中读/混合/并发写/并发读/关闭重开校验，多轮取中位。
//
// 设计要点:
//   - 编译期引擎选择: -DCOMPARE_LEVELDB / -DCOMPARE_ROCKSDB / 都不定义=本地 LSM。
//     Store 适配器把三家 API 抹平成 Open/Put/Get/Close 四个操作。
//   - 公平口径（三家尽量对齐）: WAL sync=off、压缩=off、写缓冲 4MiB、
//     SST 目标 16MiB、L0 触发 4、块缓存 512MiB、restart_interval=8。
//     LevelDB 无 L0 触发/层级容量等选项，只能对齐存在的项（见 Open）。
//   - 命令行: <keys> <reads-per-phase> <threads> <ops-per-thread> <runs>，
//     验收口径 500000 500000 8 200000 5（5 轮取中位，消除单轮抖动）。
//   - LSM_BENCH_ROOT 环境变量指定数据根目录（必须原生文件系统；
//     WSL /mnt/c 的 fdatasync≈2µs 不落真盘，结论无效）。
//   - 并发阶段用 atomic start 闸门让所有线程同时开跑，排除线程创建
//     时间差对吞吐的污染；延迟每线程独立采样（1/64）后合并。
// 性能相关: 阶段库对比报告（docs/stage3-library-comparison-windows.md）的数据来源。
// 注意事项: 每轮独立目录 run_<i>，结束即清理；任何读校验失败立即终止。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>
#include <utility>

// 编译期引擎分派：三选一，互斥。基准主体代码完全共享，保证负载一致。
#if defined(COMPARE_LEVELDB)
#include <leveldb/cache.h>
#include <leveldb/db.h>
#elif defined(COMPARE_ROCKSDB)
#include <rocksdb/cache.h>
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/table.h>
#include <rocksdb/version.h>
#else
#include "lsm/db.h"
#endif

// 单调时钟。
using Clock = std::chrono::steady_clock;

// 功能: 返回自 start 起经过的秒数。
static double Seconds(Clock::time_point start) {
	return std::chrono::duration<double>(Clock::now() - start).count();
}

// 功能: 打印延迟分位（µs）；样本按值传入，排序后按 nearest-rank 取分位。
// 注意: 本文件调用点保证样本非空（各阶段操作数 >= 1）。
static void PrintLatency(const char* label, std::vector<uint64_t> samples) {
	std::sort(samples.begin(), samples.end());
	const auto at = [&samples](double p) {
		const size_t rank = std::max<size_t>(1, static_cast<size_t>(
			std::ceil(p * static_cast<double>(samples.size()))));
		return samples[std::min(samples.size() - 1, rank - 1)];
	};
	std::printf("  [%s-LAT] n=%zu p50=%llu ns p95=%llu ns p99=%llu ns max=%llu ns\n",
		label, samples.size(), static_cast<unsigned long long>(at(0.50)),
		static_cast<unsigned long long>(at(0.95)),
		static_cast<unsigned long long>(at(0.99)),
		static_cast<unsigned long long>(samples.back()));
	std::fflush(stdout);
}

// Store: 引擎适配器。把 LevelDB/RocksDB/本地 LSM 的 API 抹平为
// Open/Put/Get/Close；错误信息经 mutex 保护的首错记录（多线程可并发写）。
class Store {
public:
	// 功能: 打开（或创建）数据库，按统一口径配置选项。
	// 参数: path=数据库目录。 返回: 成功 true；失败信息存 Error()。
	bool Open(const std::string& path) {
#if defined(COMPARE_LEVELDB)
		// LevelDB 口径对齐：无压缩、4MiB 写缓冲、16MiB 文件、restart=8、
		// 512MiB LRU。LevelDB 没有 L0 触发/层级容量/后台并发选项，
		// 无法对齐的项保持其默认（对比报告中已注明）。
		leveldb::Options options;
		options.create_if_missing = true;
		options.compression = leveldb::kNoCompression;
		options.write_buffer_size = 4ull * 1024 * 1024;
		options.max_file_size = 16ull * 1024 * 1024;
		options.block_restart_interval = 8;
		cache_.reset(leveldb::NewLRUCache(512ull * 1024 * 1024));
		options.block_cache = cache_.get();
		leveldb::Status status = leveldb::DB::Open(options, path, &db_);
		if (!status.ok()) SetError(status.ToString());
		return status.ok();
#elif defined(COMPARE_ROCKSDB)
		// RocksDB 口径对齐：无压缩、4MiB×2 写缓冲、L0 触发 4、16MiB SST、
		// L1 256MiB、后台 2 作业（flush+compaction 各 1，对应本地默认
		// flush_threads=1/compaction_threads=1）、4KiB 块、restart=8、512MiB 缓存。
		rocksdb::Options options;
		options.create_if_missing = true;
		options.compression = rocksdb::kNoCompression;
		options.write_buffer_size = 4ull * 1024 * 1024;
		options.max_write_buffer_number = 2;
		options.level0_file_num_compaction_trigger = 4;
		options.target_file_size_base = 16ull * 1024 * 1024;
		options.max_bytes_for_level_base = 256ull * 1024 * 1024;
		options.max_background_jobs = 2;
		rocksdb::BlockBasedTableOptions table_options;
		table_options.block_size = 4 * 1024;
		table_options.block_restart_interval = 8;
		table_options.block_cache = rocksdb::NewLRUCache(512ull * 1024 * 1024);
		options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));
		rocksdb::DB* opened = nullptr;
		rocksdb::Status status = rocksdb::DB::Open(options, path, &opened);
		db_.reset(opened);
		if (!status.ok()) SetError(status.ToString());
		return status.ok();
#else
		// 本地 LSM：★ 本对比基准有意保留 memtable 35000 条/4MiB——
		// LevelDB/RocksDB 侧同为 4MiB 写缓冲（公平对照口径），不随
		// bench.cpp/bench_mt.cpp 清理为库默认 16MiB。其余覆盖参数
		// （SST 16MiB、L1 256MiB、缓存 512MiB、256 分片、restart=8）
		// 与自家基准一致。库默认口径的绝对性能见 bench_mt。
		lsm::Options options;
		options.db_path = path;
		options.sync_wal = false;
		options.level0_trigger = 4;
		options.memtable_entries = 35000;
		options.memtable_bytes = 4ull * 1024 * 1024;
		options.max_file_size = 16ull * 1024 * 1024;
		options.max_bytes_for_level_base = 256ull * 1024 * 1024;
		options.block_cache_capacity = 512ull * 1024 * 1024;
		options.block_cache_shard_bits = 8;
		options.block_restart_interval = 8;
		// 本地 DB 构造抛异常表示打开失败；转成统一错误通道。
		try {
			db_ = std::make_unique<lsm::DB>(options);
			return true;
		} catch (const std::exception& e) {
			SetError(e.what());
			return false;
		}
#endif
	}

	// 功能: 写一条键值。三家均用默认 WriteOptions（WAL 开、sync 关）。
	// 返回: 成功 true；失败记入首错。线程安全: 可多线程并发调用。
	bool Put(const std::string& key, const std::string& value) {
#if defined(COMPARE_LEVELDB)
		const leveldb::Status status = db_->Put(leveldb::WriteOptions(), key, value);
		if (!status.ok()) SetError(status.ToString());
		return status.ok();
#elif defined(COMPARE_ROCKSDB)
		const rocksdb::Status status = db_->Put(rocksdb::WriteOptions(), key, value);
		if (!status.ok()) SetError(status.ToString());
		return status.ok();
#else
		const lsm::Status status = db_->Put(key, value);
		if (!status.ok()) SetError(status.ToString());
		return status.ok();
#endif
	}

	// 功能: 点查。expect_missing=true 时把 NotFound 视为成功（miss 场景校验）。
	// 返回: 符合预期 true；否则记首错。线程安全: 可并发。
	bool Get(const std::string& key, std::string* value, bool expect_missing = false) {
#if defined(COMPARE_LEVELDB)
		const leveldb::Status status = db_->Get(leveldb::ReadOptions(), key, value);
		const bool ok = expect_missing ? status.IsNotFound() : status.ok();
		if (!ok) SetError(status.ToString());
		return ok;
#elif defined(COMPARE_ROCKSDB)
		const rocksdb::Status status = db_->Get(rocksdb::ReadOptions(), key, value);
		const bool ok = expect_missing ? status.IsNotFound() : status.ok();
		if (!ok) SetError(status.ToString());
		return ok;
#else
		const lsm::Status status = db_->Get(key, value);
		const bool ok = expect_missing ? status.IsNotFound() : status.ok();
		if (!ok) SetError(status.ToString());
		return ok;
#endif
	}

	// 功能: 关闭数据库（析构即排空后台任务并落盘）。
	// LevelDB 需先释放 DB 再释放 cache（cache 被 DB 引用，顺序不能反）。
	bool Close() {
#if defined(COMPARE_LEVELDB)
		delete db_;
		db_ = nullptr;
		cache_.reset();
#elif defined(COMPARE_ROCKSDB)
		db_.reset();
#else
		db_.reset();
#endif
		return true;
	}

	// 功能: 读取首条错误信息（加锁快照）。
	std::string Error() const {
		std::lock_guard<std::mutex> lock(error_mutex_);
		return error_;
	}

private:
	// 功能: 记录首错（只保留第一条，后续错误不覆盖——首因最有诊断价值）。
	// 线程安全: error_mutex_ 保护，多线程 Put/Get 可并发调用。
	void SetError(std::string error) {
		std::lock_guard<std::mutex> lock(error_mutex_);
		if (error_.empty()) error_ = std::move(error);
	}

	// 引擎句柄（编译期三选一）。
#if defined(COMPARE_LEVELDB)
	leveldb::DB* db_ = nullptr;
	std::unique_ptr<leveldb::Cache> cache_;
#elif defined(COMPARE_ROCKSDB)
	std::unique_ptr<rocksdb::DB> db_;
#else
	std::unique_ptr<lsm::DB> db_;
#endif
	mutable std::mutex error_mutex_;   // 保护 error_；const 方法也要加锁故 mutable
	std::string error_;                // 首条错误信息（空=无错误）
};

// 功能: 跑一轮完整负载：写→命中读→miss 读→混合→并发写→并发读→
//       关闭→重开→全量校验→清理。
// 参数: run=轮次号(目录名); keys=基线键数; reads=每读阶段次数;
//       threads=并发线程数; ops_per_thread=每线程操作数; root=数据根目录。
// 返回: 全部通过 true；任何失败打印原因并返回 false（终止后续轮次）。
static bool RunOne(int run, int keys, int reads, int threads, int ops_per_thread,
	const std::filesystem::path& root) {
	std::filesystem::path path;
	std::error_code ec;
	if (!bench::CreateUniqueDirectory(root, "run_" + std::to_string(run), &path, &ec)) {
		std::fprintf(stderr, "cannot exclusively create run directory: %s\n", ec.message().c_str());
		return false;
	}
	bench::ScopedDirectoryCleanup cleanup(path);

	const std::string base_value(100, 'x');   // 固定 100 字节值，与自家基准同口径
	std::vector<std::string> mixed_keys;      // 混合阶段写入的键，供重开校验
	mixed_keys.reserve(static_cast<size_t>(reads / 2 + 1));
	std::string value;
	Store store;
	auto t = Clock::now();
	if (!store.Open(path.string())) {
		std::fprintf(stderr, "open failed: %s\n", store.Error().c_str());
		return false;
	}
	const double open_seconds = Seconds(t);
	if (!(open_seconds > 0.0) || !std::isfinite(open_seconds)) { std::fprintf(stderr, "open duration unavailable\n"); return false; }
	std::printf("[RUN %d] open=%.4fs\n", run, open_seconds);

	std::vector<uint64_t> latency;
	latency.reserve(static_cast<size_t>(keys / 64 + 1));
	t = Clock::now();
	// 循环: 单线程顺序写 keys 个基线键；1/64 延迟抽样（三家同口径）。
	for (int i = 0; i < keys; ++i) {
		const auto op = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
		if (!store.Put("key_" + std::to_string(i), base_value)) {
			std::fprintf(stderr, "base Put %d failed: %s\n", i, store.Error().c_str());
			return false;
		}
		if (i % 64 == 0)
			latency.push_back(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - op).count()));
	}
	const double write_seconds = Seconds(t);
	if (!(write_seconds > 0.0) || !std::isfinite(write_seconds)) { std::fprintf(stderr, "write duration unavailable\n"); return false; }
	std::printf("  [WRITE] %d puts in %.3fs => %.0f ops/s\n", keys, write_seconds, keys / write_seconds);
	PrintLatency("WRITE", std::move(latency));

	// 命中读：固定种子 42，键序列与 bench.cpp 一致，结果可互证。
	std::mt19937_64 rng(42);
	latency.clear();
	latency.reserve(static_cast<size_t>(reads / 64 + 1));
	t = Clock::now();
	// 循环: 随机读基线键并逐条校验值；任何丢失/串值即失败。
	for (int i = 0; i < reads; ++i) {
		const auto op = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
		const std::string key = "key_" + std::to_string(rng() % keys);
		if (!store.Get(key, &value) || value != base_value) {
			std::fprintf(stderr, "hit Get failed (%s): %s\n", key.c_str(), store.Error().c_str());
			return false;
		}
		if (i % 64 == 0)
			latency.push_back(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - op).count()));
	}
	const double hit_seconds = Seconds(t);
	if (!(hit_seconds > 0.0) || !std::isfinite(hit_seconds)) { std::fprintf(stderr, "hit-read duration unavailable\n"); return false; }
	std::printf("  [READ-H] %d gets in %.3fs => %.0f ops/s\n", reads, hit_seconds, reads / hit_seconds);
	PrintLatency("READ-H", std::move(latency));

	// miss 读：查询从未写入的键，检验 Bloom 拦截无效磁盘读的能力。
	latency.clear();
	latency.reserve(static_cast<size_t>(reads / 64 + 1));
	t = Clock::now();
	// 循环: expect_missing=true → NotFound 才算成功。
	for (int i = 0; i < reads; ++i) {
		const auto op = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
		if (!store.Get("missing_" + std::to_string(i), &value, true)) {
			std::fprintf(stderr, "miss Get failed: %s\n", store.Error().c_str());
			return false;
		}
		if (i % 64 == 0)
			latency.push_back(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - op).count()));
	}
	const double miss_seconds = Seconds(t);
	if (!(miss_seconds > 0.0) || !std::isfinite(miss_seconds)) { std::fprintf(stderr, "miss-read duration unavailable\n"); return false; }
	std::printf("  [READ-M] %d gets in %.3fs => %.0f ops/s\n", reads, miss_seconds, reads / miss_seconds);
	PrintLatency("READ-M", std::move(latency));

	// 混合阶段：种子 7，按随机数最低位约 50/50 写新键/读旧键（与 bench.cpp 同）。
	rng.seed(7);
	latency.clear();
	latency.reserve(static_cast<size_t>(reads / 64 + 1));
	int mixed_puts = 0;
	t = Clock::now();
	// 循环: reads 次读写交织操作。
	for (int i = 0; i < reads; ++i) {
		const auto op = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
		// 分支: 最低位 1 → 写 mixed_i 并记录键名；0 → 随机读基线键校验。
		if (rng() & 1) {
			std::string key = "mixed_" + std::to_string(i);
			if (!store.Put(key, "mixed-value")) {
				std::fprintf(stderr, "mixed Put failed: %s\n", store.Error().c_str());
				return false;
			}
			mixed_keys.push_back(std::move(key));
			++mixed_puts;
		} else {
			const std::string key = "key_" + std::to_string(rng() % keys);
			if (!store.Get(key, &value) || value != base_value) {
				std::fprintf(stderr, "mixed Get failed (%s): %s\n", key.c_str(), store.Error().c_str());
				return false;
			}
		}
		if (i % 64 == 0)
			latency.push_back(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - op).count()));
	}
	const double mixed_seconds = Seconds(t);
	if (!(mixed_seconds > 0.0) || !std::isfinite(mixed_seconds)) { std::fprintf(stderr, "mixed duration unavailable\n"); return false; }
	std::printf("  [MIXED] %d ops in %.3fs => %.0f ops/s (puts=%d gets=%d)\n",
		reads, mixed_seconds, reads / mixed_seconds, mixed_puts, reads - mixed_puts);
	PrintLatency("MIXED", std::move(latency));

	// 并发写阶段：所有线程先创建并阻塞在 start 闸门上，主线程置位后
	// 同时开跑——排除线程创建时间差，保证三家引擎的并发口径一致。
	std::printf("  [MT-WRITE] starting %d threads x %d ops\n", threads, ops_per_thread);
	std::fflush(stdout);
	std::vector<std::vector<uint64_t>> per_thread_latency(threads);
	std::vector<std::thread> workers;
	workers.reserve(static_cast<size_t>(threads));
	std::atomic<bool> start{ false };   // 起跑闸门（release/acquire 配对）
	std::atomic<uint64_t> concurrent_errors{ 0 };
	// 循环: 创建写线程；键空间按线程号隔离 mt_<t>_<i>，值可精确重构。
	for (int thread = 0; thread < threads; ++thread) {
		workers.emplace_back([&, thread] {
			auto& samples = per_thread_latency[thread];
			samples.reserve(static_cast<size_t>(ops_per_thread / 64 + 1));
			// 自旋等闸门：yield 让出 CPU，acquire 保证看到主线程置位前的状态。
			while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
			// 循环: 本线程写 ops_per_thread 个独占键；1/64 抽样。
			for (int i = 0; i < ops_per_thread; ++i) {
				const auto op = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
				const std::string key = "mt_" + std::to_string(thread) + "_" + std::to_string(i);
				const std::string val = std::to_string(thread) + ":" + std::to_string(i);
				if (!store.Put(key, val)) concurrent_errors.fetch_add(1, std::memory_order_relaxed);
				if (i % 64 == 0)
					samples.push_back(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - op).count()));
			}
		});
	}
	// 置闸门开跑并停表；join 全部线程后计算吞吐。
	t = Clock::now();
	start.store(true, std::memory_order_release);
	for (auto& worker : workers) worker.join();
	const double concurrent_write_seconds = Seconds(t);
	if (!(concurrent_write_seconds > 0.0) || !std::isfinite(concurrent_write_seconds)) { std::fprintf(stderr, "concurrent write duration unavailable\n"); return false; }
	// 任一写失败即本轮失败。
	if (concurrent_errors.load(std::memory_order_relaxed) != 0) {
		std::fprintf(stderr, "concurrent write failures=%llu (%s)\n",
			static_cast<unsigned long long>(concurrent_errors.load()), store.Error().c_str());
		return false;
	}
	latency.clear();
	// 循环: 合并各线程样本统一算分位（已 join，无并发访问）。
	for (auto& samples : per_thread_latency)
		latency.insert(latency.end(), samples.begin(), samples.end());
	const uint64_t concurrent_ops = static_cast<uint64_t>(threads) * static_cast<uint64_t>(ops_per_thread);
	std::printf("  [MT-WRITE] %llu ops in %.3fs => %.0f ops/s\n",
		static_cast<unsigned long long>(concurrent_ops), concurrent_write_seconds,
		concurrent_ops / concurrent_write_seconds);
	PrintLatency("MT-WRITE", std::move(latency));

	// 并发读阶段：每线程随机读自己写过的 mt_<t>_* 键并校验精确值，
	// 同样走 start 闸门齐跑。读只命中本线程键空间，期望值可本地重构。
	std::printf("  [MT-READ] starting %d threads x %d ops\n", threads, ops_per_thread);
	std::fflush(stdout);
	per_thread_latency.assign(static_cast<size_t>(threads), {});
	workers.clear();
	start.store(false, std::memory_order_relaxed);
	concurrent_errors.store(0, std::memory_order_relaxed);
	// 循环: 创建读线程；每线程独立 RNG（种子含线程号）避免热点键。
	for (int thread = 0; thread < threads; ++thread) {
		workers.emplace_back([&, thread] {
			auto& samples = per_thread_latency[thread];
			samples.reserve(static_cast<size_t>(ops_per_thread / 64 + 1));
			std::mt19937_64 thread_rng(static_cast<uint64_t>(thread) * 123456789ULL + 42);
			std::string thread_value;
			while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
			// 循环: 随机读本线程键空间；值必须等于 "t:i"；1/64 抽样。
			for (int i = 0; i < ops_per_thread; ++i) {
				const auto op = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
				const int index = static_cast<int>(thread_rng() % static_cast<uint64_t>(ops_per_thread));
				const std::string key = "mt_" + std::to_string(thread) + "_" + std::to_string(index);
				const std::string expected = std::to_string(thread) + ":" + std::to_string(index);
				if (!store.Get(key, &thread_value) || thread_value != expected)
					concurrent_errors.fetch_add(1, std::memory_order_relaxed);
				if (i % 64 == 0)
					samples.push_back(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - op).count()));
			}
		});
	}
	// 齐跑并停表。
	t = Clock::now();
	start.store(true, std::memory_order_release);
	for (auto& worker : workers) worker.join();
	const double concurrent_read_seconds = Seconds(t);
	if (!(concurrent_read_seconds > 0.0) || !std::isfinite(concurrent_read_seconds)) { std::fprintf(stderr, "concurrent read duration unavailable\n"); return false; }
	if (concurrent_errors.load(std::memory_order_relaxed) != 0) {
		std::fprintf(stderr, "concurrent read failures=%llu (%s)\n",
			static_cast<unsigned long long>(concurrent_errors.load()), store.Error().c_str());
		return false;
	}
	latency.clear();
	// 循环: 合并读样本。
	for (auto& samples : per_thread_latency)
		latency.insert(latency.end(), samples.begin(), samples.end());
	std::printf("  [MT-READ] %llu gets in %.3fs => %.0f ops/s\n",
		static_cast<unsigned long long>(concurrent_ops), concurrent_read_seconds,
		concurrent_ops / concurrent_read_seconds);
	PrintLatency("MT-READ", std::move(latency));

	// 关闭阶段：析构排空后台 flush/compaction，耗时单独计量
	//（三家关闭语义不同，是对比报告关注的维度之一）。
	std::printf("  [CLOSE] draining and closing database\n");
	std::fflush(stdout);
	t = Clock::now();
	store.Close();
	const double close_seconds = Seconds(t);
	if (!(close_seconds > 0.0) || !std::isfinite(close_seconds)) { std::fprintf(stderr, "close duration unavailable\n"); return false; }
	std::printf("  [CLOSE] %.3fs\n", close_seconds);

	// 重开校验：守护"正常关闭后全部写入可恢复"的不变量。
	Store recovered;
	t = Clock::now();
	if (!recovered.Open(path.string())) {
		std::fprintf(stderr, "reopen failed: %s\n", recovered.Error().c_str());
		return false;
	}
	const double reopen_seconds = Seconds(t);
	if (!(reopen_seconds > 0.0) || !std::isfinite(reopen_seconds)) { std::fprintf(stderr, "reopen duration unavailable\n"); return false; }
	t = Clock::now();
	// 循环: 校验基线键。
	for (int i = 0; i < keys; ++i) {
		if (!recovered.Get("key_" + std::to_string(i), &value) || value != base_value) {
			std::fprintf(stderr, "recovery mismatch at base key %d (%s)\n", i, recovered.Error().c_str());
			return false;
		}
	}
	// 循环: 校验混合阶段写入的键。
	for (const auto& key : mixed_keys) {
		if (!recovered.Get(key, &value) || value != "mixed-value") {
			std::fprintf(stderr, "recovery mismatch at %s (%s)\n", key.c_str(), recovered.Error().c_str());
			return false;
		}
	}
	// 双层循环: 校验全部并发写键（threads × ops_per_thread 个）。
	for (int thread = 0; thread < threads; ++thread) {
		for (int i = 0; i < ops_per_thread; ++i) {
			const std::string expected = std::to_string(thread) + ":" + std::to_string(i);
			const std::string key = "mt_" + std::to_string(thread) + "_" + std::to_string(i);
			if (!recovered.Get(key, &value) || value != expected) {
				std::fprintf(stderr, "recovery mismatch at %s (%s)\n", key.c_str(), recovered.Error().c_str());
				return false;
			}
		}
	}
	const double verify_seconds = Seconds(t);
	if (!(verify_seconds > 0.0) || !std::isfinite(verify_seconds)) { std::fprintf(stderr, "recovery verification duration unavailable\n"); return false; }
	std::printf("  [RECOVERY] reopen=%.4fs verify=%.3fs keys=%d+%d+%llu\n",
		reopen_seconds, verify_seconds, keys, mixed_puts,
		static_cast<unsigned long long>(concurrent_ops));
	recovered.Close();
	return true;
}

// 功能: 严格解析正整数（1..maximum）；整串消费、无残余、范围内才算成功。
static bool ParsePositiveInt(const char* text, int maximum, int* value) {
	if (!text || !value) return false;
	const char* end = text;
	// 循环: 定位字符串结尾。
	while (*end != '\0') ++end;
	int parsed = 0;
	const auto result = std::from_chars(text, end, parsed);
	if (result.ec != std::errc{} || result.ptr != end || parsed <= 0 || parsed > maximum)
		return false;
	*value = parsed;
	return true;
}

// 功能: 入口。解析参数后连跑 runs 轮完整负载（取中位由报告侧完成）。
// 参数: <keys> <reads-per-phase> <threads> <ops-per-thread> <runs>（全部必填）。
// 返回: 0=全部轮次通过；1=某轮失败；2=参数/目录错误。
int main(int argc, char** argv) {
	// 默认值即验收口径（500000 500000 8 200000 5），但参数必须显式给出。
	int keys = 500000;
	int reads = 500000;
	int threads = 8;
	int ops_per_thread = 200000;
	int runs = 5;
	// 校验: 恰好 5 个参数 + 全部正整数 + threads×ops 不溢出 size_t。
	if (argc != 6 || !ParsePositiveInt(argv[1], (std::numeric_limits<int>::max)(), &keys) ||
		!ParsePositiveInt(argv[2], (std::numeric_limits<int>::max)(), &reads) ||
		!ParsePositiveInt(argv[3], 256, &threads) ||
		!ParsePositiveInt(argv[4], (std::numeric_limits<int>::max)(), &ops_per_thread) ||
		!ParsePositiveInt(argv[5], 100, &runs) ||
		static_cast<uint64_t>(threads) * static_cast<uint64_t>(ops_per_thread) >
			(std::numeric_limits<size_t>::max)()) {
		std::fprintf(stderr, "usage: bench_external_compare <keys> <reads-per-phase> <threads> <ops-per-thread> <runs>\n");
		return 2;
	}
	// 引擎名（报告标识）：LevelDB 版本固定 1.23（构建脚本锁定），
	// RocksDB 从版本宏拼接，本地引擎固定名。
#if defined(COMPARE_LEVELDB)
	const char* engine = "LevelDB 1.23";
#elif defined(COMPARE_ROCKSDB)
	char engine_buf[64];
	std::snprintf(engine_buf, sizeof(engine_buf), "RocksDB %d.%d.%d",
		ROCKSDB_MAJOR, ROCKSDB_MINOR, ROCKSDB_PATCH);
	const char* engine = engine_buf;
#else
	const char* engine = "local LSM";
#endif
	// 数据根目录：LSM_BENCH_ROOT 优先（指向原生文件系统），否则临时目录；
	// 按引擎分子目录，三家数据互不覆盖。
	const char* root_env = std::getenv("LSM_BENCH_ROOT");
	const std::filesystem::path root = (root_env && *root_env
		? std::filesystem::path(root_env)
		: std::filesystem::temp_directory_path() / "lsm_external_compare") /
#if defined(COMPARE_LEVELDB)
		"leveldb";
#elif defined(COMPARE_ROCKSDB)
		"rocksdb";
#else
		"local_lsm";
#endif
	std::error_code ec;
	std::filesystem::create_directories(root, ec);
	// 根目录不可创建：直接失败（返回 2）。
	if (ec) {
		std::fprintf(stderr, "cannot create DB root: %s\n", ec.message().c_str());
		return 2;
	}
	std::printf("=== LSM comparison: %s ===\nkeys=%d reads/phase=%d threads=%d ops/thread=%d runs=%d\nDB root: %s\n"
		"WAL sync=off; compression=off; write buffer=4 MiB; cache=512 MiB; "
		"latency sample interval=64 ops\n",
		engine, keys, reads, threads, ops_per_thread, runs, root.string().c_str());
	// 循环: 连跑 runs 轮（默认 5），每轮独立目录；报告侧取各指标中位数。
	// 任一轮失败立即终止——错误数据不能进入对比结论。
	for (int run = 1; run <= runs; ++run) {
		if (!RunOne(run, keys, reads, threads, ops_per_thread, root)) return 1;
	}
	return 0;
}

// ============================================================================
// 文件: test_metrics_integration.cpp
// 模块: DB 生产测量路径集成测试
// 职责: 强制触发真实后台 Flush/Compaction，断言各生产阶段计时器确实执行。
// 判定原则: 仅检查退出码不足以证明 profile 覆盖后台路径；本测试核验阶段调用数。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"
#include "lsm/write_options.h"
#include "../benchmarks/bench_stats.h"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <cstdlib>
#ifndef _WIN32
#include <sys/wait.h>
#endif

#define REQUIRE_METRIC(condition) do { \
    if (!(condition)) { \
        std::fprintf(stderr, "metrics integration check failed: %s (%s:%d)\n", \
            #condition, __FILE__, __LINE__); \
        return 1; \
    } \
} while (false)

int main(int argc, char** argv) {
    namespace fs = std::filesystem;

    // 子进程模式：写入并逐条 fsync 后立即终止进程，不执行 DB 析构。
    // 这样保留真正需要恢复的非空活动 WAL，而不是被正常析构的 final Flush
    // 转换成 SST 后再误称为 WAL replay 覆盖。
    if (argc == 3 && std::string(argv[1]) == "--recovery-wal-child") {
        lsm::Options child_opt;
        child_opt.db_path = argv[2];
        child_opt.memtable_bytes = 64ull * 1024 * 1024;
        child_opt.memtable_entries = 100000;
        child_opt.level0_trigger = 100;
        child_opt.sync_wal = false;
        lsm::DB child(child_opt);
        lsm::WriteOptions durable;
        durable.sync = true;
        for (int i = 0; i < 24; ++i) {
            const std::string key = "recovery-metric-key-" + std::to_string(i);
            const std::string value = "recovery-metric-value-" + std::to_string(i);
            if (!child.Put(key, value, durable).ok()) std::_Exit(2);
        }
        std::fflush(nullptr);
        std::_Exit(0); // 故意绕过析构，保留活动 WAL 与目录现场。
    }
    using namespace std::chrono_literals;

    const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
    const fs::path dir = fs::temp_directory_path() /
        ("lsm_metrics_integration_" + std::to_string(nonce));
    std::error_code ec;
    fs::remove_all(dir, ec);

    lsm::Options opt;
    opt.db_path = dir.string();
    opt.memtable_bytes = 32 * 1024;
    opt.memtable_entries = 32;
    opt.level0_trigger = 2;
    opt.flush_threads = 1;
    opt.compaction_threads = 1;
    opt.max_parallel_compactions = 1;
    opt.parallel_flush_builders = 2;
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 10000;
    opt.wal_bytes_per_sync = 1;
    opt.collect_write_path_stats = true;
    opt.write_path_stats_sample_every = 1;

    {
        lsm::DB db(opt);

        // 大于 memtable 阈值的确定性负载会轮转多个 immutable，
        // 由后台调度器实际执行 Flush；L0 trigger=2 会实际触发 Compaction。
        for (int i = 0; i < 256; ++i) {
            const std::string key = "metrics-key-" + std::to_string(i);
            const std::string value(512, static_cast<char>('a' + (i % 26)));
            const lsm::Status st = db.Put(key, value);
            REQUIRE_METRIC(st.ok());
        }

        // 单次显式 Sync 强制经过 WAL durable-boundary → MANIFEST 元数据回调。
        lsm::WriteOptions sync_options;
        sync_options.sync = true;
        REQUIRE_METRIC(db.Put("metrics-sync-boundary", "durable", sync_options).ok());

        // 先只依靠写入压力触发后台维护；在取得后台阶段证据前，
        // 严禁调用前台 Flush()/Compact()，避免前台计时污染后台覆盖证明。
        // 同时要求输出构建/Finish 有真实调用，排除仅启动了空任务或 trivial move。
        const auto deadline = std::chrono::steady_clock::now() + 20s;
        lsm::Stats stats;
        const auto background_stages_executed = [](const lsm::Stats& value) {
            return value.flush_tasks_submitted > 0 &&
                value.flush_tasks_started > 0 &&
                value.scheduler_flush_tasks > 0 &&
                value.flushes > 0 &&
                value.write_path.flush_builder_open.calls > 0 &&
                value.write_path.flush_finish.calls > 0 &&
                value.compaction_tasks_submitted > 0 &&
                value.compaction_tasks_started > 0 &&
                value.scheduler_compaction_tasks > 0 &&
                value.compactions > 0 &&
                value.write_path.compaction_output_build.eligible_calls > 0 &&
                value.write_path.compaction_output_build.calls > 0 &&
                value.write_path.compaction_output_finish.calls > 0;
        };
        do {
            stats = db.GetStats();
            if (background_stages_executed(stats)) break;
            std::this_thread::sleep_for(10ms);
        } while (std::chrono::steady_clock::now() < deadline);

        stats = db.GetStats();
        // 在任何前台 Flush/Compact 之前先独立证明后台任务真实执行了
        // 内容构建、Finish 与 Compaction 输出；这份证据不受后续前台调用污染。
        REQUIRE_METRIC(background_stages_executed(stats));

        // compaction_latency 定义为 CompactLocked 同步轮次时延，不是后台
        // scheduler task 的 wall time；后台任务另由 compaction_run/子阶段计时。
        // 此处仅为该同步直方图制造真实样本，后台覆盖证明已经先行完成。
        REQUIRE_METRIC(db.Flush().ok());
        REQUIRE_METRIC(db.Compact().ok());

        // 单独走一次无预取的 SST 顺序迭代器，覆盖同步直接读取分支；
        // Compaction 默认可走异步预取，不能只靠其 trailer 读取证明该分支。
        std::string iterator_sst;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.path().extension() == ".sst") {
                iterator_sst = entry.path().string();
                break;
            }
        }
        REQUIRE_METRIC(!iterator_sst.empty());
        auto iterator_reader = lsm::TableReader::Open(iterator_sst, nullptr, false, false);
        REQUIRE_METRIC(iterator_reader != nullptr);
        if (iterator_reader) {
            lsm::TableReader::Iterator iterator(iterator_reader.get());
            while (iterator.Valid()) iterator.Next();
            REQUIRE_METRIC(iterator.status().ok());
        }

        // GetStats 是逐字段 relaxed 读取的弱一致快照。任务的 eligible
        // 与 sample 分别在计时器构造/析构时递增，单次并发快照可短暂不相等。
        // 前台操作返回后等待队列与在途任务排空，并等待全采样字段收敛，
        // 再验证 calls == eligible_calls；不把瞬时快照撕裂误判成采样丢失。
        const auto settled_deadline = std::chrono::steady_clock::now() + 20s;
        const auto samples_complete = [](const lsm::Stats& value) {
            const auto histogram_complete = [](const lsm::LatencyHistogramSnapshot& h) {
                return h.sampling_interval == 1 && h.count == h.eligible_count &&
                    !h.count_overflow && !h.eligible_count_overflow && !h.total_ns_overflow;
            };
            const auto duration_complete = [](const lsm::DurationSnapshot& d) {
                return d.sampling_interval == 1 && d.calls == d.eligible_calls &&
                    !d.total_ns_overflow && !d.calls_overflow && !d.eligible_calls_overflow &&
                    !d.mixed_sampling_intervals;
            };
            return histogram_complete(value.write_path.write_latency) &&
                histogram_complete(value.write_path.flush_mutex_wait_latency) &&
                histogram_complete(value.write_path.flush_mutex_hold_latency) &&
                histogram_complete(value.write_path.compaction_mutex_wait_latency) &&
                histogram_complete(value.write_path.compaction_mutex_hold_latency) &&
                histogram_complete(value.write_path.flush_latency) &&
                histogram_complete(value.write_path.flush_build_latency) &&
                histogram_complete(value.write_path.compaction_latency) &&
                duration_complete(value.write_path.wal_group_commit_wait) &&
                duration_complete(value.write_path.wal_encode) &&
                duration_complete(value.write_path.wal_metadata_commit) &&
                duration_complete(value.write_path.flush_builder_open) &&
                duration_complete(value.write_path.flush_iterate_add) &&
                duration_complete(value.write_path.flush_finish) &&
                duration_complete(value.write_path.flush_file_sync) &&
                duration_complete(value.write_path.flush_directory_sync) &&
                duration_complete(value.write_path.flush_reader_open) &&
                duration_complete(value.write_path.flush_manifest_commit) &&
                duration_complete(value.write_path.flush_publish) &&
                duration_complete(value.write_path.flush_reclaim) &&
                duration_complete(value.write_path.compaction_plan) &&
                duration_complete(value.write_path.compaction_prepare) &&
                duration_complete(value.write_path.compaction_run) &&
                duration_complete(value.write_path.compaction_input_read) &&
                duration_complete(value.write_path.compaction_merge_pipeline) &&
                duration_complete(value.write_path.compaction_output_open) &&
                duration_complete(value.write_path.compaction_output_build) &&
                duration_complete(value.write_path.compaction_output_sync) &&
                duration_complete(value.write_path.compaction_commit) &&
                duration_complete(value.write_path.compaction_directory_sync) &&
                duration_complete(value.write_path.compaction_reader_open) &&
                duration_complete(value.write_path.compaction_manifest_commit) &&
                duration_complete(value.write_path.compaction_reclaim) &&
                duration_complete(value.write_path.compaction_output_finish) &&
                duration_complete(value.write_path.capacity_wait) &&
                duration_complete(value.write_path.write_lock_wait) &&
                duration_complete(value.write_path.wal_append) &&
                duration_complete(value.write_path.memtable_lock_wait) &&
                duration_complete(value.write_path.memtable_add) &&
                duration_complete(value.write_path.rotation) &&
                duration_complete(value.write_path.wal_cas_batch_wait) &&
                duration_complete(value.write_path.checkpoint_gate_wait) &&
                duration_complete(value.write_path.completion_prepare) &&
                duration_complete(value.write_path.completion_publish) &&
                duration_complete(value.write_path.completion_lock_wait) &&
                duration_complete(value.write_path.write_batch_accounting) &&
                duration_complete(value.write_path.read_your_writes_publish) &&
                duration_complete(value.write_path.memtable_key_encode) &&
                duration_complete(value.write_path.memtable_shard_lock_wait) &&
                duration_complete(value.write_path.memtable_skiplist_search) &&
                duration_complete(value.write_path.memtable_skiplist_node_create) &&
                duration_complete(value.write_path.memtable_skiplist_node_link) &&
                duration_complete(value.write_path.memtable_skiplist_random_height) &&
                duration_complete(value.write_path.memtable_skiplist_node_initialize) &&
                duration_complete(value.write_path.memtable_skiplist_node_copy) &&
                duration_complete(value.write_path.memtable_skiplist_accounting) &&
                duration_complete(value.write_path.memtable_arena_fast_allocate) &&
                duration_complete(value.write_path.memtable_arena_standard_block_allocate) &&
                duration_complete(value.write_path.memtable_arena_large_object_allocate) &&
                duration_complete(value.write_path.memtable_flat_chunk_allocate) &&
                duration_complete(value.write_path.memtable_meta_lock_wait) &&
                duration_complete(value.write_path.memtable_meta_append) &&
                duration_complete(value.write_path.memtable_flat_record_append) &&
                duration_complete(value.write_path.memtable_flat_run_merge) &&
                duration_complete(value.write_path.memtable_flat_snapshot_publish) &&
                duration_complete(value.write_path.memtable_flat_index_accounting) &&
                duration_complete(value.write_path.rotation_lock_wait) &&
                duration_complete(value.write_path.rotation_prepare) &&
                duration_complete(value.write_path.rotation_commit) &&
                duration_complete(value.write_path.flush_schedule_submit) &&
                duration_complete(value.write_path.compaction_schedule_submit) &&
                duration_complete(value.write_path.wal_cas_node_acquire) &&
                duration_complete(value.write_path.wal_cas_node_recycle) &&
                duration_complete(value.write_path.wal_cas_enqueue_reserve) &&
                duration_complete(value.write_path.wal_cas_enqueue_link) &&
                duration_complete(value.write_path.wal_cas_queue_drain) &&
                duration_complete(value.write_path.wal_cas_batch_assemble) &&
                duration_complete(value.write_path.wal_io_mutex_wait) &&
                duration_complete(value.write_path.wal_batch_buffer_build) &&
                duration_complete(value.write_path.wal_prepare_write) &&
                duration_complete(value.write_path.wal_durable_boundary) &&
                duration_complete(value.write_path.capacity_fast_check) &&
                duration_complete(value.write_path.capacity_stop_wait) &&
                duration_complete(value.write_path.capacity_slowdown_wait) &&
                duration_complete(value.write_path.capacity_compaction_backlog_wait) &&
                duration_complete(value.write_path.capacity_mutex_wait) &&
                duration_complete(value.write_path.capacity_recheck_lock_wait) &&
                duration_complete(value.write_path.completion_prepare_lock_wait) &&
                duration_complete(value.write_path.completion_prepare_reserve) &&
                duration_complete(value.write_path.completion_range_update) &&
                duration_complete(value.write_path.ryw_cache_miss_lock_wait) &&
                duration_complete(value.write_path.rotation_write_lock_wait) &&
                duration_complete(value.write_path.rotation_memtable_lock_wait) &&
                duration_complete(value.write_path.rotation_file_number_lock_wait) &&
                duration_complete(value.write_path.memtable_global_accounting) &&
                duration_complete(value.write_path.memtable_flat_global_accounting) &&
                duration_complete(value.write_path.write_commit_accounting) &&
                duration_complete(value.write_path.wal_cas_hole_wait) &&
                duration_complete(value.write_path.write_lock_hold) &&
                duration_complete(value.write_path.memtable_lock_hold) &&
                duration_complete(value.write_path.completion_lock_hold);
        };
        bool settled = false;
        do {
            stats = db.GetStats();
            settled = stats.flush_backlog_depth == 0 &&
                stats.compaction_backlog_depth == 0 &&
                stats.flush_tasks_inflight == 0 &&
                stats.compaction_tasks_inflight == 0 &&
                stats.flush_tasks_submitted == stats.flush_tasks_started &&
                stats.flush_tasks_started == stats.scheduler_flush_tasks &&
                stats.compaction_tasks_submitted == stats.compaction_tasks_started &&
                stats.compaction_tasks_started == stats.scheduler_compaction_tasks &&
                samples_complete(stats);
            if (settled) break;
            std::this_thread::sleep_for(1ms);
        } while (std::chrono::steady_clock::now() < settled_deadline);
        REQUIRE_METRIC(settled);
        // 验证 benchmark 共用的排空辅助：弱一致轮询稳定后仍必须由静止快照复核。
        lsm::Stats quiescent_stats;
        REQUIRE_METRIC(bench::WaitForMaintenanceIdle(
            db, "metrics-integration final", &quiescent_stats, 5s));
        // Stats 的聚合快照始终弱一致；只有各个计时字段可独立标记静止采样。
        REQUIRE_METRIC(quiescent_stats.weakly_consistent);
        REQUIRE_METRIC(bench::IsMaintenanceIdle(quiescent_stats));
        REQUIRE_METRIC(!quiescent_stats.write_path.write_latency.weakly_consistent);
        REQUIRE_METRIC(quiescent_stats.write_path.write_latency.quiescent_snapshot);
        // 本测试开启预算 WAL 刷盘；SyncLoop 仍是独立计时生产者，
        // GetStats(true) 不得把 WAL 子字段强行标成静止快照。
        REQUIRE_METRIC(quiescent_stats.write_path.wal_prepare_write.weakly_consistent);
        REQUIRE_METRIC(!quiescent_stats.write_path.wal_prepare_write.quiescent_snapshot);
        REQUIRE_METRIC(quiescent_stats.write_path.wal_durable_boundary.weakly_consistent);
        REQUIRE_METRIC(!quiescent_stats.write_path.wal_durable_boundary.quiescent_snapshot);
        REQUIRE_METRIC(stats.write_path_stats_enabled);
        REQUIRE_METRIC(stats.flush_tasks_submitted == stats.flush_tasks_started);
        REQUIRE_METRIC(stats.flush_tasks_started == stats.scheduler_flush_tasks);
        REQUIRE_METRIC(stats.compaction_tasks_submitted == stats.compaction_tasks_started);
        REQUIRE_METRIC(stats.compaction_tasks_started == stats.scheduler_compaction_tasks);

        std::string write_path_property;
        REQUIRE_METRIC(db.GetProperty("lsm.write-path", &write_path_property).ok());
        REQUIRE_METRIC(write_path_property.find("schema=6") != std::string::npos);
        REQUIRE_METRIC(write_path_property.find("write_path_stats_enabled=1") != std::string::npos);
        REQUIRE_METRIC(write_path_property.find("wal_manifest_boundary_batches=") != std::string::npos);
        REQUIRE_METRIC(write_path_property.find("wal_manifest_edit_attempts=") != std::string::npos);
        REQUIRE_METRIC(write_path_property.find("wal_manifest_batch_wait_us=0") != std::string::npos);
        REQUIRE_METRIC(write_path_property.find("wal_manifest_batch_wait_calls=") != std::string::npos);
        const char* histogram_ratio_properties[] = {
            "write_latency_sampling_ratio",
            "flush_latency_sampling_ratio",
            "flush_build_latency_sampling_ratio",
            "compaction_latency_sampling_ratio"
        };
        for (const char* prefix : histogram_ratio_properties) {
            const std::string name(prefix);
            REQUIRE_METRIC(write_path_property.find(name + "_available=0\n") != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(name + "=0.000000\n") != std::string::npos);
        }
        // GetStats(true) 已在维护排空后取得静止直方图，正向验证 P95
        // 可计算；但 GetProperty 内部调用默认 GetStats()，必须拒绝弱快照分位数。
        REQUIRE_METRIC(quiescent_stats.write_path.write_latency.count > 0);
        REQUIRE_METRIC(quiescent_stats.write_path.write_latency.PercentileBounds(95).available);
        const char* weak_snapshot_percentiles[] = {
            "write_latency_p50_approx",
            "write_latency_p95_approx",
            "write_latency_p99_approx",
            "flush_latency_p95_approx",
            "flush_build_latency_p95_approx",
            "compaction_latency_p95_approx"
        };
        for (const char* prefix : weak_snapshot_percentiles) {
            REQUIRE_METRIC(write_path_property.find(
                std::string(prefix) + "_available=0\n") != std::string::npos);
        }

        const char* duration_properties[] = {
            "capacity_wait",
            "write_lock_wait",
            "wal_append_total_inclusive",
            "memtable_lock_wait",
            "memtable_add",
            "rotation",
            "wal_group_commit_wait",
            "wal_cas_batch_wait",
            "wal_encode",
            "wal_metadata_commit",
            "flush_builder_open",
            "flush_iterate_add",
            "flush_finish",
            "flush_file_sync",
            "flush_directory_sync",
            "flush_reader_open",
            "flush_manifest_commit",
            "flush_publish",
            "flush_reclaim",
            "compaction_plan",
            "compaction_prepare",
            "compaction_run_task_inclusive",
            "compaction_input_read",
            "compaction_merge_pipeline_inclusive",
            "compaction_output_open",
            "compaction_output_build",
            "compaction_output_finish",
            "compaction_output_sync",
            "compaction_commit_inclusive",
            "compaction_directory_sync",
            "compaction_reader_open",
            "compaction_manifest_commit",
            "compaction_reclaim",
            "checkpoint_gate_wait",
            "completion_prepare",
            "completion_publish",
            "completion_lock_wait",
            "write_batch_accounting",
            "read_your_writes_publish",
            "memtable_key_encode",
            "memtable_shard_lock_wait",
            "memtable_skiplist_search",
            "memtable_skiplist_node_create",
            "memtable_skiplist_node_link",
            "memtable_skiplist_random_height",
            "memtable_skiplist_node_initialize",
            "memtable_skiplist_node_copy",
            "memtable_skiplist_accounting",
            "memtable_arena_fast_allocate",
            "memtable_arena_standard_block_allocate",
            "memtable_arena_large_object_allocate",
            "memtable_flat_chunk_allocate",
            "memtable_meta_lock_wait",
            "memtable_meta_append",
            "memtable_flat_record_append",
            "memtable_flat_run_merge",
            "memtable_flat_snapshot_publish",
            "memtable_flat_index_accounting",
            "rotation_lock_wait",
            "rotation_prepare",
            "rotation_commit",
            "flush_schedule_submit",
            "compaction_schedule_submit",
            "wal_cas_node_acquire",
            "wal_cas_node_recycle",
            "wal_cas_enqueue_reserve",
            "wal_cas_enqueue_link",
            "wal_cas_queue_drain",
            "wal_cas_batch_assemble",
            "wal_io_mutex_wait",
            "wal_batch_buffer_build",
            "wal_prepare_write",
            "wal_durable_boundary",
            "capacity_fast_check",
            "capacity_stop_wait",
            "capacity_slowdown_wait",
            "capacity_compaction_backlog_wait",
            "capacity_mutex_wait",
            "capacity_recheck_lock_wait",
            "completion_prepare_lock_wait",
            "completion_prepare_reserve",
            "completion_range_update",
            "ryw_cache_miss_lock_wait",
            "rotation_write_lock_wait",
            "rotation_memtable_lock_wait",
            "rotation_file_number_lock_wait",
            "memtable_global_accounting",
            "memtable_flat_global_accounting",
            "write_commit_accounting",
            "wal_cas_hole_wait",
            "write_lock_hold",
            "memtable_lock_hold",
            "completion_lock_hold"
        };
        REQUIRE_METRIC(sizeof(duration_properties) / sizeof(duration_properties[0]) == 93);
        for (const char* prefix : duration_properties) {
            const std::string calls_key = std::string(prefix) + "_calls=";
            const std::string sampled_calls_key = std::string(prefix) + "_sampled_calls=";
            const std::string sampled_total_key = std::string(prefix) + "_sampled_total_ns=";
            const std::string sampled_avg_key = std::string(prefix) + "_sampled_avg_ns=";
            const std::string sampled_avg_available_key =
                std::string(prefix) + "_sampled_avg_available=";
            const std::string eligible_key = std::string(prefix) + "_eligible_calls=";
            const std::string interval_key = std::string(prefix) + "_sampling_interval=";
            const std::string weak_key = std::string(prefix) + "_weakly_consistent=1\n";
            const std::string estimate_available_key =
                std::string(prefix) + "_estimated_total_ns_available=0\n";
            REQUIRE_METRIC(write_path_property.find(calls_key) != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(sampled_calls_key) != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(sampled_total_key) != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(sampled_avg_key) != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(sampled_avg_available_key) != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(eligible_key) != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(interval_key) != std::string::npos);
            REQUIRE_METRIC(write_path_property.find(weak_key) != std::string::npos);
            // GetProperty 使用普通 weak snapshot；禁止把不可外推的估算值伪装成 0ns 真值。
            REQUIRE_METRIC(write_path_property.find(estimate_available_key) != std::string::npos);
        }

        std::string pending_property;
        REQUIRE_METRIC(db.GetProperty("lsm.pending", &pending_property).ok());
        for (const char* key : {
            "schema=3", "write_path_stats_enabled=1",
            "flush_queued_tasks=", "flush_backlog_queued_plus_running=",
            "flush_tasks_submitted=", "flush_tasks_started=", "flush_tasks_completed=",
            "flush_tasks_running=", "flush_queue_wait_ns=", "flush_queue_oldest_age_ns=",
            "flush_inflight_oldest_age_ns=", "compaction_queued_tasks=",
            "compaction_backlog_queued_plus_running=", "compaction_tasks_submitted=",
            "compaction_tasks_started=", "compaction_tasks_completed=",
            "compaction_tasks_running=", "compaction_queue_wait_ns=",
            "compaction_queue_oldest_age_ns=", "compaction_inflight_oldest_age_ns="
        }) {
            REQUIRE_METRIC(pending_property.find(key) != std::string::npos);
        }

        REQUIRE_METRIC(stats.weakly_consistent);
        REQUIRE_METRIC(stats.recovery_metrics_available);
        REQUIRE_METRIC(stats.recovery_total_ns > 0);
        REQUIRE_METRIC(stats.recovery_manifest_ns > 0);
        REQUIRE_METRIC(stats.recovery_wal_scan_ns > 0);
        REQUIRE_METRIC(stats.recovery_wal_records_applied <= stats.recovery_wal_records_scanned);
        REQUIRE_METRIC(stats.puts >= 257);
        REQUIRE_METRIC(stats.write_calls >= 257);
        REQUIRE_METRIC(stats.write_calls == stats.write_successes + stats.write_failures);
        REQUIRE_METRIC(stats.write_successes == stats.write_calls);
        REQUIRE_METRIC(stats.write_failures == 0);
        REQUIRE_METRIC(stats.flushes > 0);
        REQUIRE_METRIC(stats.compactions > 0);
        // Compaction 的 SST 顺序迭代器绕过 ReadBlock/cache；必须单独证明
        // 逻辑块读取与迭代器实际文件读取请求均进入 I/O 计数。
        REQUIRE_METRIC(stats.block_reads > 0);
        REQUIRE_METRIC(stats.block_read_bytes > 0);
        REQUIRE_METRIC(stats.iterator_direct_read_calls > 0);
        REQUIRE_METRIC(stats.iterator_direct_read_bytes > 0);

        // 延迟直方图：全采样间隔为 1，实际样本必须覆盖所有 eligible 调用。
        REQUIRE_METRIC(stats.write_path.write_latency.eligible_count >= 257);
        REQUIRE_METRIC(stats.write_path.write_latency.count ==
            stats.write_path.write_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.write_latency.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.write_latency.ObservedSamplingRatio() == 1.0);
        REQUIRE_METRIC(stats.write_path.capacity_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.capacity_wait.calls == stats.write_path.capacity_wait.eligible_calls);
        REQUIRE_METRIC(stats.write_path.write_lock_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.write_lock_wait.calls == stats.write_path.write_lock_wait.eligible_calls);
        REQUIRE_METRIC(stats.write_path.write_lock_hold.calls > 0);
        REQUIRE_METRIC(stats.write_path.write_lock_hold.calls == stats.write_path.write_lock_hold.eligible_calls);
        REQUIRE_METRIC(stats.write_path.completion_lock_hold.calls > 0);
        REQUIRE_METRIC(stats.write_path.completion_lock_hold.calls == stats.write_path.completion_lock_hold.eligible_calls);
        REQUIRE_METRIC(stats.write_path.flush_mutex_hold_ns > 0);
        REQUIRE_METRIC(stats.write_path.compaction_lock_hold_ns > 0);
        REQUIRE_METRIC(stats.write_path.flush_mutex_wait_latency.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.flush_mutex_hold_latency.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.compaction_mutex_wait_latency.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.compaction_mutex_hold_latency.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.flush_mutex_wait_latency.eligible_count > 0);
        REQUIRE_METRIC(stats.write_path.flush_mutex_hold_latency.eligible_count > 0);
        REQUIRE_METRIC(stats.write_path.compaction_mutex_wait_latency.eligible_count > 0);
        REQUIRE_METRIC(stats.write_path.compaction_mutex_hold_latency.eligible_count > 0);
        REQUIRE_METRIC(stats.write_path.flush_mutex_wait_latency.count == stats.write_path.flush_mutex_wait_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.flush_mutex_hold_latency.count == stats.write_path.flush_mutex_hold_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.compaction_mutex_wait_latency.count == stats.write_path.compaction_mutex_wait_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.compaction_mutex_hold_latency.count == stats.write_path.compaction_mutex_hold_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.wal_append.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_append.calls == stats.write_path.wal_append.eligible_calls);
        REQUIRE_METRIC(stats.write_path.memtable_add.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_add.calls == stats.write_path.memtable_add.eligible_calls);
        REQUIRE_METRIC(stats.write_path.rotation.calls > 0);
        REQUIRE_METRIC(stats.write_path.rotation.calls == stats.write_path.rotation.eligible_calls);
        REQUIRE_METRIC(stats.write_path.capacity_fast_check.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_key_encode.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_shard_lock_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_skiplist_search.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_skiplist_node_create.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_skiplist_node_link.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_skiplist_random_height.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_skiplist_node_initialize.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_skiplist_node_copy.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_skiplist_accounting.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_arena_fast_allocate.calls > 0);
        REQUIRE_METRIC(stats.write_path.skiplist_node_allocations >= stats.puts);
        REQUIRE_METRIC(stats.write_path.skiplist_node_bytes > 0);
        REQUIRE_METRIC(stats.write_path.skiplist_search_steps > 0);
        REQUIRE_METRIC(stats.write_path.skiplist_comparisons > 0);
        REQUIRE_METRIC(stats.write_path.completion_prepare.calls > 0);
        REQUIRE_METRIC(stats.write_path.completion_prepare_lock_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.completion_prepare_reserve.calls > 0);
        REQUIRE_METRIC(stats.write_path.completion_publish.calls > 0);
        REQUIRE_METRIC(stats.write_path.completion_lock_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.completion_range_update.calls > 0);
        REQUIRE_METRIC(stats.write_path.ryw_cache_miss_lock_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.write_commit_accounting.calls > 0);
        REQUIRE_METRIC(stats.write_path.memtable_global_accounting.calls > 0);
        REQUIRE_METRIC(stats.write_path.write_loop_attempts >= stats.puts);
        REQUIRE_METRIC(stats.write_path.ryw_cache_hits + stats.write_path.ryw_cache_misses > 0);
        REQUIRE_METRIC(stats.write_path.rotation_write_lock_wait.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.rotation_memtable_lock_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.rotation_file_number_lock_wait.calls > 0);
        // 后台分布采样是全采样；每个分布都要报告 eligible 与真实样本数。
        REQUIRE_METRIC(stats.write_path.flush_latency.eligible_count > 0);
        REQUIRE_METRIC(stats.write_path.flush_latency.count == stats.write_path.flush_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.flush_latency.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.flush_build_latency.eligible_count > 0);
        REQUIRE_METRIC(stats.write_path.flush_build_latency.count ==
            stats.write_path.flush_build_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.flush_build_latency.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.compaction_latency.eligible_count > 0);
        REQUIRE_METRIC(stats.write_path.compaction_latency.count ==
            stats.write_path.compaction_latency.eligible_count);
        REQUIRE_METRIC(stats.write_path.compaction_latency.sampling_interval == 1);

        // WAL：编码/CRC 与 durable metadata 提交分开计数；Append/Sync 仍使用
        // WAL 自身的 queue_wait / append_io / sync 累计字段。
        REQUIRE_METRIC(stats.write_path.wal_encode.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_encode.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.wal_encode.calls ==
            stats.write_path.wal_encode.eligible_calls);
        REQUIRE_METRIC(stats.write_path.wal_metadata_commit.calls > 0);
        // 默认 WAL CAS 路径：验证从节点准备、队列预留/链接到 drain 和 I/O 锁均真实经过。
        REQUIRE_METRIC(stats.write_path.wal_cas_node_acquire.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_cas_node_recycle.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_cas_enqueue_reserve.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_cas_enqueue_link.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_cas_queue_drain.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_cas_batch_assemble.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_io_mutex_wait.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_durable_boundary.calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_cas_pool_hits +
            stats.write_path.wal_cas_pool_misses >= stats.puts);
        // 完成等待自旋可能严格为 0（本测试大部分请求由当前线程直接担任 leader）；
        // 该值作为诊断工作量展示，不要求每种调度下都强制触发。
        REQUIRE_METRIC(stats.write_path.wal_append_io_ns > 0);
        REQUIRE_METRIC(stats.write_path.wal_append_io_calls > 0);
        // 预算模式会先 Flush 排空用户态缓冲，再由后台 Sync 持久化；
        // 两个计时器独立，不能把 Flush 时间并入 fsync。
        REQUIRE_METRIC(stats.write_path.wal_flush_to_os_ns > 0);
        REQUIRE_METRIC(stats.write_path.wal_flush_to_os_calls > 0);
        REQUIRE_METRIC(stats.write_path.wal_sync_ns > 0);
        REQUIRE_METRIC(stats.write_path.wal_sync_calls > 0);

        // Flush：以下断言分别证明真实的内容构建、Finish、文件 Sync、目录 Sync、
        // reader 打开、MANIFEST 提交、SuperVersion 发布和 WAL 回收已执行。
        REQUIRE_METRIC(stats.write_path.flush_builder_open.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_iterate_add.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_finish.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_file_sync.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_directory_sync.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_reader_open.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_manifest_commit.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_publish.calls > 0);
        REQUIRE_METRIC(stats.write_path.flush_reclaim.calls > 0);

        // Compaction：Prepare/Run/Commit 与 Commit 子阶段均需真实执行，
        // trivial move 不能代替本测试要求的输入归并和输出生成。
        REQUIRE_METRIC(stats.write_path.compaction_plan.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_prepare.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_run.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_input_read.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_input_read.sampling_interval == 1);
        REQUIRE_METRIC(stats.write_path.compaction_input_read.calls ==
            stats.write_path.compaction_input_read.eligible_calls);
        REQUIRE_METRIC(stats.write_path.compaction_merge_pipeline.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_output_open.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_output_build.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_output_build.calls ==
            stats.write_path.compaction_output_build.eligible_calls);
        REQUIRE_METRIC(stats.write_path.compaction_output_finish.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_output_finish.calls ==
            stats.write_path.compaction_output_finish.eligible_calls);
        REQUIRE_METRIC(stats.write_path.compaction_output_sync.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_commit.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_directory_sync.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_reader_open.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_manifest_commit.calls > 0);
        REQUIRE_METRIC(stats.write_path.compaction_reclaim.calls > 0);

        // 后台任务必须在调度器中真实提交并开始，不能用前台 Flush/Compact
        // 的成功返回伪装后台 profile 已覆盖。
        REQUIRE_METRIC(stats.flush_tasks_submitted > 0);
        REQUIRE_METRIC(stats.flush_tasks_started > 0);
        REQUIRE_METRIC(stats.scheduler_flush_tasks > 0);
        REQUIRE_METRIC(stats.compaction_tasks_submitted > 0);
        REQUIRE_METRIC(stats.compaction_tasks_started > 0);
        REQUIRE_METRIC(stats.scheduler_compaction_tasks > 0);
        // 静止且 backlog/inflight 已归零后，已接受任务必须全部进入并完成；
        // 这些等式只在排空窗口成立，不能套用到普通弱一致快照。
        REQUIRE_METRIC(stats.flush_tasks_submitted == stats.flush_tasks_started);
        REQUIRE_METRIC(stats.flush_tasks_started == stats.scheduler_flush_tasks);
        REQUIRE_METRIC(stats.compaction_tasks_submitted == stats.compaction_tasks_started);
        REQUIRE_METRIC(stats.compaction_tasks_started == stats.scheduler_compaction_tasks);

    }

    // 第二套库只验证 append-only Flat MemTable 的写入子阶段；不触发 Flush，
    // 避免后台回收/归并改变本次写入快照。Flat Add 由 DB 的 memtable_mu_ 串行保护。
    const fs::path flat_dir = dir.string() + "_flat";
    fs::remove_all(flat_dir, ec);
    {
        lsm::Options flat_opt;
        flat_opt.db_path = flat_dir.string();
        flat_opt.memtable_type = lsm::MemTableType::kAppendOnlySimd;
        flat_opt.memtable_bytes = 64ull * 1024 * 1024;
        flat_opt.memtable_entries = 100000;
        flat_opt.sync_wal = false;
        flat_opt.collect_write_path_stats = true;
        flat_opt.write_path_stats_sample_every = 1;
        lsm::DB flat_db(flat_opt);
        for (int i = 0; i < 512; ++i) {
            const std::string key = "flat-metrics-key-" + std::to_string(i);
            REQUIRE_METRIC(flat_db.Put(key, std::string(96, 'f')).ok());
        }
        const auto flat_stats = flat_db.GetStats();
        REQUIRE_METRIC(flat_stats.puts == 512);
        REQUIRE_METRIC(flat_stats.write_path.memtable_flat_record_append.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_flat_chunk_allocate.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.flat_chunk_bytes > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_flat_run_merge.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_flat_snapshot_publish.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_flat_index_accounting.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_flat_global_accounting.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.flat_chunk_allocations > 0);
        REQUIRE_METRIC(flat_stats.write_path.flat_run_merge_records > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_key_encode.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_lock_hold.calls > 0);
        REQUIRE_METRIC(flat_stats.write_path.memtable_lock_hold.calls ==
            flat_stats.write_path.memtable_lock_hold.eligible_calls);
    }
    fs::remove_all(flat_dir, ec);

    // 放大每个 SkipList shard 的数据量，稳定触发 Arena 新标准块和大对象分配慢路径。
    const fs::path arena_dir = dir.string() + "_arena";
    fs::remove_all(arena_dir, ec);

    // 请求级错误计数必须按一次 DB 写 API 调用归因，并保留 Status 错误类别。
    // 主库已关闭，使用只读工厂重开同一目录，触发确定性的 IOError。
    {
        auto read_only = lsm::DB::OpenReadOnly(opt);
        REQUIRE_METRIC(read_only != nullptr);
        const lsm::Status rejected = read_only->Put("read-only-rejected", "value");
        REQUIRE_METRIC(!rejected.ok());
        REQUIRE_METRIC(rejected.code() == lsm::Code::kIOError);
        const auto read_only_stats = read_only->GetStats();
        REQUIRE_METRIC(read_only_stats.write_calls == 1);
        REQUIRE_METRIC(read_only_stats.write_successes == 0);
        REQUIRE_METRIC(read_only_stats.write_failures == 1);
        REQUIRE_METRIC(read_only_stats.write_error_io == 1);
    }
    fs::remove_all(dir, ec);
    {
        lsm::Options arena_opt;
        arena_opt.db_path = arena_dir.string();
        arena_opt.memtable_bytes = 256ull * 1024 * 1024;
        arena_opt.memtable_entries = 1000000;
        arena_opt.sync_wal = false;
        arena_opt.collect_write_path_stats = true;
        arena_opt.write_path_stats_sample_every = 1;
        lsm::DB arena_db(arena_opt);
        for (int i = 0; i < 4096; ++i)
            REQUIRE_METRIC(arena_db.Put("arena-small-" + std::to_string(i), std::string(32, 's')).ok());
        for (int i = 0; i < 32; ++i)
            REQUIRE_METRIC(arena_db.Put("arena-large-" + std::to_string(i), std::string(2048, 'L')).ok());
        const auto arena_stats = arena_db.GetStats();
        REQUIRE_METRIC(arena_stats.puts == 4128);
        REQUIRE_METRIC(arena_stats.write_path.memtable_arena_standard_block_allocate.calls > 0);
        REQUIRE_METRIC(arena_stats.write_path.memtable_arena_large_object_allocate.calls > 0);
        REQUIRE_METRIC(arena_stats.write_path.arena_standard_blocks > 0);
        REQUIRE_METRIC(arena_stats.write_path.arena_large_objects > 0);
        REQUIRE_METRIC(arena_stats.write_path.arena_standard_block_bytes > 0);
        REQUIRE_METRIC(arena_stats.write_path.arena_large_object_bytes > 0);
    }
    fs::remove_all(arena_dir, ec);

    // 测量开关必须真正关闭热路径计时与工作量计数；采样间隔 0 则只保留 eligible。
    const fs::path disabled_dir = dir.string() + "_measurement_disabled";
    fs::remove_all(disabled_dir, ec);
    {
        lsm::Options disabled_opt;
        disabled_opt.db_path = disabled_dir.string();
        disabled_opt.sync_wal = false;
        disabled_opt.collect_write_path_stats = false;
        disabled_opt.write_path_stats_sample_every = 1;
        lsm::DB disabled_db(disabled_opt);
        for (int i = 0; i < 32; ++i)
            REQUIRE_METRIC(disabled_db.Put("disabled-" + std::to_string(i), "v").ok());
        const auto disabled_stats = disabled_db.GetStats();
        REQUIRE_METRIC(disabled_stats.write_calls == 0);
        REQUIRE_METRIC(disabled_stats.write_successes == 0);
        REQUIRE_METRIC(disabled_stats.write_failures == 0);
        REQUIRE_METRIC(disabled_stats.write_path.write_latency.count == 0);
        REQUIRE_METRIC(disabled_stats.write_path.write_latency.eligible_count == 0);
        REQUIRE_METRIC(disabled_stats.write_path.memtable_add.calls == 0);
        REQUIRE_METRIC(disabled_stats.write_path.memtable_add.eligible_calls == 0);
        REQUIRE_METRIC(disabled_stats.write_path.write_loop_attempts == 0);
    }
    fs::remove_all(disabled_dir, ec);

    const fs::path count_only_dir = dir.string() + "_measurement_count_only";
    fs::remove_all(count_only_dir, ec);
    {
        lsm::Options count_only_opt;
        count_only_opt.db_path = count_only_dir.string();
        count_only_opt.sync_wal = false;
        count_only_opt.collect_write_path_stats = true;
        count_only_opt.write_path_stats_sample_every = 0;
        lsm::DB count_only_db(count_only_opt);
        for (int i = 0; i < 32; ++i)
            REQUIRE_METRIC(count_only_db.Put("count-only-" + std::to_string(i), "v").ok());
        const auto count_only_stats = count_only_db.GetStats();
        REQUIRE_METRIC(count_only_stats.write_calls == 32);
        REQUIRE_METRIC(count_only_stats.write_successes == 32);
        REQUIRE_METRIC(count_only_stats.write_failures == 0);
        REQUIRE_METRIC(count_only_stats.write_path.capacity_wait.sampling_interval == 0);
        REQUIRE_METRIC(count_only_stats.write_path.capacity_wait.eligible_calls >= 32);
        REQUIRE_METRIC(count_only_stats.write_path.capacity_wait.calls == 0);
        REQUIRE_METRIC(count_only_stats.write_path.memtable_add.sampling_interval == 0);
        REQUIRE_METRIC(count_only_stats.write_path.memtable_add.eligible_calls >= 32);
        REQUIRE_METRIC(count_only_stats.write_path.memtable_add.calls == 0);
    }
    fs::remove_all(count_only_dir, ec);
    // WAL metadata callback 的活动计时器与 DB 轮转累计器必须采用相同采样间隔。
    // 24 次显式同步写会真实触发 durable-boundary -> MANIFEST 元数据回调；
    // 大 MemTable 避免 Flush/WAL generation rotation 引入额外 callback 次数。
    const fs::path stats_disabled_dir = dir.string() + "_disabled_metrics";
    fs::remove_all(stats_disabled_dir, ec);
    {
        lsm::Options stats_disabled_opt;
        stats_disabled_opt.db_path = stats_disabled_dir.string();
        lsm::DB stats_disabled_db(stats_disabled_opt);
        const auto stats_disabled_snapshot = stats_disabled_db.GetStats();
        REQUIRE_METRIC(!stats_disabled_snapshot.write_path_stats_enabled);
        std::string stats_disabled_property;
        REQUIRE_METRIC(stats_disabled_db.GetProperty("lsm.write-path", &stats_disabled_property).ok());
        REQUIRE_METRIC(stats_disabled_property.find("write_path_stats_enabled=0") != std::string::npos);
    }
    fs::remove_all(stats_disabled_dir, ec);

    const fs::path metadata_dir = dir.string() + "_metadata_sampled";
    fs::remove_all(metadata_dir, ec);
    {
        lsm::Options metadata_opt;
        metadata_opt.db_path = metadata_dir.string();
        metadata_opt.memtable_bytes = 64ull * 1024 * 1024;
        metadata_opt.memtable_entries = 100000;
        metadata_opt.level0_trigger = 100;
        metadata_opt.sync_wal = false;
        metadata_opt.collect_write_path_stats = true;
        metadata_opt.write_path_stats_sample_every = 8;
        lsm::DB metadata_db(metadata_opt);
        lsm::WriteOptions explicit_sync;
        explicit_sync.sync = true;
        for (int i = 0; i < 24; ++i) {
            const std::string key = "metadata-sampling-" + std::to_string(i);
            REQUIRE_METRIC(metadata_db.Put(key, "durable", explicit_sync).ok());
        }
        const auto metadata_stats = metadata_db.GetStats();
        const auto& metadata = metadata_stats.write_path.wal_metadata_commit;
        REQUIRE_METRIC(metadata.eligible_calls >= 24);
        REQUIRE_METRIC(metadata.calls > 0);
        REQUIRE_METRIC(metadata.sampling_interval == 8);
        REQUIRE_METRIC(metadata.per_shard_sampling);
        REQUIRE_METRIC(!metadata.mixed_sampling_intervals);
        REQUIRE_METRIC(metadata.calls < metadata.eligible_calls);
    }
    fs::remove_all(metadata_dir, ec);

    // P1-6：使用独立数据库验证非空 WAL 的真实恢复扫描与重放。
    // 大 MemTable/L0 阈值避免写入期间 Flush；每条写入显式 Sync，
    // 关闭后重新打开，确保统计来自构造期 WAL replay，而非空库启动。
    const fs::path recovery_dir = dir.string() + "_nonempty_recovery";
    fs::remove_all(recovery_dir, ec);
    {
        lsm::Options recovery_opt;
        recovery_opt.db_path = recovery_dir.string();
        recovery_opt.memtable_bytes = 64ull * 1024 * 1024;
        recovery_opt.memtable_entries = 100000;
        recovery_opt.level0_trigger = 100;
        recovery_opt.sync_wal = false;
        recovery_opt.collect_write_path_stats = true;
        recovery_opt.write_path_stats_sample_every = 1;
        const std::string child_command = std::string("\"") + argv[0] +
            "\" --recovery-wal-child \"" + recovery_dir.string() + "\"";
        const int child_status = std::system(child_command.c_str());
#ifdef _WIN32
        REQUIRE_METRIC(child_status == 0);
#else
        REQUIRE_METRIC(child_status != -1 && WIFEXITED(child_status) &&
            WEXITSTATUS(child_status) == 0);
#endif

        {
            lsm::DB recovered(recovery_opt);
            const auto recovery = recovered.GetStats();
            REQUIRE_METRIC(recovery.recovery_metrics_available);
            REQUIRE_METRIC(recovery.recovery_total_ns > 0);
            REQUIRE_METRIC(recovery.recovery_manifest_ns > 0);
            REQUIRE_METRIC(recovery.recovery_wal_scan_ns > 0);
            REQUIRE_METRIC(recovery.recovery_wal_replay_ns > 0);
            REQUIRE_METRIC(recovery.recovery_wal_files > 0);
            REQUIRE_METRIC(recovery.recovery_wal_bytes > 0);
            REQUIRE_METRIC(recovery.recovery_wal_records_scanned >= 24);
            REQUIRE_METRIC(recovery.recovery_wal_records_applied >= 24);
            REQUIRE_METRIC(recovery.recovery_wal_records_applied <=
                recovery.recovery_wal_records_scanned);
            for (int i = 0; i < 24; ++i) {
                const std::string key = "recovery-metric-key-" + std::to_string(i);
                const std::string expected = "recovery-metric-value-" + std::to_string(i);
                std::string actual;
                REQUIRE_METRIC(recovered.Get(key, &actual).ok());
                REQUIRE_METRIC(actual == expected);
            }
        }
    }
    fs::remove_all(recovery_dir, ec);
    fs::remove_all(dir, ec);
    return 0;
}

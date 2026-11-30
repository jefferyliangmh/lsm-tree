// ============================================================================
// 文件：write_options.h —— 单次写入选项（生产化 B.2：按批 sync）
//
// 职责：让调用方对「这一批」写入单独指定持久化强度，而不必改动全局 Options。
// 设计借鉴 RocksDB WriteOptions：sync 按批生效，组提交内混合批取最高要求。
//
// 语义：
//   sync=false（默认）：跟随全局 Options::sync_wal。全局 true 则每批 fsync，
//     全局 false 则交给操作系统页缓存（崩溃可能丢最近写入，与现行为一致）。
//   sync=true：强制本批 fsync 后才返回，即便全局 sync_wal=false。
//   有效 sync = write_options.sync || options.sync_wal（取最高持久化要求）。
//
// 组提交交互：多个写者的记录合并成一批时，只要批内任一批要求 sync，整批
//   就 fsync（WAL 内部 pending_sync_ 标志按 OR 累积）。要求 sync 的写者拿到
//   持久化保证；不要求 sync 的写者可能"搭车"被同步，但不会因此降低持久性。
//
// 注意：默认值 false 保证旧调用方（不带 WriteOptions 的重载）行为逐字节不变。
// ============================================================================
#pragma once

namespace lsm {

    // 单次写入（Put/Delete/Write）的可选控制。默认全 false = 跟随全局配置。
    struct WriteOptions {
        // true=本批写入必须 fsync 落盘后才返回（覆盖全局 sync_wal=false）。
        // false=跟随全局 Options::sync_wal。有效 sync = sync || options.sync_wal。
        bool sync = false;
    };

} // namespace lsm
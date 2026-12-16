#pragma once
// ============================================================================
// 文件: tests/test_support.h
// 模块: 测试支撑——文件系统故障注入框架
// 职责: 提供可精确触发一次 I/O 失败的 FileSystem 装饰器，让测试在
//       指定操作点（Append/Sync/Read/Rename/SyncDir 等）注入 IOError，
//       验证引擎的错误传播、状态一致性与恢复路径。
//
// 设计要点:
//   - FaultPlan: 一次性故障计划。Arm 装填（操作点 + 路径子串匹配），
//     Consume 命中即消耗（armed_=false），保证只注入一次——
//     后续操作恢复正常，才能观察"失败后重试/恢复"的行为。
//   - FaultInjectingFileSystem: 装饰真实 FileSystem，所有文件句柄再包一层
//     拦截器；未命中计划的操作原样透传，零行为差异。
//   - ScopedFileSystemOverride: RAII 替换进程默认 FileSystem，
//     作用域结束自动还原，测试间互不污染。
// 注意事项: FaultPlan 用 mutex 保护（后台 flush/compaction 线程也会触发
//           Consume）；目录锁 LockFile/UnlockFile 必须透传（见下方注释）。
// ============================================================================

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <string>
#include <stdexcept>
#include <vector>

#include "lsm/env.h"

namespace test {

// 可注入故障的操作点（对应 FileSystem/WritableFile/RandomAccessFile 接口）。
enum class FaultPoint {
	kAppend,      // 追加写（WAL/SST/MANIFEST 的 Append）
	kAppendAt,    // 定位写（AppendAt）
	kNewAppendableFile, // 打开新的追加写句柄（WAL generation activation）
	kSync,        // 文件落盘（fsync/FlushFileBuffers）
	kRead,        // 随机读
	kDeleteFile,  // 删除文件
	kRenameFile,  // 重命名（CURRENT 原子切换等）
	kSyncDir      // 目录同步（新文件目录项持久化）
};

// A.5 崩溃注入动作：决定命中故障点后的行为。
// 线程安全: 随 FaultPlan 的 mu_ 保护。
enum class FaultAction {
	kError,       // 既有语义：跳过真实 I/O，返回注入 IOError（一次性消耗）
	kKillBefore,  // 崩溃语义：不执行真实 I/O，直接 std::_Exit(3) 终止进程
	kKillAfter,   // 崩溃语义：先执行真实 I/O，成功后立即 std::_Exit(3)
	kKillPartial, // 崩溃语义：Append 只写前一半字节（撕裂写，不 Sync），随后
	              // std::_Exit(3)——模拟"写一半掉电"。仅对 kAppend 有意义。
	kThrowException, // 测试语义：WritableFile::Append 在真实 I/O 前抛出异常。
	kThrowExceptionAfter // 测试语义：Append 完整写入成功后再抛异常，模拟结果不确定。
};

// FaultPlan: 一次性故障计划（装填 → 命中消耗 → 失效）。
// 线程安全: 所有方法持 mu_；前台与后台线程可并发 Consume。
class FaultPlan {
public:
	// 功能: 装填故障。point=目标操作点; path_fragment=路径子串过滤
	//（空串匹配所有路径），只对包含该子串的文件触发。
	// action 默认 kError（既有语义）；A.5 崩溃动作见 FaultAction 注释。
	void Arm(FaultPoint point, std::string path_fragment,
		FaultAction action = FaultAction::kError) {
		ArmAfter(point, std::move(path_fragment), 0, action);
	}

	// Arm after a fixed number of matching operations have passed. This makes
	// it possible to target a later SyncDir in a multi-stage commit protocol.
	void ArmAfter(FaultPoint point, std::string path_fragment, size_t skip_matches,
		FaultAction action = FaultAction::kError) {
		std::lock_guard lock(mu_);
		point_ = point;
		path_fragment_ = std::move(path_fragment);
		action_ = action;
		skip_matches_ = skip_matches;
		armed_ = true;
	}

	// 功能: A.5 崩溃判定——操作点与路径匹配时解除装填并返回崩溃动作；
	//       不匹配或动作为 kError 时返回 kError（调用方继续走 Consume 老路径）。
	// 关键: 与 Consume 一样命中即消耗（一次性）；崩溃动作由调用方在锁外执行
	//      （_Exit 不返回，持锁终止无碍，但语义上先释放更清晰）。
	FaultAction ConsumeCrash(FaultPoint point, const std::string& path) {
		std::lock_guard lock(mu_);
		if (!armed_ || action_ == FaultAction::kError ||
			point_ != point || path.find(path_fragment_) == std::string::npos)
			return FaultAction::kError;
		// The wrapper calls Consume() after this method returns kError;
		// leave the single skip decrement to Consume() to avoid counting the
		// same matching operation twice for non-error actions.
		if (skip_matches_ != 0) return FaultAction::kError;
		armed_ = false;
		return action_;
	}

	// 功能: 尝试消耗故障。操作点与路径都匹配时置 *status 为 IOError 并
	//       返回 true（调用方应直接返回该错误、跳过真实 I/O）。
	// 关键: 命中即解除装填（一次性），后续操作走真实路径——
	//       这是"注入一次失败后验证恢复"语义的基础。
	bool Consume(FaultPoint point, const std::string& path, lsm::Status* status) {
		std::lock_guard lock(mu_);
		// 未装填 / 操作点不符 / 路径不含子串 → 不注入。
		if (!armed_ || point_ != point || path.find(path_fragment_) == std::string::npos)
			return false;
		if (skip_matches_ != 0) {
			--skip_matches_;
			return false;
		}
		armed_ = false;
		*status = lsm::Status::IOError("injected filesystem failure: " + path);
		return true;
	}

	// 功能: 查询是否仍处装填态（测试断言故障确已触发/未触发）。
	bool IsArmed() const {
		std::lock_guard lock(mu_);
		return armed_;
	}

	// Diagnostic only: report how many matching operations were still being
	// skipped when a crash scenario returned without reaching its target.
	size_t RemainingSkipsForTesting() const {
		std::lock_guard lock(mu_);
		return skip_matches_;
	}

private:
	mutable std::mutex mu_;                    // 保护下列全部字段；const 方法也加锁
	FaultPoint point_ = FaultPoint::kAppend;   // 目标操作点
	std::string path_fragment_;                // 路径子串过滤条件
	size_t skip_matches_ = 0;                  // 延迟命中前要放过的匹配次数
	FaultAction action_ = FaultAction::kError; // A.5 命中后的动作（默认返回错误）
	bool armed_ = false;                       // 装填态（消耗后 false）
};

// 功能: A.5 崩溃动作的执行体——打审计标记后立即终止进程（退出码 3）。
// 原理: std::_Exit（C++11 <cstdlib>，跨平台）不跑析构/atexit/缓冲刷新，
//   最接近"掉电/被杀"现场：已写入 OS 的字节保留，用户态缓冲（如
//   BufferedWritableFile）全部丢失。stderr 无缓冲，标记行在终止前必然可见
//   （驱动进程据此确认注入点命中）。
// 注意: 仅用于独立崩溃子进程（crash_worker），绝不在主测试进程调用。
[[noreturn]] inline void CrashNow(const char* stage, const std::string& path) {
	std::fprintf(stderr, "[crash-worker] kill at %s path=%s\n", stage, path.c_str());
	std::_Exit(3);
}

// PL-D7: 注入夹具自身失败（撕裂写字节断言不成立 / 崩溃目标不存在）时的
// 专用终止入口。退出码 5 与"按计划在注入点被杀"(3) 严格区分——驱动据此
// 把结果归类为 FIXTURE_FAIL 而非产品缺陷，避免把夹具问题误判为引擎 bug。
// 注意: 与 CrashNow 一样仅用于独立崩溃子进程，绝不在主测试进程调用。
[[noreturn]] inline void CrashFixtureFail(const char* reason, const std::string& path) {
	std::fprintf(stderr, "[crash-worker] fixture failure: %s path=%s\n",
		reason, path.c_str());
	std::_Exit(5);
}

// PL-D7: 目标存在预检——文件级崩溃动作（kKillBefore/kKillAfter/kKillPartial）
// 必须作用于真实存在的目标；目标缺失说明装填/夹具布置错误，现场不可归因。
// 返回 true=目标存在可继续；false=调用方应 CrashFixtureFail。
inline bool CrashTargetPresent(lsm::FileSystem* base, const std::string& path) {
	return base->FileExists(path).ok();
}

// FaultInjectingFileSystem: 文件系统装饰器。句柄级操作（Append/Sync/Read）
// 由内部包装类拦截；文件级操作（Delete/Rename/SyncDir）在本类直接拦截；
// 其余操作全部透传 base_，保证未注入时行为与真实文件系统一致。
// Intentionally extensible for specialized test decorators (e.g. deterministic blocking I/O).
class FaultInjectingFileSystem : public lsm::FileSystem {
public:
	// 参数: base=真实文件系统（生命周期须覆盖本对象）; plan=共享故障计划。
	FaultInjectingFileSystem(lsm::FileSystem* base, std::shared_ptr<FaultPlan> plan)
		: base_(base), plan_(std::move(plan)) {}

	// 新建可写文件：包一层 WritableFile 拦截器（truncate 语义）。
	lsm::Status NewWritableFile(const std::string& path,
		std::unique_ptr<lsm::WritableFile>* result) override {
		return OpenWritable(path, false, result);
	}

	// 新建可追加文件：可单独注入 WAL generation 激活时的句柄打开失败。
	lsm::Status NewAppendableFile(const std::string& path,
		std::unique_ptr<lsm::WritableFile>* result) override {
		lsm::Status status;
		if (plan_->Consume(FaultPoint::kNewAppendableFile, path, &status))
			return status;
		return OpenWritable(path, true, result);
	}

	// 打开随机读文件：包一层 RandomAccessFile 拦截器。
	lsm::Status NewRandomAccessFile(const std::string& path,
		std::unique_ptr<lsm::RandomAccessFile>* result) override {
		std::unique_ptr<lsm::RandomAccessFile> file;
		auto status = base_->NewRandomAccessFile(path, &file);
		if (!status.ok()) return status;
		*result = std::make_unique<RandomAccessFile>(std::move(file), path, plan_);
		return lsm::Status::OK();
	}

	// 以下查询/目录操作无故障点，直接透传。
	lsm::Status FileExists(const std::string& path) override {
		return base_->FileExists(path);
	}
	lsm::Status GetFileSize(const std::string& path, uint64_t* size) override {
		return base_->GetFileSize(path, size);
	}
	// 删除文件：可注入 kDeleteFile（验证清理失败不破坏主流程）。
	lsm::Status DeleteFile(const std::string& path) override {
		lsm::Status status;
		const FaultAction crash = plan_->ConsumeCrash(FaultPoint::kDeleteFile, path);
		// PL-D7: 目标存在预检——崩溃动作命中不存在的目标=夹具布置错误。
		if (crash != FaultAction::kError && !CrashTargetPresent(base_, path))
			CrashFixtureFail("crash target missing (DeleteFile)", path);
		if (crash == FaultAction::kKillBefore) CrashNow("DeleteFile(before)", path);
		if (plan_->Consume(FaultPoint::kDeleteFile, path, &status)) return status;
		status = base_->DeleteFile(path);
		if (crash == FaultAction::kKillAfter && status.ok())
			CrashNow("DeleteFile(after)", path);
		return status;
	}
	lsm::Status TruncateFile(const std::string& path, uint64_t size) override {
		return base_->TruncateFile(path, size);
	}
	// 重命名：可注入 kRenameFile。匹配串是 "src -> dst" 拼接，
	// Arm 时可用源或目标路径子串命中（如 CURRENT 切换）。
	lsm::Status RenameFile(const std::string& src, const std::string& dst) override {
		lsm::Status status;
		const std::string match = src + " -> " + dst;
		const FaultAction crash = plan_->ConsumeCrash(FaultPoint::kRenameFile, match);
		// PL-D7: 目标存在预检——重命名崩溃动作要求源真实存在（目录源同样适用，
		// FileExists 两平台均覆盖目录）；目标缺失=夹具布置错误。
		if (crash != FaultAction::kError && !CrashTargetPresent(base_, src))
			CrashFixtureFail("crash target missing (RenameFile src)", src);
		if (crash == FaultAction::kKillBefore) CrashNow("RenameFile(before)", match);
		if (plan_->Consume(FaultPoint::kRenameFile, match, &status))
			return status;
		status = base_->RenameFile(src, dst);
		if (crash == FaultAction::kKillAfter && status.ok())
			CrashNow("RenameFile(after)", match);
		return status;
	}
	lsm::Status CreateDirIfMissing(const std::string& path) override {
		return base_->CreateDirIfMissing(path);
	}
	lsm::Status GetChildren(const std::string& dir,
		std::vector<std::string>* result) override {
		return base_->GetChildren(dir, result);
	}
	// 目录同步：可注入 kSyncDir（验证目录项未持久化时的错误处理）。
	lsm::Status SyncDir(const std::string& dir) override {
		lsm::Status status;
		const FaultAction crash = plan_->ConsumeCrash(FaultPoint::kSyncDir, dir);
		// PL-D7: 目标存在预检——崩溃动作命中的目录必须真实存在。
		if (crash != FaultAction::kError && !CrashTargetPresent(base_, dir))
			CrashFixtureFail("crash target missing (SyncDir)", dir);
		if (crash == FaultAction::kKillBefore) CrashNow("SyncDir(before)", dir);
		if (crash == FaultAction::kThrowException)
			throw std::runtime_error("injected SyncDir exception");
		if (plan_->Consume(FaultPoint::kSyncDir, dir, &status)) return status;
		status = base_->SyncDir(dir);
		if (crash == FaultAction::kKillAfter && status.ok())
			CrashNow("SyncDir(after)", dir);
		return status;
	}
	// 目录锁必须透传给真实文件系统，否则 DB 构造会拿到基类的
	// "not implemented" 默认实现而直接失败。
	lsm::Status LockFile(const std::string& path, void** handle) override {
		return base_->LockFile(path, handle);
	}
	lsm::Status UnlockFile(void* handle) override {
		return base_->UnlockFile(handle);
	}
	// B.4: 硬链接透传给真实文件系统（无故障点）；未覆盖时基类默认
	// IOError 会让检查点恒走复制回退，无法验证硬链接路径。
	// CopyFile 故意不透传：基类通用复制经由本替身的读写原语，
	// 复制路径上的 Append/Sync 故障注入仍然生效。
	lsm::Status LinkFile(const std::string& src, const std::string& dst) override {
		return base_->LinkFile(src, dst);
	}

private:
	// WritableFile: 可写句柄拦截器。Append/AppendAt/Sync 可注入；
	// Flush/Size 透传（Flush 在 Windows 为无操作，注入无意义）。
	class WritableFile final : public lsm::WritableFile {
	public:
		WritableFile(std::unique_ptr<lsm::WritableFile> file, std::string path,
			std::shared_ptr<FaultPlan> plan)
			: file_(std::move(file)), path_(std::move(path)), plan_(std::move(plan)) {}

		lsm::Status Append(const lsm::Slice& data) override {
			// A.5: 崩溃动作先行判定（kKillPartial 只写前一半字节再终止进程，
			// 模拟撕裂写；kKillBefore 不写直接终止；kKillAfter 全量写完再终止）。
			const FaultAction crash = plan_->ConsumeCrash(FaultPoint::kAppend, path_);
			if (crash == FaultAction::kThrowException)
				throw std::runtime_error("injected WritableFile::Append exception");
			if (crash == FaultAction::kKillBefore) CrashNow("Append(before)", path_);
			if (crash == FaultAction::kKillPartial) {
				// PL-D7: 字节变化断言——部分写必须真实改变逻辑文件大小且
				// 恰好写入一半；否则现场不是"撕裂写"，夹具失败(退出码5)。
				const uint64_t before = file_->Size();
				const size_t half = data.size() / 2;
				if (half == 0)
					CrashFixtureFail("partial write payload too small", path_);
				const lsm::Status partial =
					file_->Append(lsm::Slice(data.data(), half));  // 不 Sync
				if (!partial.ok())
					CrashFixtureFail("partial Append failed", path_);
				const uint64_t after = file_->Size();
				if (after != before + half)
					CrashFixtureFail("partial Append did not change size by half", path_);
				CrashNow("Append(partial)", path_);
			}
			lsm::Status status = FailOr(FaultPoint::kAppend,
				[&] { return file_->Append(data); });
			if (crash == FaultAction::kThrowExceptionAfter && status.ok())
				throw std::runtime_error(
					"injected WritableFile::Append exception after successful write");
			if (crash == FaultAction::kKillAfter && status.ok())
				CrashNow("Append(after)", path_);
			return status;
		}
		lsm::Status AppendAt(const lsm::Slice& data, uint64_t offset) override {
			const FaultAction crash = plan_->ConsumeCrash(FaultPoint::kAppendAt, path_);
			if (crash == FaultAction::kKillBefore) CrashNow("AppendAt(before)", path_);
			if (crash == FaultAction::kKillPartial) {
				// PL-D7: 字节变化断言——定位写的逻辑末尾=max(旧末尾,偏移+半长)，
				// 两平台 Size() 均按此语义推进（env_posix/env_win 已核实）。
				const uint64_t before = file_->Size();
				const size_t half = data.size() / 2;
				if (half == 0)
					CrashFixtureFail("partial write payload too small", path_);
				const lsm::Status partial =
					file_->AppendAt(lsm::Slice(data.data(), half), offset);
				if (!partial.ok())
					CrashFixtureFail("partial AppendAt failed", path_);
				const uint64_t after = file_->Size();
				if (after != (std::max)(before, offset + half))
					CrashFixtureFail("partial AppendAt size mismatch", path_);
				CrashNow("AppendAt(partial)", path_);
			}
			lsm::Status status = FailOr(FaultPoint::kAppendAt,
				[&] { return file_->AppendAt(data, offset); });
			if (crash == FaultAction::kKillAfter && status.ok())
				CrashNow("AppendAt(after)", path_);
			return status;
		}
		lsm::Status Flush() override { return file_->Flush(); }
		lsm::Status Sync() override {
			const FaultAction crash = plan_->ConsumeCrash(FaultPoint::kSync, path_);
			if (crash == FaultAction::kKillBefore) CrashNow("Sync(before)", path_);
			lsm::Status status = FailOr(FaultPoint::kSync, [&] { return file_->Sync(); });
			if (crash == FaultAction::kKillAfter && status.ok())
				CrashNow("Sync(after)", path_);
			return status;
		}
		uint64_t Size() const override { return file_->Size(); }

	private:
		// 功能: 先尝试消耗故障，命中返回注入错误（不执行真实 I/O），
		//       否则执行 operation。所有可注入方法的公共骨架。
		template<class F>
		lsm::Status FailOr(FaultPoint point, F&& operation) {
			lsm::Status status;
			if (plan_->Consume(point, path_, &status)) return status;
			return operation();
		}

		std::unique_ptr<lsm::WritableFile> file_;   // 被装饰的真实句柄
		std::string path_;                          // 本文件路径（故障匹配用）
		std::shared_ptr<FaultPlan> plan_;           // 共享故障计划
	};

	// RandomAccessFile: 随机读句柄拦截器。Read 可注入 kRead
	//（验证读错误传播：坏块/坏 WAL 记录等场景）。
	class RandomAccessFile final : public lsm::RandomAccessFile {
	public:
		RandomAccessFile(std::unique_ptr<lsm::RandomAccessFile> file,
			std::string path, std::shared_ptr<FaultPlan> plan)
			: file_(std::move(file)), path_(std::move(path)), plan_(std::move(plan)) {}

		lsm::Status Read(uint64_t offset, size_t n, lsm::Slice* result,
			char* scratch) const override {
			lsm::Status status;
			const FaultAction crash = plan_->ConsumeCrash(FaultPoint::kRead, path_);
			if (crash == FaultAction::kKillBefore) CrashNow("Read(before)", path_);
			if (plan_->Consume(FaultPoint::kRead, path_, &status)) return status;
			status = file_->Read(offset, n, result, scratch);
			if (crash == FaultAction::kKillAfter && status.ok())
				CrashNow("Read(after)", path_);
			return status;
		}
		uint64_t Size() const override { return file_->Size(); }
		void* NativeHandle() const override { return file_->NativeHandle(); }

	private:
		std::unique_ptr<lsm::RandomAccessFile> file_;   // 真实句柄
		std::string path_;                              // 路径（匹配用）
		std::shared_ptr<FaultPlan> plan_;               // 共享计划
	};

	// 功能: 打开可写文件并包装拦截器（NewWritableFile/NewAppendableFile 共用）。
	// 参数: append=true 走追加语义。打开失败原样返回底层错误。
	lsm::Status OpenWritable(const std::string& path, bool append,
		std::unique_ptr<lsm::WritableFile>* result) {
		std::unique_ptr<lsm::WritableFile> file;
		auto status = append ? base_->NewAppendableFile(path, &file)
							 : base_->NewWritableFile(path, &file);
		if (!status.ok()) return status;
		*result = std::make_unique<WritableFile>(std::move(file), path, plan_);
		return lsm::Status::OK();
	}

	lsm::FileSystem* base_;              // 真实文件系统（不持有所有权）
	std::shared_ptr<FaultPlan> plan_;    // 与所有包装句柄共享的故障计划
};

// ScopedFileSystemOverride: RAII 替换进程默认 FileSystem（测试专用钩子）。
// 构造时换成注入版并保存旧指针，析构时还原——即使测试中途 return/抛异常
// 也不会把注入器泄漏给后续测试。禁止拷贝（所有权语义唯一）。
class ScopedFileSystemOverride {
public:
	explicit ScopedFileSystemOverride(lsm::FileSystem* file_system)
		: previous_(lsm::FileSystem::SetDefaultForTesting(file_system)) {}
	~ScopedFileSystemOverride() {
		lsm::FileSystem::SetDefaultForTesting(previous_);
	}

	ScopedFileSystemOverride(const ScopedFileSystemOverride&) = delete;
	ScopedFileSystemOverride& operator=(const ScopedFileSystemOverride&) = delete;

private:
	lsm::FileSystem* previous_;   // 被替换前的默认文件系统，析构时还原
};

} // namespace test

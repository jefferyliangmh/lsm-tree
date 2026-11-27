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

#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "lsm/env.h"

namespace test {

// 可注入故障的操作点（对应 FileSystem/WritableFile/RandomAccessFile 接口）。
enum class FaultPoint {
	kAppend,      // 追加写（WAL/SST/MANIFEST 的 Append）
	kAppendAt,    // 定位写（AppendAt）
	kSync,        // 文件落盘（fsync/FlushFileBuffers）
	kRead,        // 随机读
	kDeleteFile,  // 删除文件
	kRenameFile,  // 重命名（CURRENT 原子切换等）
	kSyncDir      // 目录同步（新文件目录项持久化）
};

// FaultPlan: 一次性故障计划（装填 → 命中消耗 → 失效）。
// 线程安全: 所有方法持 mu_；前台与后台线程可并发 Consume。
class FaultPlan {
public:
	// 功能: 装填故障。point=目标操作点; path_fragment=路径子串过滤
	//（空串匹配所有路径），只对包含该子串的文件触发。
	void Arm(FaultPoint point, std::string path_fragment) {
		std::lock_guard lock(mu_);
		point_ = point;
		path_fragment_ = std::move(path_fragment);
		armed_ = true;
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
		armed_ = false;
		*status = lsm::Status::IOError("injected filesystem failure: " + path);
		return true;
	}

	// 功能: 查询是否仍处装填态（测试断言故障确已触发/未触发）。
	bool IsArmed() const {
		std::lock_guard lock(mu_);
		return armed_;
	}

private:
	mutable std::mutex mu_;                    // 保护下列全部字段；const 方法也加锁
	FaultPoint point_ = FaultPoint::kAppend;   // 目标操作点
	std::string path_fragment_;                // 路径子串过滤条件
	bool armed_ = false;                       // 装填态（消耗后 false）
};

// FaultInjectingFileSystem: 文件系统装饰器。句柄级操作（Append/Sync/Read）
// 由内部包装类拦截；文件级操作（Delete/Rename/SyncDir）在本类直接拦截；
// 其余操作全部透传 base_，保证未注入时行为与真实文件系统一致。
class FaultInjectingFileSystem final : public lsm::FileSystem {
public:
	// 参数: base=真实文件系统（生命周期须覆盖本对象）; plan=共享故障计划。
	FaultInjectingFileSystem(lsm::FileSystem* base, std::shared_ptr<FaultPlan> plan)
		: base_(base), plan_(std::move(plan)) {}

	// 新建可写文件：包一层 WritableFile 拦截器（truncate 语义）。
	lsm::Status NewWritableFile(const std::string& path,
		std::unique_ptr<lsm::WritableFile>* result) override {
		return OpenWritable(path, false, result);
	}

	// 新建可追加文件：同上，append 语义（WAL 恢复续写用）。
	lsm::Status NewAppendableFile(const std::string& path,
		std::unique_ptr<lsm::WritableFile>* result) override {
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
		if (plan_->Consume(FaultPoint::kDeleteFile, path, &status)) return status;
		return base_->DeleteFile(path);
	}
	lsm::Status TruncateFile(const std::string& path, uint64_t size) override {
		return base_->TruncateFile(path, size);
	}
	// 重命名：可注入 kRenameFile。匹配串是 "src -> dst" 拼接，
	// Arm 时可用源或目标路径子串命中（如 CURRENT 切换）。
	lsm::Status RenameFile(const std::string& src, const std::string& dst) override {
		lsm::Status status;
		if (plan_->Consume(FaultPoint::kRenameFile, src + " -> " + dst, &status))
			return status;
		return base_->RenameFile(src, dst);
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
		if (plan_->Consume(FaultPoint::kSyncDir, dir, &status)) return status;
		return base_->SyncDir(dir);
	}
	// 目录锁必须透传给真实文件系统，否则 DB 构造会拿到基类的
	// "not implemented" 默认实现而直接失败。
	lsm::Status LockFile(const std::string& path, void** handle) override {
		return base_->LockFile(path, handle);
	}
	lsm::Status UnlockFile(void* handle) override {
		return base_->UnlockFile(handle);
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
			return FailOr(FaultPoint::kAppend, [&] { return file_->Append(data); });
		}
		lsm::Status AppendAt(const lsm::Slice& data, uint64_t offset) override {
			return FailOr(FaultPoint::kAppendAt,
				[&] { return file_->AppendAt(data, offset); });
		}
		lsm::Status Flush() override { return file_->Flush(); }
		lsm::Status Sync() override {
			return FailOr(FaultPoint::kSync, [&] { return file_->Sync(); });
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
			if (plan_->Consume(FaultPoint::kRead, path_, &status)) return status;
			return file_->Read(offset, n, result, scratch);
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

// 临时：验证「compaction 输出批收尾」的落盘摊薄——逐文件 Flush vs 全部写完后集中 Flush。
// 对照 flush 批收尾的结论（FlushFileBuffers ~38ms/次 固定成本），看后台路径的摊薄空间。
#ifdef _WIN32
#include <windows.h>
#include <cstdio>
#include <string>
#include <vector>
#include <chrono>

static double NowMs() {
    static auto t0 = std::chrono::steady_clock::now();
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
}

static void FillAndWrite(HANDLE h, size_t bytes, char c) {
    std::vector<char> buf(bytes, c);
    DWORD written = 0;
    WriteFile(h, buf.data(), (DWORD)bytes, &written, nullptr);
}

int main(int argc, char** argv) {
    const int nfiles = argc > 1 ? atoi(argv[1]) : 16;
    const size_t per = argc > 2 ? (size_t)atoi(argv[2]) * 1024 * 1024 : 2ull * 1024 * 1024;
    std::string dir = "C:\\Users\\Home\\AppData\\Local\\Temp\\fsync_batch_probe";
    CreateDirectoryA(dir.c_str(), nullptr);
    std::vector<HANDLE> hs(nfiles);
    std::vector<std::string> paths(nfiles);
    for (int i = 0; i < nfiles; ++i) paths[i] = dir + "\\f" + std::to_string(i) + ".bin";

    // 模式 A：逐文件（写 + FlushFileBuffers 交替）。
    double a0 = NowMs();
    for (int i = 0; i < nfiles; ++i) {
        hs[i] = CreateFileA(paths[i].c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS, 0, nullptr);
        FillAndWrite(hs[i], per, (char)('a' + i % 26));
        FlushFileBuffers(hs[i]);
        CloseHandle(hs[i]);
        DeleteFileA(paths[i].c_str());
    }
    double a1 = NowMs();

    // 模式 B：批收尾（全部写完 → 集中逐个 FlushFileBuffers）。
    double b0 = NowMs();
    for (int i = 0; i < nfiles; ++i) {
        hs[i] = CreateFileA(paths[i].c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS, 0, nullptr);
        FillAndWrite(hs[i], per, (char)('a' + i % 26));
    }
    for (int i = 0; i < nfiles; ++i) {
        FlushFileBuffers(hs[i]);
        CloseHandle(hs[i]);
        DeleteFileA(paths[i].c_str());
    }
    double b1 = NowMs();

    std::printf("nfiles=%d per=%zuMB  A(逐文件 flush)=%.1fms  B(集中 flush)=%.1fms  摊薄=%.1fx\n",
        nfiles, per / (1024 * 1024), a1 - a0, b1 - b0, (a1 - a0) / (b1 - b0));
    return 0;
}
#else
#include <cstdio>
int main() { std::printf("Windows only probe\n"); return 0; }
#endif

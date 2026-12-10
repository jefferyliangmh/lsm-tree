// 临时：验证「MANIFEST 组提交」的 fsync 摊薄——n 次小 Append+Flush vs 1 次 Append+Flush。
// 当前 LogAndApply 每 Edit 一次 Append+Sync；flush 批收尾提交 n 张表 = n 次 fsync。
// 组提交 = n 个 Edit 一次 Append + 一次 Sync。
#ifdef _WIN32
#include <windows.h>
#include <cstdio>
#include <string>
#include <vector>
#include <algorithm>
#include <chrono>

static double NowMs() {
    static auto t0 = std::chrono::steady_clock::now();
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
}

static HANDLE OpenFresh(const char* path) {
    return CreateFileA(path, GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS, 0, nullptr);
}
static void Append100(HANDLE h, char c) {
    std::string rec(100, c);
    DWORD w = 0;
    SetFilePointer(h, 0, nullptr, FILE_END);
    WriteFile(h, rec.data(), 100, &w, nullptr);
}

int main(int argc, char** argv) {
    const int rounds = argc > 1 ? atoi(argv[1]) : 20;
    const char* path = "C:\\Users\\Home\\AppData\\Local\\Temp\\manifest_sync_probe.bin";
    // n 档：4/8/16 个 Edit。
    for (int n : {4, 8, 16}) {
        std::vector<double> a, b;
        for (int r = 0; r < rounds; ++r) {
            // A：n 次 Append+Flush。
            double a0 = NowMs();
            HANDLE h = OpenFresh(path);
            for (int i = 0; i < n; ++i) { Append100(h, (char)('a' + i)); FlushFileBuffers(h); }
            CloseHandle(h);
            a.push_back(NowMs() - a0);
            // B：1 次 Append（n×100B）+ 1 次 Flush。
            double b0 = NowMs();
            h = OpenFresh(path);
            std::string all;
            for (int i = 0; i < n; ++i) all += std::string(100, (char)('a' + i));
            DWORD w = 0;
            WriteFile(h, all.data(), (DWORD)all.size(), &w, nullptr);
            FlushFileBuffers(h);
            CloseHandle(h);
            b.push_back(NowMs() - b0);
        }
        std::sort(a.begin(), a.end());
        std::sort(b.begin(), b.end());
        const double amed = a[a.size() / 2], bmed = b[b.size() / 2];
        std::printf("n=%d  A(逐条 append+flush)中位=%.2fms  B(组提交)中位=%.2fms  摊薄=%.2fx  绝对节省=%.2fms/批\n",
            n, amed, bmed, amed / bmed, amed - bmed);
    }
    DeleteFileA(path);
    return 0;
}
#else
#include <cstdio>
int main() { std::printf("Windows only probe\n"); return 0; }
#endif

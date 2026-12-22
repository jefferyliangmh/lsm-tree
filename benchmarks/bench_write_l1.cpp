// WAL + MemTable concurrent hot-path probe. Keys and threads are prepared before
// timing; a ready/start gate aligns worker starts. WAL sync is disabled and the
// MemTable is oversized to avoid rotation. Verify exact successful Put count.
#include "lsm/db.h"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>
using Clock=std::chrono::steady_clock;
int main(int argc,char**argv) {
    int threads=argc>1?std::atoi(argv[1]):16;
    int per=argc>2?std::atoi(argv[2]):200000;
    if(threads<1||threads>256||per<1||per>1000000||
       static_cast<uint64_t>(threads)*per>10000000)return 2;
    uint64_t total=static_cast<uint64_t>(threads)*per;
    auto root=std::filesystem::temp_directory_path()/"wal_l1";
    std::error_code ec; std::filesystem::remove_all(root,ec); if(ec)return 1;
    std::filesystem::create_directories(root,ec); if(ec)return 1;
    bool ok=true;
    {
        lsm::Options opt; opt.db_path=root.string(); opt.sync_wal=false;
        opt.memtable_entries=1000000000ull; opt.memtable_bytes=10ull*1024*1024*1024;
        opt.bg_interval_ms=3600000; opt.flush_threads=1;
        lsm::DB db(opt); const std::string value(64,'v');
        std::vector<std::vector<std::string>> keys(static_cast<size_t>(threads));
        for(int t=0;t<threads;++t) {
            auto& v=keys[static_cast<size_t>(t)]; v.reserve(static_cast<size_t>(per));
            for(int i=0;i<per;++i)v.push_back("l1-"+std::to_string(t)+"-"+std::to_string(i));
        }
        auto before=db.GetStats();
        std::atomic<int> ready{0}; std::atomic<bool> start{false};
        std::atomic<uint64_t> successes{0},errors{0};
        std::vector<std::thread> workers;
        for(int t=0;t<threads;++t)workers.emplace_back([&,t] {
            ready.fetch_add(1,std::memory_order_release);
            while(!start.load(std::memory_order_acquire))std::this_thread::yield();
            for(const auto& k:keys[static_cast<size_t>(t)]) {
                auto st=db.Put(k,value);
                if(st.ok())successes.fetch_add(1,std::memory_order_relaxed);
                else {errors.fetch_add(1,std::memory_order_relaxed);break;}
            }
        });
        while(ready.load(std::memory_order_acquire)!=threads)std::this_thread::yield();
        auto begin=Clock::now(); start.store(true,std::memory_order_release);
        for(auto& w:workers)w.join();
        double seconds=std::chrono::duration<double>(Clock::now()-begin).count();
        auto after=db.GetStats();
        uint64_t delta=after.puts>=before.puts?after.puts-before.puts:0;
        if(after.puts<before.puts||delta!=total||successes.load()!=total||
           errors.load()!=0||seconds<=0) {
            std::fprintf(stderr,"L1 probe invalid puts_delta=%llu success=%llu errors=%llu\n",
                static_cast<unsigned long long>(delta),
                static_cast<unsigned long long>(successes.load()),
                static_cast<unsigned long long>(errors.load())); ok=false;
        } else std::printf("[L1-WAL+MemTable] threads=%d ops_per_thread=%d records=%llu "
            "seconds=%.3f ops/s=%.0f puts_delta=%llu errors=0\n",threads,per,
            static_cast<unsigned long long>(total),seconds,total/seconds,
            static_cast<unsigned long long>(delta));
    }
    std::filesystem::remove_all(root,ec); return ok&&!ec?0:1;
}

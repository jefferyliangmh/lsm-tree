// Range-tombstone point-read amplification probe.
// Build/compact a baseline, delete a centered key range, compact again, then compare
// identical prebuilt survivor-hit and absent-key workloads. Flush/Compact, key
// formatting, and warmup are outside timed Get windows. Each phase has 3 rounds and
// validates returned values/status plus the DB Get counter delta.
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>
#include <utility>
#include "lsm/db.h"
#include "lsm/options.h"
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
static double Sec(Clock::time_point t) { return std::chrono::duration<double>(Clock::now()-t).count(); }
static double Median(std::vector<double> v) {
    std::sort(v.begin(),v.end()); size_t n=v.size();
    return n%2?v[n/2]:(v[n/2-1]+v[n/2])/2.0;
}
static double Mad(const std::vector<double>& v) {
    double m=Median(v); std::vector<double>d;
    for(double x:v)d.push_back(std::abs(x-m)); return Median(std::move(d));
}
static std::string Key(int i,const char* prefix="key") {
    char b[40]; std::snprintf(b,sizeof(b),"%s%08d",prefix,i); return b;
}
static bool Measure(lsm::DB& db,const char* tag,const std::vector<std::string>& hits,
    const std::vector<std::string>& misses,const std::string& expected,int reads) {
    std::string value;
    for(int i=0;i<reads&&!hits.empty();++i) {
        auto st=db.Get(hits[static_cast<size_t>(i)%hits.size()],&value);
        if(!st.ok()||value!=expected)return false;
    }
    for(const auto& k:misses) if(!db.Get(k,&value).IsNotFound())return false;
    std::vector<double> hit_rate,miss_rate,hit_block_reads,miss_block_reads;
    for(int r=0;r<3;++r) {
        if(!hits.empty()) {
            auto before=db.GetStats(); auto t=Clock::now();
            for(int i=0;i<reads;++i) {
                auto st=db.Get(hits[static_cast<size_t>(i)%hits.size()],&value);
                if(!st.ok()||value!=expected)return false;
            }
            double sec=Sec(t); auto after=db.GetStats();
            if(sec<=0||after.gets<before.gets||after.gets-before.gets!=static_cast<uint64_t>(reads)||
               after.block_reads<before.block_reads||after.block_read_bytes<before.block_read_bytes)return false;
            hit_rate.push_back(reads/sec);
            hit_block_reads.push_back(static_cast<double>(after.block_reads-before.block_reads)/reads);
        }
        auto before=db.GetStats(); auto t=Clock::now();
        for(const auto& k:misses) if(!db.Get(k,&value).IsNotFound())return false;
        double sec=Sec(t); auto after=db.GetStats();
        if(sec<=0||after.gets<before.gets||after.gets-before.gets!=static_cast<uint64_t>(reads)||
           after.block_reads<before.block_reads||after.block_read_bytes<before.block_read_bytes)return false;
        miss_rate.push_back(reads/sec);
        miss_block_reads.push_back(static_cast<double>(after.block_reads-before.block_reads)/reads);
    }
    if(!hit_rate.empty())std::printf("[%s-hit] n=%d rounds=3 ops/s median=%.0f MAD=%.0f "
        "logical_block_reads/get=%.4f\n",tag,reads,Median(hit_rate),Mad(hit_rate),Median(hit_block_reads));
    std::printf("[%s-miss] n=%d rounds=3 ops/s median=%.0f MAD=%.0f "
        "logical_block_reads/get=%.4f\n",tag,reads,Median(miss_rate),Mad(miss_rate),Median(miss_block_reads));
    return true;
}
int main(int argc,char**argv) {
    int total=argc>1?std::atoi(argv[1]):1000000;
    int value_bytes=argc>2?std::atoi(argv[2]):100;
    int del_pct=argc>3?std::atoi(argv[3]):50;
    int reads=argc>4?std::atoi(argv[4]):total;
    fs::path dir=argc>5?fs::path(argv[5]):fs::path("out/bench_range_rt_read");
    if(total<100||total>10000000||value_bytes<1||value_bytes>1048576||
       del_pct<0||del_pct>100||reads<1||reads>10000000)return 2;
    std::error_code ec; fs::remove_all(dir,ec); if(ec)return 1;
    fs::create_directories(dir,ec); if(ec)return 1;
    bool ok=true;
    {
        lsm::Options opt; opt.db_path=dir.string(); opt.sync_wal=false; opt.level0_trigger=1;
        lsm::DB db(opt); std::string value(static_cast<size_t>(value_bytes),'x');
        std::vector<std::string> all; all.reserve(total);
        for(int i=0;i<total;++i)all.push_back(Key(i));
        int deleted=static_cast<int>(static_cast<int64_t>(total)*del_pct/100);
        int lo=(total-deleted)/2, hi=lo+deleted;
        std::vector<std::string> hit; hit.reserve(total-deleted);
        for(int i=0;i<total;++i)if(i<lo||i>=hi)hit.push_back(all[static_cast<size_t>(i)]);
        std::vector<std::string> miss; miss.reserve(reads);
        for(int i=0;i<reads;++i)miss.push_back(Key(i,"zzz"));
        auto t=Clock::now();
        for(const auto& k:all)if(!db.Put(k,value).ok()){ok=false;break;}
        double write_sec=Sec(t);
        if(ok&&(write_sec<=0||db.GetStats().puts!=static_cast<uint64_t>(total)))ok=false;
        if(ok&&!db.Flush().ok())ok=false;
        if(ok&&!db.Compact().ok())ok=false;
        if(ok) {
            auto st=db.GetStats();
            std::printf("[baseline] writes=%d write_sec=%.3f ops/s=%.0f L0=%zu flushes=%llu compactions=%llu\n",
                total,write_sec,total/write_sec,st.level_files.empty()?0:st.level_files[0],
                static_cast<unsigned long long>(st.flushes),static_cast<unsigned long long>(st.compactions));
            ok=Measure(db,"baseline",hit,miss,value,reads);
        }
        if(ok&&deleted>0&&!db.DeleteRange(Key(lo),Key(hi)).ok())ok=false;
        if(ok&&deleted>0&&!db.Flush().ok())ok=false;
        if(ok&&deleted>0&&!db.Compact().ok())ok=false;
        if(ok) {
            auto st=db.GetStats();
            std::printf("[range-tombstone] deleted=%d/%d range=[%d,%d) L0=%zu flushes=%llu compactions=%llu\n",
                deleted,total,lo,hi,st.level_files.empty()?0:st.level_files[0],
                static_cast<unsigned long long>(st.flushes),static_cast<unsigned long long>(st.compactions));
            ok=Measure(db,"range-tombstone",hit,miss,value,reads);
        }
        if(ok&&deleted>0) {
            std::string got;
            if(!db.Get(Key((lo+hi)/2),&got).IsNotFound())ok=false;
            if(!hit.empty()&&(!db.Get(hit.front(),&got).ok()||got!=value))ok=false;
        }
    }
    fs::remove_all(dir,ec); return ok&&!ec?0:1;
}

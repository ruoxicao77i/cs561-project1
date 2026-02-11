#include <string>
#include <iostream>
#include <iomanip>
#include <fstream>
#include "rocksdb/db.h"
#include "rocksdb/slice.h"
#include "rocksdb/cache.h"
#include "rocksdb/options.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/table.h"

using namespace rocksdb;
std::string kDBPath = "/tmp/cs561_project1";

inline void showProgress(const uint64_t& workload_size, const uint64_t& counter) {

    if (counter / (workload_size / 100) >= 1) {
        for (int i = 0; i < 104; i++) {
            std::cout << "\b";
            fflush(stdout);
        }
    }
    for (int i = 0; i < counter / (workload_size / 100); i++) {
        std::cout << "=";
        fflush(stdout);
    }
    std::cout << std::setfill(' ') << std::setw(101 - counter / (workload_size / 100));
    std::cout << counter * 100 / workload_size << "%";
    fflush(stdout);

    if (counter == workload_size) {
        std::cout << "\n";
        return;
    }
}

void runWorkload(Options& op, WriteOptions& write_op, ReadOptions& read_op) {
    DB* db;

    op.create_if_missing = true;
    op.write_buffer_size = 2 * 1024 * 1024;

    {
        op.memtable_factory = std::shared_ptr<VectorRepFactory>(new VectorRepFactory);
        op.allow_concurrent_memtable_write = false;
    }

    {
        //op.memtable_factory = std::shared_ptr<SkipListFactory>(new SkipListFactory);
    }

    {
        //op.memtable_factory = std::shared_ptr<MemTableRepFactory>(NewHashSkipListRepFactory());
        //op.allow_concurrent_memtable_write = false;
    }

    {
        //op.memtable_factory = std::shared_ptr<MemTableRepFactory>(NewHashLinkListRepFactory());
        //op.allow_concurrent_memtable_write = false;
    }


    //BlockBasedTableOptions table_options;
    //table_options.block_cache = NewLRUCache(8*1048576);
    //op.table_factory.reset(NewBlockBasedTableFactory(table_options));

    Status s = DB::Open(op, kDBPath, &db);
    if (!s.ok()) std::cerr << s.ToString() << std::endl;
    assert(s.ok());

    // opening workload file for the first time
    std::ifstream workload_file;
    workload_file.open("workload.txt");
    assert(workload_file);
    // doing a first pass to get the workload size
    uint64_t workload_size = 0;
    std::string line;
    while (std::getline(workload_file, line))
        ++workload_size;
    workload_file.close();

    workload_file.open("workload.txt");
    assert(workload_file);

    Iterator* it = db->NewIterator(read_op); // for range reads
    uint64_t counter = 0; // for progress bar

    // define latency measurement variables
    unsigned long long insert_time = 0;
    uint64_t insert_count = 0;
    unsigned long long point_query_time = 0;
    uint64_t point_query_count = 0;
    unsigned long long range_query_time = 0;
    uint64_t range_query_count = 0;

    while (std::getline(workload_file,line)) {
        char instruction;
        std::istringstream iss(line);
        iss >> instruction;
        std::string key, start_key, end_key, value;

        switch (instruction)
        {
        case 'I': { // insert // add {} to allow variable decaration
            if (!(iss >> key >> value)) { 
                std::cerr << "Invalid insert format: " << line << std::endl;
                continue;
            }
            // Record start time for latency measurement
            auto start_i = std::chrono::high_resolution_clock::now();
            // Put key-value
            s = db->Put(write_op, key, value);
            // Record end time for latency measurement
            auto end_i = std::chrono::high_resolution_clock::now();
            if (!s.ok()) std::cerr << s.ToString() << std::endl;
            assert(s.ok());
            // Calculate latency
            auto duration_i = std::chrono::duration_cast<std::chrono::microseconds>(end_i - start_i);
            insert_time += duration_i.count();
            insert_count++;
            counter++;
            break;
        }
        case 'Q': { // probe: point query // add {} to allow variable decaration
            if (!(iss >> key)) { 
                std::cerr << "Invalid query format: " << line << std::endl;
                continue;
            }
            // Record start time for latency measurement
            auto start_pq = std::chrono::high_resolution_clock::now();
            s = db->Get(read_op, key, &value); 
            // Record end time for latency measurement
            auto end_pq = std::chrono::high_resolution_clock::now();
            // Calculate latency
            auto duration_pq = std::chrono::duration_cast<std::chrono::microseconds>(end_pq - start_pq);
            point_query_time += duration_pq.count();
            point_query_count++;
            counter++;
            break;
        }
        case 'S': { // scan: range query // add {} to allow variable decaration
            if (!(iss >> start_key >> end_key)) {
                std::cerr << "Invalid scan format: " << line << std::endl;
                continue;
            }
            it->Refresh();
            assert(it->status().ok());
            // Record start time for latency measurement
            auto start_rq = std::chrono::high_resolution_clock::now();
            for (it->Seek(start_key); it->Valid(); it->Next()) { 
                if (it->key().ToString() == end_key) {
                    break;
                }
            }
            // Record end time for latency measurement
            auto end_rq = std::chrono::high_resolution_clock::now();
            if (!it->status().ok()) {
                std::cerr << it->status().ToString() << std::endl;
            }
            // Calculate latency
            auto duration_rq = std::chrono::duration_cast<std::chrono::microseconds>(end_rq - start_rq);
            range_query_time += duration_rq.count();
            range_query_count++;
            counter++;
            break;
        }
        default:
            std::cerr << "ERROR: Case match NOT found !!" << std::endl;
            break;
        }

        if (workload_size < 100) workload_size = 100;
        if (counter % (workload_size / 100) == 0) {
            showProgress(workload_size, counter);
        }
    }


    workload_file.close();
    s = db->Close();
    if (!s.ok()) std::cerr << s.ToString() << std::endl;
    assert(s.ok());
    delete db;

    // Output latency results
    auto avg_insert_latency = insert_count > 0 ? static_cast<double>(insert_time) / insert_count : 0;
    auto avg_point_query_latency = point_query_count > 0 ? static_cast<double>(point_query_time) / point_query_count : 0;
    auto avg_range_query_latency = range_query_count > 0 ? static_cast<double>(range_query_time) / range_query_count : 0;
    auto total_time = insert_time + point_query_time + range_query_time;
    auto total_count = insert_count + point_query_count + range_query_count;
    auto avg_total_latency = total_count > 0 ? static_cast<double>(total_time) / total_count : 0;
    std::cout << "\n----------------------Latency Results (microseconds)-----------------------" << std::endl;
    std::cout << "Average Insert Latency: " << avg_insert_latency << " microseconds" << std::endl;
    std::cout << "Average Point Query Latency: " << avg_point_query_latency << " microseconds" << std::endl;
    std::cout << "Average Range Query Latency: " << avg_range_query_latency << " microseconds" << std::endl;
    std::cout << "Total Average Latency: " << avg_total_latency << " microseconds" << std::endl;

    std::cout << "\n----------------------Closing DB-----------------------" << std::endl;

    return;
}

int main() {
    Options options;
    WriteOptions write_op;
    ReadOptions read_op;
    runWorkload(options, write_op, read_op);
}

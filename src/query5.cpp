#include "query5.hpp"
#include <iostream>
#include <fstream>
#include <sstream>
#include <thread>
#include <mutex>
#include <algorithm>
#include <vector>
#include <unordered_map>
#include <iomanip>

// Helper to split strings by delimiter
std::vector<std::string> split(const std::string& s, char delimiter) {
    std::vector<std::string> tokens;
    std::string token;
    std::istringstream tokenStream(s);
    while (std::getline(tokenStream, token, delimiter)) {
        tokens.push_back(token);
    }
    return tokens;
}

// 1. Command Line Argument Parsing
bool parseArgs(int argc, char* argv[], std::string& r_name, std::string& start_date, std::string& end_date, int& num_threads, std::string& table_path, std::string& result_path) {
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--r_name" && i + 1 < argc) r_name = argv[++i];
        else if (arg == "--start_date" && i + 1 < argc) start_date = argv[++i];
        else if (arg == "--end_date" && i + 1 < argc) end_date = argv[++i];
        else if (arg == "--threads" && i + 1 < argc) num_threads = std::stoi(argv[++i]);
        else if (arg == "--table_path" && i + 1 < argc) table_path = argv[++i];
        else if (arg == "--result_path" && i + 1 < argc) result_path = argv[++i];
    }
    return !table_path.empty() && !result_path.empty();
}

// 2. Data Loading Implementation
// Note: For SF2, we treat the vectors as rows of maps as requested in your signature, 
// though struct-based vectors would be faster.
bool readTPCHData(const std::string& table_path, 
                  std::vector<std::map<std::string, std::string>>& customer, 
                  std::vector<std::map<std::string, std::string>>& orders, 
                  std::vector<std::map<std::string, std::string>>& lineitem, 
                  std::vector<std::map<std::string, std::string>>& supplier, 
                  std::vector<std::map<std::string, std::string>>& nation, 
                  std::vector<std::map<std::string, std::string>>& region) {
    
    auto load = [&](std::string file, std::vector<std::map<std::string, std::string>>& data, std::vector<std::string> cols) {
        std::ifstream ifs(table_path + "/" + file);
        if (!ifs.is_open()) return false;
        std::string line;
        while (std::getline(ifs, line)) {
            auto tokens = split(line, '|');
            std::map<std::string, std::string> row;
            for (size_t i = 0; i < cols.size() && i < tokens.size(); ++i) {
                row[cols[i]] = tokens[i];
            }
            data.push_back(row);
        }
        return true;
    };

    load("region.tbl", region, {"r_regionkey", "r_name"});
    load("nation.tbl", nation, {"n_nationkey", "n_name", "n_regionkey"});
    load("supplier.tbl", supplier, {"s_suppkey", "s_name", "s_address", "s_nationkey"});
    load("customer.tbl", customer, {"c_custkey", "c_name", "c_address", "c_nationkey"});
    load("orders.tbl", orders, {"o_orderkey", "o_custkey", "o_orderstatus", "o_totalprice", "o_orderdate"});
    load("lineitem.tbl", lineitem, {"l_orderkey", "l_partkey", "l_suppkey", "l_linenumber", "l_quantity", "l_extendedprice", "l_discount"});
    
    return true;
}

// 3. Query Execution with Multithreading
bool executeQuery5(const std::string& r_name, const std::string& start_date, const std::string& end_date, int num_threads,
                   const std::vector<std::map<std::string, std::string>>& customer_data,
                   const std::vector<std::map<std::string, std::string>>& orders_data,
                   const std::vector<std::map<std::string, std::string>>& lineitem_data,
                   const std::vector<std::map<std::string, std::string>>& supplier_data,
                   const std::vector<std::map<std::string, std::string>>& nation_data,
                   const std::vector<std::map<std::string, std::string>>& region_data,
                   std::map<std::string, double>& results) {

    // A. Pre-filter Region and Nation
    std::string target_region_key;
    for (auto& r : region_data) if (r.at("r_name") == r_name) target_region_key = r.at("r_regionkey");

    std::unordered_map<std::string, std::string> valid_nations; // nation_key -> nation_name
    for (auto& n : nation_data) {
        if (n.at("n_regionkey") == target_region_key) valid_nations[n.at("n_nationkey")] = n.at("n_name");
    }

    // B. Map Suppliers and Customers to their Nations
    std::unordered_map<std::string, std::string> supp_nation;
    for (auto& s : supplier_data) supp_nation[s.at("s_suppkey")] = s.at("s_nationkey");

    std::unordered_map<std::string, std::pair<std::string, std::string>> cust_info; // custkey -> {nation_key, nation_name}
    for (auto& c : customer_data) {
        std::string n_key = c.at("c_nationkey");
        if (valid_nations.count(n_key)) cust_info[c.at("c_custkey")] = {n_key, valid_nations[n_key]};
    }

    // C. Filter Orders by Date
    std::unordered_map<std::string, std::pair<std::string, std::string>> filtered_orders; // orderkey -> {custkey, nation_name}
    for (auto& o : orders_data) {
        std::string o_date = o.at("o_orderdate");
        if (o_date >= start_date && o_date < end_date) {
            std::string c_key = o.at("o_custkey");
            if (cust_info.count(c_key)) filtered_orders[o.at("o_orderkey")] = {c_key, cust_info[c_key].second};
        }
    }

    // D. Parallel Aggregation over Lineitems
    std::mutex res_mutex;
    auto worker = [&](int start, int end) {
        std::map<std::string, double> local_res;
        for (int i = start; i < end; ++i) {
            auto& li = lineitem_data[i];
            auto ord_it = filtered_orders.find(li.at("l_orderkey"));
            if (ord_it != filtered_orders.end()) {
                std::string s_key = li.at("l_suppkey");
                // The condition: c_nationkey = s_nationkey
                if (supp_nation.count(s_key) && supp_nation[s_key] == cust_info[ord_it->second.first].first) {
                    double price = std::stod(li.at("l_extendedprice"));
                    double discount = std::stod(li.at("l_discount"));
                    local_res[ord_it->second.second] += price * (1.0 - discount);
                }
            }
        }
        std::lock_guard<std::mutex> lock(res_mutex);
        for (auto const& [nation, rev] : local_res) results[nation] += rev;
    };

    std::vector<std::thread> threads;
    int chunkSize = lineitem_data.size() / num_threads;
    for (int i = 0; i < num_threads; ++i) {
        int start = i * chunkSize;
        int end = (i == num_threads - 1) ? lineitem_data.size() : (i + 1) * chunkSize;
        threads.emplace_back(worker, start, end);
    }
    for (auto& t : threads) t.join();

    return true;
}

// 4. Output results
bool outputResults(const std::string& result_path, const std::map<std::string, double>& results) {
    std::ofstream ofs(result_path);
    if (!ofs.is_open()) return false;
    
    // Copy to vector to allow sorting by value (revenue)
    std::vector<std::pair<std::string, double>> sorted(results.begin(), results.end());
    
    // Explicitly define the pair type in the lambda to avoid C++14/17 'auto' errors
    typedef std::pair<std::string, double> ResultPair;
    
    std::sort(sorted.begin(), sorted.end(), [](const ResultPair& a, const ResultPair& b) {
        // Sort by revenue descending
        return a.second > b.second;
    });

    // Write the sorted results to the file
    for (const auto& res : sorted) {
        ofs << res.first << "|" << std::fixed << std::setprecision(2) << res.second << std::endl;
    }
    
    return true;
}
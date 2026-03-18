#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

// -------------------- Глобальные флаги завершения --------------------
std::atomic<bool> g_soft_stop{false};   // SIGQUIT: корректно завершить
std::atomic<bool> g_force_stop{false};  // SIGINT/SIGTERM: аварийно завершить

void signal_handler(int sig) {
    if (sig == SIGQUIT) {
        g_soft_stop.store(true, std::memory_order_release);
    } else if (sig == SIGINT || sig == SIGTERM) {
        g_force_stop.store(true, std::memory_order_release);
        g_soft_stop.store(true, std::memory_order_release);
    }
}

// -------------------- Потокобезопасный циклический буфер --------------------
class CircularBuffer {
public:
    explicit CircularBuffer(size_t capacity)
        : buffer_(capacity), capacity_(capacity), head_(0), tail_(0), count_(0) {}

    // producer кладет имя файла
    bool push(const std::string& item) {
        std::unique_lock<std::mutex> lock(mtx_);

        not_full_.wait(lock, [&]() {
            return count_ < capacity_ || g_soft_stop.load(std::memory_order_acquire)
                   || g_force_stop.load(std::memory_order_acquire);
        });

        if (g_force_stop.load(std::memory_order_acquire)) {
            return false;
        }
        if (g_soft_stop.load(std::memory_order_acquire) && count_ >= capacity_) {
            return false;
        }

        buffer_[tail_] = item;
        tail_ = (tail_ + 1) % capacity_;
        ++count_;

        not_empty_.notify_one();
        return true;
    }

    // consumer забирает имя файла
    bool pop(std::string& item) {
        std::unique_lock<std::mutex> lock(mtx_);

        not_empty_.wait(lock, [&]() {
            return count_ > 0 || g_soft_stop.load(std::memory_order_acquire)
                   || g_force_stop.load(std::memory_order_acquire);
        });

        if (count_ == 0) {
            return false;
        }

        item = buffer_[head_];
        head_ = (head_ + 1) % capacity_;
        --count_;

        not_full_.notify_one();
        return true;
    }

    void notify_all() {
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return count_;
    }

private:
    std::vector<std::string> buffer_;
    size_t capacity_;
    size_t head_;
    size_t tail_;
    size_t count_;
    mutable std::mutex mtx_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
};

// -------------------- Статистика --------------------
struct Stats {
    std::atomic<size_t> produced_files{0};
    std::atomic<size_t> consumed_files{0};
    std::atomic<size_t> produced_numbers{0};
    std::atomic<size_t> queue_peak{0};
};

void update_queue_peak(Stats& stats, size_t current_size) {
    size_t old_peak = stats.queue_peak.load(std::memory_order_acquire);
    while (current_size > old_peak &&
           !stats.queue_peak.compare_exchange_weak(old_peak, current_size,
                                                   std::memory_order_acq_rel)) {
    }
}

// -------------------- Работа с файлами --------------------
std::vector<int> generate_numbers(size_t count, int min_v, int max_v, std::mt19937& rng) {
    std::uniform_int_distribution<int> dist(min_v, max_v);
    std::vector<int> nums(count);
    for (auto& x : nums) x = dist(rng);
    return nums;
}

bool write_numbers_to_file(const fs::path& file_path, const std::vector<int>& nums) {
    std::ofstream out(file_path);
    if (!out) return false;

    for (size_t i = 0; i < nums.size(); ++i) {
        out << nums[i];
        if (i + 1 < nums.size()) out << ' ';
    }
    out << '\n';
    return true;
}

bool read_numbers_from_file(const fs::path& file_path, std::vector<int>& nums) {
    std::ifstream in(file_path);
    if (!in) return false;

    nums.clear();
    int x;
    while (in >> x) nums.push_back(x);
    return true;
}

// -------------------- Producer --------------------
void producer_thread(CircularBuffer& queue,
                     const fs::path& out_dir,
                     size_t numbers_per_file,
                     int min_v,
                     int max_v,
                     Stats& stats,
                     int producer_id,
                     int sleep_ms) {
    std::mt19937 rng(12345u + producer_id * 1009u);
    size_t local_counter = 0;

    while (!g_soft_stop.load(std::memory_order_acquire) &&
           !g_force_stop.load(std::memory_order_acquire)) {

        auto nums = generate_numbers(numbers_per_file, min_v, max_v, rng);

        std::ostringstream fname;
        fname << "task_p" << producer_id << "_"
              << std::setw(6) << std::setfill('0') << local_counter++
              << ".txt";

        fs::path file_path = out_dir / fname.str();

        if (!write_numbers_to_file(file_path, nums)) {
            std::cerr << "[producer " << producer_id << "] failed to write "
                      << file_path << "\n";
            if (g_force_stop.load(std::memory_order_acquire)) break;
            continue;
        }

        if (!queue.push(file_path.string())) {
            break;
        }

        stats.produced_files.fetch_add(1, std::memory_order_acq_rel);
        stats.produced_numbers.fetch_add(nums.size(), std::memory_order_acq_rel);
        update_queue_peak(stats, queue.size());

        std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
    }
}

// -------------------- Consumer --------------------
void consumer_thread(CircularBuffer& queue,
                     Stats& stats,
                     int consumer_id,
                     int sleep_ms) {
    (void)consumer_id;

    while (true) {
        if (g_force_stop.load(std::memory_order_acquire)) {
            break;
        }

        std::string file_name;
        bool ok = queue.pop(file_name);

        if (!ok) {
            if (g_force_stop.load(std::memory_order_acquire)) break;
            if (g_soft_stop.load(std::memory_order_acquire) && queue.size() == 0) break;
            continue;
        }

        std::vector<int> nums;
        if (read_numbers_from_file(file_name, nums)) {
            std::sort(nums.begin(), nums.end());
            write_numbers_to_file(file_name, nums);
            stats.consumed_files.fetch_add(1, std::memory_order_acq_rel);
        }

        if (sleep_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
        }
    }
}

// -------------------- main --------------------
int main(int argc, char* argv[]) {
    std::signal(SIGQUIT, signal_handler);
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    const unsigned hw = std::max(1u, std::thread::hardware_concurrency());

    // Параметры по умолчанию
    int producers = 1;
    int consumers = std::min(3u, hw);
    size_t buffer_capacity = 16;
    size_t numbers_per_file = 1000;
    int producer_sleep_ms = 50;
    int consumer_sleep_ms = 20;
    int run_seconds = 15;
    fs::path out_dir = "pc_data";

    // Аргументы:
    // ./lab4_pc [producers] [consumers] [buffer] [nums_per_file] [run_seconds]
    if (argc > 1) producers = std::stoi(argv[1]);
    if (argc > 2) consumers = std::stoi(argv[2]);
    if (argc > 3) buffer_capacity = static_cast<size_t>(std::stoull(argv[3]));
    if (argc > 4) numbers_per_file = static_cast<size_t>(std::stoull(argv[4]));
    if (argc > 5) run_seconds = std::stoi(argv[5]);

    if (producers < 1) producers = 1;
    if (consumers < 1) consumers = 1;
    if (buffer_capacity < 1) buffer_capacity = 1;

    if (static_cast<unsigned>(producers + consumers) > hw) {
        std::cout << "Warning: total threads exceed hardware concurrency (" << hw
                  << "). Capping consumers.\n";
        consumers = std::max(1, static_cast<int>(hw) - producers);
    }

    fs::create_directories(out_dir);

    CircularBuffer queue(buffer_capacity);
    Stats stats;

    std::vector<std::thread> threads;
    threads.reserve(producers + consumers);

    auto start_time = Clock::now();

    for (int i = 0; i < producers; ++i) {
        threads.emplace_back(producer_thread,
                             std::ref(queue),
                             std::cref(out_dir),
                             numbers_per_file,
                             1,
                             10000,
                             std::ref(stats),
                             i,
                             producer_sleep_ms);
    }

    for (int i = 0; i < consumers; ++i) {
        threads.emplace_back(consumer_thread,
                             std::ref(queue),
                             std::ref(stats),
                             i,
                             consumer_sleep_ms);
    }

    std::cout << "Producer-consumer started.\n";
    std::cout << "producers=" << producers
              << ", consumers=" << consumers
              << ", buffer_capacity=" << buffer_capacity
              << ", numbers_per_file=" << numbers_per_file
              << ", run_seconds=" << run_seconds << "\n";
    std::cout << "Send SIGQUIT for graceful shutdown, SIGINT/SIGTERM for force stop.\n";

    for (int sec = 0; sec < run_seconds; ++sec) {
        if (g_force_stop.load(std::memory_order_acquire) ||
            g_soft_stop.load(std::memory_order_acquire)) {
            break;
        }

        std::this_thread::sleep_for(std::chrono::seconds(1));

        std::cout << "[t=" << (sec + 1) << "s]"
                  << " produced=" << stats.produced_files.load()
                  << " consumed=" << stats.consumed_files.load()
                  << " queue=" << queue.size()
                  << " peak=" << stats.queue_peak.load()
                  << "\n";
    }

    // Если не пришел внешний сигнал, все равно останавливаем 
    g_soft_stop.store(true, std::memory_order_release);
    queue.notify_all();

    for (auto& t : threads) {
        if (t.joinable()) t.join();
    }

    auto end_time = Clock::now();
    double elapsed =
        std::chrono::duration_cast<std::chrono::duration<double>>(end_time - start_time).count();

    size_t produced = stats.produced_files.load();
    size_t consumed = stats.consumed_files.load();

    std::cout << "\n=== Final statistics ===\n";
    std::cout << "Elapsed time: " << elapsed << " s\n";
    std::cout << "Produced files: " << produced << "\n";
    std::cout << "Consumed files: " << consumed << "\n";
    std::cout << "Produced numbers: " << stats.produced_numbers.load() << "\n";
    std::cout << "Queue peak size: " << stats.queue_peak.load() << "\n";
    std::cout << "Remaining in queue: " << queue.size() << "\n";

    if (elapsed > 0.0) {
        std::cout << "Throughput (files/s): " << (consumed / elapsed) << "\n";
    }

    if (g_force_stop.load(std::memory_order_acquire)) {
        std::cout << "Shutdown mode: FORCE (SIGINT/SIGTERM)\n";
    } else {
        std::cout << "Shutdown mode: GRACEFUL (SIGQUIT or normal stop)\n";
    }

    return 0;
}
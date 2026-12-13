// Xiaer - Challenge 03: Worker Pool (C++20, single file)
//
// Build : g++ -std=c++20 -Wall -Wextra -Wpedantic -pthread xiaer.cpp -o xiaer
// Run   : ./xiaer [--workers N]   CLI interaktif (default 2 worker)
//         ./xiaer --selftest      test (jangan di-compile dengan -DNDEBUG)
// Butuh GCC 13+ (atau compiler lain yang sudah support <format> dan <syncstream>).

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cctype>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <format>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <ranges>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <syncstream>
#include <thread>
#include <utility>
#include <vector>

namespace xiaer {

// ============================================================================
// Error types
// ============================================================================

using TaskId = std::uint64_t;

class SchedulerError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class InvalidArgument : public SchedulerError {
public:
    explicit InvalidArgument(const std::string& message) : SchedulerError(message) {}
};

class TaskNotFound : public SchedulerError {
public:
    explicit TaskNotFound(TaskId id)
        : SchedulerError(std::format("task #{} tidak ditemukan", id)) {}
};

class InvalidState : public SchedulerError {
public:
    explicit InvalidState(const std::string& message) : SchedulerError(message) {}
};

// Seluruh ruang TaskId sudah terpakai.
class CapacityExceeded : public SchedulerError {
public:
    CapacityExceeded() : SchedulerError("ruang ID task habis") {}
};

// add() dipanggil setelah shutdown dimulai.
class PoolStopped : public SchedulerError {
public:
    PoolStopped() : SchedulerError("pool sedang/sudah berhenti, task baru ditolak") {}
};

// Dilempar oleh executor untuk kegagalan yang tidak akan sembuh dengan retry
// (mis. input rusak): task langsung berstatus Failed tanpa sisa percobaan.
class PermanentError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// ============================================================================
// Task model
// ============================================================================

enum class Priority { Low, Normal, High, Critical };

// Pending   : antre, termasuk yang sedang menunggu backoff sebelum retry
// Running   : sedang dieksekusi satu worker
// Completed : sukses (terminal)
// Failed    : gagal permanen / percobaan habis (terminal, tidak dijalankan lagi)
// Cancelled : dibatalkan user (terminal)
enum class Status { Pending, Running, Completed, Failed, Cancelled };

[[nodiscard]] constexpr std::string_view to_string(Priority p) noexcept {
    switch (p) {
        case Priority::Low:      return "LOW";
        case Priority::Normal:   return "NORMAL";
        case Priority::High:     return "HIGH";
        case Priority::Critical: return "CRITICAL";
    }
    return "UNKNOWN";
}

[[nodiscard]] constexpr std::string_view to_string(Status s) noexcept {
    switch (s) {
        case Status::Pending:   return "PENDING";
        case Status::Running:   return "RUNNING";
        case Status::Completed: return "COMPLETED";
        case Status::Failed:    return "FAILED";
        case Status::Cancelled: return "CANCELLED";
    }
    return "UNKNOWN";
}

[[nodiscard]] inline std::optional<Priority> parse_priority(std::string_view text) {
    std::string upper(text);
    std::ranges::transform(upper, upper.begin(),
                           [](unsigned char c) { return static_cast<char>(std::toupper(c)); });

    for (auto p : {Priority::Low, Priority::Normal, Priority::High, Priority::Critical}) {
        if (upper == to_string(p)) return p;
    }
    return std::nullopt;
}

struct Task {
    TaskId id{};
    std::string name;
    Priority priority{Priority::Normal};
    Status status{Status::Pending};
    unsigned attempts{};       // berapa kali dieksekusi; di dalam executor = nomor percobaan ini (1-based)
    std::string last_error{};  // pesan kegagalan terakhir, kosong kalau belum pernah gagal
};

// ============================================================================
// Retry policy
// ============================================================================

struct RetryPolicy {
    unsigned max_attempts{3};                      // total eksekusi per task, termasuk yang pertama
    std::chrono::milliseconds base_delay{100};     // jeda setelah kegagalan pertama
    std::chrono::milliseconds max_delay{5000};     // batas atas jeda
};

// Jeda sebelum percobaan berikutnya, setelah `failures` kali gagal (failures >= 1):
// base * 2^(failures-1), dibatasi max_delay.
[[nodiscard]] constexpr std::chrono::milliseconds backoff_delay(const RetryPolicy& policy,
                                                                unsigned failures) noexcept {
    auto delay = policy.base_delay;
    for (unsigned i = 1; i < failures && delay < policy.max_delay; ++i) delay *= 2;
    return std::min(delay, policy.max_delay);
}

namespace detail {
using namespace std::chrono_literals;
inline constexpr RetryPolicy kSamplePolicy{.max_attempts = 6, .base_delay = 100ms, .max_delay = 1000ms};
static_assert(backoff_delay(kSamplePolicy, 1) == 100ms);
static_assert(backoff_delay(kSamplePolicy, 2) == 200ms);
static_assert(backoff_delay(kSamplePolicy, 3) == 400ms);
static_assert(backoff_delay(kSamplePolicy, 4) == 800ms);
static_assert(backoff_delay(kSamplePolicy, 5) == 1000ms);    // kena batas
static_assert(backoff_delay(kSamplePolicy, 500) == 1000ms);  // tidak overflow
}  // namespace detail

// ============================================================================
// Worker pool
// ============================================================================

struct Stats {
    std::size_t total{};
    std::size_t completed{};
    std::size_t pending{};     // antre + menunggu retry
    std::size_t running{};
    std::size_t failed{};
    std::size_t cancelled{};
};

enum class ShutdownMode {
    Drain,   // selesaikan semua task (termasuk retry yang tersisa), baru berhenti
    Now      // selesaikan task yang sedang jalan saja; sisanya tetap Pending
};

// Semua method publik aman dipanggil dari banyak thread.
//
// Desain:
//  - N worker (std::jthread) mengambil task dari antrean. Worker tidur di
//    condition_variable saat tidak ada kerja (tanpa busy-wait). Kalau hanya ada
//    task yang menunggu backoff, worker tidur sampai waktu retry terdekat.
//  - Dua antrean: ready_ (siap jalan: prioritas tertinggi dulu, lalu FIFO) dan
//    delayed_ (menunggu backoff, urut waktu). Task yang gagal masuk delayed_,
//    jadi task beracun tidak menyumbat task lain.
//  - mutex_ melindungi semua state. Executor TIDAK dipanggil sambil memegang
//    lock: task paralel, dan executor boleh memanggil balik pool tanpa deadlock.
//  - Executor menerima referensi ke Task di dalam map. Aman tanpa lock karena
//    task RUNNING hanya diubah oleh worker pemiliknya (setelah executor selesai),
//    dan remove()/cancel() menolak task RUNNING. Pembaca lain hanya membaca.
//  - Executor dipanggil dari banyak thread sekaligus, jadi harus thread-safe.
//  - Kegagalan alokasi memori di dalam worker dianggap fatal (std::terminate).
//    add() memberi jaminan strong untuk pemanggilnya.
//
// Kegagalan executor:
//  - PermanentError            -> Failed langsung.
//  - exception lain            -> retry dengan exponential backoff sampai
//                                 max_attempts, lalu Failed.
class WorkerPool {
public:
    using Executor = std::function<void(const Task&)>;

    // first_id hanya untuk pengujian / memulihkan state; defaultnya 1.
    WorkerPool(Executor executor, std::size_t workers, RetryPolicy policy = {},
               TaskId first_id = 1)
        : next_id_(first_id), policy_(policy), executor_(std::move(executor)) {
        if (workers == 0) throw InvalidArgument("jumlah worker minimal 1");
        if (first_id == 0) throw InvalidArgument("ID task pertama tidak boleh 0");
        if (policy.max_attempts == 0) throw InvalidArgument("max_attempts minimal 1");
        if (policy.base_delay < std::chrono::milliseconds{0} || policy.max_delay < policy.base_delay) {
            throw InvalidArgument("retry delay: 0 <= base_delay <= max_delay");
        }

        workers_.reserve(workers);
        try {
            for (std::size_t i = 0; i < workers; ++i) {
                workers_.emplace_back([this] { worker_loop(); });
            }
        } catch (...) {
            do_shutdown(ShutdownMode::Now);   // hentikan worker yang sudah terlanjur jalan
            throw;
        }
    }

    // Destruktor tidak pernah menggantung: berhenti dengan mode Now.
    // Mau menyelesaikan semua task? Panggil shutdown(ShutdownMode::Drain) dulu.
    ~WorkerPool() { do_shutdown(ShutdownMode::Now); }

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    TaskId add(std::string name, Priority priority) {
        if (name.empty()) throw InvalidArgument("nama task tidak boleh kosong");

        TaskId id{};
        {
            std::scoped_lock lock(mutex_);
            if (!accepting_) throw PoolStopped();

            // Nilai maksimum TaskId dicadangkan sebagai batas, jadi ++next_id_
            // tidak pernah wrap dan ID lama tidak pernah terpakai ulang.
            if (next_id_ == kIdLimit) throw CapacityExceeded();

            id = next_id_;
            const auto it =
                tasks_.emplace(id, Task{.id = id, .name = std::move(name), .priority = priority})
                    .first;
            try {
                ready_.insert(QueueKey{priority, id, {}});
            } catch (...) {
                tasks_.erase(it);   // batalkan emplace supaya tidak ada task yatim
                throw;
            }
            ++next_id_;             // hanya maju setelah semuanya berhasil
        }
        cv_.notify_one();           // bangunkan satu worker
        return id;
    }

    // Hapus task sepenuhnya. Task yang sedang RUNNING tidak bisa dihapus.
    void remove(TaskId id) {
        std::scoped_lock lock(mutex_);
        const Task& task = find_locked(id);
        if (task.status == Status::Running) {
            throw InvalidState("task sedang berjalan, tidak bisa dihapus");
        }
        if (task.status == Status::Pending) dequeue_locked(task);
        tasks_.erase(id);
        wake_all_locked();
    }

    // Hanya task PENDING (termasuk yang menunggu retry) yang bisa dibatalkan.
    void cancel(TaskId id) {
        std::scoped_lock lock(mutex_);
        Task& task = find_locked(id);
        if (task.status != Status::Pending) {
            throw InvalidState("hanya task PENDING yang bisa dibatalkan");
        }
        dequeue_locked(task);
        task.status = Status::Cancelled;
        wake_all_locked();
    }

    // Blok sampai tidak ada task antre/menunggu retry/berjalan, atau pool sudah berhenti.
    void wait_idle() const {
        std::unique_lock lock(mutex_);
        idle_cv_.wait(lock, [this] { return stopped_ || idle_locked(); });
    }

    // Sama, dengan batas waktu. Mengembalikan false kalau timeout.
    [[nodiscard]] bool wait_idle_for(std::chrono::milliseconds timeout) const {
        std::unique_lock lock(mutex_);
        return idle_cv_.wait_for(lock, timeout, [this] { return stopped_ || idle_locked(); });
    }

    // Berhenti menerima task, lalu menunggu semua worker selesai (join).
    // Mengembalikan jumlah task yang masih Pending (selalu 0 untuk Drain, kecuali
    // sebelumnya sudah di-Now). Idempotent. Panggilan dari beberapa thread
    // dijalankan bergantian. Tidak boleh dipanggil dari dalam executor.
    std::size_t shutdown(ShutdownMode mode = ShutdownMode::Drain) {
        if (current_pool_ == this) {
            throw InvalidState("shutdown() tidak boleh dipanggil dari worker thread");
        }
        return do_shutdown(mode);
    }

    [[nodiscard]] bool accepting() const {
        std::scoped_lock lock(mutex_);
        return accepting_;
    }

    // Mengembalikan salinan, bukan referensi, karena thread lain bisa menghapus task-nya.
    [[nodiscard]] Task get(TaskId id) const {
        std::scoped_lock lock(mutex_);
        return find_locked(id);
    }

    [[nodiscard]] std::vector<Task> tasks() const {
        std::scoped_lock lock(mutex_);
        auto values = tasks_ | std::views::values;
        return {values.begin(), values.end()};
    }

    [[nodiscard]] Stats stats() const {
        std::scoped_lock lock(mutex_);
        Stats s;
        s.total = tasks_.size();
        for (const auto& task : tasks_ | std::views::values) {
            switch (task.status) {
                case Status::Pending:   ++s.pending;   break;
                case Status::Running:   ++s.running;   break;
                case Status::Completed: ++s.completed; break;
                case Status::Failed:    ++s.failed;    break;
                case Status::Cancelled: ++s.cancelled; break;
            }
        }
        return s;
    }

private:
    // Kunci antrean. `not_before` hanya dipakai delayed_; ready_ mengabaikannya.
    struct QueueKey {
        Priority priority;
        TaskId id;
        std::chrono::steady_clock::time_point not_before;
    };

    struct ReadyOrder {   // prioritas tinggi dulu, lalu FIFO
        bool operator()(const QueueKey& a, const QueueKey& b) const noexcept {
            if (a.priority != b.priority) return a.priority > b.priority;
            return a.id < b.id;
        }
    };

    struct DelayedOrder {   // waktu retry paling awal dulu
        bool operator()(const QueueKey& a, const QueueKey& b) const noexcept {
            if (a.not_before != b.not_before) return a.not_before < b.not_before;
            return a.id < b.id;
        }
    };

    using Clock = std::chrono::steady_clock;

    static constexpr TaskId kIdLimit = std::numeric_limits<TaskId>::max();

    // Semua helper *_locked mensyaratkan pemanggil memegang mutex_.
    Task& find_locked(TaskId id) {
        const auto it = tasks_.find(id);
        if (it == tasks_.end()) throw TaskNotFound(id);
        return it->second;
    }
    const Task& find_locked(TaskId id) const {
        const auto it = tasks_.find(id);
        if (it == tasks_.end()) throw TaskNotFound(id);
        return it->second;
    }

    bool idle_locked() const noexcept {
        return ready_.empty() && delayed_.empty() && running_ == 0;
    }

    void notify_if_idle_locked() { if (idle_locked()) idle_cv_.notify_all(); }

    void wake_all_locked() {
        cv_.notify_all();
        notify_if_idle_locked();
    }

    // Keluarkan task Pending dari antrean mana pun yang memegangnya.
    void dequeue_locked(const Task& task) {
        if (ready_.erase(QueueKey{task.priority, task.id, {}}) == 0) {
            std::erase_if(delayed_, [&](const QueueKey& k) { return k.id == task.id; });
        }
    }

    // Pindahkan task yang masa backoff-nya habis ke ready_.
    // Insert dulu baru erase, supaya kalau insert melempar tidak ada task hilang.
    void promote_due_locked(Clock::time_point now) {
        while (!delayed_.empty() && delayed_.begin()->not_before <= now) {
            ready_.insert(*delayed_.begin());
            delayed_.erase(delayed_.begin());
        }
    }

    void worker_loop() {
        current_pool_ = this;
        std::unique_lock lock(mutex_);

        for (;;) {
            if (abort_) return;

            promote_due_locked(Clock::now());
            if (!ready_.empty()) {
                run_one_locked(lock);
                continue;
            }

            // Drain selesai: tidak ada yang antre, tidak ada yang menunggu retry.
            // (Task yang masih RUNNING di worker lain ditangani worker itu sendiri,
            // termasuk kalau ia gagal dan perlu retry.)
            if (!accepting_ && delayed_.empty()) return;

            if (delayed_.empty()) {
                // Tidak ada kerja sama sekali: tidur sampai ada task baru / shutdown.
                cv_.wait(lock, [this] {
                    return abort_ || !accepting_ || !ready_.empty() || !delayed_.empty();
                });
            } else {
                // Hanya ada task yang menunggu backoff: tidur sampai waktu terdekat,
                // atau sampai ada yang lebih penting (task baru / retry yang lebih awal).
                const auto deadline = delayed_.begin()->not_before;
                cv_.wait_until(lock, deadline, [this, deadline] {
                    return abort_ || !ready_.empty() || delayed_.empty() ||
                           delayed_.begin()->not_before < deadline;
                });
            }
        }
    }

    // Claim (lock) -> execute (tanpa lock) -> commit (lock).
    // Setelah claim task sudah keluar dari ready_, jadi worker lain
    // mustahil mendapatkan task yang sama.
    void run_one_locked(std::unique_lock<std::mutex>& lock) {
        const QueueKey key = *ready_.begin();
        ready_.erase(ready_.begin());

        Task& task = tasks_.at(key.id);
        task.status = Status::Running;
        ++task.attempts;
        ++running_;
        if (!ready_.empty()) cv_.notify_one();   // masih ada sisa: bangunkan worker lain

        lock.unlock();
        std::optional<std::string> error;
        bool permanent = false;
        try {
            if (executor_) executor_(task);
        } catch (const PermanentError& e) {
            error = e.what();
            permanent = true;
        } catch (const std::exception& e) {
            error = e.what();
        } catch (...) {
            error = "exception tidak dikenal";
        }
        lock.lock();

        --running_;
        if (!error) {
            task.status = Status::Completed;
            task.last_error.clear();
        } else {
            task.last_error = *error;
            if (permanent || task.attempts >= policy_.max_attempts) {
                task.status = Status::Failed;
            } else {
                task.status = Status::Pending;
                const auto retry_at = Clock::now() + backoff_delay(policy_, task.attempts);
                delayed_.insert(QueueKey{task.priority, task.id, retry_at});
                cv_.notify_all();   // waktu retry terdekat mungkin berubah
            }
        }
        notify_if_idle_locked();
    }

    std::size_t do_shutdown(ShutdownMode mode) {
        std::scoped_lock serial(shutdown_mutex_);
        {
            std::scoped_lock lock(mutex_);
            accepting_ = false;
            if (mode == ShutdownMode::Now) abort_ = true;   // satu critical section dengan accepting_
        }
        cv_.notify_all();
        for (auto& worker : workers_) {
            if (worker.joinable()) worker.join();
        }

        std::scoped_lock lock(mutex_);
        stopped_ = true;
        idle_cv_.notify_all();
        return ready_.size() + delayed_.size();
    }

    inline static thread_local const WorkerPool* current_pool_ = nullptr;

    std::mutex shutdown_mutex_;   // menyerialkan shutdown() / join

    mutable std::mutex mutex_;
    mutable std::condition_variable idle_cv_;   // untuk wait_idle*
    std::condition_variable cv_;                // untuk worker

    TaskId next_id_;
    std::map<TaskId, Task> tasks_;
    std::set<QueueKey, ReadyOrder> ready_;
    std::set<QueueKey, DelayedOrder> delayed_;
    std::size_t running_{0};
    bool accepting_{true};   // false setelah shutdown dimulai
    bool abort_{false};      // true untuk ShutdownMode::Now
    bool stopped_{false};    // true setelah semua worker di-join

    const RetryPolicy policy_;
    const Executor executor_;

    // Paling akhir: dihancurkan (di-join) lebih dulu daripada state di atas.
    std::vector<std::jthread> workers_;
};

// ============================================================================
// Interactive CLI
// ============================================================================

namespace detail {

inline std::string_view trim(std::string_view s) {
    constexpr std::string_view ws = " \t\r\n";
    const auto first = s.find_first_not_of(ws);
    if (first == std::string_view::npos) return {};
    const auto last = s.find_last_not_of(ws);
    return s.substr(first, last - first + 1);
}

inline std::pair<std::string_view, std::string_view> split_first(std::string_view s) {
    s = trim(s);
    const auto pos = s.find_first_of(" \t");
    if (pos == std::string_view::npos) return {s, {}};
    return {s.substr(0, pos), trim(s.substr(pos))};
}

inline TaskId parse_id(std::string_view text) {
    TaskId id{};
    const auto [ptr, ec] = std::from_chars(text.data(), text.data() + text.size(), id);
    if (text.empty() || ec != std::errc{} || ptr != text.data() + text.size()) {
        throw InvalidArgument(std::format("ID tidak valid: '{}'", text));
    }
    return id;
}

inline ShutdownMode parse_shutdown_mode(std::string_view text) {
    if (text.empty() || text == "drain") return ShutdownMode::Drain;
    if (text == "now") return ShutdownMode::Now;
    throw InvalidArgument("format: quit [drain|now]");
}

}  // namespace detail

// Semua output lewat std::osyncstream: satu pernyataan output = satu blok utuh,
// tidak terpotong oleh output worker yang memakai osyncstream pada stream yang sama.
class Cli {
public:
    Cli(WorkerPool& pool, std::istream& in, std::ostream& out)
        : pool_(pool), in_(in), out_(out) {}

    // Mengembalikan mode shutdown yang diminta user (EOF / "quit" = Drain).
    ShutdownMode run() {
        say() << "Xiaer Worker Pool - ketik 'help' untuk daftar perintah\n";

        std::string line;
        while (say() << "xiaer> " << std::flush_emit, std::getline(in_, line)) {
            try {
                if (const auto mode = handle(line)) return *mode;
            } catch (const SchedulerError& e) {
                say() << "Error: " << e.what() << '\n';
            }
        }
        say() << '\n';
        return ShutdownMode::Drain;
    }

private:
    std::osyncstream say() const { return std::osyncstream(out_); }

    // nullopt = lanjut; berisi nilai = keluar dengan mode itu.
    std::optional<ShutdownMode> handle(std::string_view line) {
        const auto [command, args] = detail::split_first(line);

        if (command.empty())          return std::nullopt;
        if (command == "add")         cmd_add(args);
        else if (command == "remove") cmd_remove(args);
        else if (command == "cancel") cmd_cancel(args);
        else if (command == "list")   cmd_list();
        else if (command == "wait")   cmd_wait();
        else if (command == "stats")  cmd_stats();
        else if (command == "help")   print_help();
        else if (command == "quit" || command == "exit") return detail::parse_shutdown_mode(args);
        else say() << "Perintah tidak dikenal: '" << command << "' (ketik 'help')\n";
        return std::nullopt;
    }

    void cmd_add(std::string_view args) {
        const auto [priority_text, name] = detail::split_first(args);
        const auto priority = parse_priority(priority_text);
        if (!priority) {
            throw InvalidArgument("format: add <LOW|NORMAL|HIGH|CRITICAL> <nama task>");
        }
        const TaskId id = pool_.add(std::string(name), *priority);
        say() << std::format("Task #{} ditambahkan [{}]\n", id, to_string(*priority));
    }

    void cmd_remove(std::string_view args) {
        const TaskId id = detail::parse_id(detail::trim(args));
        pool_.remove(id);
        say() << std::format("Task #{} dihapus\n", id);
    }

    void cmd_cancel(std::string_view args) {
        const TaskId id = detail::parse_id(detail::trim(args));
        pool_.cancel(id);
        say() << std::format("Task #{} dibatalkan\n", id);
    }

    void cmd_list() const {
        const auto tasks = pool_.tasks();
        auto os = say();   // satu blok untuk seluruh tabel
        if (tasks.empty()) {
            os << "(belum ada task)\n";
            return;
        }
        os << std::format("{:<5}{:<10}{:<11}{:<5}{}\n", "ID", "PRIORITY", "STATUS", "TRY", "NAME");
        for (const auto& t : tasks) {
            os << std::format("{:<5}{:<10}{:<11}{:<5}{}", t.id, to_string(t.priority),
                              to_string(t.status), t.attempts, t.name);
            if (!t.last_error.empty()) os << std::format("  [error: {}]", t.last_error);
            os << '\n';
        }
    }

    void cmd_wait() {
        pool_.wait_idle();
        say() << "Semua task sudah selesai diproses\n";
    }

    void cmd_stats() const {
        const Stats s = pool_.stats();
        say() << std::format(
            "Total     : {}\nSelesai   : {}\nMenunggu  : {}\nBerjalan  : {}\nGagal     : {}\nDibatalkan: {}\n",
            s.total, s.completed, s.pending, s.running, s.failed, s.cancelled);
    }

    void print_help() const {
        say() << "Perintah:\n"
                 "  add <LOW|NORMAL|HIGH|CRITICAL> <nama>  tambah task (langsung dikerjakan worker)\n"
                 "  remove <id>                            hapus task (tidak bisa yang RUNNING)\n"
                 "  cancel <id>                            batalkan task PENDING\n"
                 "  list                                   tampilkan semua task\n"
                 "  wait                                   tunggu sampai semua task selesai diproses\n"
                 "  stats                                  statistik\n"
                 "  quit [drain|now]                       keluar (default drain: selesaikan semua dulu)\n"
                 "Demo executor: nama 'flaky...' gagal 2x lalu sukses, 'fail...' gagal terus,\n"
                 "               'perm...' gagal permanen.\n";
    }

    WorkerPool& pool_;
    std::istream& in_;
    std::ostream& out_;
};

// ============================================================================
// Self test (./xiaer --selftest). Paling berguna dengan -fsanitize=thread.
// ============================================================================

namespace selftest_detail {

using namespace std::chrono_literals;
using SteadyClock = std::chrono::steady_clock;

template <typename Pred>
bool spin_until(Pred pred, std::chrono::milliseconds timeout = 5000ms) {
    const auto deadline = SteadyClock::now() + timeout;
    while (!pred()) {
        if (SteadyClock::now() > deadline) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

inline double cpu_ms() {
    return 1000.0 * static_cast<double>(std::clock()) / CLOCKS_PER_SEC;
}

}  // namespace selftest_detail

inline void selftest() {
    using namespace selftest_detail;

    // 1) Prioritas + FIFO. Satu worker diblok oleh task "gate" supaya urutannya deterministik.
    {
        std::atomic<bool> release{false};
        std::vector<TaskId> order;   // hanya disentuh worker tunggal, dibaca setelah wait_idle
        WorkerPool pool{[&](const Task& t) {
            if (t.name == "gate") {
                while (!release) std::this_thread::sleep_for(1ms);
                return;
            }
            order.push_back(t.id);
        }, 1};

        const auto gate = pool.add("gate", Priority::Normal);
        assert(spin_until([&] { return pool.get(gate).status == Status::Running; }));

        const auto a = pool.add("a", Priority::Low);
        const auto b = pool.add("b", Priority::Critical);
        const auto c = pool.add("c", Priority::High);
        const auto d = pool.add("d", Priority::Critical);   // sama dengan b -> setelah b (FIFO)
        release = true;

        assert(pool.wait_idle_for(5s));
        assert((order == std::vector<TaskId>{b, d, c, a}));
    }

    // 2) Banyak worker: tiap task jalan TEPAT sekali.
    {
        constexpr int kTasks = 2000;
        std::vector<std::atomic<int>> runs(kTasks + 1);
        WorkerPool pool{[&runs](const Task& t) { runs[t.id].fetch_add(1); }, 8};

        for (int i = 0; i < kTasks; ++i) pool.add("job", static_cast<Priority>(i % 4));

        assert(pool.wait_idle_for(30s));
        for (int id = 1; id <= kTasks; ++id) assert(runs[id].load() == 1);
        const Stats st = pool.stats();
        assert(st.total == kTasks && st.completed == kTasks);
        assert(st.pending == 0 && st.running == 0 && st.failed == 0);
    }

    // 3) Retry dengan exponential backoff: gagal 2x lalu sukses; jeda antar percobaan >= backoff.
    {
        std::vector<SteadyClock::time_point> times;
        WorkerPool pool{[&](const Task& t) {
            times.push_back(SteadyClock::now());
            if (t.attempts < 3) throw std::runtime_error("sementara");
        }, 1, RetryPolicy{.max_attempts = 4, .base_delay = 30ms, .max_delay = 1000ms}};

        const auto id = pool.add("flaky", Priority::Normal);
        assert(pool.wait_idle_for(5s));

        const Task t = pool.get(id);
        assert(t.status == Status::Completed && t.attempts == 3 && t.last_error.empty());
        assert(times.size() == 3);
        assert(times[1] - times[0] >= 30ms);   // setelah gagal ke-1: 30ms
        assert(times[2] - times[1] >= 60ms);   // setelah gagal ke-2: 60ms
    }

    // 4) Retry terbatas: gagal terus -> tepat max_attempts kali, lalu Failed (terminal).
    {
        std::atomic<int> runs{0};
        WorkerPool pool{[&](const Task&) {
            ++runs;
            throw std::runtime_error("boom");
        }, 2, RetryPolicy{.max_attempts = 3, .base_delay = 5ms, .max_delay = 20ms}};

        const auto id = pool.add("selalu gagal", Priority::High);
        assert(pool.wait_idle_for(5s));
        std::this_thread::sleep_for(100ms);   // pastikan tidak ada retry lanjutan

        const Task t = pool.get(id);
        assert(t.status == Status::Failed && t.attempts == 3 && t.last_error == "boom");
        assert(runs == 3);
        assert(pool.stats().failed == 1 && pool.stats().pending == 0);
    }

    // 5) PermanentError: langsung Failed pada percobaan pertama.
    {
        std::atomic<int> runs{0};
        WorkerPool pool{[&](const Task&) {
            ++runs;
            throw PermanentError("input rusak");
        }, 1};

        const auto id = pool.add("perm", Priority::Normal);
        assert(pool.wait_idle_for(5s));
        const Task t = pool.get(id);
        assert(t.status == Status::Failed && t.attempts == 1 && t.last_error == "input rusak");
        assert(runs == 1);
    }

    // 6) Task yang gagal tidak menyumbat yang lain: selama backoff, task lain tetap jalan.
    {
        std::vector<std::string> events;   // satu worker -> aman
        WorkerPool pool{[&](const Task& t) {
            events.push_back(t.name);
            if (t.name == "gagal") throw std::runtime_error("x");
        }, 1, RetryPolicy{.max_attempts = 3, .base_delay = 200ms, .max_delay = 1000ms}};

        pool.add("gagal", Priority::Critical);
        pool.add("n1", Priority::Normal);
        pool.add("n2", Priority::Normal);
        pool.add("n3", Priority::Low);
        assert(pool.wait_idle_for(10s));

        const std::vector<std::string> expected{"gagal", "n1", "n2", "n3", "gagal", "gagal"};
        assert(events == expected);
    }

    // 7) Tidur, bukan busy-wait: pool idle dan pool yang hanya menunggu backoff nyaris tidak makan CPU.
    {
        std::atomic<int> runs{0};
        WorkerPool pool{[&](const Task&) {
            if (runs++ == 0) throw std::runtime_error("sekali");
        }, 4, RetryPolicy{.max_attempts = 3, .base_delay = 300ms, .max_delay = 1000ms}};

        const double idle_start = cpu_ms();
        std::this_thread::sleep_for(300ms);   // 4 worker tanpa kerja
        assert(cpu_ms() - idle_start < 100.0);

        pool.add("retry-nanti", Priority::Normal);
        assert(spin_until([&] { return runs.load() >= 1; }));

        const double wait_start = cpu_ms();
        assert(pool.wait_idle_for(5s));       // ~300ms menunggu backoff
        assert(cpu_ms() - wait_start < 100.0);
        assert(pool.stats().completed == 1);
    }

    // 8) Graceful shutdown (Drain): semua task selesai, termasuk yang masih menunggu retry.
    {
        std::atomic<int> done{0};
        WorkerPool pool{[&](const Task& t) {
            if (t.name == "flaky" && t.attempts < 2) throw std::runtime_error("sekali");
            std::this_thread::sleep_for(1ms);
            ++done;
        }, 2, RetryPolicy{.max_attempts = 3, .base_delay = 20ms, .max_delay = 100ms}};

        for (int i = 0; i < 50; ++i) pool.add("job", Priority::Normal);
        const auto flaky = pool.add("flaky", Priority::Normal);

        assert(pool.shutdown(ShutdownMode::Drain) == 0);
        assert(done == 51);
        assert(pool.get(flaky).status == Status::Completed && pool.get(flaky).attempts == 2);
        assert(pool.stats().completed == 51);

        bool rejected = false;
        try { (void)pool.add("terlambat", Priority::Critical); } catch (const PoolStopped&) { rejected = true; }
        assert(rejected);
        assert(pool.shutdown() == 0);   // idempotent
    }

    // 9) Shutdown Now: task RUNNING diselesaikan, sisanya tetap PENDING dan tidak dijalankan.
    {
        std::atomic<bool> release{false};
        std::atomic<int> runs{0};
        WorkerPool pool{[&](const Task&) {
            ++runs;
            while (!release) std::this_thread::sleep_for(1ms);
        }, 1};

        const auto gate = pool.add("gate", Priority::Normal);
        assert(spin_until([&] { return pool.get(gate).status == Status::Running; }));
        for (int i = 0; i < 10; ++i) pool.add("antre", Priority::Normal);

        std::size_t left = 0;
        std::jthread closer{[&] { left = pool.shutdown(ShutdownMode::Now); }};
        assert(spin_until([&] { return !pool.accepting(); }));   // abort_ sudah aktif juga
        release = true;
        closer.join();

        assert(left == 10);
        assert(runs == 1);
        assert(pool.get(gate).status == Status::Completed);
        assert(pool.stats().pending == 10 && pool.stats().completed == 1);
        assert(pool.wait_idle_for(1s));   // tidak menggantung setelah pool berhenti
    }

    // 10) shutdown() dari dalam executor ditolak (akan join thread sendiri).
    {
        std::atomic<WorkerPool*> self{nullptr};
        std::atomic<bool> rejected{false};
        WorkerPool pool{[&](const Task&) {
            try { self.load()->shutdown(); } catch (const InvalidState&) { rejected = true; }
        }, 1};
        self = &pool;
        pool.add("x", Priority::Normal);
        assert(pool.wait_idle_for(5s));
        assert(rejected);
    }

    // 11) cancel() task yang sedang menunggu retry; remove() task RUNNING ditolak.
    {
        std::atomic<bool> in_executor{false}, release{false};
        WorkerPool pool{[&](const Task& t) {
            if (t.name == "tahan") {
                in_executor = true;
                while (!release) std::this_thread::sleep_for(1ms);
                return;
            }
            throw std::runtime_error("gagal");
        }, 2, RetryPolicy{.max_attempts = 5, .base_delay = 500ms, .max_delay = 5000ms}};

        const auto hold = pool.add("tahan", Priority::Normal);
        assert(spin_until([&] { return in_executor.load(); }));
        bool remove_rejected = false;
        try { pool.remove(hold); } catch (const InvalidState&) { remove_rejected = true; }
        assert(remove_rejected);

        const auto retrying = pool.add("gagal", Priority::Normal);
        assert(spin_until([&] {
            const Task t = pool.get(retrying);
            return t.attempts == 1 && t.status == Status::Pending;
        }));
        pool.cancel(retrying);   // sedang di delayed_
        assert(pool.get(retrying).status == Status::Cancelled);

        release = true;
        assert(pool.wait_idle_for(5s));   // tidak menunggu retry yang sudah dibatalkan
        assert(pool.get(retrying).attempts == 1);
    }

    // 12) Overflow TaskId + validasi konfigurasi.
    {
        constexpr TaskId kMax = std::numeric_limits<TaskId>::max();
        WorkerPool pool{WorkerPool::Executor{}, 1, RetryPolicy{}, kMax - 1};

        const auto id = pool.add("terakhir", Priority::Normal);
        assert(id == kMax - 1);
        for (int i = 0; i < 3; ++i) {   // gagal berulang, hasilnya selalu sama
            bool full = false;
            try { (void)pool.add("kelebihan", Priority::Critical); } catch (const CapacityExceeded&) { full = true; }
            assert(full);
        }
        assert(pool.stats().total == 1);

        auto rejects = [](auto make) {
            try { make(); } catch (const InvalidArgument&) { return true; }
            return false;
        };
        assert(rejects([] { WorkerPool p{WorkerPool::Executor{}, 0}; }));
        assert(rejects([] { WorkerPool p{WorkerPool::Executor{}, 1, RetryPolicy{.max_attempts = 0}}; }));
        assert(rejects([] { WorkerPool p{WorkerPool::Executor{}, 1, RetryPolicy{}, 0}; }));
        assert(rejects([] {
            WorkerPool p{WorkerPool::Executor{}, 1, RetryPolicy{.base_delay = 10s, .max_delay = 1s}};
        }));
    }

    // 13) Output concurrent lewat osyncstream: worker dan CLI menulis bersamaan, tidak ada baris terpotong.
    {
        constexpr int kTasks = 1000;
        std::ostringstream out;
        std::string script;
        for (int i = 0; i < 300; ++i) script += "stats\n";
        script += "quit\n";
        std::istringstream in{script};

        {
            WorkerPool pool{[&out](const Task& t) {
                std::osyncstream(out) << std::format("[RUN] #{} {} ({})\n", t.id, t.name,
                                                     to_string(t.priority));
            }, 3};
            for (int i = 0; i < kTasks; ++i) pool.add("job", static_cast<Priority>(i % 4));

            Cli cli{pool, in, out};
            assert(cli.run() == ShutdownMode::Drain);
            assert(pool.shutdown(ShutdownMode::Drain) == 0);
        }

        constexpr std::string_view prompt = "xiaer> ";
        int run_lines = 0;
        std::istringstream lines{out.str()};
        for (std::string line; std::getline(lines, line);) {
            while (line.starts_with(prompt)) line.erase(0, prompt.size());
            if (line.empty() || line.starts_with("Xiaer Worker")) continue;
            if (line.starts_with("[RUN] #")) {
                assert(line.ends_with(')'));
                ++run_lines;
                continue;
            }
            const bool stat_line =
                line.starts_with("Total     :") || line.starts_with("Selesai   :") ||
                line.starts_with("Menunggu  :") || line.starts_with("Berjalan  :") ||
                line.starts_with("Gagal     :") || line.starts_with("Dibatalkan:");
            assert(stat_line && std::isdigit(static_cast<unsigned char>(line.back())));
        }
        assert(run_lines == kTasks);
    }

    std::cout << "semua selftest lulus\n";
}

}  // namespace xiaer

// ============================================================================
// Entry point
// ============================================================================

int main(int argc, char** argv) {
    using namespace std::chrono_literals;

    std::size_t workers = 2;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--selftest") {
            xiaer::selftest();
            return 0;
        }
        if (arg == "--workers" && i + 1 < argc) {
            const std::string_view value = argv[++i];
            const auto [ptr, ec] = std::from_chars(value.data(), value.data() + value.size(), workers);
            if (ec != std::errc{} || ptr != value.data() + value.size() || workers == 0) {
                std::cerr << "--workers harus angka >= 1\n";
                return 1;
            }
            continue;
        }
        std::cerr << "pemakaian: " << argv[0] << " [--workers N] | --selftest\n";
        return 1;
    }

    // Executor demo: pekerjaan disimulasikan dengan tidur sebentar.
    auto executor = [](const xiaer::Task& task) {
        std::osyncstream(std::cout) << std::format("[RUN]  #{} {} ({}) percobaan {}\n", task.id,
                                                   task.name, xiaer::to_string(task.priority),
                                                   task.attempts);
        std::this_thread::sleep_for(150ms);

        if (task.name.starts_with("perm")) throw xiaer::PermanentError("input tidak valid");
        if (task.name.starts_with("fail")) throw std::runtime_error("gagal terus");
        if (task.name.starts_with("flaky") && task.attempts < 3) {
            throw std::runtime_error("gagal sementara");
        }
        std::osyncstream(std::cout) << std::format("[OK]   #{} {}\n", task.id, task.name);
    };

    xiaer::WorkerPool pool{executor, workers,
                           xiaer::RetryPolicy{.max_attempts = 3, .base_delay = 300ms, .max_delay = 2s}};

    xiaer::Cli cli{pool, std::cin, std::cout};
    const auto mode = cli.run();

    std::osyncstream(std::cout)
        << (mode == xiaer::ShutdownMode::Drain ? "Menyelesaikan semua task lalu berhenti...\n"
                                               : "Berhenti sekarang...\n");
    const auto left = pool.shutdown(mode);
    std::osyncstream(std::cout) << std::format("Pool berhenti. Task PENDING tersisa: {}\n", left);
    return 0;
}

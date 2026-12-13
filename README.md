# xiaer-worker-pooll

Single-file C++20 concurrent worker pool dengan priority scheduling, FIFO untuk prioritas yang sama, exponential backoff retry, `PermanentError`, CLI interaktif, dan dua mode shutdown (`Drain` dan `Now`).

## Build & Run

Membutuhkan compiler C++20 yang mendukung `<format>` dan `<syncstream>` (misalnya GCC 13+).

```bash
g++ -std=c++20 -Wall -Wextra -Wpedantic -pthread xiaer.cpp -o xiaer
./xiaer              # default 2 worker + CLI interaktif
./xiaer --workers 4  # jalankan dengan N worker

Selftest & ThreadSanitizer
Jangan kompilasi selftest dengan -DNDEBUG karena pengujian memakai assert.
g++ -std=c++20 -Wall -Wextra -Wpedantic -pthread xiaer.cpp -o xiaer_test
./xiaer_test --selftest

g++ -std=c++20 -O1 -g -pthread -fsanitize=thread -fno-omit-frame-pointer xiaer.cpp -o xiaer_tsan
./xiaer_tsan --selftest

Cara Kerja
 * Antrean (ready_ dan delayed_): Task siap jalan masuk ke ready_ (prioritas tertinggi dulu: CRITICAL, HIGH, NORMAL, LOW, lalu FIFO berdasarkan TaskId). Task yang gagal sementara masuk ke delayed_ sampai waktu retry-nya tiba agar tidak menyumbat task lain.
 * Eksekusi tanpa lock: Worker mengklaim task (Claim), melepas mutex saat menjalankan executor(task) agar task bisa jalan paralel dan aman jika callback memanggil balik pool, lalu mengunci lagi untuk menyimpan hasil (Completed, Pending untuk retry, atau Failed).
 * Retry & Error: PermanentError langsung mengubah status task menjadi Failed. Exception lain memicu retry dengan jeda \min(\text{base\_delay} \times 2^{\text{failures}-1}, \text{max\_delay}) hingga max_attempts. Default RetryPolicy memakai max_attempts = 3, base_delay = 100ms, dan max_delay = 5000ms.
 * Shutdown: Drain menyelesaikan task yang antre dan menunggu retry sampai tuntas; Now (dan destructor) hanya menunggu task yang sedang Running selesai lalu berhenti. Keduanya mengembalikan jumlah task Pending yang tersisa.
 * Output CLI: Menggunakan std::osyncstream agar output CLI dan worker tidak saling terpotong saat berjalan bersamaan.
Perintah CLI
 * add <LOW|NORMAL|HIGH|CRITICAL> <nama> — tambah task
 * remove <id> — hapus task (menolak task yang sedang Running)
 * cancel <id> — batalkan task Pending (termasuk yang menunggu retry)
 * list — tampilkan semua task beserta last_error jika ada
 * wait — tunggu sampai pool idle
 * stats — tampilkan statistik jumlah task per status
 * help — tampilkan bantuan perintah
 * quit [drain|now] — keluar dari CLI (default drain)
Contoh penggunaan:
xiaer> add HIGH compile_project
Task #1 ditambahkan [HIGH]
xiaer> add CRITICAL database_backup
Task #2 ditambahkan [CRITICAL]
xiaer> stats
Total     : 2
Selesai   : 1
Menunggu  : 1
Berjalan  : 0
Gagal     : 0
Dibatalkan: 0

Catatan & Cakupan Selftest
 * executor dipanggil dari banyak worker thread sehingga implementasinya harus thread-safe.
 * Jangan panggil shutdown() dari dalam worker thread pool itu sendiri, dan hindari memanggil wait_idle() dari executor yang menunggu dirinya sendiri.
 * Task yang sedang Running tidak bisa di-remove() maupun di-cancel().
 * --selftest mencakup 13 skenario: prioritas & FIFO, eksekusi multi-worker, exponential backoff, batas percobaan retry, PermanentError, isolasi task gagal, tidur tanpa busy-wait, shutdown Drain, shutdown Now, penolakan shutdown() dari worker, cancel()/remove(), batas TaskId & validasi konfigurasi, serta sinkronisasi output lewat osyncstream.
Author: 伯爵|•Xiàěr · License: MIT


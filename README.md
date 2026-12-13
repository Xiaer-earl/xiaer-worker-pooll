# xiaer-worker-pooll
C++20 Concurrent Worker Pool
Xiaer Worker Pool

A C++20 concurrent worker pool featuring priority-based task scheduling, exponential backoff retries, thread-safe task management, and configurable shutdown modes.

"C++20" (https://img.shields.io/badge/C%2B%2B-20-blue)
"Platform" (https://img.shields.io/badge/Platform-Cross--platform-lightgrey)
"License" (https://img.shields.io/badge/License-MIT-green)

Overview

Xiaer Worker Pool is a single-file C++20 project that implements a concurrent task scheduler using multiple worker threads.

Tasks are processed according to their priority, with FIFO ordering for tasks sharing the same priority. Failed tasks can be retried automatically using exponential backoff, while permanent failures are marked as terminal.

The project focuses on concurrency control, task lifecycle management, exception handling, and predictable shutdown behavior.

Features

- Concurrent Execution — Multiple workers powered by "std::jthread".
- Priority Scheduling — Four priority levels: "LOW", "NORMAL", "HIGH", and "CRITICAL".
- FIFO Ordering — Tasks with equal priority are processed in insertion order.
- Automatic Retry — Exponential backoff with configurable retry limits.
- Permanent Failure Handling — "PermanentError" immediately transitions a task to "FAILED".
- Thread Safety — Shared scheduler state protected by mutexes.
- Condition Variable — Workers sleep while idle instead of continuously polling.
- Delayed Task Queue — Tasks waiting for retry do not block ready tasks.
- Task Management — Add, remove, cancel, inspect, and monitor tasks.
- Statistics — Track completed, pending, running, failed, and cancelled tasks.
- Graceful Shutdown — Supports both "Drain" and "Now" modes.
- Synchronized Output — Uses "std::osyncstream" for concurrent console output.
- Self-tests — Includes 13 test scenarios covering scheduling, concurrency, retry behavior, and shutdown.

Requirements

- C++20 compatible compiler.
- GCC 13+ recommended.
- Standard library support for "<format>" and "<syncstream>".
- POSIX-compatible environment or another environment with suitable C++ threading support.

Build

Compile using:

g++ -std=c++20 -Wall -Wextra -Wpedantic -pthread xiaer.cpp -o xiaer

Usage

Interactive CLI

Start with the default two workers:

./xiaer

Specify the number of workers:

./xiaer --workers 4

Run self-tests

./xiaer --selftest

Do not compile the self-test build with "-DNDEBUG", because the tests use "assert".

ThreadSanitizer

For additional concurrency diagnostics:

g++ -std=c++20 -O1 -g -pthread \
    -fsanitize=thread \
    -fno-omit-frame-pointer \
    xiaer.cpp -o xiaer_tsan

Run:

./xiaer_tsan --selftest

CLI Commands

Command| Description
"add <PRIORITY> <name>"| Add a task
"remove <id>"| Remove a task
"cancel <id>"| Cancel a pending task
"list"| Display all tasks
"wait"| Wait until the pool becomes idle
"stats"| Display scheduler statistics
"help"| Display available commands
"quit"| Exit using Drain mode
"quit drain"| Finish pending work before exiting
"quit now"| Stop accepting work and leave pending tasks untouched

Example

xiaer> add HIGH compile_project
Task #1 ditambahkan [HIGH]

xiaer> add CRITICAL database_backup
Task #2 ditambahkan [CRITICAL]

xiaer> add NORMAL flaky_connection
Task #3 ditambahkan [NORMAL]

xiaer> stats
Total     : 3
Selesai   : 2
Menunggu  : 1
Berjalan  : 0
Gagal     : 0
Dibatalkan: 0

xiaer> list

The example is illustrative; actual execution order and statistics depend on worker timing.

Task Priority

Tasks are scheduled using four priority levels:

Priority| Scheduling
"CRITICAL"| Highest
"HIGH"| High
"NORMAL"| Normal
"LOW"| Lowest

Tasks with the same priority follow FIFO ordering.

Task Lifecycle

Each task can have one of the following states:

Status| Description
"PENDING"| Waiting for execution or retry
"RUNNING"| Currently being executed
"COMPLETED"| Successfully completed
"FAILED"| Permanently failed or retry limit reached
"CANCELLED"| Cancelled by the user

"COMPLETED", "FAILED", and "CANCELLED" are terminal states.

Retry Policy

The scheduler supports configurable retry behavior.

Default configuration:

RetryPolicy{
    .max_attempts = 3,
    .base_delay = std::chrono::milliseconds{100},
    .max_delay = std::chrono::milliseconds{5000}
};

The retry delay follows exponential backoff:

[
D(n) = \min(B \times 2^{n-1}, D_{\max})
]

Where:

- "B" is the base delay.
- "n" is the number of failures.
- "Dmax" is the maximum retry delay.

Example:

Failure| Retry Delay
1| 100 ms
2| 200 ms
3| 400 ms
4| 800 ms
5+| 1000 ms (with a 1000 ms cap)

Regular exceptions trigger retries until the attempt limit is reached.

"PermanentError" immediately marks a task as "FAILED", without further retries.

Shutdown Modes

Drain

pool.shutdown(xiaer::ShutdownMode::Drain);

- Stops accepting new tasks.
- Processes pending tasks.
- Waits for delayed retries.
- Joins all worker threads.

Now

pool.shutdown(xiaer::ShutdownMode::Now);

- Stops accepting new tasks.
- Allows currently running tasks to finish.
- Leaves unprocessed tasks in "PENDING".
- Joins all worker threads.

Both modes return the number of pending tasks remaining after shutdown.

The destructor uses "Now" by default.

Architecture

The worker pool uses two separate scheduling queues:

1. Ready Queue

Stores tasks ready for execution, ordered by priority and FIFO insertion order.

2. Delayed Queue

Stores tasks waiting for their retry deadline, ordered by the earliest retry time.

The worker execution flow follows three stages:

       READY QUEUE
            |
            v
       CLAIM TASK
            |
            v
    EXECUTE WITHOUT LOCK
            |
            v
      COMMIT RESULT
            |
       +----+----+
       |         |
       v         v
   COMPLETED   FAILURE
                 |
          +------+------+
          |             |
          v             v
       RETRY          FAILED
          |
          v
    DELAYED QUEUE
          |
          v
     READY QUEUE

The executor runs outside the scheduler mutex, allowing multiple workers to execute tasks concurrently.

Self-test Coverage

The included self-test suite covers 13 scenarios:

1. Priority scheduling and FIFO ordering.
2. Concurrent execution with multiple workers.
3. Exponential backoff retry behavior.
4. Retry exhaustion and terminal failure.
5. Immediate failure using "PermanentError".
6. Failed tasks not blocking other tasks.
7. Idle worker behavior without busy-waiting.
8. Graceful shutdown using "Drain".
9. Immediate shutdown using "Now".
10. Rejecting shutdown from the worker's own executor.
11. Cancellation of delayed tasks and protection of running tasks.
12. Task ID overflow and configuration validation.
13. Synchronized output from concurrent workers and CLI.

Design Considerations

- The executor may be called concurrently and must therefore be thread-safe.
- Running tasks cannot be removed or cancelled.
- Scheduler state is protected by a mutex.
- Worker threads use condition variables to avoid busy-waiting.
- Allocation failures inside worker execution are treated as fatal.
- "shutdown()" must not be called from the pool's own worker thread.
- "wait_idle()" should not be called from an executor waiting for its own completion.
- Shutdown waits for running executors to return; it does not forcibly terminate them.

Project Information

Project: Xiaer Worker Pool
Author: 伯爵|•Xiàěr
Language: C++20
Type: Concurrent Task Scheduler / Worker Pool
Format: Single-file implementation

---

Built as a C++20 concurrency and task scheduling project.

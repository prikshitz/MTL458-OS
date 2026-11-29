#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAX_JOBS 16
#define MAX_NAME 15
#define PIPE_BUF_INTERNAL 256
#define READ_BUF_SIZE 1024

typedef struct {
    int data[MAX_JOBS]; // stores job numbers waiting in this queue
    int head; // points to the first waiting job
    int tail; // marks where the next job is added
    int count; // tracks how many jobs are waiting
} Queue;

typedef struct {
    char name[16]; // stores the job's name
    pid_t pid; // identifies the child process
    int arrival; // records when the job arrives
    int cpu_total; // stores the full requested CPU time
    int cpu_left; // tracks how much CPU time remains
    int io_every; // says how often the job requests I/O
    int io_dur; // stores how long each I/O wait lasts
    int turn_ms_left; // tracks time left in the current turn
    int allotment_quanta_left; // counts turns left before demotion
    int io_end_ms; // records when the current I/O ends
    int is_blocked; // marks jobs that are waiting for I/O
    int is_started; // marks jobs that have arrived and launched
    int original_position; // keeps input order for tie breaking

    int current_queue; // stores the job's current priority level
    int finished; // marks jobs that used all their CPU time
    int ready_seen; // records that the child is ready to run
    int ready_pending_after_io; // tracks a ready notice received during I/O
    int is_stopped; // records whether the child process is paused
    int in_ready_queue; // prevents the job from being queued twice
    int run_started_ms; // records when the current turn began
    int io_elapsed_ms; // tracks CPU time since the last I/O
} Job;

static int g_n; // stores how many priority queues exist
static int g_boost_period; // stores the time between queue boosts
static int g_gaming; // selects how I/O affects turn counters
static int g_quantum[MAX_JOBS];
static int g_allotment[MAX_JOBS];
static Job g_jobs[MAX_JOBS];
static Queue g_queues[MAX_JOBS];
static int g_running = -1; // stores the running job number or -1
static int g_finished_jobs; // counts jobs that have finished
static int g_total_jobs; // counts jobs loaded from the input
static int g_pipe_fd[2] = {-1, -1};
static char g_pipe_buffer[READ_BUF_SIZE * 4];
static size_t g_pipe_buffer_len;
static struct timespec g_epoch; // marks the scheduler's start time
static int g_last_boost_ms;
static bool g_idle_logged;
static int g_last_logged_ms;

static void die(const char *msg)
{
    perror(msg); // prints the system error message
    exit(EXIT_FAILURE); // stops after a fatal error
}

static int elapsed_ms(void)
{
    struct timespec now; // holds the current monotonic clock reading
    if (clock_gettime(CLOCK_MONOTONIC, &now) == -1) {
        die("clock_gettime");
    }

    int64_t sec = (int64_t)now.tv_sec - (int64_t)g_epoch.tv_sec; // finds elapsed whole seconds
    int64_t nsec = (int64_t)now.tv_nsec - (int64_t)g_epoch.tv_nsec; // finds leftover nanoseconds
    int64_t ms = sec * 1000 + nsec / 1000000; // converts the difference into milliseconds
    if (ms < 0) { // prevents a negative time value
        ms = 0;
    }
    if (ms > INT32_MAX) { // keeps the value within the int range
        return INT32_MAX;
    }
    return (int)ms;
}

static void sleep_us(long usec)
{
    struct timespec req; // holds the requested pause
    req.tv_sec = usec / 1000000L; // separates full seconds
    req.tv_nsec = (usec % 1000000L) * 1000L; // converts the remainder into nanoseconds
    while (nanosleep(&req, &req) == -1 && errno == EINTR) {
    }
}

static void queue_init(Queue *q)
{
    q->head = 0; // starts at the first array slot
    q->tail = 0; // starts adding at the first array slot
    q->count = 0; // marks the queue as empty
}

static bool queue_empty(const Queue *q)
{
    return q->count == 0; // checks whether any jobs are waiting
}

static bool queue_contains(const Queue *q, int job_idx)
{
    for (int i = 0; i < q->count; ++i) { // checks each job in the queue
        int pos = (q->head + i) % MAX_JOBS; // wraps the position around the array
        if (q->data[pos] == job_idx) { // checks for the requested job
            return true;
        }
    }
    return false;
}

static void queue_push_tail(Queue *q, int job_idx)
{
    if (q->count >= MAX_JOBS) { // checks that the queue has room
        fprintf(stderr, "internal error: queue overflow\n");
        exit(EXIT_FAILURE);
    }
    q->data[q->tail] = job_idx; // saves the job at the back
    q->tail = (q->tail + 1) % MAX_JOBS; // moves the back marker forward
    q->count++; // records one more waiting job
}

static void queue_push_head(Queue *q, int job_idx)
{
    if (q->count >= MAX_JOBS) { // checks that the queue has room
        fprintf(stderr, "internal error: queue overflow\n");
        exit(EXIT_FAILURE);
    }
    q->head = (q->head - 1 + MAX_JOBS) % MAX_JOBS; // makes a new slot at the front
    q->data[q->head] = job_idx; // saves the job at the front
    q->count++; // records one more waiting job
}

static int queue_pop_head(Queue *q)
{
    if (queue_empty(q)) { // returns early when there is nothing to remove
        return -1;
    }
    int value = q->data[q->head]; // saves the first job before moving the head
    q->head = (q->head + 1) % MAX_JOBS; // moves the head to the next slot
    q->count--; // records one fewer waiting job
    return value;
}

static int queue_peek_head(const Queue *q)
{
    if (queue_empty(q)) { // reports no job when the queue is empty
        return -1;
    }
    return q->data[q->head]; // reads the first job without removing it
}

static void queue_remove_job(Queue *q, int job_idx)
{
    if (!queue_contains(q, job_idx)) { // skips work if the job is not present
        return;
    }

    int temp[MAX_JOBS]; // temporarily stores jobs that should stay
    int new_count = 0; // counts jobs copied into temporary storage
    while (!queue_empty(q)) { // copies each waiting job out of the queue
        int x = queue_pop_head(q); // removes the next job for checking
        if (x != job_idx) { // keeps every job except the target
            temp[new_count++] = x;
        }
    }

    for (int i = 0; i < new_count; ++i) { // puts the remaining jobs back in order
        queue_push_tail(q, temp[i]);
    }
}

static int find_job_by_name(const char *name)
{
    for (int i = 0; i < g_total_jobs; ++i) { // searches all loaded jobs
        if (strcmp(g_jobs[i].name, name) == 0) { // compares this job's name to the message
            return i;
        }
    }
    return -1;
}

// Keep log timestamps monotonic.
static int log_time(int time_ms)
{
    if (time_ms < g_last_logged_ms) { // keeps timestamps from going backward
        time_ms = g_last_logged_ms;
    }
    g_last_logged_ms = time_ms; // remembers this timestamp for the next event
    return time_ms;
}

static void log_arrive(const Job *job, int time_ms)
{
    printf("%d ARRIVE %s\n", log_time(time_ms), job->name); // prints when a job arrives
}

static void log_run(const Job *job, int time_ms)
{
    printf("%d RUN %s Q%d\n", log_time(time_ms), job->name, job->current_queue); // prints which job starts running
}

static void log_idle(int time_ms)
{
    printf("%d IDLE\n", log_time(time_ms)); // prints when the CPU has no job
}

static void log_qexpire(const Job *job, int time_ms)
{
    printf("%d QEXPIRE %s Q%d\n", log_time(time_ms), job->name, job->current_queue); // prints when a turn expires
}

static void log_demote(const Job *job, int time_ms, int from, int to)
{
    printf("%d DEMOTE %s Q%d Q%d\n", log_time(time_ms), job->name, from, to); // prints a move to a lower queue
}

static void log_io_start(const Job *job, int time_ms)
{
    printf("%d IO_START %s\n", log_time(time_ms), job->name); // prints when a job begins I/O
}

static void log_io_end(const Job *job, int time_ms)
{
    printf("%d IO_END %s\n", log_time(time_ms), job->name); // prints when a job finishes I/O
}

static void log_boost(int time_ms)
{
    printf("%d BOOST\n", log_time(time_ms)); // prints when queues get boosted
}

static void log_finish(const Job *job, int time_ms)
{
    printf("%d FINISH %s\n", log_time(time_ms), job->name); // prints when a job is done
}

static void account_running_until(Job *job, int now_ms)
{
    if (job == NULL || g_running < 0) { // skips accounting when no job is running
        return;
    }

    int real_delta = now_ms - job->run_started_ms; // measures how long this run lasted
    if (real_delta <= 0) { // ignores events that did not advance time
        return;
    }


    // I/O timing keeps running across quantum boundaries.
    if (job->io_every > 0) {
        job->io_elapsed_ms += real_delta; // tracks CPU time since the last I/O
    }

    int delta = real_delta; // starts with the full elapsed time
    if (delta > job->turn_ms_left) {
        delta = job->turn_ms_left; // caps use at the time left in this turn
    }
    if (delta > 0) {
        job->turn_ms_left -= delta; // reduces the remaining turn time
        if (job->cpu_left > 0) { // only subtract from unfinished work
            job->cpu_left -= delta; // reduces the remaining CPU work
            if (job->cpu_left < 0) { // keeps the remaining work from going negative
                job->cpu_left = 0; // sets finished work to zero
            }
        }
    }
    job->run_started_ms = now_ms; // starts measuring the next run segment here
}

static void refill_turn(Job *job)
{
    job->turn_ms_left = g_quantum[job->current_queue]; // gives the job a full turn
}

static void refill_allotment(Job *job)
{
    job->allotment_quanta_left = g_allotment[job->current_queue]; // resets turns available at this level
}

static void ready_enqueue_tail(int job_idx)
{
    Job *job = &g_jobs[job_idx]; // gets the job to add
    Queue *q = &g_queues[job->current_queue];
    if (!job->finished && !job->is_blocked && job->pid > 0 && !queue_contains(q, job_idx)) { // adds only eligible jobs once
        queue_push_tail(q, job_idx);
        job->in_ready_queue = 1; // remembers that the job is queued
    }
}

static void ready_enqueue_head(int job_idx)
{
    Job *job = &g_jobs[job_idx];
    Queue *q = &g_queues[job->current_queue];
    if (!job->finished && !job->is_blocked && job->pid > 0 && !queue_contains(q, job_idx)) { // avoids duplicate or blocked jobs
        queue_push_head(q, job_idx);
        job->in_ready_queue = 1; // records the queue membership
    }
}

static int highest_ready_queue(void)
{
    for (int q = g_n - 1; q >= 0; --q) { // checks queues from highest priority down
        if (!queue_empty(&g_queues[q])) { // stops at the first queue with work
            return q;
        }
    }
    return -1;
}

static void remove_from_all_queues(int job_idx)
{
    for (int q = 0; q < g_n; ++q) { // checks every priority queue
        queue_remove_job(&g_queues[q], job_idx);
    }
    g_jobs[job_idx].in_ready_queue = 0; // clears the job's queue marker
}

static bool child_is_stopped(int job_idx)
{
    Job *job = &g_jobs[job_idx]; // gets the child process details
    if (job->pid <= 0 || job->finished) { // treats missing or finished children as stopped
        return true;
    }
    if (job->is_stopped) { // uses the state already recorded
        return true;
    }

    int status;
    pid_t r;
    do {
        r = waitpid(job->pid, &status, WNOHANG | WUNTRACED); // checks child state without waiting
    } while (r == -1 && errno == EINTR);

    if (r == job->pid) {
        if (WIFSTOPPED(status)) { // records that the child paused
            job->is_stopped = 1; // saves the stopped state
            return true;
        }
        if (WIFEXITED(status) || WIFSIGNALED(status)) {
            return true;
        }
    }
    return false;
}

static bool wait_until_child_stopped(int job_idx, int timeout_ms)
{
    int start = elapsed_ms(); // remembers when the wait began
    for (;;) {
        if (child_is_stopped(job_idx)) { // returns when the child has stopped
            return true;
        }
        if (elapsed_ms() - start >= timeout_ms) { // stops waiting at the time limit
            return false;
        }
        sleep_us(1000L);
    }
}

static void send_stop_and_confirm(int job_idx)
{
    Job *job = &g_jobs[job_idx]; // gets the child that should pause
    if (job->pid <= 0 || job->finished || job->is_blocked) { // skips children that cannot be running
        return;
    }

    if (!child_is_stopped(job_idx)) { // sends a stop only when needed
        if (kill(job->pid, SIGSTOP) == -1 && errno != ESRCH) { // asks the operating system to pause the child
            die("kill(SIGSTOP)");
        }

        // Confirm the stop before another child can run.
        int status;
        pid_t r;
        do {
            r = waitpid(job->pid, &status, WUNTRACED);
        } while (r == -1 && errno == EINTR);

        if (r == job->pid) {
            if (WIFSTOPPED(status)) { // checks that the stop signal took effect
                job->is_stopped = 1; // remembers that the child is paused
            } else if (WIFEXITED(status) || WIFSIGNALED(status)) {

            }
        } else if (r == -1 && errno != ECHILD) {

            (void)wait_until_child_stopped(job_idx, 100);
        }
    }
}

static void send_continue(int job_idx)
{
    Job *job = &g_jobs[job_idx]; // gets the child that should resume
    if (job->pid <= 0 || job->finished || job->is_blocked) { // skips jobs that cannot run now
        return;
    }

    if (!wait_until_child_stopped(job_idx, 100)) {
        fprintf(stderr, "child %s did not reach a stopped state\n", job->name);
        exit(EXIT_FAILURE);
    }

    if (kill(job->pid, SIGCONT) == -1) { // asks the operating system to resume the child
        if (errno == ESRCH) {
            fprintf(stderr, "child %s disappeared before SIGCONT\n", job->name);
            exit(EXIT_FAILURE);
        }
        die("kill(SIGCONT)");
    }
    job->is_stopped = 0; // records that the child is running again
}

static void mark_child_reaped(Job *job)
{
    int status;
    for (;;) {
        pid_t r = waitpid(job->pid, &status, 0); // waits for the child to exit
        if (r == job->pid) { // stops once the child has been collected
            break;
        }
        if (r == -1 && errno == EINTR) { // retries if a signal interrupted the wait
            continue;
        }
        if (r == -1 && errno == ECHILD) {
            break;
        }
        if (r == -1) {
            die("waitpid");
        }
    }
}

static int get_next_arrival_time(int now_ms)
{
    int best = INT32_MAX; // starts with no known arrival
    for (int i = 0; i < g_total_jobs; ++i) {
        Job *job = &g_jobs[i]; // checks one job from the input
        if (!job->is_started && job->arrival >= now_ms && job->arrival < best) { // keeps the earliest upcoming arrival
            best = job->arrival; // saves this job's arrival time
        }
    }
    return best;
}

static int get_due_arrival_time(int now_ms)
{
    int best = INT32_MAX; // starts with no arrival due
    for (int i = 0; i < g_total_jobs; ++i) {
        Job *job = &g_jobs[i];
        if (!job->is_started && job->arrival <= now_ms && job->arrival < best) { // finds the earliest arrival already due
            best = job->arrival;
        }
    }
    return best;
}

static int get_next_io_end_time(int now_ms)
{
    int best = INT32_MAX; // starts with no I/O deadline
    for (int i = 0; i < g_total_jobs; ++i) {
        Job *job = &g_jobs[i];
        if (job->is_started && !job->finished && job->is_blocked &&
            job->io_end_ms >= now_ms && job->io_end_ms < best) {
            best = job->io_end_ms; // saves the soonest I/O end time
        }
    }
    return best;
}

static int get_due_io_end_time(int now_ms)
{
    int best = INT32_MAX; // starts with no completed I/O
    for (int i = 0; i < g_total_jobs; ++i) {
        Job *job = &g_jobs[i];
        if (job->is_started && !job->finished && job->is_blocked &&
            job->io_end_ms <= now_ms && job->io_end_ms < best) {
            best = job->io_end_ms; // saves the earliest completed I/O
        }
    }
    return best;
}

static int get_next_boost_time(int now_ms)
{
    if (g_boost_period <= 0 || g_finished_jobs == g_total_jobs) { // skips disabled boosts and finished workloads
        return INT32_MAX;
    }

    if (g_last_boost_ms <= now_ms) { // calculates a later boost if this one is due
        int k = now_ms / g_boost_period + 1; // finds the next boost number
        if (k <= 0) {
            k = 1;
        }
        return k * g_boost_period; // converts the boost number into a time
    }
    return g_last_boost_ms;
}

static int get_running_quantum_deadline(void)
{
    if (g_running < 0) { // has no deadline when the CPU is idle
        return INT32_MAX;
    }
    Job *job = &g_jobs[g_running]; // gets the job using the CPU
    return job->run_started_ms + job->turn_ms_left; // calculates when its turn ends
}

static void process_arrivals_at(int event_time)
{
    for (int i = 0; i < g_total_jobs; ++i) { // checks jobs in input order
        Job *job = &g_jobs[i];
        if (job->is_started || job->arrival > event_time) { // skips jobs that have not arrived yet
            continue;
        }

        job->is_started = 1; // marks this job as launched
        job->is_blocked = 0; // starts the job without an I/O wait
        job->finished = 0;
        job->current_queue = g_n - 1; // gives new jobs the highest priority
        refill_turn(job);
        refill_allotment(job);

        pid_t pid = fork(); // creates a process for the job's workload
        if (pid == -1) { // handles failure to create a child
            die("fork");
        }

        if (pid == 0) { // configures the child before starting its program
            if (dup2(g_pipe_fd[1], 3) == -1) { // sends child messages through the shared pipe
                _exit(127);
            }

            if (g_pipe_fd[0] != -1 && g_pipe_fd[0] != 3) { // closes the unused read end in the child
                close(g_pipe_fd[0]);
            }
            if (g_pipe_fd[1] != 3) { // closes the original write descriptor
                close(g_pipe_fd[1]);
            }

            char cpu_buf[32]; // holds CPU time as text
            char io_every_buf[32]; // holds the I/O interval as text
            char io_dur_buf[32]; // holds the I/O duration as text
            (void)snprintf(cpu_buf, sizeof(cpu_buf), "%d", job->cpu_total); // formats CPU time for the workload
            (void)snprintf(io_every_buf, sizeof(io_every_buf), "%d", job->io_every); // formats the I/O interval
            (void)snprintf(io_dur_buf, sizeof(io_dur_buf), "%d", job->io_dur); // formats the I/O duration

            execl("./workload", "./workload", job->name, cpu_buf,
                  io_every_buf, io_dur_buf, (char *)NULL);
            _exit(127); // exits if the workload could not start
        }

        job->pid = pid; // saves the child process ID
        job->in_ready_queue = 0;
        job->ready_seen = 1; // makes the new job eligible for dispatch
        ready_enqueue_tail(i); // adds the job to its priority queue
        log_arrive(job, event_time); // records the arrival in the event log
    }
}

typedef struct {
    int type;
    int job_idx;
} Message;

static Message g_messages[MAX_JOBS * 4];
static int g_message_count;

static void parse_complete_lines(void)
{
    size_t start = 0; // marks the beginning of unread text
    for (;;) {
        char *newline = memchr(g_pipe_buffer + start, '\n', g_pipe_buffer_len - start); // finds the next complete message
        if (newline == NULL) {
            break;
        }

        size_t len = (size_t)(newline - (g_pipe_buffer + start)); // measures the message before copying
        char line[PIPE_BUF_INTERNAL]; // holds one complete message
        if (len >= sizeof(line)) { // rejects a message that will not fit
            fprintf(stderr, "workload message too long\n");
            exit(EXIT_FAILURE);
        }
        memcpy(line, g_pipe_buffer + start, len); // copies the message into a local string
        line[len] = '\0'; // ends the copied text as a string

        char cmd[16]; // receives the message type
        char name[16]; // receives the job name
        if (sscanf(line, "%15s %15s", cmd, name) != 2) { // checks for both message fields
            fprintf(stderr, "malformed workload message: %s\n", line);
            exit(EXIT_FAILURE);
        }

        int type = 0; // holds the internal message number
        if (strcmp(cmd, "RDY") == 0) { // recognizes a ready notice
            type = 1;
        } else if (strcmp(cmd, "IO") == 0) { // recognizes an I/O notice
            type = 2;
        } else if (strcmp(cmd, "DONE") == 0) { // recognizes a completion notice
            type = 3;
        } else {
            fprintf(stderr, "unknown workload message: %s\n", line);
            exit(EXIT_FAILURE);
        }

        int job_idx = find_job_by_name(name); // looks up the job named in this message
        if (job_idx < 0) { // rejects a message from an unknown job
            fprintf(stderr, "message for unknown job: %s\n", name);
            exit(EXIT_FAILURE);
        }

        if (g_message_count >= (int)(sizeof(g_messages) / sizeof(g_messages[0]))) {
            fprintf(stderr, "internal message queue overflow\n");
            exit(EXIT_FAILURE);
        }
        g_messages[g_message_count].type = type; // saves the message type
        g_messages[g_message_count].job_idx = job_idx; // saves which job sent it
        ++g_message_count; // counts the new pending message

        start = (size_t)(newline - g_pipe_buffer) + 1; // moves past the complete message
    }

    if (start > 0) {
        size_t remaining = g_pipe_buffer_len - start; // keeps bytes after the last complete message
        memmove(g_pipe_buffer, g_pipe_buffer + start, remaining); // shifts leftover text to the front
        g_pipe_buffer_len = remaining;
    }
}

static void read_pipe_messages(void)
{
    char temp[READ_BUF_SIZE]; // temporary space for bytes read from children
    for (;;) {
        ssize_t n = read(g_pipe_fd[0], temp, sizeof(temp)); // reads bytes waiting in the pipe
        if (n > 0) { // handles data that was read successfully
            if (g_pipe_buffer_len + (size_t)n > sizeof(g_pipe_buffer)) { // checks room before adding bytes
                fprintf(stderr, "pipe line buffer overflow\n");
                exit(EXIT_FAILURE);
            }
            memcpy(g_pipe_buffer + g_pipe_buffer_len, temp, (size_t)n); // appends the new bytes
            g_pipe_buffer_len += (size_t)n; // updates how much text is stored
            parse_complete_lines(); // turns complete lines into messages
            continue;
        }
        if (n == 0) { // stops when the pipe has closed
            break;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) { // stops when no bytes are ready
            break;
        }
        if (errno == EINTR) { // retries after an interrupted read
            continue;
        }
        die("read");
    }
}

static bool consume_pending_message(int type, int job_idx)
{
    for (int i = 0; i < g_message_count; ++i) { // checks each saved message
        if (g_messages[i].type == type && g_messages[i].job_idx == job_idx) { // finds the requested message
            for (int j = i + 1; j < g_message_count; ++j) { // shifts later messages into this spot
                g_messages[j - 1] = g_messages[j]; // keeps the remaining messages in order
            }
            --g_message_count; // frees the removed message slot
            return true;
        }
    }
    return false;
}

static bool has_pending_message(int type, int *job_idx_out)
{
    int best = -1; // no matching job has been chosen yet
    for (int i = 0; i < g_message_count; ++i) { // checks every saved message
        if (g_messages[i].type != type) { // ignores messages of another kind
            continue;
        }
        int idx = g_messages[i].job_idx; // gets the job that sent this message
        if (best == -1 || g_jobs[idx].original_position < g_jobs[best].original_position) {
            best = idx; // keeps the earliest job in input order
        }
    }
    if (best >= 0 && job_idx_out != NULL) {
        *job_idx_out = best; // returns the selected job number
    }
    return best >= 0;
}

static void apply_quantum_expiry_bookkeeping(Job *job, int event_time);

static void handle_rdy_messages(void)
{
    for (;;) { // handles ready notices until none remain
        int idx = -1;
        if (!has_pending_message(1, &idx)) {
            break;
        }
        (void)consume_pending_message(1, idx); // removes the notice from the list
        Job *job = &g_jobs[idx];
        job->ready_seen = 1; // records that the child can be scheduled
        if (job->is_blocked) { // remembers readiness while the job is blocked
            job->ready_pending_after_io = 1;
        }
    }
}

static void handle_io_start_message(int idx, int event_time)
{
    Job *job = &g_jobs[idx]; // gets the job that sent the I/O notice
    if (idx != g_running || job->finished || job->is_blocked) {
        fprintf(stderr, "unexpected IO message from %s\n", job->name);
        exit(EXIT_FAILURE);
    }

    account_running_until(job, event_time); // saves CPU time used before I/O
    log_io_start(job, event_time); // records the start of the I/O wait

    job->is_blocked = 1; // keeps the job out of ready queues
    job->is_stopped = 0;
    job->ready_seen = 0; // waits for a new ready notice after I/O
    job->io_end_ms = event_time + job->io_dur; // sets when the I/O wait should end
    job->ready_pending_after_io = 0; // clears any earlier ready notice
    job->in_ready_queue = 0;
    job->io_elapsed_ms = 0; // starts counting CPU time toward the next I/O

    g_running = -1; // frees the CPU while this job waits

    if (g_gaming == 0) { // non-gaming mode refreshes its counters after I/O

        refill_turn(job); // gives the job a full turn again
        refill_allotment(job); // restores its queue allotment
    } else if (job->turn_ms_left <= 0) { // handles a turn that ended during I/O

        apply_quantum_expiry_bookkeeping(job, event_time); // updates its queue level and counters
    }

    if (job->current_queue >= 0) {
        remove_from_all_queues(idx);
    }
}

static void handle_done_message(int idx, int event_time)
{
    Job *job = &g_jobs[idx]; // gets the job that finished
    if (idx != g_running || job->finished) {
        fprintf(stderr, "unexpected DONE message from %s\n", job->name);
        exit(EXIT_FAILURE);
    }

    account_running_until(job, event_time); // records the final CPU time used
    job->cpu_left = 0; // marks all CPU work as complete
    log_finish(job, event_time); // writes the completion event
    job->finished = 1; // prevents this job from running again
    job->is_blocked = 0;
    job->in_ready_queue = 0;
    g_running = -1;
    ++g_finished_jobs; // updates the number of finished jobs

    remove_from_all_queues(idx);
    mark_child_reaped(job);
}

static void process_pipe_events(int event_time)
{
    for (;;) { // handles all pending finish notices first
        int idx = -1;
        if (!has_pending_message(3, &idx)) {
            break;
        }
        if (idx != g_running) {
            fprintf(stderr, "FINISH from non-running job\n");
            exit(EXIT_FAILURE);
        }
        (void)consume_pending_message(3, idx); // removes the finish notice
        handle_done_message(idx, event_time); // updates the completed job
    }

    for (;;) { // handles I/O notices after finish notices
        int idx = -1;
        if (!has_pending_message(2, &idx)) {
            break;
        }
        if (idx != g_running) {
            fprintf(stderr, "IO from non-running job\n");
            exit(EXIT_FAILURE);
        }
        (void)consume_pending_message(2, idx); // removes the I/O notice
        handle_io_start_message(idx, event_time); // blocks the job for I/O
    }
}

static void wait_for_due_io_rdy(int now_ms)
{
    int start = elapsed_ms();
    for (;;) {
        bool all_ready = true;
        for (int i = 0; i < g_total_jobs; ++i) {
            Job *job = &g_jobs[i];
            if (job->is_started && !job->finished && job->is_blocked &&
                job->io_end_ms <= now_ms && !job->ready_pending_after_io) {
                all_ready = false;
                break;
            }
        }
        if (all_ready) {
            return;
        }
        if (elapsed_ms() - start >= 50) {
            return;
        }
        read_pipe_messages();
        handle_rdy_messages();
        sleep_us(200);
    }
}

static void wait_for_running_job_transition(int now_ms)
{
    if (g_running < 0) {
        return;
    }
    Job *job = &g_jobs[g_running];
    int segment = now_ms - job->run_started_ms;
    if (segment < 0) {
        segment = 0;
    }

    bool finish_due = job->cpu_left <= segment;
    bool io_due = job->io_every > 0 &&
                  (job->io_elapsed_ms + segment) >= job->io_every;
    if (!finish_due && !io_due) {
        return;
    }

    int job_idx = g_running;
    int start = elapsed_ms();
    for (;;) {
        read_pipe_messages();
        int idx;
        if (has_pending_message(3, &idx) && idx == job_idx) {
            return;
        }
        if (has_pending_message(2, &idx) && idx == job_idx) {
            return;
        }
        int remaining = 50 - (elapsed_ms() - start);
        if (remaining <= 0) {
            return;
        }
        struct pollfd pfd;
        pfd.fd = g_pipe_fd[0];
        pfd.events = POLLIN;
        pfd.revents = 0;
        (void)poll(&pfd, 1, remaining);
    }
}

static void give_running_job_brief_grace_ms(int event_time, int cap_ms)
{
    if (g_running < 0) {
        return;
    }
    int job_idx = g_running;
    int start = elapsed_ms();
    for (;;) {
        read_pipe_messages();
        int idx;
        if ((has_pending_message(3, &idx) && idx == job_idx) ||
            (has_pending_message(2, &idx) && idx == job_idx)) {
            handle_rdy_messages();
            process_pipe_events(event_time);
            return;
        }
        int remaining = cap_ms - (elapsed_ms() - start);
        if (remaining <= 0) {
            return;
        }

        struct pollfd pfd;
        pfd.fd = g_pipe_fd[0];
        pfd.events = POLLIN;
        pfd.revents = 0;
        (void)poll(&pfd, 1, remaining);
    }
}

static void give_running_job_brief_grace(int event_time)
{
    give_running_job_brief_grace_ms(event_time, 5);
}

// Check whether the running job can tie with this event.
static bool running_job_near_tie(int event_time)
{
    if (g_running < 0) {
        return false;
    }
    Job *rj = &g_jobs[g_running];
    int segment = event_time - rj->run_started_ms;
    if (segment < 0) {
        segment = 0;
    }
    if (rj->cpu_left - segment <= 25) {
        return true;
    }
    int deadline = rj->run_started_ms + rj->turn_ms_left;
    if (deadline - event_time <= 25 && event_time - deadline <= 25) {
        return true;
    }
    if (rj->io_every > 0) {
        int slack = rj->io_every - (rj->io_elapsed_ms + segment);
        if (slack <= 25) {
            return true;
        }
    }
    return false;
}

static void process_io_ends(int event_time)
{
    for (;;) {
        int best = -1; // stores the next I/O completion to process
        for (int i = 0; i < g_total_jobs; ++i) {
            Job *job = &g_jobs[i];
            if (!job->is_started || job->finished || !job->is_blocked ||
                job->io_end_ms > event_time || !job->ready_pending_after_io) {
                continue;
            }
            if (best == -1 || job->original_position < g_jobs[best].original_position) {
                best = i; // chooses the earliest job in input order
            }
        }
        if (best == -1) {
            return;
        }

        Job *job = &g_jobs[best]; // gets the job returning from I/O
        if (!wait_until_child_stopped(best, 100)) {
            fprintf(stderr, "I/O-completing job %s did not stop\n", job->name);
            exit(EXIT_FAILURE);
        }

        if (running_job_near_tie(event_time)) {
            give_running_job_brief_grace(event_time);
        }

        log_io_end(job, job->io_end_ms); // records the end of this I/O wait
        job->is_blocked = 0; // lets the job join a ready queue
        job->ready_pending_after_io = 0; // clears the saved ready notice
        remove_from_all_queues(best);
        ready_enqueue_tail(best); // adds the returning job behind its queue mates

        if (g_running >= 0) { // checks whether another job needs to be interrupted
            Job *running = &g_jobs[g_running];
            if (job->current_queue > running->current_queue) {
                int current_idx = g_running;
                account_running_until(running, event_time); // records CPU time before preemption
                send_stop_and_confirm(current_idx);
                g_running = -1;
                ready_enqueue_head(current_idx);
            }
        }
    }
}

// Update counters and queue level after a quantum expires.
static void apply_quantum_expiry_bookkeeping(Job *job, int event_time)
{
    int q = job->current_queue; // remembers the current queue level
    if (job->allotment_quanta_left > 1) { // keeps the job at this level if turns remain
        job->allotment_quanta_left--; // uses one remaining turn
        refill_turn(job);
        log_qexpire(job, event_time);
    } else if (q == 0) { // keeps the job at the lowest level
        job->allotment_quanta_left = g_allotment[0];
        refill_turn(job);
        log_qexpire(job, event_time);
    } else {
        int from = q; // saves the old level for the log
        job->allotment_quanta_left = 0;
        job->current_queue = q - 1; // lowers the job by one level
        refill_allotment(job);
        refill_turn(job);
        log_demote(job, event_time, from, job->current_queue);
    }
}

static void process_quantum_expiry(int event_time)
{
    if (g_running < 0) { // has nothing to expire when the CPU is idle
        return;
    }
    Job *job = &g_jobs[g_running];

    int deadline = get_running_quantum_deadline(); // checks when this turn ends
    if (deadline > event_time) { // keeps running if the turn is not over
        return;
    }

    account_running_until(job, event_time);
    send_stop_and_confirm(g_running);
    g_running = -1;

    int idx = (int)(job - g_jobs); // converts the job pointer back to its array index
    apply_quantum_expiry_bookkeeping(job, event_time);
    ready_enqueue_tail(idx);
}

static void process_arrivals_and_preemption(int event_time)
{
    int before_running = g_running; // remembers who was running before arrivals

    process_arrivals_at(event_time);

    if (before_running < 0 || g_running < 0) {
        return;
    }

    int best_new = -1;
    int best_q = -1;
    for (int i = 0; i < g_total_jobs; ++i) {
        Job *job = &g_jobs[i];
        if (!job->is_started || job->finished || job->is_blocked ||
            !job->in_ready_queue) {
            continue;
        }
        if (job->arrival != event_time) {
            continue;
        }
        if (job->current_queue > best_q) {
            best_q = job->current_queue;
            best_new = i;
        } else if (job->current_queue == best_q && best_new >= 0 &&
                   job->original_position < g_jobs[best_new].original_position) {
            best_new = i;
        }
    }

    if (best_new < 0) { // returns when no new job is waiting
        return;
    }

    Job *current = &g_jobs[g_running];
    if (best_q <= current->current_queue) { // keeps the job if priority is not higher
        return;
    }

    int current_idx = g_running;
    account_running_until(current, event_time);
    send_stop_and_confirm(current_idx);
    g_running = -1;
    ready_enqueue_head(current_idx);
}

static void process_boost(int event_time)
{
    if (g_boost_period <= 0) { // skips boosts when the feature is disabled
        return;
    }

    if (g_last_boost_ms != event_time) { // ignores boosts that are not due now
        return;
    }

    if (g_running >= 0) {
        Job *running = &g_jobs[g_running]; // gets the job that pauses for the boost
        account_running_until(running, event_time);
        send_stop_and_confirm(g_running);
        g_running = -1;
        ready_enqueue_tail((int)(running - g_jobs));
    }

    for (int i = 0; i < g_total_jobs; ++i) {
        Job *job = &g_jobs[i];
        if (!job->is_started || job->finished) {
            continue;
        }
        remove_from_all_queues(i);
        job->current_queue = g_n - 1; // returns active jobs to the top level
        refill_turn(job);
        refill_allotment(job);
        if (!job->is_blocked) { // leaves blocked jobs waiting for I/O
            ready_enqueue_tail(i);
        }
    }

    for (int q = 0; q < g_n; ++q) {
        if (q != g_n - 1) {
            continue;
        }
        int temp[MAX_JOBS];
        int count = 0;
        while (!queue_empty(&g_queues[q])) {
            temp[count++] = queue_pop_head(&g_queues[q]);
        }
        for (int i = 0; i < count; ++i) {
            for (int j = i + 1; j < count; ++j) {
                if (g_jobs[temp[j]].original_position < g_jobs[temp[i]].original_position) {
                    int t = temp[i];
                    temp[i] = temp[j];
                    temp[j] = t;
                }
            }
        }
        for (int i = 0; i < count; ++i) {
            queue_push_tail(&g_queues[q], temp[i]);
            g_jobs[temp[i]].in_ready_queue = 1;
        }
    }

    log_boost(event_time); // records this boost event
    g_last_boost_ms = event_time + g_boost_period;
}

static bool job_ready_for_dispatch(int idx)
{
    Job *job = &g_jobs[idx]; // gets the job being checked
    if (!job->is_started || job->finished || job->is_blocked || job->pid <= 0) {
        return false;
    }
    if (!job->ready_seen) { // waits until the child says it is ready
        return false;
    }
    return true;
}

static void dispatch_if_possible(int now_ms)
{
    if (g_running >= 0) { // leaves the CPU alone while a job is running
        return;
    }

    int q = highest_ready_queue(); // picks the highest queue with waiting work
    if (q < 0) {
        if (g_finished_jobs < g_total_jobs && !g_idle_logged) {
            log_idle(now_ms); // records that the CPU is idle
            g_idle_logged = true;
        }
        return;
    }

    int idx = queue_peek_head(&g_queues[q]); // checks the first job in the queue
    if (idx < 0) {
        return;
    }

    if (!job_ready_for_dispatch(idx)) {
        return;
    }

    idx = queue_pop_head(&g_queues[q]); // removes the selected job from the queue
    g_jobs[idx].in_ready_queue = 0;

    Job *job = &g_jobs[idx];
    send_continue(idx); // lets the selected child run
    job->run_started_ms = now_ms; // starts timing this run
    g_running = idx;

    log_run(job, now_ms); // records the dispatch
    g_idle_logged = false;
}

static int compute_poll_timeout(int now_ms)
{
    int best = INT32_MAX; // starts with no known deadline
    int candidate;

    candidate = get_next_arrival_time(now_ms); // checks the next job arrival
    if (candidate < best) {
        best = candidate;
    }

    candidate = get_next_io_end_time(now_ms); // checks the next I/O completion
    if (candidate < best) {
        best = candidate;
    }

    candidate = get_next_boost_time(now_ms); // checks when the next boost is due
    if (candidate < best) {
        best = candidate;
    }

    candidate = get_running_quantum_deadline(); // checks when the current turn ends
    if (candidate < best) {
        best = candidate;
    }

    if (best == INT32_MAX) {
        return 1000;
    }

    int timeout = best - now_ms; // changes the deadline into a wait duration
    if (timeout < 0) {
        timeout = 0;
    }
    return timeout;
}

static void handle_due_events(void)
{
    for (;;) {
        int now = elapsed_ms(); // reads the clock before checking events
        bool changed = false; // tracks whether an event changed scheduler state

        wait_for_running_job_transition(now); // checks for a finish or I/O notice
        read_pipe_messages();
        handle_rdy_messages();

        int before_finished = g_finished_jobs; // remembers the completed job count
        int before_running = g_running; // remembers which job was running
        process_pipe_events(now); // applies finish and I/O notices
        if (before_finished != g_finished_jobs || before_running != g_running) {
            changed = true;
        }

        if (g_finished_jobs == g_total_jobs) {
            return;
        }

        now = elapsed_ms();
        int due_io = get_due_io_end_time(now); // checks for I/O waits that have ended
        // Process overdue events in timestamp order.
        bool earlier_boost_due = g_boost_period > 0 && g_last_boost_ms > 0 &&
                                 g_last_boost_ms <= now && g_last_boost_ms < due_io;
        if (!earlier_boost_due) {
            wait_for_due_io_rdy(now);
            due_io = get_due_io_end_time(elapsed_ms());
            if (due_io != INT32_MAX) {
                process_io_ends(due_io); // returns ready jobs to their queues
                changed = true;
            }
        }


        now = elapsed_ms();
        int deadline = get_running_quantum_deadline();
        bool io_tie_imminent = false; // tracks a possible I/O and turn boundary tie
        if (g_running >= 0 && g_jobs[g_running].io_every > 0 && deadline != INT32_MAX) {
            Job *rj = &g_jobs[g_running];
            int segment_at_deadline = deadline - rj->run_started_ms; // estimates CPU time by the deadline
            int predicted_io_slack =
                rj->io_every - (rj->io_elapsed_ms + segment_at_deadline); // estimates time until I/O

            if (predicted_io_slack <= 25) {
                io_tie_imminent = true; // marks the two events as close together
            }
        }
        if (io_tie_imminent && deadline != INT32_MAX && now >= deadline - 15) {
            give_running_job_brief_grace_ms(now < deadline ? deadline : now, 40);
            if (g_finished_jobs == g_total_jobs) {
                return;
            }
            now = elapsed_ms();
            deadline = get_running_quantum_deadline();
        }

        if (deadline <= now && g_running >= 0) {
            process_quantum_expiry(deadline); // handles the expired turn
            changed = true;
        }

        now = elapsed_ms();
        int next_arrival = get_due_arrival_time(now);
        if (next_arrival != INT32_MAX) {
            int event_time = next_arrival; // uses the arrival time for event ordering
            int old_running = g_running;
            process_arrivals_and_preemption(event_time); // adds the arriving jobs
            if (old_running != g_running || next_arrival <= now) {
                changed = true;
            }
        }

        now = elapsed_ms();
        if (g_boost_period > 0 && now >= g_last_boost_ms && g_last_boost_ms > 0) {
            wait_for_running_job_transition(now);
            read_pipe_messages();
            handle_rdy_messages();
            int before_finished2 = g_finished_jobs;
            int before_running2 = g_running;
            process_pipe_events(now);
            if (before_finished2 != g_finished_jobs || before_running2 != g_running) {
                changed = true;
            }
            if (g_finished_jobs == g_total_jobs) {
                return;
            }

            int event_time = g_last_boost_ms; // uses the scheduled boost time
            process_boost(event_time); // raises jobs back to the top queue
            changed = true;
        }

        now = elapsed_ms();
        if (g_running < 0 && g_finished_jobs < g_total_jobs) {
            dispatch_if_possible(now); // starts a job if the CPU is free
            changed = true;
        }

        if (!changed) {
            return;
        }

        if (g_finished_jobs == g_total_jobs) {
            return;
        }

        int later = elapsed_ms(); // checks whether another event became due
        bool due = false; // tracks whether the loop should check again
        if (get_running_quantum_deadline() <= later && g_running >= 0) {
            due = true;
        }
        if (get_due_arrival_time(later) != INT32_MAX) {
            due = true;
        }
        if (get_due_io_end_time(later) != INT32_MAX) {
            due = true;
        }
        if (g_boost_period > 0 && g_last_boost_ms > 0 && g_last_boost_ms <= later) {
            due = true;
        }
        if (!due) {
            return;
        }
    }
}

static void parse_input(const char *path)
{
    FILE *fp = fopen(path, "r"); // opens the workload description
    if (fp == NULL) {
        die("fopen input");
    }

    if (fscanf(fp, "%d %d %d", &g_n, &g_boost_period, &g_gaming) != 3) { // reads queue and scheduler settings
        fprintf(stderr, "invalid first line\n");
        fclose(fp);
        exit(EXIT_FAILURE);
    }
    if (g_n < 1 || g_n > MAX_JOBS) { // checks that the queue count is supported
        fprintf(stderr, "invalid number of queues\n");
        fclose(fp);
        exit(EXIT_FAILURE);
    }

    for (int i = g_n - 1; i >= 0; --i) { // reads each queue's time slice
        if (fscanf(fp, "%d", &g_quantum[i]) != 1) {
            fprintf(stderr, "invalid quantum line\n");
            fclose(fp);
            exit(EXIT_FAILURE);
        }
    }
    for (int i = g_n - 1; i >= 0; --i) { // reads how many turns each queue allows
        if (fscanf(fp, "%d", &g_allotment[i]) != 1) {
            fprintf(stderr, "invalid allotment line\n");
            fclose(fp);
            exit(EXIT_FAILURE);
        }
    }

    if (fscanf(fp, "%d", &g_total_jobs) != 1) {
        fprintf(stderr, "invalid job count\n");
        fclose(fp);
        exit(EXIT_FAILURE);
    }
    if (g_total_jobs < 1 || g_total_jobs > MAX_JOBS) { // checks the number of jobs
        fprintf(stderr, "invalid job count\n");
        fclose(fp);
        exit(EXIT_FAILURE);
    }

    for (int i = 0; i < g_total_jobs; ++i) { // reads each job description
        Job *job = &g_jobs[i];
        memset(job, 0, sizeof(*job)); // clears the job's saved state
        job->pid = -1; // marks that no child has been created yet
        job->original_position = i; // saves this job's input order
        if (fscanf(fp, "%15s %d %d %d %d", job->name, &job->arrival,
                   &job->cpu_total, &job->io_every, &job->io_dur) != 5) {
            fprintf(stderr, "invalid job line %d\n", i);
            fclose(fp);
            exit(EXIT_FAILURE);
        }
        job->cpu_left = job->cpu_total; // starts with all CPU work remaining
        job->current_queue = g_n - 1;
        job->turn_ms_left = g_quantum[g_n - 1];
        job->allotment_quanta_left = g_allotment[g_n - 1];
    }

    fclose(fp); // closes the input after loading all jobs
}

static void cleanup_all(void)
{
    for (int i = 0; i < g_total_jobs; ++i) { // checks every job for a remaining child
        Job *job = &g_jobs[i];
        if (job->pid > 0 && job->is_started && !job->finished) {
            (void)kill(job->pid, SIGCONT); // lets a stopped child exit cleanly
            mark_child_reaped(job);
        }
    }

    if (g_pipe_fd[0] != -1) {
        close(g_pipe_fd[0]); // closes the pipe's read end
        g_pipe_fd[0] = -1;
    }
    if (g_pipe_fd[1] != -1) {
        close(g_pipe_fd[1]); // closes the pipe's write end
        g_pipe_fd[1] = -1;
    }
}

int main(int argc, char **argv)
{
    if (argc != 2) { // requires one input-file argument
        fprintf(stderr, "usage: %s <input-file>\n", argv[0]);
        return EXIT_FAILURE;
    }

    memset(g_jobs, 0, sizeof(g_jobs)); // clears the global job records
    memset(g_queues, 0, sizeof(g_queues)); // clears the global queues
    for (int i = 0; i < MAX_JOBS; ++i) { // initializes every queue
        queue_init(&g_queues[i]);
    }

    parse_input(argv[1]); // loads scheduler settings and jobs

    if (pipe(g_pipe_fd) == -1) { // creates a message channel for child jobs
        die("pipe");
    }

    int flags = fcntl(g_pipe_fd[0], F_GETFL, 0); // reads the pipe's current flags
    if (flags == -1 || fcntl(g_pipe_fd[0], F_SETFL, flags | O_NONBLOCK) == -1) {
        die("fcntl");
    }

    if (clock_gettime(CLOCK_MONOTONIC, &g_epoch) == -1) {
        die("clock_gettime");
    }

    g_last_boost_ms = g_boost_period > 0 ? g_boost_period : 0; // sets the first boost time when enabled

    while (g_finished_jobs < g_total_jobs) {
        handle_due_events(); // processes events that are ready now
        if (g_finished_jobs == g_total_jobs) {
            break;
        }

        int now = elapsed_ms(); // checks the current scheduler time
        int timeout = compute_poll_timeout(now); // chooses how long to wait for the next event

        struct pollfd pfd;
        pfd.fd = g_pipe_fd[0];
        pfd.events = POLLIN;
        pfd.revents = 0;

        int rc = poll(&pfd, 1, timeout); // waits for a message or the next deadline
        if (rc == -1) { // handles an error from poll
            if (errno == EINTR) {
                continue;
            }
            die("poll");
        }
        if (rc > 0 && (pfd.revents & POLLIN) != 0) { // reads data when the pipe becomes ready
            read_pipe_messages();
            handle_rdy_messages();
        }
    }

    cleanup_all(); // closes the pipe and reaps remaining children
    return EXIT_SUCCESS;
}

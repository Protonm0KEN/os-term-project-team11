#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#include <fcntl.h>
#include <pthread.h>
#include <limits.h>
#include <time.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#include "jobs.h"
#include "proto.h"
#include "sched.h"

#define MAX_WORKERS 64
#define MAX_CONNECTIONS 512
#define MAX_WORKER_SLOTS 32
#define AGING_INTERVAL 10

struct Worker {
    int id;
    int fd;
    int total_slots;
    int free_slots;
    int active;
    pthread_mutex_t send_mutex;
};

static volatile sig_atomic_t listen_fd = -1;
static volatile sig_atomic_t stop_requested = 0;
static struct Worker workers[MAX_WORKERS];
static int next_worker_id = 1;
static int connection_fds[MAX_CONNECTIONS];
static pthread_mutex_t workers_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t connections_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t connections_cond = PTHREAD_COND_INITIALIZER;
static int active_connections = 0;
static pthread_mutex_t dispatch_mutex = PTHREAD_MUTEX_INITIALIZER;
static struct JobQueue job_queue;
static int scheduling_policy = POLICY_FIFO;
static int aging_interval = AGING_INTERVAL;

static void on_sigterm(int signo)
{
    (void)signo;
    stop_requested = 1;
    if (listen_fd >= 0) {
        int fd = (int)listen_fd;
        listen_fd = -1;
        close(fd);
    }
}

static int create_listener(int port)
{
    int fd, yes = 1;
    struct sockaddr_in addr;

    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0) {
        close(fd);
        return -1;
    }
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((unsigned short)port);
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(fd, 128) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int register_connection(int fd)
{
    int i;
    pthread_mutex_lock(&connections_mutex);
    for (i = 0; i < MAX_CONNECTIONS; ++i) {
        if (connection_fds[i] == -1) {
            connection_fds[i] = fd;
            active_connections++;
            pthread_mutex_unlock(&connections_mutex);
            return 0;
        }
    }
    pthread_mutex_unlock(&connections_mutex);
    return -1;
}

static void unregister_connection(int fd)
{
    int i;
    pthread_mutex_lock(&connections_mutex);
    for (i = 0; i < MAX_CONNECTIONS; ++i) {
        if (connection_fds[i] == fd) {
            connection_fds[i] = -1;
            if (active_connections > 0) active_connections--;
            pthread_cond_broadcast(&connections_cond);
            break;
        }
    }
    pthread_mutex_unlock(&connections_mutex);
}

static void close_all_connections(void)
{
    int i;
    pthread_mutex_lock(&connections_mutex);
    for (i = 0; i < MAX_CONNECTIONS; ++i) {
        if (connection_fds[i] >= 0) {
            shutdown(connection_fds[i], SHUT_RDWR);
        }
    }
    pthread_mutex_unlock(&connections_mutex);
}

static struct Worker *find_worker_locked(int id)
{
    int i;
    for (i = 0; i < MAX_WORKERS; ++i)
        if (workers[i].active && workers[i].id == id) return &workers[i];
    return NULL;
}

static struct Worker *find_free_worker_locked(void)
{
    int i;
    for (i = 0; i < MAX_WORKERS; ++i)
        if (workers[i].active && workers[i].free_slots > 0) return &workers[i];
    return NULL;
}

static int register_worker(int fd, int slots)
{
    int i, id = -1;
    pthread_mutex_lock(&workers_mutex);
    for (i = 0; i < MAX_WORKERS; ++i) {
        if (!workers[i].active) {
            workers[i].id = next_worker_id++;
            workers[i].fd = fd;
            workers[i].total_slots = slots;
            workers[i].free_slots = slots;
            workers[i].active = 1;
            id = workers[i].id;
            break;
        }
    }
    pthread_mutex_unlock(&workers_mutex);
    return id;
}

static void rebuild_queue_locked(void)
{
    int i, n;
    queue_destroy(&job_queue);
    queue_init(&job_queue);
    jobs_lock();
    n = jobs_count();
    for (i = 0; i < n; ++i) {
        job_t *j = jobs_at(i);
        if (j && j->state == JOB_QUEUED)
            queue_enqueue_priority(&job_queue, j, j->priority);
    }
    jobs_unlock();
}

static void trace_queue(void)
{
    time_t now = time(NULL);
    struct QueueNode *node;
    pthread_mutex_lock(&job_queue.mutex);
    printf("server: scheduler queue (%d jobs):", job_queue.size);
    for (node = job_queue.head; node != NULL; node = node->next) {
        job_t *j = (job_t *)node->data;
        long waited = (long)difftime(now, node->queued_at);
        int effective = node->priority;
        if (waited < 0) waited = 0;
        if (scheduling_policy == POLICY_PRIORITY_AGING) {
            effective += (int)(waited / aging_interval);
            if (effective > 9) effective = 9;
        }
        printf(" [%s p=%d effective=%d waited=%lds]",
               j ? j->id : "?", node->priority, effective, waited);
    }
    printf("\n");
    fflush(stdout);
    pthread_mutex_unlock(&job_queue.mutex);
}

static void dispatch_jobs(void)
{
    pthread_mutex_lock(&dispatch_mutex);
    while (!stop_requested) {
        struct Worker *w;
        job_t *job;
        int worker_id, fd, timeout;
        char id[JOB_ID_MAX], cmd[JOB_CMD_MAX];

        pthread_mutex_lock(&workers_mutex);
        w = find_free_worker_locked();
        if (!w) {
            pthread_mutex_unlock(&workers_mutex);
            break;
        }
        trace_queue();
        job = (job_t *)policy_next(&job_queue, scheduling_policy, aging_interval);
        if (!job) {
            pthread_mutex_unlock(&workers_mutex);
            break;
        }

        jobs_lock();
        if (job->state != JOB_QUEUED) {
            jobs_unlock();
            pthread_mutex_unlock(&workers_mutex);
            continue;
        }
        worker_id = w->id;
        fd = w->fd;
        timeout = job->timeout;
        snprintf(id, sizeof(id), "%s", job->id);
        snprintf(cmd, sizeof(cmd), "%s", job->cmd);
        if (jobs_set_state(job, JOB_RUNNING, 0, KILL_NONE, worker_id) != 0) {
            jobs_unlock();
            pthread_mutex_unlock(&workers_mutex);
            continue;
        }
        w->free_slots--;
        jobs_unlock();
        pthread_mutex_unlock(&workers_mutex);

        pthread_mutex_lock(&workers_mutex);
        w = find_worker_locked(worker_id);
        if (!w || w->fd != fd) {
            pthread_mutex_unlock(&workers_mutex);
            jobs_worker_lost(worker_id);
            /* dispatch_mutex is already held by this dispatch_jobs() call. */
            rebuild_queue_locked();
            continue;
        }
        pthread_mutex_lock(&w->send_mutex);
        pthread_mutex_unlock(&workers_mutex);
        if (proto_send_worker_job(fd, id, timeout, cmd) != PROTO_OK) {
            pthread_mutex_unlock(&w->send_mutex);
            fprintf(stderr, "server: failed to send job %s to worker %d\n", id, worker_id);
            shutdown(fd, SHUT_RDWR);
            continue;
        }
        pthread_mutex_unlock(&w->send_mutex);
        printf("server: scheduler selected %s (priority=%d) -> worker=%d\n", id, job->priority, worker_id);
        printf("server: job sent %s worker=%d\n", id, worker_id);
        fflush(stdout);
    }
    pthread_mutex_unlock(&dispatch_mutex);
}

static void handle_submit(int fd, const proto_client_req_t *req)
{
    char id[JOB_ID_MAX];
    if (jobs_submit(req->cmd, req->timeout, req->priority, id, sizeof(id)) != 0) {
        proto_send_err_bad_request(fd);
        return;
    }
    pthread_mutex_lock(&dispatch_mutex);
    jobs_lock();
    job_t *j = jobs_find(id);
    if (j) queue_enqueue_priority(&job_queue, j, j->priority);
    jobs_unlock();
    pthread_mutex_unlock(&dispatch_mutex);
    printf("server: job accepted %s priority=%d\n", id, req->priority);
    fflush(stdout);
    proto_send_ok_id(fd, id);
    dispatch_jobs();
}

static void handle_status(int fd, const char *id)
{
    char state[PROTO_MAX_STATE];
    jobs_lock();
    job_t *j = jobs_find(id);
    if (!j) {
        jobs_unlock();
        proto_send_err_unknown(fd, id);
        return;
    }
    jobs_status_text(j, state, sizeof(state));
    jobs_unlock();
    proto_send_ok_status(fd, id, state);
}

static void handle_cancel(int fd, const char *id)
{
    int worker_id = -1;
    cancel_result_t result = jobs_cancel(id, &worker_id);
    if (result == CANCEL_UNKNOWN) {
        proto_send_err_unknown(fd, id);
    } else if (result == CANCEL_ALREADY_FINISHED) {
        proto_send_err_already_finished(fd, id);
    } else {
        if (result == CANCEL_TELL_WORKER) {
            int worker_fd = -1;
            pthread_mutex_lock(&workers_mutex);
            struct Worker *w = find_worker_locked(worker_id);
            if (w) {
                worker_fd = w->fd;
                pthread_mutex_lock(&w->send_mutex);
            }
            pthread_mutex_unlock(&workers_mutex);
            if (worker_fd >= 0) {
                proto_send_worker_cancel(worker_fd, id);
                pthread_mutex_unlock(&w->send_mutex);
            }
        }
        proto_send_ok_cancelled(fd, id);
    }
}

static void handle_fetch(int fd, const char *id)
{
    char path[sizeof(((job_t *)0)->out_path)];
    int finished, outfd;
    struct stat st;
    char *buf = NULL;
    size_t len = 0;

    jobs_lock();
    job_t *j = jobs_find(id);
    if (!j) {
        jobs_unlock();
        proto_send_err_unknown(fd, id);
        return;
    }
    finished = jobs_is_finished(j);
    snprintf(path, sizeof(path), "%s", j->out_path);
    jobs_unlock();
    if (!finished) {
        proto_send_err_not_finished(fd, id);
        return;
    }
    outfd = open(path, O_RDONLY);
    if (outfd < 0 || fstat(outfd, &st) < 0 || st.st_size < 0 || st.st_size > PROTO_MAX_OUTPUT) {
        if (outfd >= 0) close(outfd);
        proto_send_ok_fetch(fd, NULL, 0);
        return;
    }
    len = (size_t)st.st_size;
    if (len) {
        buf = malloc(len);
        if (!buf) { close(outfd); proto_send_ok_fetch(fd, NULL, 0); return; }
        size_t off = 0;
        while (off < len) {
            ssize_t n = read(outfd, buf + off, len - off);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) break;
            off += (size_t)n;
        }
        len = off;
    }
    close(outfd);
    proto_send_ok_fetch(fd, buf, len);
    free(buf);
}

static void handle_client_request(int fd, const char *line)
{
    proto_client_req_t req;
    if (proto_parse_client_req(line, &req) != PROTO_OK) {
        proto_send_err_bad_request(fd);
        return;
    }
    switch (req.type) {
        case PROTO_REQ_SUBMIT: handle_submit(fd, &req); break;
        case PROTO_REQ_STATUS: handle_status(fd, req.id); break;
        case PROTO_REQ_CANCEL: handle_cancel(fd, req.id); break;
        case PROTO_REQ_FETCH:  handle_fetch(fd, req.id); break;
        default: proto_send_err_bad_request(fd); break;
    }
}

static int parse_report_status(const char *status, job_state_t *state,
                               int *code, kill_reason_t *reason)
{
    int value;
    if (sscanf(status, "DONE %d", &value) == 1 && strncmp(status, "DONE ", 5) == 0) {
        *state = JOB_DONE; *code = value; *reason = KILL_NONE; return 0;
    }
    if (strcmp(status, "KILLED TIMEOUT") == 0) {
        *state = JOB_KILLED; *code = 0; *reason = KILL_TIMEOUT; return 0;
    }
    if (sscanf(status, "KILLED SIGNAL %d", &value) == 1 && strncmp(status, "KILLED SIGNAL ", 14) == 0) {
        *state = JOB_KILLED; *code = value; *reason = KILL_SIGNAL; return 0;
    }
    if (strcmp(status, "CANCELLED") == 0) {
        *state = JOB_CANCELLED; *code = 0; *reason = KILL_NONE; return 0;
    }
    return -1;
}

static void worker_disconnected(int worker_id)
{
    pthread_mutex_lock(&workers_mutex);
    struct Worker *w = find_worker_locked(worker_id);
    if (w) {
        w->active = 0;
        w->fd = -1;
        w->free_slots = 0;
    }
    pthread_mutex_unlock(&workers_mutex);
    jobs_worker_lost(worker_id);
    pthread_mutex_lock(&dispatch_mutex);
    rebuild_queue_locked();
    pthread_mutex_unlock(&dispatch_mutex);
    fprintf(stderr, "server: worker disconnected %d\n", worker_id);
    dispatch_jobs();
}

static void worker_loop(int fd, int worker_id)
{
    char line[PROTO_MAX_LINE];
    while (!stop_requested) {
        ssize_t n = proto_read_line(fd, line, sizeof(line));
        if (n <= 0) break;
        proto_worker_msg_t msg;
        if (proto_parse_worker_msg(line, &msg) != PROTO_OK) break;
        if (msg.type == PROTO_WMSG_GOODBYE) break;
        char *output = NULL;
        if (msg.nbytes) {
            output = malloc(msg.nbytes);
            if (!output || proto_read_exact(fd, output, msg.nbytes) != PROTO_OK) {
                free(output);
                break;
            }
        }
        job_state_t state;
        int code;
        kill_reason_t reason;
        if (parse_report_status(msg.status, &state, &code, &reason) == 0) {
            jobs_finish(msg.id, state, code, reason, output, msg.nbytes);
            printf("server: job finished %s status=%s\n", msg.id, msg.status);
            fflush(stdout);
        }
        free(output);
        pthread_mutex_lock(&workers_mutex);
        struct Worker *w = find_worker_locked(worker_id);
        if (w && w->free_slots < w->total_slots) w->free_slots++;
        pthread_mutex_unlock(&workers_mutex);
        dispatch_jobs();
    }
    worker_disconnected(worker_id);
}

static void *connection_thread(void *arg)
{
    int fd = *(int *)arg;
    free(arg);
    char line[PROTO_MAX_LINE];
    ssize_t n = proto_read_line(fd, line, sizeof(line));
    if (n <= 0) goto done;

    int slots;
    if (strncmp(line, "HELLO ", 6) == 0 && proto_parse_hello(line, &slots) == PROTO_OK) {
        if (slots > MAX_WORKER_SLOTS) goto done;
        int worker_id = register_worker(fd, slots);
        if (worker_id < 0) goto done;
        printf("server: worker connected %d slots=%d\n", worker_id, slots);
        fflush(stdout);
        dispatch_jobs();
        worker_loop(fd, worker_id);
    } else {
        printf("server: client connected\n");
        fflush(stdout);
        handle_client_request(fd, line);
    }

done:
    unregister_connection(fd);
    close(fd);
    return NULL;
}

static void usage(const char *name)
{
    fprintf(stderr, "Usage: %s <port> [fifo|aging]\n", name);
}

int main(int argc, char **argv)
{
    long port;
    char *end;
    struct sigaction sa;

    if (argc < 2 || argc > 3) { usage(argv[0]); return EXIT_FAILURE; }
    errno = 0;
    port = strtol(argv[1], &end, 10);
    if (errno || *end || port < 1 || port > 65535) { usage(argv[0]); return EXIT_FAILURE; }
    if (argc == 3) {
        if (strcmp(argv[2], "fifo") == 0) scheduling_policy = POLICY_FIFO;
        else if (strcmp(argv[2], "aging") == 0) scheduling_policy = POLICY_PRIORITY_AGING;
        else { usage(argv[0]); return EXIT_FAILURE; }
    }

    for (int i = 0; i < MAX_CONNECTIONS; ++i) connection_fds[i] = -1;
    for (int i = 0; i < MAX_WORKERS; ++i) {
        workers[i].active = 0;
        workers[i].fd = -1;
        pthread_mutex_init(&workers[i].send_mutex, NULL);
    }

    proto_ignore_sigpipe();
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigterm;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGINT, on_sigterm);

    if (jobs_init("jobs.journal") != 0) {
        fprintf(stderr, "server: jobs_init failed\n");
        return EXIT_FAILURE;
    }
    if (queue_init(&job_queue) != 0) {
        fprintf(stderr, "server: queue_init failed\n");
        return EXIT_FAILURE;
    }
    pthread_mutex_lock(&dispatch_mutex);
    rebuild_queue_locked();
    pthread_mutex_unlock(&dispatch_mutex);

    listen_fd = create_listener((int)port);
    if (listen_fd < 0) {
        perror("server: listen socket");
        queue_destroy(&job_queue);
        return EXIT_FAILURE;
    }

    printf("server: listening on port %ld\n", port);
    fflush(stdout);

    while (!stop_requested) {
        int client_fd = accept(listen_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EINTR) continue;
            if (stop_requested || errno == EBADF || errno == EINVAL) break;
            perror("server: accept");
            continue;
        }
        if (register_connection(client_fd) != 0) {
            close(client_fd);
            continue;
        }
        int *arg = malloc(sizeof(*arg));
        pthread_t tid;
        if (!arg) { unregister_connection(client_fd); close(client_fd); continue; }
        *arg = client_fd;
        if (pthread_create(&tid, NULL, connection_thread, arg) != 0) {
            free(arg);
            unregister_connection(client_fd);
            close(client_fd);
            continue;
        }
        pthread_detach(tid);
    }

    stop_requested = 1;
    printf("server: received SIGTERM, shutting down\n");
    fflush(stdout);
    if (listen_fd >= 0) {
        int fd = (int)listen_fd;
        listen_fd = -1;
        close(fd);
    }

    /* Wake every connection thread. Each thread remains the owner of its fd
       and closes it itself, avoiding a close/reuse/double-close race. */
    close_all_connections();

    /* Detached connection threads are allowed to finish their cleanup.
       Bound the wait so SIGTERM shutdown remains prompt. */
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 1;
    deadline.tv_nsec += 500000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }

    pthread_mutex_lock(&connections_mutex);
    while (active_connections > 0) {
        int rc = pthread_cond_timedwait(&connections_cond,
                                        &connections_mutex, &deadline);
        if (rc == ETIMEDOUT) break;
    }
    int threads_remaining = active_connections;
    pthread_mutex_unlock(&connections_mutex);

    /* Do not destroy queues or mutexes while detached threads may still be
       unwinding. Process exit will reclaim them if the deadline was reached. */
    if (threads_remaining == 0) {
        queue_destroy(&job_queue);
        for (int i = 0; i < MAX_WORKERS; ++i)
            pthread_mutex_destroy(&workers[i].send_mutex);
    } else {
        fprintf(stderr, "server: shutdown deadline reached with %d connection(s) still exiting\n",
                threads_remaining);
    }
    return 0;
}

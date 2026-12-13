/* worker.c -- Member 3: worker and limits.  SOC 3010 term project.
   ./worker <server-host> <server-port> [K]

   One single-threaded event loop (poll) watches:
     - the TCP connection to the server,
     - a self-pipe that signal handlers write into (SIGCHLD, SIGTERM, SIGINT),
     - the output pipe of every running job.
   Nothing in the loop ever blocks, so a timeout, a cancel or a SIGTERM is
   noticed within a few milliseconds.  run_job() is the ONLY caller of fork.

   Wire format (agree / adapt with Member 1; every line ends in \n):
     worker -> server   HELLO <K>
     server -> worker   JOB <id> <timeout-seconds> <command to end of line>
     server -> worker   CANCEL <id>
     worker -> server   REPORT <id> <nbytes> <status words...>\n<nbytes raw bytes of output>
        status words:  DONE <code> | KILLED TIMEOUT | CANCELLED | KILLED SIGNAL <n>
        The output is exactly nbytes long, so the server reads the header line
        and then exactly nbytes (no end marker needed, no trailing newline). */

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <time.h>
#include "net.h"

#define KILL_SIG   SIGKILL        /* the signal that kills a job's whole group  */
#define OUT_MAX    (1 << 20)      /* keep at most 1 MiB of output per job       */
#define INBUF_SIZE 16384          /* longest line the server may send           */
#define SHUTDOWN_MS 1500          /* time allowed to kill + reap on SIGTERM     */

enum why { WHY_NONE, WHY_TIMEOUT, WHY_CANCEL, WHY_SHUTDOWN };

struct job {
    int       used;
    char      id[32];
    pid_t     pid;               /* also the process-group id                  */
    int       fd;                /* read end of the output pipe, -1 if closed  */
    long long deadline;          /* monotonic ms: when the timeout fires       */
    int       why;               /* WHY KILLED: waitpid cannot tell us         */
    char     *out;
    size_t    len, cap;
};

static int  sock = -1;
static int  K = 1;
static struct job *jobs;
static int  selfpipe[2];
static volatile sig_atomic_t got_term;
static int  shutting;            /* 1 while we are shutting down              */

/* ---------------------------------------------------------------- helpers */

static long long now_ms(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (long long)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static void on_signal(int sig) {            /* async-signal-safe: one write() */
    int e = errno;
    char c = (sig == SIGCHLD) ? 'C' : 'T';
    if (sig != SIGCHLD) got_term = 1;
    ssize_t r = write(selfpipe[1], &c, 1);
    (void)r;
    errno = e;
}

/* Write all bytes.  Normally may wait for the server; while shutting down the
   socket is non-blocking and we give up at once (report is best effort). */
static int send_all(const char *buf, size_t n) {
    while (n > 0) {
        ssize_t w = send(sock, buf, n, MSG_NOSIGNAL);
        if (w < 0) {
            if (errno == EINTR) continue;
            if ((errno == EAGAIN || errno == EWOULDBLOCK) && !shutting) {
                struct pollfd p = { sock, POLLOUT, 0 };
                poll(&p, 1, 1000);
                continue;
            }
            return -1;
        }
        buf += w; n -= (size_t)w;
    }
    return 0;
}

static int send_report(const char *id, const char *out, size_t len, const char *status) {
    char head[128];
    snprintf(head, sizeof head, "REPORT %s %zu %s\n", id, len, status);
    if (send_all(head, strlen(head)) < 0) return -1;
    return len ? send_all(out, len) : 0;
}

/* ------------------------------------------------------------- job output */

static void append(struct job *j, const char *buf, size_t n) {
    if (j->len >= OUT_MAX) return;               /* over the limit: drop it   */
    if (n > OUT_MAX - j->len) n = OUT_MAX - j->len;
    if (j->len + n > j->cap) {
        size_t nc = j->cap ? j->cap * 2 : 4096;
        while (nc < j->len + n) nc *= 2;
        char *p = realloc(j->out, nc);
        if (!p) return;
        j->out = p; j->cap = nc;
    }
    memcpy(j->out + j->len, buf, n);
    j->len += n;
}

/* Read everything the pipe holds right now (the pipe is non-blocking).
   On end-of-file or error, close it: a descriptor must never leak. */
static void drain(struct job *j) {
    char buf[4096];
    while (j->fd >= 0) {
        ssize_t r = read(j->fd, buf, sizeof buf);
        if (r > 0) { append(j, buf, (size_t)r); continue; }
        if (r < 0 && errno == EINTR) continue;
        if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        close(j->fd);                            /* EOF or real error         */
        j->fd = -1;
    }
}

/* ------------------------------------------------------ starting jobs */

static int running(void) {
    int n = 0;
    for (int i = 0; i < K; i++) n += jobs[i].used;
    return n;
}

static void kill_job(struct job *j, int why) {
    if (j->why == WHY_NONE) j->why = why;        /* remember the FIRST reason */
    kill(-j->pid, KILL_SIG);                     /* minus: the whole group    */
}

/* The ONLY place in the program that calls fork. */
static int run_job(const char *id, int timeout, const char *cmd) {
    struct job *j = NULL;
    for (int i = 0; i < K; i++) if (!jobs[i].used) { j = &jobs[i]; break; }
    if (!j) return -1;

    int p[2];
    if (pipe2(p, O_CLOEXEC) == -1) { perror("pipe2"); return -1; }

    pid_t pid = fork();
    if (pid == -1) { perror("fork"); close(p[0]); close(p[1]); return -1; }

    if (pid == 0) {                               /* ---- child ---- */
        setpgid(0, 0);                            /* its own process group    */
        signal(SIGPIPE, SIG_DFL);                 /* we ignore it; jobs must not */
        int dn = open("/dev/null", O_RDONLY);     /* stdin: not our terminal  */
        if (dn >= 0) { dup2(dn, 0); if (dn > 0) close(dn); }
        dup2(p[1], 1);                            /* stdout and stderr into   */
        dup2(p[1], 2);                            /* the SAME pipe            */
        /* every other descriptor (p[0], p[1], socket, self-pipe) is O_CLOEXEC
           and disappears at exec */
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);   /* never split cmd */
        _exit(127);
    }

    /* ---- parent ---- */
    setpgid(pid, pid);                            /* also here: no race       */
    close(p[1]);                                  /* parent never writes      */
    fcntl(p[0], F_SETFL, O_NONBLOCK);

    memset(j, 0, sizeof *j);
    j->used = 1;
    snprintf(j->id, sizeof j->id, "%s", id);
    j->pid = pid;
    j->fd = p[0];
    j->deadline = now_ms() + (long long)(timeout < 1 ? 1 : timeout) * 1000;
    printf("worker: job %s started: pid %d, timeout %d s\n", id, (int)pid, timeout);
    return 0;
}

/* ------------------------------------------------------ finishing jobs */

/* The job is reaped.  Decide the HONEST status, report, free the slot. */
static void finish(struct job *j, int st) {
    char status[64];

    /* THE line that turns a timeout kill into KILLED and not DONE 0:
       a job that died from a signal is never DONE; the reason we stored
       when we sent the kill says which KILLED it is. */
    if (WIFEXITED(st))
        snprintf(status, sizeof status, "DONE %d", WEXITSTATUS(st));
    else if (j->why == WHY_TIMEOUT)
        snprintf(status, sizeof status, "KILLED TIMEOUT");
    else if (j->why == WHY_CANCEL)
        snprintf(status, sizeof status, "CANCELLED");
    else
        snprintf(status, sizeof status, "KILLED SIGNAL %d",
                 WIFSIGNALED(st) ? WTERMSIG(st) : 0);

    kill(-j->pid, KILL_SIG);                      /* tidy leftover group members */
    drain(j);
    if (j->fd >= 0) { close(j->fd); j->fd = -1; }

    printf("worker: job %s finished: %s (%zu bytes of output)\n", j->id, status, j->len);

    /* at shutdown the report is best effort: header only, no output bytes */
    if (send_report(j->id, shutting ? NULL : j->out, shutting ? 0 : j->len, status) < 0
        && !shutting)
        printf("worker: job %s: could not send report\n", j->id);

    free(j->out);
    memset(j, 0, sizeof *j);
    j->fd = -1;
}

static void reap_all(void) {
    int st;
    pid_t pid;
    while ((pid = waitpid(-1, &st, WNOHANG)) > 0) {
        for (int i = 0; i < K; i++)
            if (jobs[i].used && jobs[i].pid == pid) { finish(&jobs[i], st); break; }
    }
}

/* ------------------------------------------------------------- shutdown */

static void shutdown_all(int code) {
    shutting = 1;
    fcntl(sock, F_SETFL, O_NONBLOCK);             /* never hang on the server */
    printf("worker: shutting down, killing %d job(s)\n", running());
    for (int i = 0; i < K; i++)
        if (jobs[i].used) kill_job(&jobs[i], WHY_SHUTDOWN);

    long long end = now_ms() + SHUTDOWN_MS;
    while (running() > 0 && now_ms() < end) {
        reap_all();
        if (running() > 0) poll(NULL, 0, 10);
    }
    if (running() > 0) printf("worker: %d job(s) could not be reaped in time\n", running());
    close(sock);
    exit(code);
}

/* ------------------------------------------------------- server messages */

static void handle_line(char *line) {
    size_t n = strlen(line);
    if (n && line[n - 1] == '\r') line[n - 1] = '\0';

    if (strncmp(line, "JOB ", 4) == 0) {
        char id[32];
        int to = 0, off = 0;
        if (sscanf(line + 4, "%31s %d %n", id, &to, &off) < 2 || off == 0) {
            printf("worker: bad JOB line ignored\n");
            return;
        }
        const char *cmd = line + 4 + off;
        /* the server keeps a free-slot count, so a free slot always exists */
        if (run_job(id, to, cmd) < 0)
            send_report(id, "worker: cannot start job\n", 25, "DONE 127");
    } else if (strncmp(line, "CANCEL ", 7) == 0) {
        const char *id = line + 7;
        for (int i = 0; i < K; i++)
            if (jobs[i].used && strcmp(jobs[i].id, id) == 0) {
                printf("worker: cancel %s: killing group %d\n", id, (int)jobs[i].pid);
                kill_job(&jobs[i], WHY_CANCEL);
                return;
            }
        /* already finished: the server knows from its own table */
    } else if (line[0]) {
        printf("worker: unknown message ignored: %s\n", line);
    }
}

static char   inbuf[INBUF_SIZE];
static size_t inlen;

/* Read what the server sent; cut it into lines (one read is not one line). */
static void read_server(void) {
    ssize_t r = read(sock, inbuf + inlen, sizeof inbuf - inlen - 1);
    if (r < 0 && (errno == EINTR || errno == EAGAIN)) return;
    if (r <= 0) {
        printf("worker: server closed the connection\n");
        shutdown_all(1);
    }
    inlen += (size_t)r;

    size_t start = 0;
    char *nl;
    while ((nl = memchr(inbuf + start, '\n', inlen - start)) != NULL) {
        *nl = '\0';
        handle_line(inbuf + start);
        start = (size_t)(nl - inbuf) + 1;
    }
    inlen -= start;
    memmove(inbuf, inbuf + start, inlen);
    if (inlen >= sizeof inbuf - 1) {
        printf("worker: line from server too long\n");
        shutdown_all(1);
    }
}

/* ------------------------------------------------------------------ main */

int main(int argc, char *argv[]) {
    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: %s <server-host> <server-port> [K]\n", argv[0]);
        return 2;
    }
    const char *host = argv[1];
    int port = atoi(argv[2]);
    if (argc == 4) K = atoi(argv[3]);
    if (K < 1) K = 1;

    setvbuf(stdout, NULL, _IOLBF, 0);
    jobs = calloc((size_t)K, sizeof *jobs);
    for (int i = 0; i < K; i++) jobs[i].fd = -1;
    struct pollfd *fds = malloc((size_t)(2 + K) * sizeof *fds);
    struct job   **own = malloc((size_t)(2 + K) * sizeof *own);

    sock = client_connect(host, port);
    fcntl(sock, F_SETFD, FD_CLOEXEC);             /* jobs must not inherit it */
    printf("worker: connected to %s:%d, K=%d\n", host, port, K);
    fflush(stdout);

    if (pipe2(selfpipe, O_CLOEXEC | O_NONBLOCK) == -1) { perror("pipe2"); return 1; }
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);
    sa.sa_flags = 0;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    char hello[32];
    snprintf(hello, sizeof hello, "HELLO %d\n", K);
    if (send_all(hello, strlen(hello)) < 0) { fprintf(stderr, "worker: hello failed\n"); return 1; }

    for (;;) {
        int n = 0;
        fds[n].fd = sock;        fds[n].events = POLLIN; own[n++] = NULL;
        fds[n].fd = selfpipe[0]; fds[n].events = POLLIN; own[n++] = NULL;
        long long now = now_ms();
        int to = -1;
        for (int i = 0; i < K; i++) {
            struct job *j = &jobs[i];
            if (!j->used) continue;
            if (j->fd >= 0) { fds[n].fd = j->fd; fds[n].events = POLLIN; own[n++] = j; }
            if (j->why == WHY_NONE) {             /* timer only while alive   */
                long long d = j->deadline - now;
                if (d < 0) d = 0;
                if (to < 0 || d < to) to = (int)(d > 60000 ? 60000 : d);
            }
        }

        int r = poll(fds, (nfds_t)n, to);
        if (r < 0 && errno != EINTR) { perror("poll"); shutdown_all(1); }

        if (got_term) shutdown_all(0);

        if (fds[1].revents) {                     /* empty the self-pipe      */
            char tmp[64];
            while (read(selfpipe[0], tmp, sizeof tmp) > 0) {}
        }
        reap_all();                               /* cheap; also handles lost wake-ups */

        for (int i = 2; i < n; i++)               /* collect job output       */
            if (fds[i].revents && own[i]->used && own[i]->fd >= 0)
                drain(own[i]);

        now = now_ms();
        for (int i = 0; i < K; i++) {             /* the time limit           */
            struct job *j = &jobs[i];
            if (j->used && j->why == WHY_NONE && now >= j->deadline) {
                printf("worker: job %s: timeout, killing group %d\n", j->id, (int)j->pid);
                kill_job(j, WHY_TIMEOUT);
            }
        }

        if (fds[0].revents & (POLLIN | POLLHUP | POLLERR))
            read_server();
    }
}

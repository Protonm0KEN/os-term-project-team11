/* worker.c -- Member 3: worker and limits.  SOC 3010 term project.

   ./worker <server-host> <server-port> [K]

   Threads as in the lectures (pthread_create / pthread_join / mutex):
     main thread      reads lines from the server (read_line from net.h),
                      starts jobs (run_job = the ONLY fork), handles CANCEL
     one thread/job   reads the job's output pipe until end of file, then
                      waitpid, decides the honest status, reports to the server
     timeout thread   every second looks at the deadlines and kills the group
   The table of running jobs is protected by one mutex.

   Wire format (agree with Member 1; every header line ends in \n):
     worker -> server   HELLO <K>
     server -> worker   JOB <id> <timeout-seconds> <command to end of line>
     server -> worker   CANCEL <id>
     worker -> server   REPORT <id> <nbytes> <status words>\n  then nbytes of output
        status: DONE <code> | KILLED TIMEOUT | CANCELLED | KILLED SIGNAL <n> */

#include <signal.h>
#include <pthread.h>
#include <sys/wait.h>
#include "net.h"

#define MAXK         32
#define OUT_MAX      262144     /* we keep the first 256 KiB of a job's output */
#define KILL_SIG     SIGKILL    /* the signal that kills a job's whole group   */

#define WHY_NONE     0          /* why WE killed a job: waitpid cannot tell us */
#define WHY_TIMEOUT  1
#define WHY_CANCEL   2

struct slot {                   /* one running job */
    int       used;
    int       started;          /* its thread must be joined before reuse */
    pthread_t tid;
    char      id[32];
    pid_t     pid;              /* also the process-group id; 0 = none    */
    int       fd;               /* read end of the output pipe            */
    int       deadline;         /* in seconds counted by timeout_thread   */
    int       why;
    int       len;
    char      out[OUT_MAX];
};

struct slot slots[MAXK];
int K = 1;
int sock;
int seconds_passed;
int terminating;
pthread_mutex_t table_lock  = PTHREAD_MUTEX_INITIALIZER;   /* the table  */
pthread_mutex_t socket_lock = PTHREAD_MUTEX_INITIALIZER;   /* the socket */

/* ------------------------------------------------------------ output */

void print_message(char *msg, int n) {                    /* a line on the screen */
    write(1, msg, n);
}

void write_all(char *buf, int n) {
    int w;
    while (n > 0) {
        w = write(sock, buf, n);
        if (w <= 0) return;         /* server gone: best effort, never hang */
        buf += w;
        n -= w;
    }
}

void send_report(char *id, char *out, int len, char *status) {
    char head[128];
    int n = snprintf(head, sizeof head, "REPORT %s %d %s\n", id, len, status);
    pthread_mutex_lock(&socket_lock);   /* header and output must stay together */
    write_all(head, n);
    write_all(out, len);
    pthread_mutex_unlock(&socket_lock);
}

int to_number(char *s) {                        /* "42" -> 42 */
    int v = 0;
    while (*s >= '0' && *s <= '9') {
        v = v * 10 + (*s - '0');
        s++;
    }
    return v;
}

/* ------------------------------------------------------ SIGTERM / EOF */

/* Kill every running job; the job threads then report KILLED SIGNAL 9 and the
   last one exits.  alarm(2) guarantees we are gone within 2 s, whatever happens. */
void handle_sigterm(int sig) {
    int i, any = 0;
    terminating = 1;
    alarm(2);
    for (i = 0; i < K; i++)
        if (slots[i].used) {
            any = 1;
            if (slots[i].pid > 0) kill(-slots[i].pid, KILL_SIG);
        }
    if (!any) exit(0);
}

/* ------------------------------------------------------------ run_job */

/* The ONLY place in the program that calls fork. */
int run_job(struct slot *j, char *id, int timeout, char *cmd) {
    int p[2], fd, n;
    char msg[200];
    pid_t pid;

    if (pipe(p) == -1) return -1;
    pid = fork();
    if (pid == -1) { close(p[0]); close(p[1]); return -1; }

    if (pid == 0) {                              /* ---- child ---- */
        setpgid(0, 0);                           /* its own process group     */
        signal(SIGPIPE, SIG_DFL);                /* we ignore it, jobs must not */
        dup2(p[1], 1);                           /* stdout and stderr into    */
        dup2(p[1], 2);                           /* the SAME pipe             */
        for (fd = 3; fd < 256; fd++) close(fd);  /* pipe ends, socket, ...    */
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);   /* never split cmd */
        exit(127);
    }

    setpgid(pid, pid);                           /* also in the parent: no race */
    close(p[1]);                                 /* the parent never writes     */
    pthread_mutex_lock(&table_lock);
    snprintf(j->id, sizeof j->id, "%s", id);
    j->fd = p[0];
    j->len = 0;
    j->why = WHY_NONE;
    j->deadline = seconds_passed + timeout + 1;  /* +1: whole seconds */
    j->pid = pid;
    pthread_mutex_unlock(&table_lock);

    n = snprintf(msg, sizeof msg, "worker: job %s started: pid %d, timeout %d s\n",
                 id, (int)pid, timeout);
    print_message(msg, n);
    if (terminating) kill(-pid, KILL_SIG);
    return 0;
}

/* --------------------------------------------------------- job thread */

void *job_thread(void *arg) {
    struct slot *j = arg;
    char scratch[4096], status[64], msg[200];
    int n, st, why, i, any, m;

    for (;;) {                                   /* collect the output */
        if (j->len < OUT_MAX) {
            n = read(j->fd, j->out + j->len, OUT_MAX - j->len);
            if (n > 0) j->len += n;
        } else {
            n = read(j->fd, scratch, sizeof scratch);   /* over the limit: drop */
        }
        if (n <= 0) break;                       /* end of file */
    }
    close(j->fd);

    waitpid(j->pid, &st, 0);                     /* reaped: no zombie */

    pthread_mutex_lock(&table_lock);
    why = j->why;
    j->pid = 0;
    pthread_mutex_unlock(&table_lock);

    /* THE line that turns a timeout kill into KILLED and not DONE 0:
       only a normal exit is DONE; a job killed by a signal is KILLED, and
       the reason we stored when we sent the kill says which one. */
    if (WIFEXITED(st))
        snprintf(status, sizeof status, "DONE %d", WEXITSTATUS(st));
    else if (why == WHY_TIMEOUT)
        snprintf(status, sizeof status, "KILLED TIMEOUT");
    else if (why == WHY_CANCEL)
        snprintf(status, sizeof status, "CANCELLED");
    else
        snprintf(status, sizeof status, "KILLED SIGNAL %d", WTERMSIG(st));

    m = snprintf(msg, sizeof msg, "worker: job %s finished: %s (%d bytes of output)\n",
                 j->id, status, j->len);
    print_message(msg, m);
    send_report(j->id, j->out, j->len, status);

    pthread_mutex_lock(&table_lock);
    j->used = 0;
    any = 0;
    for (i = 0; i < K; i++) any += slots[i].used;
    pthread_mutex_unlock(&table_lock);
    if (terminating && !any) exit(0);            /* last job gone: clean exit */
    return NULL;
}

/* ------------------------------------------------------ timeout thread */

void *timeout_thread(void *arg) {
    int i, n;
    char msg[200];
    struct slot *j;

    for (;;) {
        sleep(1);
        pthread_mutex_lock(&table_lock);
        seconds_passed++;
        for (i = 0; i < K; i++) {
            j = &slots[i];
            if (j->used && j->pid > 0 && j->why == WHY_NONE
                && seconds_passed >= j->deadline) {
                n = snprintf(msg, sizeof msg, "worker: job %s: timeout, killing group %d\n",
                             j->id, (int)j->pid);
                print_message(msg, n);
                j->why = WHY_TIMEOUT;
                kill(-j->pid, KILL_SIG);         /* minus: the whole group */
            }
        }
        pthread_mutex_unlock(&table_lock);
    }
    return NULL;
}

/* ------------------------------------------------------- server lines */

char *next_word(char **p) {          /* next word of the line, cut with \0 */
    char *s = *p;
    char *w;
    while (*s == ' ') s++;
    w = s;
    while (*s && *s != ' ') s++;
    if (*s) { *s = '\0'; s++; }
    *p = s;
    return w;
}

void handle_server_line(char *line) {
    char *p = line;
    char *verb = next_word(&p);
    char *id, *cmd, msg[200];
    int i, k, n, timeout;
    struct slot *j;

    if (strcmp(verb, "JOB") == 0) {
        id = next_word(&p);
        timeout = to_number(next_word(&p));
        cmd = p;                                 /* the rest of the line */
        if (timeout < 1) timeout = 1;

        pthread_mutex_lock(&table_lock);
        i = -1;
        for (k = 0; k < K; k++)
            if (!slots[k].used) { i = k; break; }
        if (i >= 0) slots[i].used = 1;           /* claim the slot */
        pthread_mutex_unlock(&table_lock);

        if (i < 0) {                             /* server broke the K rule */
            send_report(id, "worker: busy\n", 13, "DONE 127");
            return;
        }
        j = &slots[i];
        if (j->started) pthread_join(j->tid, NULL);   /* old thread is ending */
        if (run_job(j, id, timeout, cmd) < 0) {
            j->used = 0;
            send_report(id, "worker: cannot start job\n", 25, "DONE 127");
            return;
        }
        pthread_create(&j->tid, NULL, job_thread, j);
        j->started = 1;
    } else if (strcmp(verb, "CANCEL") == 0) {
        id = next_word(&p);
        pthread_mutex_lock(&table_lock);
        for (i = 0; i < K; i++) {
            j = &slots[i];
            if (j->used && j->pid > 0 && strcmp(j->id, id) == 0) {
                n = snprintf(msg, sizeof msg, "worker: cancel %s: killing group %d\n",
                             id, (int)j->pid);
                print_message(msg, n);
                if (j->why == WHY_NONE) j->why = WHY_CANCEL;
                kill(-j->pid, KILL_SIG);
            }
        }
        pthread_mutex_unlock(&table_lock);
    }
}

/* --------------------------------------------------------------- main */

int main(int argc, char *argv[]) {
    int port, n;
    char msg[200], hello[32], line[8192];
    pthread_t timer;

    if (argc < 3 || argc > 4) {
        n = snprintf(msg, sizeof msg, "usage: worker <server-host> <server-port> [K]\n");
        write(2, msg, n);
        return 2;
    }
    port = to_number(argv[2]);
    if (argc == 4) K = to_number(argv[3]);
    if (K < 1) K = 1;
    if (K > MAXK) K = MAXK;

    sock = client_connect(argv[1], port);
    n = snprintf(msg, sizeof msg, "worker: connected to %s:%d, K=%d\n", argv[1], port, K);
    print_message(msg, n);

    signal(SIGPIPE, SIG_IGN);                    /* a dead server must not kill us */
    signal(SIGTERM, handle_sigterm);
    signal(SIGINT, handle_sigterm);

    n = snprintf(hello, sizeof hello, "HELLO %d\n", K);
    write_all(hello, n);

    pthread_create(&timer, NULL, timeout_thread, NULL);

    while (read_line(sock, line, sizeof line) > 0)
        handle_server_line(line);

    n = snprintf(msg, sizeof msg, "worker: server closed the connection\n");
    print_message(msg, n);
    handle_sigterm(0);                           /* kill, reap, exit within 2 s */
    for (;;) sleep(1);
}

#define _XOPEN_SOURCE 700
#include "jobs.h"
#include "journal.h"
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
static job_t           table[MAX_JOBS];
static int             njobs = 0;
static int             next_seq = 1;
static int             jfd = -1;     // for now
static pthread_mutex_t mu;


static int apply_line(const char *line);

int jobs_init(const char *journal_path) {
    if (jfd >= 0) {
        close(jfd);
        jfd = -1;
    }
    njobs = 0;
    next_seq = 1;
    jfd = -1;

    pthread_mutexattr_t attr;
    if (pthread_mutexattr_init(&attr) != 0) {
        return -1;
    }
    if (pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_RECURSIVE) != 0) {
        pthread_mutexattr_destroy(&attr);
        return -1;
    }
    if (pthread_mutex_init(&mu, &attr) != 0) {
        pthread_mutexattr_destroy(&attr);
        return -1;
    }
    pthread_mutexattr_destroy(&attr);


    if (mkdir("out", 0755) != 0 && errno != EEXIST) {
        return -1;
    }

    if (journal_path != NULL) {
        int rfd = journal_read_open(journal_path);
        if (rfd >= 0) {
            char line[JOURNAL_LINE];
            while (journal_next(rfd, line, (int)sizeof(line)) == 1) {
                (void)apply_line(line);
            }
            journal_read_close(rfd);
        }

        /* Post-replay fix-up: jobs left RUNNING return to QUEUED in memory only. */
        for (int i = 0; i < njobs; i++) {
            if (table[i].state == JOB_RUNNING) {
                char fix[64];
                snprintf(fix, sizeof(fix), "STATE %s QUEUED", table[i].id);
                (void)apply_line(fix);
            }
        }

        jfd = journal_open(journal_path);
        if (jfd < 0) {
            return -1;
        }
    }

    return 0;
}


void jobs_lock(void) {
    pthread_mutex_lock(&mu);}
void jobs_unlock(void) {
    pthread_mutex_unlock(&mu);}


static job_t *find_unlocked(const char *id) {
    if (id == NULL) {
        return NULL;
    }
    for (int i = 0; i < njobs; i++) {
        if (strcmp(table[i].id, id) == 0) {
            return &table[i];
        }
    }
    return NULL;
}
job_t *jobs_find(const char *id) {
    jobs_lock();
    job_t *j = find_unlocked(id);
    jobs_unlock();
    return j;
}


int jobs_count(void) {
    jobs_lock();
    int n = njobs;
    jobs_unlock();
    return n;
}

job_t *jobs_at(int i) {
    job_t *j = NULL;
    jobs_lock();
    if (i >= 0 && i < njobs) {
        j = &table[i];
    }
    jobs_unlock();
    return j;
}

  

  
int jobs_is_finished(const job_t *j) {
    if (j == NULL) { return 0;}
    switch (j->state) {
        case JOB_DONE:
        case JOB_KILLED:
        case JOB_CANCELLED:
            return 1;
        case JOB_QUEUED:
        case JOB_RUNNING:
        default:
            return 0;
    }
}



void jobs_status_text(const job_t *j, char *buf, size_t size) {
    if (buf == NULL || size == 0) {return;}
    if (j == NULL) {
        snprintf(buf, size, "UNKNOWN");
        return;
    }
	
	
    switch (j->state) {
        case JOB_QUEUED:
            snprintf(buf, size, "QUEUED");
            break;
        case JOB_RUNNING:
            snprintf(buf, size, "RUNNING");
            break;
        case JOB_DONE:
            snprintf(buf, size, "DONE %d", j->code);
            break;
        case JOB_KILLED:
            if (j->reason == KILL_TIMEOUT) {
                snprintf(buf, size, "KILLED TIMEOUT");
            } else {
                snprintf(buf, size, "KILLED SIGNAL %d", j->code);
            }
            break;
        case JOB_CANCELLED:
            snprintf(buf, size, "CANCELLED");
            break;
        default:
            snprintf(buf, size, "UNKNOWN");
            break;
    }
}

static int apply_line(const char *line) {
    if (line == NULL) {return -1;}

    char id[JOB_ID_MAX];
    int timeout = 0, prio = 0, off = 0;

    if (sscanf(line, "SUBMIT %31s %d %d %n", id, &timeout, &prio, &off) == 3 && off > 0) {
        const char *cmd = line + off;
        if (cmd[0] == '\0' || strlen(cmd) >= JOB_CMD_MAX) {
            return -1;
        }
        if (njobs >= MAX_JOBS || find_unlocked(id) != NULL) {
            return -1;
        }

        job_t *j = &table[njobs++];
        memset(j, 0, sizeof(*j));
        snprintf(j->id, sizeof(j->id), "%s", id);
        snprintf(j->cmd, sizeof(j->cmd), "%s", cmd);
        j->timeout  = timeout;
        j->priority = prio;
        j->state    = JOB_QUEUED;
        j->code     = 0;
        j->reason   = KILL_NONE;
        j->worker   = -1;
        snprintf(j->out_path, sizeof(j->out_path), "out/%s", id);

        int seq = 0;
        if (sscanf(id, "T%*d-%d", &seq) == 1 && seq >= next_seq) {
            next_seq = seq + 1;
        }
        return 0;
    }

    off = 0;
    if (sscanf(line, "STATE %31s %n", id, &off) == 1 && off > 0) {
        job_t *j = find_unlocked(id);
        if (j == NULL) {
            return -1;
        }

        const char *rest = line + off;
        int val = 0;
        char extra = '\0';

        if (sscanf(rest, "RUNNING %d %c", &val, &extra) == 1) {
            j->state  = JOB_RUNNING;
            j->worker = val;
            return 0;
        }
        if (strcmp(rest, "QUEUED") == 0) {
            j->state  = JOB_QUEUED;
            j->worker = -1;
            return 0;
        }
        if (sscanf(rest, "DONE %d %c", &val, &extra) == 1) {
            j->state  = JOB_DONE;
            j->code   = val;
            j->reason = KILL_NONE;
            j->worker = -1;
            return 0;
        }
        if (strcmp(rest, "KILLED TIMEOUT") == 0) {
            j->state  = JOB_KILLED;
            j->code   = 0;
            j->reason = KILL_TIMEOUT;
            j->worker = -1;
            return 0;
        }
        if (sscanf(rest, "KILLED SIGNAL %d %c", &val, &extra) == 1) {
            j->state  = JOB_KILLED;
            j->code   = val;
            j->reason = KILL_SIGNAL;
            j->worker = -1;
            return 0;
        }
        if (strcmp(rest, "CANCELLED") == 0) {
            j->state  = JOB_CANCELLED;
            j->code   = 0;
            j->reason = KILL_NONE;
            j->worker = -1;
            return 0;
        }
        return -1;
    }

    return -1;
}

static int log_and_apply(const char *line) {
    if (jfd >= 0 && journal_append(jfd, line) != 0) {
        return -1;
    }
    return apply_line(line);
}

int jobs_submit(const char *cmd, int timeout, int prio, char *id_out, size_t id_size) {
    int rc = -1;
    jobs_lock();

    if (cmd == NULL || cmd[0] == '\0' || strlen(cmd) >= JOB_CMD_MAX) {goto out;}
    if (strchr(cmd, '\n') != NULL || strchr(cmd, '\r') != NULL) {goto out;}
    if (timeout < 1 || prio < 0 || prio > 9)  { goto out;}
    if (id_out == NULL || id_size == 0) {goto out;}
    if (njobs >= MAX_JOBS) {goto out;}

    char id[JOB_ID_MAX];
    int id_len = snprintf(id, sizeof(id), "T%d-%d", TEAM_NO, next_seq);
    if (id_len < 0 || (size_t)id_len >= sizeof(id) || (size_t)id_len >= id_size) {goto out;}

    char line[4096];
    int line_len = snprintf(line, sizeof(line), "SUBMIT %s %d %d %s",id, timeout, prio, cmd);
    if (line_len < 0 || (size_t)line_len >= sizeof(line)) {goto out;}

    if (log_and_apply(line) != 0) {goto out;}

    snprintf(id_out, id_size, "%s", id);
    rc = 0;

out:
    jobs_unlock();
    return rc;
}

int jobs_set_state(job_t *j, job_state_t st, int code, kill_reason_t r, int worker) {
    int rc = -1;
    jobs_lock();

    if (j == NULL) { goto out;}

    char line[256];
    int n = -1;
    switch (st) {
        case JOB_RUNNING:
            n = snprintf(line, sizeof(line), "STATE %s RUNNING %d", j->id, worker);
            break;
        case JOB_QUEUED:
            n = snprintf(line, sizeof(line), "STATE %s QUEUED", j->id);
            break;
        case JOB_DONE:
            n = snprintf(line, sizeof(line), "STATE %s DONE %d", j->id, code);
            break;
        case JOB_KILLED:
            if (r == KILL_TIMEOUT) {
                n = snprintf(line, sizeof(line), "STATE %s KILLED TIMEOUT", j->id);
            } else {
                n = snprintf(line, sizeof(line), "STATE %s KILLED SIGNAL %d", j->id, code);
            }
            break;
        case JOB_CANCELLED:
            n = snprintf(line, sizeof(line), "STATE %s CANCELLED", j->id);
            break;
        default:
            goto out;
    }

    if (n < 0 || (size_t)n >= sizeof(line)) {goto out;}

    rc = log_and_apply(line);

out:
    jobs_unlock();
    return rc;
}

static int save_output(const char *path, const char *buf, size_t len) {
    if (path == NULL || (buf == NULL && len > 0)) {return -1;}

    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {return -1;}

    while (len > 0) {
        ssize_t w = write(fd, buf, len);
        if (w < 0) {
            if (errno == EINTR) {
                continue;
            }
            close(fd);
            return -1;
        }
        buf += w;
        len -= (size_t)w;
    }

    if (fsync(fd) != 0) {
        close(fd);
        return -1;
    }
    if (close(fd) != 0) {
        return -1;
    }
    return 0;
}

int jobs_finish(const char *id, job_state_t st, int code, kill_reason_t r,const char *out, size_t out_len) {
    int rc = -1;
    jobs_lock();

    job_t *j = find_unlocked(id);
    if (j == NULL) {goto out;}


    if (jobs_is_finished(j)) {
        rc = 0;
        goto out;
    }

    //save + fsync output, before recording final state
    if (save_output(j->out_path, out, out_len) != 0) {
        goto out;
    }

    rc = jobs_set_state(j, st, code, r, -1);

out:
    jobs_unlock();
    return rc;
}


cancel_result_t jobs_cancel(const char *id, int *worker_out) {
    cancel_result_t res = CANCEL_UNKNOWN;
    if (worker_out != NULL) {
        *worker_out = -1;
    }

    jobs_lock();

    job_t *j = find_unlocked(id);
    if (j == NULL) {
        goto out;
    }

    if (jobs_is_finished(j)) {
        res = CANCEL_ALREADY_FINISHED;
        goto out;
    }

    if (j->state == JOB_QUEUED) {
        if (jobs_set_state(j, JOB_CANCELLED, 0, KILL_NONE, -1) == 0) {
            res = CANCEL_WAS_QUEUED;
        }
        goto out;
    }

    if (j->state == JOB_RUNNING) {
        int running_worker = j->worker;
        if (jobs_set_state(j, JOB_CANCELLED, 0, KILL_NONE, -1) == 0) {
            if (worker_out != NULL) {
                *worker_out = running_worker;
            }
            res = CANCEL_TELL_WORKER;
        }
        goto out;
    }

out:
    jobs_unlock();
    return res;
}

/*
 * Worker-loss policy: when a worker disconnects, every job still RUNNING on
 * that worker returns to QUEUED (via jobs_set_state) so another worker runs it
 * from the start. Already-finished jobs (e.g., reported KILLED SIGNAL 9 on a
 * clean SIGTERM shutdown) are untouched.
 */
void jobs_worker_lost(int worker) {
    if (worker < 0) {
        return;
    }

    jobs_lock();
    for (int i = 0; i < njobs; i++) {
        if (table[i].state == JOB_RUNNING && table[i].worker == worker) {
            jobs_set_state(&table[i], JOB_QUEUED, 0, KILL_NONE, -1);
        }
    }
    jobs_unlock();
}

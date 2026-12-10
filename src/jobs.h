#ifndef JOBS_H
#define JOBS_H
#include <stddef.h>

#define TEAM_NO      11
#define JOB_ID_MAX   32
#define JOB_CMD_MAX  3000        /* journal line max is 4095 bytes */
#define MAX_JOBS     4096        /* fixed array: pointers never move */

typedef enum { JOB_QUEUED, JOB_RUNNING, JOB_DONE, JOB_KILLED, JOB_CANCELLED } job_state_t;
typedef enum { KILL_NONE, KILL_TIMEOUT, KILL_SIGNAL } kill_reason_t;

typedef struct {
    char          id[JOB_ID_MAX];     /* "T11-7" */
    char          cmd[JOB_CMD_MAX];   /* "sort big.txt" */
    int           timeout;            /* seconds, >= 1 */
    int           priority;           /* 0..9 */
    job_state_t   state;              /* change ONLY via jobs_set_state */
    int           code;               /* DONE: exit code; KILLED SIGNAL: signal no. */
    kill_reason_t reason;             /* only meaningful when KILLED */
    int           worker;             /* worker id running it, -1 = none */
    char          out_path[64];       /* "out/T11-7" */
} job_t;

typedef enum {
    CANCEL_UNKNOWN,          /* no such id                        -> "<id> UNKNOWN" */
    CANCEL_WAS_QUEUED,       /* now CANCELLED, nothing else to do -> "<id> CANCELLED" */
    CANCEL_TELL_WORKER,      /* now CANCELLED, caller must send cancel to *worker_out */
    CANCEL_ALREADY_FINISHED  /* untouched                         -> "<id> ALREADY FINISHED" */
} cancel_result_t;

int   jobs_init(const char *journal_path);
void  jobs_lock(void);
void  jobs_unlock(void);


int   jobs_submit(const char *cmd, int timeout, int prio, char *id_out, size_t id_size);
job_t *jobs_find(const char *id);
int   jobs_count(void);
job_t *jobs_at(int i);
int   jobs_set_state(job_t *j, job_state_t st, int code, kill_reason_t r, int worker);
int   jobs_finish(const char *id, job_state_t st, int code, kill_reason_t r, const char *out, size_t out_len);
cancel_result_t jobs_cancel(const char *id, int *worker_out);
void  jobs_worker_lost(int worker);
void  jobs_status_text(const job_t *j, char *buf, size_t size);
int   jobs_is_finished(const job_t *j);

#endif

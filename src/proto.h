#ifndef PROTO_H
#define PROTO_H

#include <stddef.h>
#include <sys/types.h>

/* Frozen protocol constants (docs/protocol.md v1.0) */
#define PROTO_MAX_LINE     4096
#define PROTO_MAX_CMD      3900
#define PROTO_MAX_OUTPUT   65536
#define PROTO_MAX_ID       64
#define PROTO_MAX_STATE    64

#define PROTO_MIN_TIMEOUT  1
#define PROTO_MIN_PRIORITY 0
#define PROTO_MAX_PRIORITY 9

/* Framing and parse return codes */
#define PROTO_OK           0
#define PROTO_ERR_EOF      (-1) /* Clean EOF at byte 0 */
#define PROTO_ERR_PARTIAL  (-2) /* Premature EOF mid-line or mid-payload */
#define PROTO_ERR_OVERFLOW (-3) /* Line >= size bytes without '\n' */
#define PROTO_ERR_INVALID  (-4) /* Embedded '\0', malformed syntax, or out-of-range */
#define PROTO_ERR_IO       (-5) /* OS read/write failure */

/* Link 1: Client -> Server request types */
typedef enum {
    PROTO_REQ_SUBMIT = 1,
    PROTO_REQ_STATUS = 2,
    PROTO_REQ_CANCEL = 3,
    PROTO_REQ_FETCH  = 4
} proto_client_req_type_t;

typedef struct {
    proto_client_req_type_t type;
    char id[PROTO_MAX_ID];
    int timeout;
    int priority;
    char cmd[PROTO_MAX_CMD + 1];
} proto_client_req_t;

/* Link 2: Server -> Worker command types */
typedef enum {
    PROTO_WCMD_JOB    = 1,
    PROTO_WCMD_CANCEL = 2
} proto_worker_cmd_type_t;

typedef struct {
    proto_worker_cmd_type_t type;
    char id[PROTO_MAX_ID];
    int timeout;
    char cmd[PROTO_MAX_CMD + 1];
} proto_worker_cmd_t;

/* Link 2: Worker -> Server message types */
typedef enum {
    PROTO_WMSG_REPORT  = 1,
    PROTO_WMSG_GOODBYE = 2
} proto_worker_msg_type_t;

typedef struct {
    proto_worker_msg_type_t type;
    char id[PROTO_MAX_ID];
    size_t nbytes;
    char status[PROTO_MAX_STATE];
} proto_worker_msg_t;

/* Signal & low-level framing helpers */
void proto_ignore_sigpipe(void);
ssize_t proto_read_line(int fd, char *buf, size_t size);
int proto_read_exact(int fd, void *buf, size_t nbytes);
int proto_write_all(int fd, const void *buf, size_t nbytes);

/* Validation helpers */
int proto_is_valid_id(const char *id);
int proto_is_valid_terminal_status(const char *status);
int proto_is_valid_state(const char *state);

/* Link 1: Client <-> Server */
int proto_send_submit(int fd, int timeout, int priority, const char *cmd);
int proto_send_status(int fd, const char *id);
int proto_send_cancel(int fd, const char *id);
int proto_send_fetch(int fd, const char *id);

int proto_parse_client_req(const char *line, proto_client_req_t *out);

int proto_send_ok(int fd);
int proto_send_ok_id(int fd, const char *id);
int proto_send_ok_status(int fd, const char *id, const char *state);
int proto_send_ok_cancelled(int fd, const char *id);
int proto_send_ok_fetch(int fd, const void *output, size_t nbytes);

int proto_send_err_bad_request(int fd);
int proto_send_err_unknown(int fd, const char *id);
int proto_send_err_already_finished(int fd, const char *id);
int proto_send_err_not_finished(int fd, const char *id);

/* Link 2: Server <-> Worker */
int proto_send_hello(int fd, int k);
int proto_parse_hello(const char *line, int *k_out);

int proto_send_worker_job(int fd, const char *id, int timeout, const char *cmd);
int proto_send_worker_cancel(int fd, const char *id);
int proto_parse_worker_cmd(const char *line, proto_worker_cmd_t *out);

int proto_send_report(int fd, const char *id, const char *status, const void *output, size_t nbytes);
int proto_send_goodbye(int fd);
int proto_parse_worker_msg(const char *line, proto_worker_msg_t *out);

#endif /* PROTO_H */

#define _POSIX_C_SOURCE 200809L
#include "proto.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/* Internal helpers */

static int parse_strict_long(const char *s, long min_val, long max_val, long *out) {
    if (!s || !*s) {
        return 0;
    }
    /* reject leading spaces or '+' */
    if (!isdigit((unsigned char)s[0]) && s[0] != '-') {
        return 0;
    }
    if (s[0] == '-' && !isdigit((unsigned char)s[1])) {
        return 0;
    }
    errno = 0;
    char *end = NULL;
    long val = strtol(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0') {
        return 0;
    }
    if (val < min_val || val > max_val) {
        return 0;
    }
    *out = val;
    return 1;
}

/* Read an unsigned decimal integer token up to a single space ' '. */
static int parse_uint_prefix(const char **p, long min_val, long max_val, long *out) {
    const char *s = *p;
    if (!isdigit((unsigned char)*s)) {
        return 0;
    }
    const char *sp = strchr(s, ' ');
    if (!sp || sp == s) {
        return 0;
    }
    size_t tok_len = (size_t)(sp - s);
    if (tok_len >= 32) {
        return 0;
    }
    char buf[32];
    memcpy(buf, s, tok_len);
    buf[tok_len] = '\0';

    if (!parse_strict_long(buf, min_val, max_val, out)) {
        return 0;
    }
    *p = sp + 1;
    return 1;
}

static int parse_single_id_arg(const char *arg, char *id_out) {
    if (!arg || !*arg) {
        return 0;
    }
    if (strchr(arg, ' ') != NULL) {
        return 0;
    }
    if (!proto_is_valid_id(arg)) {
        return 0;
    }
    size_t len = strlen(arg);
    memcpy(id_out, arg, len + 1);
    return 1;
}

static int write_formatted_line(int fd, const char *line) {
    size_t len = strlen(line);
    return proto_write_all(fd, line, len);
}

/* Framing and signal helpers */

void proto_ignore_sigpipe(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = SIG_IGN;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGPIPE, &sa, NULL);
}

ssize_t proto_read_line(int fd, char *buf, size_t size) {
    if (!buf || size < 2) {
        return PROTO_ERR_INVALID;
    }

    size_t pos = 0;
    for (;;) {
        char ch;
        ssize_t n = read(fd, &ch, 1);
        if (n == 0) {
            buf[0] = '\0';
            if (pos == 0) {
                return PROTO_ERR_EOF;
            }
            return PROTO_ERR_PARTIAL;
        }
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            buf[0] = '\0';
            return PROTO_ERR_IO;
        }
        if (ch == '\0') {
            buf[0] = '\0';
            return PROTO_ERR_INVALID;
        }
        if (ch == '\n') {
            buf[pos] = '\0';
            return (ssize_t)pos;
        }
        if (pos >= size - 1) {
            buf[0] = '\0';
            return PROTO_ERR_OVERFLOW;
        }
        buf[pos++] = ch;
    }
}

int proto_read_exact(int fd, void *buf, size_t nbytes) {
    if (nbytes == 0) {
        return PROTO_OK;
    }
    if (!buf) {
        return PROTO_ERR_INVALID;
    }

    unsigned char *dst = (unsigned char *)buf;
    size_t total = 0;
    while (total < nbytes) {
        ssize_t n = read(fd, dst + total, nbytes - total);
        if (n == 0) {
            return PROTO_ERR_PARTIAL;
        }
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return PROTO_ERR_IO;
        }
        total += (size_t)n;
    }
    return PROTO_OK;
}

int proto_write_all(int fd, const void *buf, size_t nbytes) {
    if (nbytes == 0) {
        return PROTO_OK;
    }
    if (!buf) {
        return PROTO_ERR_INVALID;
    }

    const unsigned char *src = (const unsigned char *)buf;
    size_t total = 0;
    while (total < nbytes) {
        ssize_t n;
#ifdef MSG_NOSIGNAL
        n = send(fd, src + total, nbytes - total, MSG_NOSIGNAL);
        if (n < 0 && errno == ENOTSOCK) {
            n = write(fd, src + total, nbytes - total);
        }
#else
        n = write(fd, src + total, nbytes - total);
#endif
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return PROTO_ERR_IO;
        }
        if (n == 0) {
            return PROTO_ERR_IO;
        }
        total += (size_t)n;
    }
    return PROTO_OK;
}

/* Validation helpers */

int proto_is_valid_id(const char *id) {
    if (!id) {
        return 0;
    }
    size_t len = strlen(id);
    if (len == 0 || len >= PROTO_MAX_ID) {
        return 0;
    }
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)id[i];
        if (!isalnum(c) && c != '-' && c != '_') {
            return 0;
        }
    }
    return 1;
}

int proto_is_valid_terminal_status(const char *status) {
    if (!status) {
        return 0;
    }
    if (strcmp(status, "KILLED TIMEOUT") == 0 || strcmp(status, "CANCELLED") == 0) {
        return 1;
    }
    if (strncmp(status, "DONE ", 5) == 0) {
        long code = 0;
        return parse_strict_long(status + 5, INT_MIN, INT_MAX, &code);
    }
    if (strncmp(status, "KILLED SIGNAL ", 14) == 0) {
        long sig = 0;
        return parse_strict_long(status + 14, 1, 255, &sig);
    }
    return 0;
}

int proto_is_valid_state(const char *state) {
    if (!state) {
        return 0;
    }
    if (strcmp(state, "QUEUED") == 0 || strcmp(state, "RUNNING") == 0) {
        return 1;
    }
    return proto_is_valid_terminal_status(state);
}

/* Link 1: Client <-> Server */

int proto_send_submit(int fd, int timeout, int priority, const char *cmd) {
    if (!cmd || timeout < PROTO_MIN_TIMEOUT ||
        priority < PROTO_MIN_PRIORITY || priority > PROTO_MAX_PRIORITY) {
        return PROTO_ERR_INVALID;
    }
    size_t cmd_len = strlen(cmd);
    if (cmd_len == 0 || cmd_len > PROTO_MAX_CMD || strchr(cmd, '\n') != NULL) {
        return PROTO_ERR_INVALID;
    }

    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "SUBMIT %d %d %s\n", timeout, priority, cmd);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_status(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "STATUS %s\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_cancel(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "CANCEL %s\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_fetch(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "FETCH %s\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_parse_client_req(const char *line, proto_client_req_t *out) {
    if (!line || !out) {
        return PROTO_ERR_INVALID;
    }
    memset(out, 0, sizeof(*out));

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        const char *p = line + 7;
        long timeout = 0;
        long priority = 0;
        if (!parse_uint_prefix(&p, PROTO_MIN_TIMEOUT, INT_MAX, &timeout)) {
            return PROTO_ERR_INVALID;
        }
        if (!parse_uint_prefix(&p, PROTO_MIN_PRIORITY, PROTO_MAX_PRIORITY, &priority)) {
            return PROTO_ERR_INVALID;
        }
        size_t cmd_len = strlen(p);
        if (cmd_len == 0 || cmd_len > PROTO_MAX_CMD) {
            return PROTO_ERR_INVALID;
        }
        out->type = PROTO_REQ_SUBMIT;
        out->timeout = (int)timeout;
        out->priority = (int)priority;
        memcpy(out->cmd, p, cmd_len + 1);
        return PROTO_OK;
    }

    if (strncmp(line, "STATUS ", 7) == 0) {
        if (!parse_single_id_arg(line + 7, out->id)) {
            return PROTO_ERR_INVALID;
        }
        out->type = PROTO_REQ_STATUS;
        return PROTO_OK;
    }

    if (strncmp(line, "CANCEL ", 7) == 0) {
        if (!parse_single_id_arg(line + 7, out->id)) {
            return PROTO_ERR_INVALID;
        }
        out->type = PROTO_REQ_CANCEL;
        return PROTO_OK;
    }

    if (strncmp(line, "FETCH ", 6) == 0) {
        if (!parse_single_id_arg(line + 6, out->id)) {
            return PROTO_ERR_INVALID;
        }
        out->type = PROTO_REQ_FETCH;
        return PROTO_OK;
    }

    return PROTO_ERR_INVALID;
}

int proto_send_ok(int fd) {
    return write_formatted_line(fd, "OK\n");
}

int proto_send_ok_id(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "OK %s\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_ok_status(int fd, const char *id, const char *state) {
    if (!proto_is_valid_id(id) || !proto_is_valid_state(state)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "OK %s %s\n", id, state);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_ok_cancelled(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "OK %s CANCELLED\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_ok_fetch(int fd, const void *output, size_t nbytes) {
    if (nbytes > PROTO_MAX_OUTPUT) {
        return PROTO_ERR_INVALID;
    }
    if (nbytes > 0 && !output) {
        return PROTO_ERR_INVALID;
    }
    char hdr[64];
    int n = snprintf(hdr, sizeof(hdr), "OK %zu\n", nbytes);
    if (n < 0 || (size_t)n >= sizeof(hdr)) {
        return PROTO_ERR_OVERFLOW;
    }
    int rc = proto_write_all(fd, hdr, (size_t)n);
    if (rc != PROTO_OK) {
        return rc;
    }
    if (nbytes > 0) {
        return proto_write_all(fd, output, nbytes);
    }
    return PROTO_OK;
}

int proto_send_err_bad_request(int fd) {
    return write_formatted_line(fd, "ERR BAD_REQUEST\n");
}

int proto_send_err_unknown(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "ERR %s UNKNOWN\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_err_already_finished(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "ERR %s ALREADY FINISHED\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_err_not_finished(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "ERR %s NOT FINISHED\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

/* Link 2: Server <-> Worker */

int proto_send_hello(int fd, int k) {
    if (k < 1) {
        return PROTO_ERR_INVALID;
    }
    char line[64];
    int n = snprintf(line, sizeof(line), "HELLO %d\n", k);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_parse_hello(const char *line, int *k_out) {
    if (!line || !k_out) {
        return PROTO_ERR_INVALID;
    }
    if (strncmp(line, "HELLO ", 6) != 0) {
        return PROTO_ERR_INVALID;
    }
    long k = 0;
    if (!parse_strict_long(line + 6, 1, INT_MAX, &k)) {
        return PROTO_ERR_INVALID;
    }
    *k_out = (int)k;
    return PROTO_OK;
}

int proto_send_worker_job(int fd, const char *id, int timeout, const char *cmd) {
    if (!proto_is_valid_id(id) || timeout < PROTO_MIN_TIMEOUT || !cmd) {
        return PROTO_ERR_INVALID;
    }
    size_t cmd_len = strlen(cmd);
    if (cmd_len == 0 || cmd_len > PROTO_MAX_CMD || strchr(cmd, '\n') != NULL) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "JOB %s %d %s\n", id, timeout, cmd);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_send_worker_cancel(int fd, const char *id) {
    if (!proto_is_valid_id(id)) {
        return PROTO_ERR_INVALID;
    }
    char line[PROTO_MAX_LINE];
    int n = snprintf(line, sizeof(line), "CANCEL %s\n", id);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        return PROTO_ERR_OVERFLOW;
    }
    return proto_write_all(fd, line, (size_t)n);
}

int proto_parse_worker_cmd(const char *line, proto_worker_cmd_t *out) {
    if (!line || !out) {
        return PROTO_ERR_INVALID;
    }
    memset(out, 0, sizeof(*out));

    if (strncmp(line, "JOB ", 4) == 0) {
        const char *p = line + 4;
        const char *sp = strchr(p, ' ');
        if (!sp || sp == p) {
            return PROTO_ERR_INVALID;
        }
        size_t id_len = (size_t)(sp - p);
        if (id_len >= PROTO_MAX_ID) {
            return PROTO_ERR_INVALID;
        }
        memcpy(out->id, p, id_len);
        out->id[id_len] = '\0';
        if (!proto_is_valid_id(out->id)) {
            return PROTO_ERR_INVALID;
        }

        p = sp + 1;
        long timeout = 0;
        if (!parse_uint_prefix(&p, PROTO_MIN_TIMEOUT, INT_MAX, &timeout)) {
            return PROTO_ERR_INVALID;
        }
        size_t cmd_len = strlen(p);
        if (cmd_len == 0 || cmd_len > PROTO_MAX_CMD) {
            return PROTO_ERR_INVALID;
        }
        out->type = PROTO_WCMD_JOB;
        out->timeout = (int)timeout;
        memcpy(out->cmd, p, cmd_len + 1);
        return PROTO_OK;
    }

    if (strncmp(line, "CANCEL ", 7) == 0) {
        if (!parse_single_id_arg(line + 7, out->id)) {
            return PROTO_ERR_INVALID;
        }
        out->type = PROTO_WCMD_CANCEL;
        return PROTO_OK;
    }

    return PROTO_ERR_INVALID;
}

int proto_send_report(int fd, const char *id, const char *status,
                      const void *output, size_t nbytes) {
    if (!proto_is_valid_id(id) || !proto_is_valid_terminal_status(status) ||
        nbytes > PROTO_MAX_OUTPUT) {
        return PROTO_ERR_INVALID;
    }
    if (nbytes > 0 && !output) {
        return PROTO_ERR_INVALID;
    }
    char hdr[PROTO_MAX_LINE];
    int n = snprintf(hdr, sizeof(hdr), "REPORT %s %zu %s\n", id, nbytes, status);
    if (n < 0 || (size_t)n >= sizeof(hdr)) {
        return PROTO_ERR_OVERFLOW;
    }
    int rc = proto_write_all(fd, hdr, (size_t)n);
    if (rc != PROTO_OK) {
        return rc;
    }
    if (nbytes > 0) {
        return proto_write_all(fd, output, nbytes);
    }
    return PROTO_OK;
}

int proto_send_goodbye(int fd) {
    return write_formatted_line(fd, "GOODBYE\n");
}

int proto_parse_worker_msg(const char *line, proto_worker_msg_t *out) {
    if (!line || !out) {
        return PROTO_ERR_INVALID;
    }
    memset(out, 0, sizeof(*out));

    if (strcmp(line, "GOODBYE") == 0) {
        out->type = PROTO_WMSG_GOODBYE;
        return PROTO_OK;
    }

    if (strncmp(line, "REPORT ", 7) == 0) {
        const char *p = line + 7;
        const char *sp = strchr(p, ' ');
        if (!sp || sp == p) {
            return PROTO_ERR_INVALID;
        }
        size_t id_len = (size_t)(sp - p);
        if (id_len >= PROTO_MAX_ID) {
            return PROTO_ERR_INVALID;
        }
        memcpy(out->id, p, id_len);
        out->id[id_len] = '\0';
        if (!proto_is_valid_id(out->id)) {
            return PROTO_ERR_INVALID;
        }

        p = sp + 1;
        long nbytes = 0;
        if (!parse_uint_prefix(&p, 0, PROTO_MAX_OUTPUT, &nbytes)) {
            return PROTO_ERR_INVALID;
        }

        size_t status_len = strlen(p);
        if (status_len == 0 || status_len >= PROTO_MAX_STATE ||
            !proto_is_valid_terminal_status(p)) {
            return PROTO_ERR_INVALID;
        }

        out->type = PROTO_WMSG_REPORT;
        out->nbytes = (size_t)nbytes;
        memcpy(out->status, p, status_len + 1);
        return PROTO_OK;
    }

    return PROTO_ERR_INVALID;
}

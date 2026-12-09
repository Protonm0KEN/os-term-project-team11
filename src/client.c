#define _POSIX_C_SOURCE 200809L
#define _POSIX_C_SOURCE 200809L
#include "proto.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

static int parse_int_arg(const char *s, long min_val, long max_val, int *out) {
    if (!s || !*s) {
        return 0;
    }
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
    *out = (int)val;
    return 1;
}

static int client_connect_or_fail(const char *host, const char *port_str) {
    struct addrinfo hints;
    struct addrinfo *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family   = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, port_str, &hints, &res) != 0 || res == NULL) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", host, port_str);
        exit(3);
    }

    int fd = -1;
    for (struct addrinfo *rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd == -1) {
            continue;
        }
        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);

    if (fd == -1) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", host, port_str);
        exit(3);
    }
    return fd;
}

/* Check for "ERR <id> UNKNOWN". If matched, print "<id> UNKNOWN\n" to stdout and return 1. */
static int handle_unknown_reply(const char *line) {
    if (strncmp(line, "ERR ", 4) != 0) {
        return 0;
    }
    const char *p = line + 4;
    const char *sp = strchr(p, ' ');
    if (!sp || sp == p) {
        return 0;
    }
    if (strcmp(sp + 1, "UNKNOWN") != 0) {
        return 0;
    }
    size_t id_len = (size_t)(sp - p);
    if (id_len >= PROTO_MAX_ID) {
        return 0;
    }
    char id[PROTO_MAX_ID];
    memcpy(id, p, id_len);
    id[id_len] = '\0';
    printf("%s UNKNOWN\n", id);
    return 1;
}

static int handle_submit(const char *host, const char *port_str, int argc, char **argv) {
    if (argc < 6 || argc > 7) {
        fprintf(stderr, "Usage: %s <host> <port> submit \"<command>\" <timeout> [priority]\n", argv[0]);
        return 1;
    }
    const char *cmd = argv[4];
    size_t cmd_len = strlen(cmd);
    if (cmd_len == 0 || cmd_len > PROTO_MAX_CMD || strchr(cmd, '\n') != NULL) {
        fprintf(stderr, "client: invalid command\n");
        return 1;
    }

    int timeout = 0;
    if (!parse_int_arg(argv[5], PROTO_MIN_TIMEOUT, INT_MAX, &timeout)) {
        fprintf(stderr, "client: invalid timeout '%s'\n", argv[5]);
        return 1;
    }

    int priority = 0;
    if (argc == 7 && !parse_int_arg(argv[6], PROTO_MIN_PRIORITY, PROTO_MAX_PRIORITY, &priority)) {
        fprintf(stderr, "client: invalid priority '%s'\n", argv[6]);
        return 1;
    }

    int fd = client_connect_or_fail(host, port_str);
    if (proto_send_submit(fd, timeout, priority, cmd) != PROTO_OK) {
        close(fd);
        fprintf(stderr, "client: failed to send submit\n");
        return 1;
    }

    char line[PROTO_MAX_LINE];
    ssize_t n = proto_read_line(fd, line, sizeof(line));
    close(fd);

    if (n <= 0) {
        fprintf(stderr, "client: invalid server reply\n");
        return 1;
    }
    if (strncmp(line, "OK ", 3) == 0 && proto_is_valid_id(line + 3)) {
        printf("%s\n", line + 3);
        return 0;
    }
    if (handle_unknown_reply(line)) {
        return 2;
    }
    fprintf(stderr, "client: %s\n", line);
    return 1;
}

static int handle_status(const char *host, const char *port_str, int argc, char **argv) {
    if (argc != 5) {
        fprintf(stderr, "Usage: %s <host> <port> status <id>\n", argv[0]);
        return 1;
    }
    const char *id = argv[4];
    if (!proto_is_valid_id(id)) {
        fprintf(stderr, "client: invalid job id '%s'\n", id);
        return 1;
    }

    int fd = client_connect_or_fail(host, port_str);
    if (proto_send_status(fd, id) != PROTO_OK) {
        close(fd);
        fprintf(stderr, "client: failed to send status\n");
        return 1;
    }

    char line[PROTO_MAX_LINE];
    ssize_t n = proto_read_line(fd, line, sizeof(line));
    close(fd);

    if (n <= 0) {
        fprintf(stderr, "client: invalid server reply\n");
        return 1;
    }
    if (strncmp(line, "OK ", 3) == 0 && line[3] != '\0') {
        printf("%s\n", line + 3);
        return 0;
    }
    if (handle_unknown_reply(line)) {
        return 2;
    }
    fprintf(stderr, "client: %s\n", line);
    return 1;
}

static int handle_cancel(const char *host, const char *port_str, int argc, char **argv) {
    if (argc != 5) {
        fprintf(stderr, "Usage: %s <host> <port> cancel <id>\n", argv[0]);
        return 1;
    }
    const char *id = argv[4];
    if (!proto_is_valid_id(id)) {
        fprintf(stderr, "client: invalid job id '%s'\n", id);
        return 1;
    }

    int fd = client_connect_or_fail(host, port_str);
    if (proto_send_cancel(fd, id) != PROTO_OK) {
        close(fd);
        fprintf(stderr, "client: failed to send cancel\n");
        return 1;
    }

    char line[PROTO_MAX_LINE];
    ssize_t n = proto_read_line(fd, line, sizeof(line));
    close(fd);

    if (n <= 0) {
        fprintf(stderr, "client: invalid server reply\n");
        return 1;
    }
    if (strncmp(line, "OK ", 3) == 0 && line[3] != '\0') {
        printf("%s\n", line + 3);
        return 0;
    }
    if (handle_unknown_reply(line)) {
        return 2;
    }

    size_t id_len = strlen(id);
    if (strncmp(line, "ERR ", 4) == 0 &&
        strncmp(line + 4, id, id_len) == 0 &&
        strcmp(line + 4 + id_len, " ALREADY FINISHED") == 0) {
        printf("%s ALREADY FINISHED\n", id);
        return 1;
    }

    fprintf(stderr, "client: %s\n", line);
    return 1;
}

static int handle_fetch(const char *host, const char *port_str, int argc, char **argv) {
    if (argc != 5) {
        fprintf(stderr, "Usage: %s <host> <port> fetch <id>\n", argv[0]);
        return 1;
    }
    const char *id = argv[4];
    if (!proto_is_valid_id(id)) {
        fprintf(stderr, "client: invalid job id '%s'\n", id);
        return 1;
    }

    int fd = client_connect_or_fail(host, port_str);
    if (proto_send_fetch(fd, id) != PROTO_OK) {
        close(fd);
        fprintf(stderr, "client: failed to send fetch\n");
        return 1;
    }

    char line[PROTO_MAX_LINE];
    ssize_t n = proto_read_line(fd, line, sizeof(line));
    if (n <= 0) {
        close(fd);
        fprintf(stderr, "client: invalid server reply\n");
        return 1;
    }

    if (strncmp(line, "OK ", 3) == 0) {
        int nbytes = 0;
        if (!parse_int_arg(line + 3, 0, PROTO_MAX_OUTPUT, &nbytes)) {
            close(fd);
            fprintf(stderr, "client: invalid payload length\n");
            return 1;
        }
        if (nbytes == 0) {
            close(fd);
            return 0;
        }
        unsigned char *buf = malloc((size_t)nbytes);
        if (!buf) {
            close(fd);
            fprintf(stderr, "client: out of memory\n");
            return 1;
        }
        if (proto_read_exact(fd, buf, (size_t)nbytes) != PROTO_OK) {
            free(buf);
            close(fd);
            fprintf(stderr, "client: truncated fetch payload\n");
            return 1;
        }
        close(fd);
        if (proto_write_all(STDOUT_FILENO, buf, (size_t)nbytes) != PROTO_OK) {
            free(buf);
            fprintf(stderr, "client: failed writing output\n");
            return 1;
        }
        free(buf);
        return 0;
    }

    close(fd);
    if (handle_unknown_reply(line)) {
        return 2;
    }

    size_t id_len = strlen(id);
    if (strncmp(line, "ERR ", 4) == 0 &&
        strncmp(line + 4, id, id_len) == 0 &&
        strcmp(line + 4 + id_len, " NOT FINISHED") == 0) {
        fprintf(stderr, "%s NOT FINISHED\n", id);
        return 1;
    }

    fprintf(stderr, "client: %s\n", line);
    return 1;
}

int main(int argc, char **argv) {
    proto_ignore_sigpipe();

    if (argc < 4) {
        fprintf(stderr, "Usage: %s <host> <port> <submit|status|cancel|fetch> ...\n",
                argc > 0 ? argv[0] : "client");
        return 1;
    }

    const char *host = argv[1];
    const char *port_str = argv[2];
    const char *verb = argv[3];

    int port = 0;
    if (!parse_int_arg(port_str, 1, 65535, &port)) {
        fprintf(stderr, "client: invalid port '%s'\n", port_str);
        return 1;
    }

    if (strcmp(verb, "submit") == 0) {
        return handle_submit(host, port_str, argc, argv);
    }
    if (strcmp(verb, "status") == 0) {
        return handle_status(host, port_str, argc, argv);
    }
    if (strcmp(verb, "cancel") == 0) {
        return handle_cancel(host, port_str, argc, argv);
    }
    if (strcmp(verb, "fetch") == 0) {
        return handle_fetch(host, port_str, argc, argv);
    }

    fprintf(stderr, "client: unknown verb '%s'\n", verb);
    return 1;
}

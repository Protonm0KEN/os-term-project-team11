#include "../src/proto.h"

#include <arpa/inet.h>
#include <assert.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

static void test_proto_read_line(void) {
    int fds[2];
    char buf[PROTO_MAX_LINE];

    /* Normal line */
    assert(pipe(fds) == 0);
    assert(proto_write_all(fds[1], "HELLO 4\n", 8) == PROTO_OK);
    close(fds[1]);
    assert(proto_read_line(fds[0], buf, sizeof(buf)) == 7);
    assert(strcmp(buf, "HELLO 4") == 0);
    assert(proto_read_line(fds[0], buf, sizeof(buf)) == PROTO_ERR_EOF);
    close(fds[0]);

    /* Empty line */
    assert(pipe(fds) == 0);
    assert(proto_write_all(fds[1], "\n", 1) == PROTO_OK);
    close(fds[1]);
    assert(proto_read_line(fds[0], buf, sizeof(buf)) == 0);
    assert(buf[0] == '\0');
    close(fds[0]);

    /* Premature EOF mid-submit (dying client) */
    assert(pipe(fds) == 0);
    assert(proto_write_all(fds[1], "SUBMIT 10 0 echo hi", 19) == PROTO_OK);
    close(fds[1]);
    assert(proto_read_line(fds[0], buf, sizeof(buf)) == PROTO_ERR_PARTIAL);
    assert(buf[0] == '\0');
    close(fds[0]);

    /* Embedded NUL */
    assert(pipe(fds) == 0);
    assert(proto_write_all(fds[1], "ABC\0DEF\n", 8) == PROTO_OK);
    close(fds[1]);
    assert(proto_read_line(fds[0], buf, sizeof(buf)) == PROTO_ERR_INVALID);
    assert(buf[0] == '\0');
    close(fds[0]);

    /* Overflow (>= size without '\n') */
    assert(pipe(fds) == 0);
    char small[8];
    assert(proto_write_all(fds[1], "12345678\n", 9) == PROTO_OK);
    close(fds[1]);
    assert(proto_read_line(fds[0], small, sizeof(small)) == PROTO_ERR_OVERFLOW);
    assert(small[0] == '\0');
    close(fds[0]);
}

static void test_proto_binary_io(void) {
    int fds[2];
    assert(pipe(fds) == 0);
    const unsigned char payload[] = { 'a', '\0', 'b', '\n', 'c' };
    assert(proto_write_all(fds[1], payload, sizeof(payload)) == PROTO_OK);
    close(fds[1]);

    unsigned char out[sizeof(payload)];
    assert(proto_read_exact(fds[0], out, sizeof(out)) == PROTO_OK);
    assert(memcmp(out, payload, sizeof(payload)) == 0);
    assert(proto_read_exact(fds[0], out, 1) == PROTO_ERR_PARTIAL);
    close(fds[0]);

    /* 0-byte exact read/write */
    assert(proto_read_exact(-1, NULL, 0) == PROTO_OK);
    assert(proto_write_all(-1, NULL, 0) == PROTO_OK);
}

static void test_link1_parse_format(void) {
    int fds[2];
    char line[PROTO_MAX_LINE];
    proto_client_req_t req;

    /* SUBMIT round-trip with spaces, quotes, pipes */
    const char *complex_cmd = "echo \"hello world\" | grep 'hello' && exit 0";
    assert(pipe(fds) == 0);
    assert(proto_send_submit(fds[1], 15, 7, complex_cmd) == PROTO_OK);
    close(fds[1]);
    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    close(fds[0]);
    assert(proto_parse_client_req(line, &req) == PROTO_OK);
    assert(req.type == PROTO_REQ_SUBMIT);
    assert(req.timeout == 15);
    assert(req.priority == 7);
    assert(strcmp(req.cmd, complex_cmd) == 0);

    /* STATUS / CANCEL / FETCH round-trips */
    assert(pipe(fds) == 0);
    assert(proto_send_status(fds[1], "T11-42") == PROTO_OK);
    assert(proto_send_cancel(fds[1], "T11-42") == PROTO_OK);
    assert(proto_send_fetch(fds[1], "T11-42") == PROTO_OK);
    close(fds[1]);

    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    assert(proto_parse_client_req(line, &req) == PROTO_OK);
    assert(req.type == PROTO_REQ_STATUS && strcmp(req.id, "T11-42") == 0);

    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    assert(proto_parse_client_req(line, &req) == PROTO_OK);
    assert(req.type == PROTO_REQ_CANCEL && strcmp(req.id, "T11-42") == 0);

    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    assert(proto_parse_client_req(line, &req) == PROTO_OK);
    assert(req.type == PROTO_REQ_FETCH && strcmp(req.id, "T11-42") == 0);
    close(fds[0]);

    /* Malformed requests */
    assert(proto_parse_client_req("SUBMIT 0 0 echo hi", &req) == PROTO_ERR_INVALID);
    assert(proto_parse_client_req("SUBMIT -1 0 echo hi", &req) == PROTO_ERR_INVALID);
    assert(proto_parse_client_req("SUBMIT 10 10 echo hi", &req) == PROTO_ERR_INVALID);
    assert(proto_parse_client_req("SUBMIT 10 -1 echo hi", &req) == PROTO_ERR_INVALID);
    assert(proto_parse_client_req("SUBMIT 10 0 ", &req) == PROTO_ERR_INVALID);
    assert(proto_parse_client_req("STATUS T11-1 extra", &req) == PROTO_ERR_INVALID);
    assert(proto_parse_client_req("FETCH bad id", &req) == PROTO_ERR_INVALID);
    assert(proto_parse_client_req("UNKNOWNCMD T11-1", &req) == PROTO_ERR_INVALID);
}

static void test_link2_parse_format(void) {
    int fds[2];
    char line[PROTO_MAX_LINE];

    /* HELLO */
    assert(pipe(fds) == 0);
    assert(proto_send_hello(fds[1], 4) == PROTO_OK);
    close(fds[1]);
    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    close(fds[0]);
    int k = 0;
    assert(proto_parse_hello(line, &k) == PROTO_OK && k == 4);
    assert(proto_parse_hello("HELLO 0", &k) == PROTO_ERR_INVALID);
    assert(proto_parse_hello("HELLO 4 extra", &k) == PROTO_ERR_INVALID);

    /* JOB & CANCEL */
    proto_worker_cmd_t wcmd;
    assert(pipe(fds) == 0);
    assert(proto_send_worker_job(fds[1], "T11-5", 30, "ls -la | wc -l") == PROTO_OK);
    assert(proto_send_worker_cancel(fds[1], "T11-5") == PROTO_OK);
    close(fds[1]);

    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    assert(proto_parse_worker_cmd(line, &wcmd) == PROTO_OK);
    assert(wcmd.type == PROTO_WCMD_JOB);
    assert(strcmp(wcmd.id, "T11-5") == 0 && wcmd.timeout == 30);
    assert(strcmp(wcmd.cmd, "ls -la | wc -l") == 0);

    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    assert(proto_parse_worker_cmd(line, &wcmd) == PROTO_OK);
    assert(wcmd.type == PROTO_WCMD_CANCEL && strcmp(wcmd.id, "T11-5") == 0);
    close(fds[0]);

    /* REPORT & GOODBYE */
    const char *out_data = "line1\nline2_no_nl";
    size_t out_len = strlen(out_data);
    assert(pipe(fds) == 0);
    assert(proto_send_report(fds[1], "T11-5", "DONE 0", out_data, out_len) == PROTO_OK);
    assert(proto_send_goodbye(fds[1]) == PROTO_OK);
    close(fds[1]);

    proto_worker_msg_t wmsg;
    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    assert(proto_parse_worker_msg(line, &wmsg) == PROTO_OK);
    assert(wmsg.type == PROTO_WMSG_REPORT);
    assert(strcmp(wmsg.id, "T11-5") == 0);
    assert(wmsg.nbytes == out_len);
    assert(strcmp(wmsg.status, "DONE 0") == 0);

    char recv_out[64];
    assert(proto_read_exact(fds[0], recv_out, wmsg.nbytes) == PROTO_OK);
    assert(memcmp(recv_out, out_data, out_len) == 0);

    assert(proto_read_line(fds[0], line, sizeof(line)) > 0);
    assert(proto_parse_worker_msg(line, &wmsg) == PROTO_OK);
    assert(wmsg.type == PROTO_WMSG_GOODBYE);
    close(fds[0]);
}

/* Mock TCP server for ./client tests */

typedef struct {
    int listen_fd;
    int port;
    volatile int stop;
} mock_server_t;

static void *mock_server_thread(void *arg) {
    mock_server_t *srv = (mock_server_t *)arg;
    while (!srv->stop) {
        int cfd = accept(srv->listen_fd, NULL, NULL);
        if (cfd < 0) {
            break;
        }
        char line[PROTO_MAX_LINE];
        ssize_t n = proto_read_line(cfd, line, sizeof(line));
        if (n > 0) {
            proto_client_req_t req;
            if (proto_parse_client_req(line, &req) != PROTO_OK) {
                proto_send_err_bad_request(cfd);
            } else if (req.type == PROTO_REQ_SUBMIT) {
                if (strcmp(req.cmd, "bad_server") == 0) {
                    proto_send_err_bad_request(cfd);
                } else {
                    proto_send_ok_id(cfd, "T11-1");
                }
            } else if (req.type == PROTO_REQ_STATUS) {
                if (strcmp(req.id, "T11-1") == 0) {
                    proto_send_ok_status(cfd, "T11-1", "DONE 0");
                } else {
                    proto_send_err_unknown(cfd, req.id);
                }
            } else if (req.type == PROTO_REQ_CANCEL) {
                if (strcmp(req.id, "T11-1") == 0) {
                    proto_send_ok_cancelled(cfd, "T11-1");
                } else if (strcmp(req.id, "T11-2") == 0) {
                    proto_send_err_already_finished(cfd, "T11-2");
                } else {
                    proto_send_err_unknown(cfd, req.id);
                }
            } else if (req.type == PROTO_REQ_FETCH) {
                if (strcmp(req.id, "T11-1") == 0) {
                    const char *raw = "hello\nno_trailing_nl";
                    proto_send_ok_fetch(cfd, raw, strlen(raw));
                } else if (strcmp(req.id, "T11-3") == 0) {
                    proto_send_ok_fetch(cfd, "", 0);
                } else if (strcmp(req.id, "T11-4") == 0) {
                    proto_send_err_not_finished(cfd, "T11-4");
                } else {
                    proto_send_err_unknown(cfd, req.id);
                }
            }
        }
        close(cfd);
    }
    return NULL;
}

static int run_client(char *const argv[], char *out_buf, size_t out_cap,
                      char *err_buf, size_t err_cap) {
    int out_pipe[2], err_pipe[2];
    assert(pipe(out_pipe) == 0);
    assert(pipe(err_pipe) == 0);

    pid_t pid = fork();
    assert(pid >= 0);
    if (pid == 0) {
        dup2(out_pipe[1], STDOUT_FILENO);
        dup2(err_pipe[1], STDERR_FILENO);
        close(out_pipe[0]);
        close(out_pipe[1]);
        close(err_pipe[0]);
        close(err_pipe[1]);
        execv(argv[0], argv);
        _exit(127);
    }

    close(out_pipe[1]);
    close(err_pipe[1]);

    size_t out_len = 0;
    while (out_len + 1 < out_cap) {
        ssize_t r = read(out_pipe[0], out_buf + out_len, out_cap - 1 - out_len);
        if (r <= 0) break;
        out_len += (size_t)r;
    }
    out_buf[out_len] = '\0';
    close(out_pipe[0]);

    size_t err_len = 0;
    while (err_len + 1 < err_cap) {
        ssize_t r = read(err_pipe[0], err_buf + err_len, err_cap - 1 - err_len);
        if (r <= 0) break;
        err_len += (size_t)r;
    }
    err_buf[err_len] = '\0';
    close(err_pipe[0]);

    int status = 0;
    assert(waitpid(pid, &status, 0) == pid);
    assert(WIFEXITED(status));
    return WEXITSTATUS(status);
}

static void test_client_e2e(void) {
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    assert(lfd >= 0);
    int yes = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    assert(bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
    assert(listen(lfd, 16) == 0);

    socklen_t alen = sizeof(addr);
    assert(getsockname(lfd, (struct sockaddr *)&addr, &alen) == 0);
    int port = ntohs(addr.sin_port);

    mock_server_t srv = { .listen_fd = lfd, .port = port, .stop = 0 };
    pthread_t th;
    assert(pthread_create(&th, NULL, mock_server_thread, &srv) == 0);

    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", port);

    char out[4096], err[4096];
    int rc;

    /* submit without priority */
    char *a1[] = { "./client", "127.0.0.1", port_str, "submit", "echo hello", "10", NULL };
    rc = run_client(a1, out, sizeof(out), err, sizeof(err));
    assert(rc == 0 && strcmp(out, "T11-1\n") == 0 && err[0] == '\0');

    /* submit with priority */
    char *a2[] = { "./client", "127.0.0.1", port_str, "submit", "echo hi | cat", "5", "9", NULL };
    rc = run_client(a2, out, sizeof(out), err, sizeof(err));
    assert(rc == 0 && strcmp(out, "T11-1\n") == 0);

    /* status known & unknown */
    char *a3[] = { "./client", "127.0.0.1", port_str, "status", "T11-1", NULL };
    rc = run_client(a3, out, sizeof(out), err, sizeof(err));
    assert(rc == 0 && strcmp(out, "T11-1 DONE 0\n") == 0);

    char *a4[] = { "./client", "127.0.0.1", port_str, "status", "T12-99999", NULL };
    rc = run_client(a4, out, sizeof(out), err, sizeof(err));
    assert(rc == 2 && strcmp(out, "T12-99999 UNKNOWN\n") == 0);

    /* cancel: CANCELLED (0), ALREADY FINISHED (1), UNKNOWN (2) */
    char *a5[] = { "./client", "127.0.0.1", port_str, "cancel", "T11-1", NULL };
    rc = run_client(a5, out, sizeof(out), err, sizeof(err));
    assert(rc == 0 && strcmp(out, "T11-1 CANCELLED\n") == 0);

    char *a6[] = { "./client", "127.0.0.1", port_str, "cancel", "T11-2", NULL };
    rc = run_client(a6, out, sizeof(out), err, sizeof(err));
    assert(rc == 1 && strcmp(out, "T11-2 ALREADY FINISHED\n") == 0);

    char *a7[] = { "./client", "127.0.0.1", port_str, "cancel", "T12-99999", NULL };
    rc = run_client(a7, out, sizeof(out), err, sizeof(err));
    assert(rc == 2 && strcmp(out, "T12-99999 UNKNOWN\n") == 0);

    /* fetch: raw bytes without trailing \n (0), 0 bytes (0), NOT FINISHED (1), UNKNOWN (2) */
    char *a8[] = { "./client", "127.0.0.1", port_str, "fetch", "T11-1", NULL };
    rc = run_client(a8, out, sizeof(out), err, sizeof(err));
    assert(rc == 0 && strcmp(out, "hello\nno_trailing_nl") == 0 && err[0] == '\0');

    char *a9[] = { "./client", "127.0.0.1", port_str, "fetch", "T11-3", NULL };
    rc = run_client(a9, out, sizeof(out), err, sizeof(err));
    assert(rc == 0 && out[0] == '\0' && err[0] == '\0');

    char *a10[] = { "./client", "127.0.0.1", port_str, "fetch", "T11-4", NULL };
    rc = run_client(a10, out, sizeof(out), err, sizeof(err));
    assert(rc == 1 && out[0] == '\0' && strcmp(err, "T11-4 NOT FINISHED\n") == 0);

    char *a11[] = { "./client", "127.0.0.1", port_str, "fetch", "T12-99999", NULL };
    rc = run_client(a11, out, sizeof(out), err, sizeof(err));
    assert(rc == 2 && strcmp(out, "T12-99999 UNKNOWN\n") == 0);

    /* Stop mock server, then test unreachable port (exit 3) */
    srv.stop = 1;
    shutdown(lfd, SHUT_RDWR);
    close(lfd);
    pthread_join(th, NULL);

    char expected_err[128];
    snprintf(expected_err, sizeof(expected_err),
             "client: cannot connect to 127.0.0.1:%s\n", port_str);
    char *a12[] = { "./client", "127.0.0.1", port_str, "status", "T11-1", NULL };
    rc = run_client(a12, out, sizeof(out), err, sizeof(err));
    assert(rc == 3 && out[0] == '\0' && strcmp(err, expected_err) == 0);
}

int main(void) {
    proto_ignore_sigpipe();
    test_proto_read_line();
    test_proto_binary_io();
    test_link1_parse_format();
    test_link2_parse_format();
    test_client_e2e();
    printf("All proto and client tests passed!\n");
    return 0;
}

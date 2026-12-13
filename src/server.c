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
    if (listen_fd >= 0) { close(listen_fd); listen_fd = -1; }
    close_all_connections();
    queue_destroy(&job_queue);
    for (int i = 0; i < MAX_WORKERS; ++i)
        pthread_mutex_destroy(&workers[i].send_mutex);
    return 0;
}

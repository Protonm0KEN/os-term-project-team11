
#ifndef THREAD_POOL_H
#define THREAD_POOL_H

#include <pthread.h>

#define THREAD_POOL_MAX_THREADS 16
#define THREAD_POOL_QUEUE_SIZE 64

struct ThreadPool {
    pthread_t threads[THREAD_POOL_MAX_THREADS];

    int sockets[THREAD_POOL_QUEUE_SIZE];

    int thread_count;
    int head;
    int tail;
    int count;
    int stopping;
    int initialized;

    pthread_mutex_t mutex;
    pthread_cond_t not_empty;

    void (*handler)(int client_socket);
};

int thread_pool_init(
    struct ThreadPool *pool,
    int thread_count,
    void (*handler)(int client_socket)
);

int thread_pool_add(struct ThreadPool *pool, int client_socket);

void thread_pool_destroy(struct ThreadPool *pool);

#endif

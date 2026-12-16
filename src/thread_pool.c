
#include <stdlib.h>
#include <unistd.h>
#include "thread_pool.h"

static void *thread_worker(void *arg)
{
    struct ThreadPool *pool = arg;

    while (1) {

        if (pthread_mutex_lock(&pool->mutex) != 0)
            return NULL;

        while (pool->count == 0 && !pool->stopping) {
            pthread_cond_wait(&pool->not_empty, &pool->mutex);
        }

        if (pool->count == 0 && pool->stopping) {
            pthread_mutex_unlock(&pool->mutex);
            return NULL;
        }

        int client_socket = pool->sockets[pool->head];

        pool->head = (pool->head + 1) % THREAD_POOL_QUEUE_SIZE;
        pool->count--;

        pthread_mutex_unlock(&pool->mutex);

        pool->handler(client_socket);

        close(client_socket);
    }
}

int thread_pool_init(
    struct ThreadPool *pool,
    int thread_count,
    void (*handler)(int client_socket)
)
{
    if (pool == NULL || handler == NULL)
        return -1;

    if (thread_count < 1 || thread_count > THREAD_POOL_MAX_THREADS)
        return -1;

    pool->thread_count = 0;
    pool->head = 0;
    pool->tail = 0;
    pool->count = 0;
    pool->stopping = 0;
    pool->initialized = 0;
    pool->handler = handler;

    if (pthread_mutex_init(&pool->mutex, NULL) != 0)
        return -1;

    if (pthread_cond_init(&pool->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&pool->mutex);
        return -1;
    }

    int i;

    for (i = 0; i < thread_count; i++) {

        if (pthread_create(
                &pool->threads[i],
                NULL,
                thread_worker,
                pool
            ) != 0) {
            break;
        }

        pool->thread_count++;
    }

    if (pool->thread_count != thread_count) {

        pthread_mutex_lock(&pool->mutex);

        pool->stopping = 1;

        pthread_cond_broadcast(&pool->not_empty);

        pthread_mutex_unlock(&pool->mutex);

        for (int j = 0; j < pool->thread_count; j++)
            pthread_join(pool->threads[j], NULL);

        pthread_cond_destroy(&pool->not_empty);
        pthread_mutex_destroy(&pool->mutex);

        return -1;
    }

    pool->initialized = 1;

    return 0;
}

int thread_pool_add(struct ThreadPool *pool, int client_socket)
{
    if (pool == NULL || !pool->initialized || client_socket < 0)
        return -1;

    if (pthread_mutex_lock(&pool->mutex) != 0)
        return -1;

    if (pool->stopping || pool->count == THREAD_POOL_QUEUE_SIZE) {
        pthread_mutex_unlock(&pool->mutex);
        return -1;
    }

    pool->sockets[pool->tail] = client_socket;

    pool->tail = (pool->tail + 1) % THREAD_POOL_QUEUE_SIZE;

    pool->count++;

    pthread_cond_signal(&pool->not_empty);

    pthread_mutex_unlock(&pool->mutex);

    return 0;
}

void thread_pool_destroy(struct ThreadPool *pool)
{
    if (pool == NULL || !pool->initialized)
        return;

    pthread_mutex_lock(&pool->mutex);

    pool->stopping = 1;

    pthread_cond_broadcast(&pool->not_empty);

    pthread_mutex_unlock(&pool->mutex);

    for (int i = 0; i < pool->thread_count; i++) {
        pthread_join(pool->threads[i], NULL);
    }

    pthread_cond_destroy(&pool->not_empty);

    pthread_mutex_destroy(&pool->mutex);

    pool->initialized = 0;
}

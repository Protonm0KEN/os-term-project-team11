
#ifndef SCHED_H
#define SCHED_H

#include <pthread.h>


struct QueueNode {
    void *data;
    struct QueueNode *next;
};


struct JobQueue {
    struct QueueNode *head;
    struct QueueNode *tail;
    int size;
    pthread_mutex_t mutex;
};


int queue_init(struct JobQueue *queue);

int queue_enqueue(struct JobQueue *queue, void *data);

void *queue_dequeue(struct JobQueue *queue);

int queue_is_empty(struct JobQueue *queue);

int queue_size(struct JobQueue *queue);

void queue_destroy(struct JobQueue *queue);

#endif

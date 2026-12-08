
#ifndef SCHED_H
#define SCHED_H

#include <pthread.h>

#define POLICY_FIFO 0
#define POLICY_PRIORITY_AGING 1


struct QueueNode {
    void *data;
    int priority;
    time_t queued_at;
    struct QueueNode *next;
};


struct JobQueue {
    struct QueueNode *head;
    struct QueueNode *tail;
    int size;
    pthread_mutex_t mutex;
};

int queue_enqueue_priority(struct JobQueue *queue, void *data, int priority);

int queue_init(struct JobQueue *queue);

int queue_enqueue(struct JobQueue *queue, void *data);

void *queue_dequeue(struct JobQueue *queue);

int queue_is_empty(struct JobQueue *queue);

int queue_size(struct JobQueue *queue);

void queue_destroy(struct JobQueue *queue);

void *policy_next(struct JobQueue *queue, int policy, int aging_interval);

#endif

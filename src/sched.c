
#include <stdlib.h>
#include <time.h>
#include "sched.h"

int queue_init(struct JobQueue *queue)
{
    if (queue == NULL)
        return -1;

    queue->head = NULL;
    queue->tail = NULL;
    queue->size = 0;

    if (pthread_mutex_init(&queue->mutex, NULL) != 0)
        return -1;

    return 0;
}

int queue_enqueue(struct JobQueue *queue, job_t *data)
{
    if (data == NULL)
        return -1;

    return queue_enqueue_priority(queue, data, data->priority);
}

int queue_enqueue_priority(struct JobQueue *queue, job_t *data, int priority)
{
    if (queue == NULL || data == NULL)
        return -1;

    if (priority < 0 || priority > 9)
        return -1;

    time_t now = time(NULL);

    if (now == (time_t)-1)
        return -1;

    struct QueueNode *new_node = malloc(sizeof(struct QueueNode));

    if (new_node == NULL)
        return -1;

    new_node->data = data;
    new_node->priority = priority;
    new_node->queued_at = now;
    new_node->next = NULL;

    if (pthread_mutex_lock(&queue->mutex) != 0) {
        free(new_node);
        return -1;
    }

    if (queue->tail == NULL) {
        queue->head = new_node;
        queue->tail = new_node;
    }
    else {
        queue->tail->next = new_node;
        queue->tail = new_node;
    }

    queue->size++;

    pthread_mutex_unlock(&queue->mutex);

    return 0;
}

job_t *policy_next(struct JobQueue *queue, int policy, int aging_interval)
{
    if (queue == NULL)
        return NULL;

    if (policy != POLICY_FIFO &&
        policy != POLICY_PRIORITY_AGING)
        return NULL;

    if (policy == POLICY_PRIORITY_AGING && aging_interval <= 0)
        return NULL;

    if (pthread_mutex_lock(&queue->mutex) != 0)
        return NULL;

    if (queue->head == NULL) {
        pthread_mutex_unlock(&queue->mutex);
        return NULL;
    }

    struct QueueNode *selected = queue->head;
    struct QueueNode *selected_previous = NULL;

    if (policy == POLICY_PRIORITY_AGING) {

        time_t now = time(NULL);

        if (now == (time_t)-1) {
            pthread_mutex_unlock(&queue->mutex);
            return NULL;
        }

        int waited = (int)difftime(now, selected->queued_at);

        if (waited < 0)
            waited = 0;

        int selected_priority =
            selected->priority + waited / aging_interval;

        if (selected_priority > 9)
            selected_priority = 9;

        struct QueueNode *current = queue->head->next;
        struct QueueNode *previous = queue->head;

        while (current != NULL) {

            waited = (int)difftime(now, current->queued_at);

            if (waited < 0)
                waited = 0;

            int current_priority =
                current->priority + waited / aging_interval;

            if (current_priority > 9)
                current_priority = 9;

            if (current_priority > selected_priority) {
                selected = current;
                selected_previous = previous;
                selected_priority = current_priority;
            }

            previous = current;
            current = current->next;
        }
    }

    if (selected_previous == NULL)
        queue->head = selected->next;
    else
        selected_previous->next = selected->next;

    if (queue->tail == selected)
        queue->tail = selected_previous;

    queue->size--;

    if (queue->head == NULL)
        queue->tail = NULL;

    job_t *data = selected->data;

    pthread_mutex_unlock(&queue->mutex);

    free(selected);

    return data;
}

job_t *queue_dequeue(struct JobQueue *queue)
{
    return policy_next(queue, POLICY_FIFO, 1);
}

int queue_is_empty(struct JobQueue *queue)
{
    if (queue == NULL)
        return -1;

    if (pthread_mutex_lock(&queue->mutex) != 0)
        return -1;

    int result = (queue->size == 0);

    pthread_mutex_unlock(&queue->mutex);

    return result;
}

int queue_size(struct JobQueue *queue)
{
    if (queue == NULL)
        return -1;

    if (pthread_mutex_lock(&queue->mutex) != 0)
        return -1;

    int result = queue->size;

    pthread_mutex_unlock(&queue->mutex);

    return result;
}

void queue_destroy(struct JobQueue *queue)
{
    if (queue == NULL)
        return;

    if (pthread_mutex_lock(&queue->mutex) != 0)
        return;

    struct QueueNode *current = queue->head;

    while (current != NULL) {
        struct QueueNode *temp = current;
        current = current->next;
        free(temp);
    }

    queue->head = NULL;
    queue->tail = NULL;
    queue->size = 0;

    pthread_mutex_unlock(&queue->mutex);

    pthread_mutex_destroy(&queue->mutex);
}

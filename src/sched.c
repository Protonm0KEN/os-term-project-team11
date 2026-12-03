
#include <stdlib.h>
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


int queue_enqueue(struct JobQueue *queue, void *data)
{
    if (queue == NULL || data == NULL)
        return -1;

    struct QueueNode *new_node = malloc(sizeof(struct QueueNode));

    if (new_node == NULL)
        return -1;

    new_node->data = data;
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


void *queue_dequeue(struct JobQueue *queue)
{
    if (queue == NULL)
        return NULL;

    if (pthread_mutex_lock(&queue->mutex) != 0)
        return NULL;

    if (queue->head == NULL) {
        pthread_mutex_unlock(&queue->mutex);
        return NULL;
    }

    struct QueueNode *temp = queue->head;
    void *data = temp->data;

    queue->head = queue->head->next;

    if (queue->head == NULL)
        queue->tail = NULL;

    queue->size--;

    pthread_mutex_unlock(&queue->mutex);

    free(temp);

    return data;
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

    pthread_mutex_lock(&queue->mutex);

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

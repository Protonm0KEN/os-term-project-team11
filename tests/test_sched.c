
#include <stdio.h>
#include <time.h>
#include "../src/sched.h"

int main(void)
{
    struct JobQueue queue;

    job_t job1 = {0};
    job_t job2 = {0};
    job_t job3 = {0};

    job1.priority = 2;
    job2.priority = 9;
    job3.priority = 5;

    if (queue_init(&queue) != 0) {
        printf("Queue initialization failed\n");
        return 1;
    }

    printf("\nTEST 1: FIFO\n");

    queue_enqueue_priority(&queue, &job1, 2);
    queue_enqueue_priority(&queue, &job2, 9);
    queue_enqueue_priority(&queue, &job3, 5);

    if (queue_dequeue(&queue) == &job1 &&
        queue_dequeue(&queue) == &job2 &&
        queue_dequeue(&queue) == &job3) {
        printf("PASS: FIFO order is correct\n");
    }
    else {
        printf("FAIL: FIFO order is incorrect\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("\nTEST 2: Priority\n");

    queue_enqueue_priority(&queue, &job1, 2);
    queue_enqueue_priority(&queue, &job2, 8);
    queue_enqueue_priority(&queue, &job3, 5);

    if (policy_next(&queue, POLICY_PRIORITY_AGING, 3600) == &job2 &&
        policy_next(&queue, POLICY_PRIORITY_AGING, 3600) == &job3 &&
        policy_next(&queue, POLICY_PRIORITY_AGING, 3600) == &job1) {
        printf("PASS: Highest priority is selected first\n");
    }
    else {
        printf("FAIL: Priority scheduling is incorrect\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("\nTEST 3: Equal Priority\n");

    queue_enqueue_priority(&queue, &job1, 6);
    queue_enqueue_priority(&queue, &job2, 6);

    if (policy_next(&queue, POLICY_PRIORITY_AGING, 3600) == &job1 &&
        policy_next(&queue, POLICY_PRIORITY_AGING, 3600) == &job2) {
        printf("PASS: Equal priorities preserve FIFO order\n");
    }
    else {
        printf("FAIL: Equal priority order is incorrect\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("\nTEST 4: Aging\n");

    queue_enqueue_priority(&queue, &job1, 2);
    queue_enqueue_priority(&queue, &job2, 5);

    queue.head->queued_at = time(NULL) - 20;

    if (policy_next(&queue, POLICY_PRIORITY_AGING, 5) == &job1 &&
        policy_next(&queue, POLICY_PRIORITY_AGING, 5) == &job2) {
        printf("PASS: Aging increases waiting job priority\n");
    }
    else {
        printf("FAIL: Aging is incorrect\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("\nTEST 5: Empty Queue\n");

    if (queue_is_empty(&queue) == 1 &&
        policy_next(&queue, POLICY_FIFO, 5) == NULL) {
        printf("PASS: Empty queue returns NULL\n");
    }
    else {
        printf("FAIL: Empty queue test failed\n");
        queue_destroy(&queue);
        return 1;
    }

    queue_destroy(&queue);

    printf("\nAll scheduler tests passed!\n");

    return 0;
}

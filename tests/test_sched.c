
#include <stdio.h>
#include <time.h>
#include "../src/sched.h"

int main(void)
{
    struct JobQueue queue;

    int job1 = 1;
    int job2 = 2;
    int job3 = 3;


    if (queue_init(&queue) != 0) {
        printf("Queue initialization failed\n");
        return 1;
    }


    printf("\nTEST 1: FIFO\n");

    queue_enqueue_priority(&queue, &job1, 2);
    queue_enqueue_priority(&queue, &job2, 9);
    queue_enqueue_priority(&queue, &job3, 5);

    if (policy_next(&queue, POLICY_FIFO, 5) == &job1 &&
        policy_next(&queue, POLICY_FIFO, 5) == &job2 &&
        policy_next(&queue, POLICY_FIFO, 5) == &job3) {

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

    if (policy_next(&queue, POLICY_PRIORITY_AGING, 5) == &job2 &&
        policy_next(&queue, POLICY_PRIORITY_AGING, 5) == &job3 &&
        policy_next(&queue, POLICY_PRIORITY_AGING, 5) == &job1) {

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

    if (policy_next(&queue, POLICY_PRIORITY_AGING, 5) == &job1 &&
        policy_next(&queue, POLICY_PRIORITY_AGING, 5) == &job2) {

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

    	printf("PASS: Aging increases the waiting job priority\n");
	}
	else {
    	printf("FAIL: Aging is incorrect\n");
    	queue_destroy(&queue);
    	return 1;
	}


    queue_destroy(&queue);

    printf("\nAll tests passed!\n");

    return 0;
}

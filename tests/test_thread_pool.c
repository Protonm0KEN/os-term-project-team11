
#include <stdio.h>
#include <unistd.h>
#include <sys/socket.h>
#include "../src/thread_pool.h"

#define CLIENT_COUNT 8
#define WORKER_COUNT 4

void test_handler(int client_socket)
{
    char request;
    char response = 'A';

    if (read(client_socket, &request, 1) == 1) {
        write(client_socket, &response, 1);
    }
}

int main(void)
{
    struct ThreadPool pool;

    int sockets[CLIENT_COUNT][2];

    if (thread_pool_init(&pool, WORKER_COUNT, test_handler) != 0) {
        printf("Thread Pool initialization failed\n");
        return 1;
    }

    printf("Thread Pool initialized\n");
    printf("Workers: %d\n", WORKER_COUNT);
    printf("Clients: %d\n", CLIENT_COUNT);

    for (int i = 0; i < CLIENT_COUNT; i++) {

        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sockets[i]) != 0) {
            printf("Socket creation failed\n");
            thread_pool_destroy(&pool);
            return 1;
        }

        if (thread_pool_add(&pool, sockets[i][0]) != 0) {
            printf("Failed to add socket\n");
            close(sockets[i][0]);
            close(sockets[i][1]);

            for (int j = 0; j < i; j++)
                close(sockets[j][1]);

            thread_pool_destroy(&pool);
            return 1;
        }
    }

    printf("\nAll connections added to the pool\n");

    for (int i = 0; i < CLIENT_COUNT; i++) {
        char request = 'B';
        char response;

        if (write(sockets[i][1], &request, 1) != 1) {
            printf("Request failed\n");
            return 1;
        }

        if (read(sockets[i][1], &response, 1) != 1) {
            printf("Response failed\n");
            return 1;
        }

        if (response != 'A') {
            printf("Incorrect response\n");
            return 1;
        }

        close(sockets[i][1]);
    }

    printf("PASS: All clients received responses\n");

    thread_pool_destroy(&pool);

    printf("PASS: Thread Pool destroyed successfully\n");

    printf("\nAll Thread Pool tests passed!\n");

    return 0;
}

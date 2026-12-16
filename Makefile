CC = gcc
CFLAGS = -Wall -Wextra -pthread

all: server worker client

client: src/client.c src/proto.c
	$(CC) $(CFLAGS) -o client src/client.c src/proto.c

server: src/server.c src/sched.c src/jobs.c src/proto.c src/thread_pool.c
	$(CC) $(CFLAGS) -o server src/server.c src/sched.c src/jobs.c src/proto.c src/thread_pool.c

worker: src/worker.c src/proto.c
	$(CC) $(CFLAGS) -o worker src/worker.c src/proto.c

clean:
	rm -f server worker client

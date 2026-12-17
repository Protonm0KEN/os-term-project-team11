CC = gcc
CFLAGS = -Wall -Wextra
THREAD_FLAGS = -pthread

.PHONY: all clean

all: server worker client

server: src/server.c src/sched.c src/jobs.c src/proto.c src/thread_pool.c \
        src/sched.h src/jobs.h src/journal.h src/proto.h src/thread_pool.h
	$(CC) $(CFLAGS) $(THREAD_FLAGS) -o $@ src/server.c src/sched.c src/jobs.c src/proto.c src/thread_pool.c

worker: src/worker.c src/proto.c src/proto.h src/net.h
	$(CC) $(CFLAGS) $(THREAD_FLAGS) -o $@ src/worker.c src/proto.c

client: src/client.c src/proto.c src/proto.h
	$(CC) $(CFLAGS) $(THREAD_FLAGS) -o $@ src/client.c src/proto.c

clean:
	rm -f server worker client

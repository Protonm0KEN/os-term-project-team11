# Manual rows (12 and 13)

C = ./client 127.0.0.1 5000
Find pids with: pgrep -x server   and   pgrep -x worker

## Row 12: clean shutdown (worker, then server)
Start with a fresh server and worker (K=1).

[ ] 1. C submit "sleep 30" 60                      -> prints an id
[ ] 2. Wait 1 s, then: kill -TERM <worker pid>
[ ] 3. Wait 2 s, then: C status <id>                -> <id> KILLED SIGNAL 9
[ ] 4. pgrep -xf "sleep 30"                         -> prints nothing
[ ] 5. The worker has exited, no zombie: ps aux | grep worker  (nothing left)
[ ] 6. kill -TERM <server pid>                      -> server exits within 2 s
[ ] 7. Start ./server 5000 again at once            -> no "Address already in use"

## Row 13: journal and restart (Part 2)
[ ] 1. Delete jobs.log. Start ./server 5000 and ./worker 127.0.0.1 5000 1
[ ] 2. C submit "echo a" 10                         -> id A
[ ] 3. Wait 2 s. C submit "sleep 4" 20              -> id B
[ ] 4. Immediately: C submit "echo c" 10            -> id C
[ ] 5. Wait 1 s. Then: kill -9 <server pid> and kill -TERM <worker pid>
[ ] 6. When both have exited, start both again (server first, then worker)
[ ] 7. Wait 12 s. C status A, B, C                  -> all DONE 0
[ ] 8. C fetch A and C                              -> a  and  c
[ ] 9. C submit "echo d" 10                         -> id D differs from A, B, C

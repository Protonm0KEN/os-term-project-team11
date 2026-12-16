#!/bin/bash
# Usage: start ./server 5000 and ./worker 127.0.0.1 5000 1 in two other terminals
# (fresh server, worker with K=1), then run from the repo root:
#   bash tests/selfcheck.sh
C="./client 127.0.0.1 5000"

check() {
  if [ "$2" = "$3" ]; then
    echo "OK   $1"
  else
    echo "FAIL $1 (expected '$2', got '$3')"
  fi
}

echo "Row 1"
check "row1 executables" "3" "$(ls server worker client 2>/dev/null | wc -l)"

echo "Row 2"
ID=$($C submit "echo hello" 10 | head -1)
sleep 2
check "row2 status" "$ID DONE 0" "$($C status $ID | head -1)"
check "row2 fetch" "hello" "$($C fetch $ID)"

echo "Row 3"
ID1=$($C submit "exit 3" 10 | head -1)
ID2=$($C submit "ls /nonexistent" 10 | head -1)
sleep 3
check "row3 exit 3" "$ID1 DONE 3" "$($C status $ID1 | head -1)"
check "row3 ls" "$ID2 DONE 2" "$($C status $ID2 | head -1)"
check "row3 error text" "1" "$($C fetch $ID2 | grep -c 'No such file')"

echo "Row 4"
ID=$($C submit "sleep 100" 2 | head -1)
sleep 4
check "row4 status" "$ID KILLED TIMEOUT" "$($C status $ID | head -1)"
check "row4 sleep gone" "0" "$(pgrep -xfc 'sleep 100')"

echo "Row 5"
ID=$($C submit "sleep 30" 60 | head -1)
sleep 1
check "row5 running" "$ID RUNNING" "$($C status $ID | head -1)"
check "row5 cancel" "$ID CANCELLED" "$($C cancel $ID | head -1)"
check "row5 status" "$ID CANCELLED" "$($C status $ID | head -1)"
check "row5 sleep gone" "0" "$(pgrep -xfc 'sleep 30')"

echo "Row 6"
A=$($C submit "sleep 3" 20 | head -1)
B=$($C submit "sleep 3" 20 | head -1)
D=$($C submit "sleep 3" 20 | head -1)
MAX=0
for i in $(seq 1 22); do
  N=$(pgrep -xfc 'sleep 3')
  if [ "$N" -gt "$MAX" ]; then
    MAX=$N
  fi
  sleep 0.5
done
check "row6 one at a time" "1" "$MAX"
sleep 1
check "row6 first" "$A DONE 0" "$($C status $A | head -1)"
check "row6 second" "$B DONE 0" "$($C status $B | head -1)"
check "row6 third" "$D DONE 0" "$($C status $D | head -1)"

echo "Row 7"
for i in 1 2 3 4 5 6 7 8; do
  $C submit "sleep 2" 10 | head -1 > /tmp/id$i.txt &
done
sleep 3
check "row7 different ids" "8" "$(cat /tmp/id?.txt | sort -u | wc -l)"
sleep 22
for i in 1 2 3 4 5 6 7 8; do
  $C status $(cat /tmp/id$i.txt) | head -1
done > /tmp/row7.txt
check "row7 all done" "8" "$(grep -c 'DONE 0' /tmp/row7.txt)"

echo "Row 8"
sleep 20 | nc 127.0.0.1 5000 &
sleep 1
ID=$(timeout 4 $C submit "echo x" 10 | head -1)
check "row8 got an id" "1" "$(echo $ID | grep -c '^T11-')"

echo "Row 9"
LINE=$($C status T11-99999)
CODE=$?
check "row9 text" "T11-99999 UNKNOWN" "$LINE"
check "row9 exit code" "2" "$CODE"

echo "Row 10"
check "row10 zombies" "0" "$(ps -o stat= --ppid $(pgrep -x worker) | grep -c Z)"

echo "Row 11"
SERVER_BEFORE=$(ls /proc/$(pgrep -x server)/fd | wc -l)
WORKER_BEFORE=$(ls /proc/$(pgrep -x worker)/fd | wc -l)
for i in $(seq 1 100); do
  $C submit "echo hi" 10 > /dev/null
done
sleep 25
check "row11 server fds" "$SERVER_BEFORE" "$(ls /proc/$(pgrep -x server)/fd | wc -l)"
check "row11 worker fds" "$WORKER_BEFORE" "$(ls /proc/$(pgrep -x worker)/fd | wc -l)"

echo "Rows 12 and 13: see tests/MANUAL.md"

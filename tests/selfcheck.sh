#!/bin/bash
# Start ./server 5000 and ./worker 127.0.0.1 5000 1 in two other terminals first.
C="./client 127.0.0.1 5000"

echo "Row 2: echo hello"
ID=$($C submit "echo hello" 10 | head -1)
echo "id: $ID"
sleep 1

STATUS=$($C status $ID | head -1)
if [ "$STATUS" = "$ID DONE 0" ]; then
  echo "OK   status"
else
  echo "FAIL status: $STATUS"
fi

OUT=$($C fetch $ID)
if [ "$OUT" = "hello" ]; then
  echo "OK   fetch"
else
  echo "FAIL fetch: $OUT"
fi

echo "Row 9: unknown id"
LINE=$($C status T11-99999)
CODE=$?
if [ "$LINE" = "T11-99999 UNKNOWN" ]; then
  echo "OK   text"
else
  echo "FAIL text: $LINE"
fi
if [ "$CODE" = "2" ]; then
  echo "OK   exit code"
else
  echo "FAIL exit code: $CODE"
fi

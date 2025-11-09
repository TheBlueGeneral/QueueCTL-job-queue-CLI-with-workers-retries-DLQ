#!/usr/bin/env bash
set -euo pipefail

PY=python

$PY -m queuectl enqueue '{"id":"ok1","command":"echo Hello","max_retries":2}'
$PY -m queuectl enqueue '{"id":"fail1","command":"bash -c '\''exit 2'\''","max_retries":1}'
$PY -m queuectl enqueue '{"id":"sleep1","command":"sleep 2 && echo Slept","max_retries":2}'

$PY -m queuectl worker start --count 2

echo "Status after start:"
$PY -m queuectl status

echo "Waiting 6 seconds..."
sleep 6

echo "Status:"
$PY -m queuectl status

echo "DLQ list (if any):"
$PY -m queuectl dlq list

$PY -m queuectl worker stop

echo "Done."

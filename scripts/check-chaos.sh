#!/usr/bin/env bash
# After the chaos run: wait for the outbox to drain, then require every committed order to be
# sold exactly once, nothing dead-lettered, and every order k6 was told was accepted to exist.
set -euo pipefail
show="$1"
q() { PGPASSWORD=orders psql -h localhost -p 5432 -U orders -d orders -tAc "$1"; }
accepted=$(python3 -c 'import json;print(json.load(open("/tmp/chaos-accepted.json"))["seats"])')
for i in $(seq 1 120); do
  committed=$(q "SELECT coalesce(sum(seats),0) FROM orders WHERE show_id=$show")
  sold=$(q "SELECT coalesce((SELECT seats FROM seats_sold WHERE show_id=$show),0)")
  pending=$(q "SELECT count(*) FROM outbox WHERE published_at IS NULL")
  [ "$pending" = 0 ] && [ "$sold" = "$committed" ] && break
  sleep 1
done
dead=$(q "SELECT count(*) FROM dead_letters")
echo "seats in committed orders: $committed"
echo "seats sold by the consumer: $sold"
echo "seats in orders k6 saw accepted: $accepted"
echo "outbox rows still unsent: $pending"
echo "messages dead-lettered: $dead"
fail=0
[ "$pending" = 0 ] || { echo "FAIL: the outbox never drained"; fail=1; }
[ "$sold" = "$committed" ] || { echo "FAIL: sold $sold seats for $committed ordered: events lost or doubled"; fail=1; }
[ "$dead" = 0 ] || { echo "FAIL: an outage is not a poison message, yet $dead went to the dead-letter topic"; fail=1; }
[ "$accepted" -le "$committed" ] || { echo "FAIL: k6 was told $accepted seats were accepted but only $committed committed"; fail=1; }
[ "$committed" -gt 0 ] || { echo "FAIL: no orders committed at all"; fail=1; }
exit $fail

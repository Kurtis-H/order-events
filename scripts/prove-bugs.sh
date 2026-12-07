#!/usr/bin/env bash
# Prove each planted bug is caught by the tests written for it: switch the bug on, run the
# whole suite, and require that exactly those tests fail. Needs Docker (Testcontainers).
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

declare -A EXPECTED=(
  [no-dedupe]="aRedeliveredMessageIsAppliedOnce aCrashAfterSendingAndBeforeMarkingResendsAndTheConsumerAppliesEachEventOnce"
  [no-dlt]="aPoisonMessageIsDeadLetteredAndDoesNotBlockTheNext aBrokenContractIsDeadLetteredWithTheReason aMessageThatKeepsFailingIsDeadLettered"
  [no-retry]="aTransientFailureIsRetriedNotDeadLettered"
  [contract-drift]="producedMessagesMatchTheContract anOrderPlacedThroughTheApiIsFulfilled aCancellationGivesTheSeatsBack anOrderCommittedJustBeforeACrashStillHasItsEventSentAfterRestart aCrashAfterSendingAndBeforeMarkingResendsAndTheConsumerAppliesEachEventOnce aCancellationGoesThroughTheOutboxToo"
  [dual-write]="anOrderCommittedJustBeforeACrashStillHasItsEventSentAfterRestart aCrashAfterSendingAndBeforeMarkingResendsAndTheConsumerAppliesEachEventOnce aCancellationGoesThroughTheOutboxToo theOutboxEndpointReportsWhatIsWaiting ordersAreTakenAndKeptForKafkaAndReadsKeepAnsweringWhileKafkaIsDown"
)

failures=0
echo "| Bug | Result |"
echo "|---|---|"
for bug in no-dedupe no-dlt no-retry contract-drift dual-write; do
  rm -rf target/surefire-reports
  if APP_BUGS=$bug scripts/mvn-retry.sh -q test > "/tmp/prove-$bug.log" 2>&1; then
    echo "| \`$bug\` | **missed**: every test passed |"
    failures=$((failures + 1))
    continue
  fi
  # shellcheck disable=SC2086
  if detail=$(python3 scripts/check_report.py target/surefire-reports ${EXPECTED[$bug]}); then
    echo "| \`$bug\` | caught${detail#*caught} |"
  else
    echo "| \`$bug\` | **wrong tests failed** |"
    echo "$detail" >&2
    failures=$((failures + 1))
  fi
done
exit $((failures > 0))

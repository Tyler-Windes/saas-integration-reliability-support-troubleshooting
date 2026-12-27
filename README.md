# Is this account update safe to resend?

I built a FastAPI and SQLite integration to test how support should respond when an account update goes wrong. After a successful response, I deliberately changed the saved priority and verified that reconciliation caught it. Compare that correction with an exhausted retry and an older update arriving after a newer one. Each calls for a different response.

| What happened | What to check | Decision |
| --- | --- | --- |
| Three attempts failed | EVENT-0008 and the latest account version | Replay only when the event still describes the current account. Follow TRACE-0009 into TRACE-0012 in the [original trace](evidence/structured-execution-trace.jsonl). |
| A newer update arrived | ACCOUNT-1003 now has version 2, EVENT-5100 and Urgent priority | Verify every mapped field. If the records agree, close the older event as superseded without sending another update. [Run the recovery checks](#additional-recovery-checks). |
| The request succeeded but the saved priority was Normal | EVENT-0007 should have mapped to High | Compare the target with the latest source, correct the wrong field and read it back. [Inspect the reconciliation](evidence/execution-and-reconciliation.json). |

These are separate local exercises. The newer-update case starts from the same failure and introduces a second event before recovery.

## When a repeat needs review

The workflow compares the event ID, account, version and normalized payload. A complete repeat of a finished delivery gets no new write. A changed payload under the same ID goes to review. If delivery stopped before a receipt was recorded, support must reconcile the current account first. A missing identity gets a separate receipt.

## Delivery recovery

- EVENT-0007 received a 429 and succeeded on its second attempt. [Retry trace](https://github.com/Tyler-Windes/saas-integration-reliability-support-troubleshooting/blob/3e982233b4df0029614068d9ebe21409580ae608/evidence/structured-execution-trace.jsonl#L24-L30).
- EVENT-0008 exhausted three 503 attempts. After recovery, replay succeeded with a new trace linked to the original failure. [Failure trace](https://github.com/Tyler-Windes/saas-integration-reliability-support-troubleshooting/blob/3e982233b4df0029614068d9ebe21409580ae608/evidence/structured-execution-trace.jsonl#L31-L39) and [replay trace](https://github.com/Tyler-Windes/saas-integration-reliability-support-troubleshooting/blob/3e982233b4df0029614068d9ebe21409580ae608/evidence/structured-execution-trace.jsonl#L45-L48).

## Stored-value verification

In a separate test, I deliberately changed the stored priority after a successful response. The source showed High and the target showed Normal. After correction I checked the value against the source again. [Field and version evidence](https://tyler-windes.com/assets/project-evidence/integration-decisions.json) and [Portfolio walkthrough](https://tyler-windes.com/projects/saas-integration-reliability-support-troubleshooting.html#retry-result).

## Execution authority

The Python reference orchestrator is the only executed workflow in this repository. It coordinates three local FastAPI mocks through HTTPX ASGI transports and records state in temporary SQLite databases.

**n8n runtime execution was deferred.** The included [`n8n_entitlement_sync_workflow.draft.json`](04_Integration_Workflow/n8n_entitlement_sync_workflow.draft.json) is an unexecuted structural draft. It is included to show a portable workflow design, not as execution evidence or a claim of n8n proficiency.

## What the proof covers

- strict source and target OpenAPI contracts;
- explicit entitlement, priority, region, and product mapping rules;
- API-key rejection before target delivery;
- idempotency and out-of-order protection;
- bounded retry for modeled `429` and `503` responses;
- permanent rejection for authentication and contract failures;
- dead-letter review and replay with linked correlation;
- controlled test-only repair from the latest valid source state;
- full-universe reconciliation; and
- an investigation-ready runbook with three synthetic incidents.

## Architecture and evidence

- [Architecture and reliability model](docs/ARCHITECTURE.md)
- [Mapping and reliability rules](05_Data_Mapping_and_Contracts/PORT0003_Mapping_and_Reliability_Rules.csv)
- [Twelve-scenario fixture](06_Test_Fixtures/PORT0003_12_Scenario_Test_Matrix.json)
- [Execution and reconciliation evidence](evidence/execution-and-reconciliation.json)
- [Structured execution trace](evidence/structured-execution-trace.jsonl)
- [Support runbook and incident walkthroughs](docs/SUPPORT_RUNBOOK.md)
- [Case study](CASE_STUDY.md)
- [Limitations](LIMITATIONS.md)

The committed deterministic run records 12 passing scenarios. Its target-attempt vector is `[1, 1, 1, 0, 0, 0, 0, 2, 3, 0, 0, 1]`, and final reconciliation contains three matches with zero exceptions.

## Reproduce locally

Use CPython 3.11. Keep the virtual environment and generated files beside the checkout because the validator checks the exact release-file inventory. Run from the repository root:

```powershell
$repo = (Get-Location).Path
$parent = Split-Path -Parent $repo
$name = Split-Path -Leaf $repo
$venv = Join-Path $parent "$name-venv"
$output = Join-Path $parent "$name-local-output"
$python = Join-Path $venv 'Scripts\python.exe'

py -3.11 -m venv $venv
& $python -m pip install --requirement (Join-Path $repo 'dependency-lock.txt')
& $python -B -m pytest -q -p no:cacheprovider
& $python -B (Join-Path $repo 'validation\validate_repository.py')
```

For a fresh evidence run, use a new output folder and leave the committed files intact. In the same PowerShell session:

```powershell
New-Item -ItemType Directory -Path $output -ErrorAction Stop
$runtime = Join-Path $output 'runtime'
$evidence = Join-Path $output 'execution-and-reconciliation.json'
$trace = Join-Path $output 'structured-execution-trace.jsonl'

& $python -B (Join-Path $repo '04_Integration_Workflow\reference_orchestrator.py') --fixtures (Join-Path $repo '06_Test_Fixtures\PORT0003_12_Scenario_Test_Matrix.json') --runtime-dir $runtime --evidence-out $evidence --trace-out $trace
foreach ($file in 'execution-and-reconciliation.json', 'structured-execution-trace.jsonl') {
    $generated = Get-FileHash (Join-Path $output $file)
    $committed = Get-FileHash (Join-Path $repo "evidence\$file")
    if ($generated.Hash -ne $committed.Hash) { throw "Evidence differs: $file" }
}
& $python -B (Join-Path $repo 'validation\validate_repository.py')
git status --short
```

The run should reproduce 12 expected scenarios, three final matching target records and zero remaining exceptions. One replay verifies that the original failed event remains traceable, the recovery attempt is linked, and the final target agrees with the latest valid source.

The test harness generates temporary local keys in memory. `.env.example` documents configuration for running the mock services separately. The n8n draft references separate inbound, state, target, and URL environment variables for structural portability; those references are not a runnable n8n configuration and no credential is embedded.

## Additional recovery checks

After setup, run the following command from the repository root. Choose a new sibling directory each time. The runner rejects a path inside the checkout so the local test databases cannot alter the release inventory.

~~~powershell
& $python -B validation/test_event_boundaries.py ../events-01
~~~

The command also writes `integration-decisions.json` in the new directory. Compare its two account histories with the table above.

The [boundary checks](validation/test_event_boundaries.py) cover 14 identity inputs and 11 recovery cases. Compare the **superseded** case with **race**. In the first, the target already holds the newer event and the workflow sends zero PUT requests. In the second, a newer update lands between the check and the PUT. The target rejects the old request with HTTP 409. The workflow counts that attempt, reads the records again and verifies the newer priority before closing the old item.

In **loss-before** and **loss-after**, the ledger has a reservation but no delivery receipt. Only one account was actually updated. Redelivery stops for review in both cases. See the [support runbook](docs/SUPPORT_RUNBOOK.md) for the next step.

## Expected validation result

The repository-specific validator checks topology, contracts, mapping rules, service authentication, the exact scenario set, deterministic execution, retries, dead-letter/replay lineage, reconciliation, public documentation, links, and privacy/secret/path boundaries. A clean run prints:

`PASS_PORT0003_PUBLIC_TECHNICAL_REPOSITORY`

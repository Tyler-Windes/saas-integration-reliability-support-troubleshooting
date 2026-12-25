"""Run the identity checks and independent recovery cases in disposable folders."""

from pathlib import Path
import sys, importlib.util, json, asyncio, copy

root = Path(__file__).resolve().parents[1]
src = root / "04_Integration_Workflow/reference_orchestrator.py"
spec = importlib.util.spec_from_file_location("owner_review", src)
mod = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = mod
spec.loader.exec_module(mod)
base = json.loads(
    (root / "06_Test_Fixtures/PORT0003_12_Scenario_Test_Matrix.json").read_text(
        "utf-8-sig"
    )
)["scenarios"][0]
if len(sys.argv) != 2:
    raise SystemExit("Supply a new test directory outside this checkout.")
work = Path(sys.argv[1]).resolve()
if work == root or root in work.parents or work.exists():
    raise SystemExit("Use a new directory outside the checkout, such as ../events-01.")
work.mkdir(parents=True)


async def run():
    h = mod.LocalIntegrationHarness(work / "identity")
    calls = []

    async def record(r):
        calls.append([r.method, str(r.url.path)])

    h.target_client.event_hooks["request"].append(record)
    observed = []
    try:
        for i, (label, edits, missing) in enumerate(
            [
                ("initial", {}, None),
                ("same content", {}, None),
                ("same id new tier", {"support_tier": "Premium"}, None),
                ("same id other account", {"account_id": "ACCOUNT-8058"}, None),
                ("same id new version", {"event_version": 2}, None),
                ("missing event", {}, "event_id"),
                ("missing account", {}, "account_id"),
                ("missing version", {}, "event_version"),
                ("missing tier", {}, "support_tier"),
                (
                    "valid new id and version",
                    {
                        "event_id": "EVENT-8059",
                        "support_tier": "Premium",
                        "event_version": 3,
                    },
                    None,
                ),
                (
                    "late older request",
                    {"event_id": "EVENT-8060", "event_version": 1},
                    None,
                ),
                ("wrong type", {"event_version": True}, None),
                ("negative", {"event_version": -1}, None),
                ("repeat original", {}, None),
            ]
        ):
            case = copy.deepcopy(base)
            case.update(
                name="OWNER-" + str(i),
                correlation_id=f"TRACE-OWNER-{i + 1:03d}",
                sequence=i + 1,
            )
            ev = case["synthetic_input"]["event"]
            ev.update(edits)
            if missing:
                del ev[missing]
            calls.clear()
            try:
                resp = await h.process_event(case)
                res = {
                    "outcome": resp.get("disposition"),
                    "attempts": resp.get("attempt_count"),
                    "priority": (resp.get("target_state") or {}).get(
                        "support_priority"
                    ),
                }
            except Exception as exc:
                res = {"exception": type(exc).__name__, "field": str(exc)[:80]}
            observed.append(
                {
                    "input": label,
                    "change": edits,
                    "calls": calls.copy(),
                    "receipt": resp.get("receipt"),
                    **res,
                }
            )
    finally:
        await h.close()
    return observed


actual = asyncio.run(run())
assert len(actual) == 14 and all("exception" not in row for row in actual)
assert actual[1]["outcome"] == actual[13]["outcome"] == "DUPLICATE_IGNORED"
for i in (2, 3, 4, 5, 6, 7, 11, 12):
    assert actual[i]["calls"] == [] and actual[i]["attempts"] == 0
    assert actual[i]["outcome"] == (
        "REVIEW_EVENT_CONFLICT" if i < 5 else "QUARANTINED_IDENTITY"
    )
assert len(set(actual[i]["receipt"] for i in (5, 6, 7, 11, 12))) == 5
assert actual[8]["outcome"] == "REJECTED_MISSING_REQUIRED_FIELD"
assert (
    actual[9]["outcome"] == "APPLIED"
    and actual[10]["outcome"] == "OUT_OF_ORDER_IGNORED"
)
assert actual[9]["priority"] == "Urgent" and actual[10]["priority"] == "Urgent"


matrix = json.loads(
    (root / "06_Test_Fixtures/PORT0003_12_Scenario_Test_Matrix.json").read_text()
)["scenarios"]
failed, replay = matrix[8], matrix[11]


def delivery(version, event_id, *, fail=False):
    case = copy.deepcopy(failed)
    case["correlation_id"] = "TRACE-" + event_id
    payload = case["synthetic_input"]
    payload["event"].update(
        event_id=event_id, event_version=version, support_tier="Premium"
    )
    if not fail:
        payload["fault_plan"] = []
    return case


async def recovery(label):
    """Count the target PUTs for the decision, excluding prerequisite actions."""
    runtime = work / label
    h = mod.LocalIntegrationHarness(runtime)
    latest = delivery(2, "EVENT-5100")
    requests = []

    async def observe(request):
        requests.append(request.method)

    async def ledger():
        result = await h.state_client.get("/state/evidence", headers=h.state_headers)
        result.raise_for_status()
        return result.json()["dead_letters"]

    try:
        if label in {"late-first", "late-after-create"}:
            if label == "late-after-create":
                await h.process_event(delivery(1, "EVENT-5200"))
            await h.process_event(delivery(3, "EVENT-5201", fail=True))
            h.target_client.event_hooks["request"].append(observe)
            result = await h.process_event(latest)
            assert result["disposition"] == "OUT_OF_ORDER_IGNORED"
            assert (result["target_state"] or {}).get("source_version") == (
                None if label == "late-first" else 1
            )
            assert (
                "PUT" not in requests
                and (await ledger())[0]["resolution_status"] == "OPEN"
            )

        elif label in {"missing-marker", "invalid-marker"}:
            await h.process_event(latest)
            item = delivery(3, "EVENT-5300")
            if label == "missing-marker":
                del item["synthetic_input"]["authentication"]
            else:
                item["synthetic_input"]["authentication"] = "INVALID"
            h.target_client.event_hooks["request"].append(observe)
            result = await h.process_event(item)
            assert result["disposition"] == "REJECTED_UNAUTHORIZED"
            assert not requests and result["target_state"] is None

        elif label in {"loss-before", "loss-after"}:
            old_put = h.target_client.put

            async def lose_receipt(*args, **kwargs):
                if label == "loss-after":
                    await old_put(*args, **kwargs)
                raise TimeoutError("Lost delivery response")

            h.target_client.put = lose_receipt
            try:
                await h.process_event(latest)
            except TimeoutError:
                pass
            else:
                raise AssertionError("Fault did not occur")
            await h.close()
            h = mod.LocalIntegrationHarness(runtime)
            h.target_client.event_hooks["request"].append(observe)
            repeat = copy.deepcopy(latest)
            repeat["correlation_id"] = "TRACE-REDO"
            result = await h.process_event(repeat)
            assert result["disposition"] == "REVIEW_INCOMPLETE"
            assert bool(result["target_state"]) == (label == "loss-after")
            assert "PUT" not in requests

        else:
            await h.process_event(failed)
            if label == "restart":
                await h.close()
                h = mod.LocalIntegrationHarness(runtime)
            if label in {"superseded", "mismatch"}:
                await h.process_event(latest)
                if label == "mismatch":
                    tamper = await h.target_client.post(
                        "/target/test/tamper/ACCOUNT-1003",
                        headers=h.target_headers,
                        json={"support_priority": "Normal"},
                    )
                    tamper.raise_for_status()
            if label == "race":
                # Install v2 between the initial check and the older delivery.
                previous_put = h.target_client.put

                async def race(*args, **kwargs):
                    h.target_client.put = previous_put
                    await h.process_event(latest)
                    requests.clear()
                    return await previous_put(*args, **kwargs)

                h.target_client.put = race
            h.target_client.event_hooks["request"].append(observe)
            attempt = copy.deepcopy(replay)
            if label == "wrong-trace":
                attempt["synthetic_input"]["original_correlation_id"] = "TRACE-OTHER"
            result = await h.replay_dead_letter(attempt)
            (dead,) = await ledger()
            if label == "wrong-trace":
                assert result["disposition"] == "REPLAY_LINEAGE_MISMATCH"
                assert not requests and dead["resolution_status"] == "OPEN"
                assert dead["replay_eligibility"] == "INELIGIBLE_UNTIL_FAULT_CLEARED"
            elif label == "restart":
                assert result["disposition"] == "RESOLVED_AFTER_REPLAY"
                assert dead["resolution_status"] == "RESOLVED"
                assert dead["replay_correlation_id"] == "TRACE-0012"
                assert result["target_state"]["source_version"] == 1
            elif label == "mismatch":
                assert result["disposition"] == "REVIEW_NEWER_STATE"
                assert dead["resolution_status"] == "OPEN" and "PUT" not in requests
            else:
                assert (
                    result["disposition"] == dead["resolution_status"] == "SUPERSEDED"
                )
                assert dead["correlation_id"] == "TRACE-0009"
                assert dead["replay_correlation_id"] == "TRACE-0012"
                assert result["target_state"]["source_version"] == 2
                assert result["target_state"]["support_priority"] == "Urgent"
                assert result["attempt_count"] == int(label == "race")
                assert (await h.replay_dead_letter(attempt))[
                    "disposition"
                ] == "REPLAY_NOT_ELIGIBLE"
        assert result["attempt_count"] == requests.count("PUT")
        return {"case": label, "target_requests": requests, **result}
    finally:
        await h.close()


async def exercise_recovery():
    cases = (
        "superseded",
        "race",
        "mismatch",
        "wrong-trace",
        "restart",
        "late-first",
        "late-after-create",
        "loss-before",
        "loss-after",
        "missing-marker",
        "invalid-marker",
    )
    return [await recovery(label) for label in cases]


additional = asyncio.run(exercise_recovery())
print(json.dumps({"identity": actual, "recovery": additional}, indent=2))


async def exhibit():
    """Rebuild the portable decision record using fresh, independent histories."""
    caller = mod.LocalIntegrationHarness(work / "caller-example")
    replay_run = mod.LocalIntegrationHarness(work / "replay-example")
    writes = []

    async def inspect_put(request):
        if request.method == "PUT":
            writes.append(str(request.url.path))

    try:
        request = copy.deepcopy(matrix[0])
        request["correlation_id"] = "TRACE-LOCAL-0001"
        event = request["synthetic_input"]["event"]
        event.update(
            event_id="EVENT-4101",
            account_id="ACCOUNT-4101",
            region="Europe",
            support_tier="Priority",
            product_family="Analytics",
        )
        accepted = await caller.process_event(request)
        actual = await caller._target_state(event["account_id"])
        assert actual == mod.map_event(event, request["correlation_id"], "T+0001")
        caller.target_client.event_hooks["request"].append(inspect_put)
        request.update(correlation_id="TRACE-LOCAL-0002", sequence=2)
        duplicate = await caller.process_event(request)
        incomplete = copy.deepcopy(request)
        incomplete.update(correlation_id="TRACE-LOCAL-0003", sequence=3)
        del incomplete["synthetic_input"]["event"]["region"]
        invalid = await caller.process_event(incomplete)
        assert duplicate["disposition"] == "DUPLICATE_IGNORED"
        assert invalid["disposition"] == "REJECTED_MISSING_REQUIRED_FIELD"
        assert not writes
        caller_case = {
            "input": event,
            "accepted": accepted,
            "verified_all_fields": actual,
            "duplicate": duplicate,
            "invalid": invalid,
            "invalid_missing_field": "region",
            "duplicate_and_invalid_additional_target_writes": len(writes),
        }

        # Use the same controlled field change as the original mismatch scenario.
        changed = await caller.target_client.post(
            f"/target/test/tamper/{event['account_id']}",
            headers=caller.target_headers,
            json={"support_priority": "Normal"},
        )
        changed.raise_for_status()
        observed = await caller._target_state(event["account_id"])
        assert (await caller.reconcile())["records"][0][
            "classification"
        ] == "FIELD_MISMATCH"
        repair = await caller.target_client.post(
            f"/target/test/repair/{event['account_id']}",
            headers=caller.target_headers,
            json=mod.map_event(event, "TRACE-LOCAL-0004", "T+0004"),
        )
        repair.raise_for_status()
        verified = await caller._target_state(event["account_id"])
        assert (await caller.reconcile())["records"][0]["classification"] == "MATCH"
        mismatch = {
            "expected": actual["support_priority"],
            "observed": observed["support_priority"],
            "verified": verified["support_priority"],
        }
        assert mismatch == {
            "expected": "High",
            "observed": "Normal",
            "verified": "High",
        }

        older = await replay_run.process_event(failed)
        newer = delivery(2, "EVENT-5100")
        newer.update(sequence=20, correlation_id="TRACE-LOCAL-0020")
        target = (await replay_run.process_event(newer))["target_state"]
        replay_run.target_client.event_hooks["request"].append(inspect_put)
        result = await replay_run.replay_dead_letter(replay)
        assert result["disposition"] == "SUPERSEDED" and not writes
        assert (
            result["target_state"] == target and target["support_priority"] == "Urgent"
        )
        result.update(
            failed_source_version=failed["synthetic_input"]["event"]["event_version"],
            preserved_target_version=target["source_version"],
        )
        return {
            "scope": "Local synthetic account event and support entitlement. No live SaaS.",
            "caller": caller_case,
            "replay": {
                "older_event": older,
                "newer_target": target,
                "disposition": result,
                "writes": len(writes),
            },
            "separate_mismatch": mismatch,
        }
    finally:
        await caller.close()
        await replay_run.close()


with (work / "integration-decisions.json").open(
    "x", encoding="utf-8", newline="\n"
) as stream:
    json.dump(asyncio.run(exhibit()), stream, indent=2)
    stream.write("\n")

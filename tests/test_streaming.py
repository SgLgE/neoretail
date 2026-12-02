"""Streaming sans Kafka : rejeu du pack (ordre, déterminisme, reprise) et validation du consumer (DLQ, RGPD)."""
import json
from pathlib import Path

import consumer
import replay_pack

SAMPLE = Path(__file__).parent / "fixtures" / "pack_sample" / "stream" / "clickstream.jsonl.gz"


def test_replay_sorts_by_event_ts_and_keeps_raw_payload():
    events = replay_pack.load_events(str(SAMPLE))
    assert len(events) == 400
    ts = [e[0] for e in events]
    assert ts == sorted(ts)
    _ts, session_id, raw = events[0]
    assert json.loads(raw)["session_id"] == session_id  # contenu d'origine, non modifié


def test_replay_is_deterministic_and_resume_continues_the_same_stream():
    events = replay_pack.load_events(str(SAMPLE))
    full = list(replay_pack.iter_messages(events, corrupt_rate=0.1))
    resumed = list(replay_pack.iter_messages(events, start=150, corrupt_rate=0.1))
    assert full == list(replay_pack.iter_messages(events, corrupt_rate=0.1))
    assert resumed == full[150:]  # même index -> même message (corruption comprise)


def test_replay_limit_and_corruption_rate():
    events = replay_pack.load_events(str(SAMPLE))
    assert len(list(replay_pack.iter_messages(events, limit=10))) == 10
    corrupted = [v for _i, _k, v in replay_pack.iter_messages(events, corrupt_rate=0.1)]
    n_bad = sum(v == replay_pack.CORRUPTED_PAYLOAD for v in corrupted)
    assert 10 <= n_bad <= 80  # ~10 % de 400
    assert all(v == replay_pack.CORRUPTED_PAYLOAD or json.loads(v) for v in corrupted)


def test_consumer_accepts_pack_events_and_rejects_invalid_ones():
    events = replay_pack.load_events(str(SAMPLE))
    for _ts, _session, raw in events:
        assert consumer.parse(raw) is not None

    good = json.loads(events[0][2])
    assert consumer.parse(replay_pack.CORRUPTED_PAYLOAD) is None              # JSON cassé
    assert consumer.parse(json.dumps({"event_id": "x"}).encode()) is None   # champs obligatoires absents
    assert consumer.parse(json.dumps({**good, "event_ts": "hier"}).encode()) is None
    assert consumer.parse(json.dumps({**good, "event_type": "hack"}).encode()) is None
    assert consumer.parse(b"[1, 2]") is None


def test_bronze_rows_are_pseudonymized_like_batch():
    from neoretail.pseudo import pseudonymize_value

    evt = json.loads(replay_pack.load_events(str(SAMPLE))[0][2])
    df = consumer.to_bronze_df([dict(evt, _kafka_partition=0, _kafka_offset=7, _kafka_ts=None)])
    assert "customer_id" not in df.columns
    assert df.loc[0, "customer_id_hash"] == pseudonymize_value(evt["customer_id"])
    assert df.loc[0, "event_date"] == evt["event_ts"][:10]
    assert df.loc[0, "_kafka_offset"] == "7"


def test_consumer_restarts_after_consecutive_write_failures():
    # crash-only : on réessaie quelques fois, puis on laisse Docker relancer le process (reprise au dernier commit)
    assert not consumer.must_restart(1, limit=6)
    assert not consumer.must_restart(5, limit=6)
    assert consumer.must_restart(6, limit=6)
    assert not consumer.must_restart(100, limit=0)  # 0 = désactivé

"""Phase 3 contract tests — replay parity, DBN mapping, archiver durability.

Inline fixtures pin the logic for CI; the file-based tests (tardis golden-hash
determinism, real DBN record mapping) run wherever the Day-2/Phase-3 probe
captures exist locally and skip elsewhere — same convention as the probes
themselves: empirical anchors live in data/raw/.
"""
import hashlib
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "proto"))

import marketdata_pb2 as md  # noqa: E402

from processor.orderbook import OrderBook  # noqa: E402
from producer.normalize import binance_ts_to_ns  # noqa: E402
from producer.venues import _binance_parse, _relabel, tardis_binance_replay  # noqa: E402

RECV = 42_000_000_000
TARDIS_SAMPLE = ROOT / "data" / "raw" / "tardis_sample.jsonl"
DBN_SAMPLE = ROOT / "data" / "raw" / "databento_es_sample.dbn.zst"


# --- unit-aware normalize (the 1000x trap, probed 2026-06-12) -----------------
def test_binance_ts_to_ns_live_ms():
    assert binance_ts_to_ns(1_718_150_400_120) == 1_718_150_400_120_000_000

def test_binance_ts_to_ns_tardis_us():
    # exact E value from scripts/probe_tardis_ws.py capture
    assert binance_ts_to_ns(1_780_272_000_140_602) == 1_780_272_000_140_602_000

def test_binance_ts_to_ns_string_input():
    assert binance_ts_to_ns("1780272000140602") == 1_780_272_000_140_602_000


# --- depthUpdate branch (diff-depth only arrives via Tardis replay) -----------
DEPTH_UPDATE = {"stream": "btcusdt@depth@100ms", "data": {
    "e": "depthUpdate", "E": 1_780_272_000_014_435, "s": "BTCUSDT",
    "U": 94_533_422_635, "u": 94_533_422_684,
    "b": [["73674.38", "3.72947"], ["73674.34", "0"]],
    "a": [["73674.39", "1.5"]]}}

def test_depth_update_to_delta():
    pb, typ = _binance_parse(DEPTH_UPDATE, RECV)
    assert typ == "delta"
    assert pb.first_update_id == 94_533_422_635
    assert pb.last_update_id == 94_533_422_684
    assert pb.bid_updates[0].price == 73674.38 and pb.bid_updates[0].quantity == 3.72947
    assert pb.bid_updates[1].quantity == 0.0          # absolute qty, 0 = delete
    assert pb.event_ts_ns == 1_780_272_000_014_435_000  # µs -> ns

def test_live_depth20_branch_unchanged():
    msg = {"stream": "btcusdt@depth20@100ms", "data": {
        "lastUpdateId": 7, "bids": [["100.0", "1.0"]], "asks": [["101.0", "2.0"]]}}
    pb, typ = _binance_parse(msg, RECV)
    assert typ == "snapshot" and pb.last_update_id == 7

def test_relabel_keeps_logic_changes_venue():
    pb, typ = _relabel(_binance_parse, "binance-replay")(DEPTH_UPDATE, RECV)
    assert typ == "delta" and pb.venue == "binance-replay"
    assert pb.first_update_id == 94_533_422_635     # logic untouched

def test_tardis_venue_shape():
    v = tardis_binance_replay("2026-06-01", "2026-06-01 00:05",
                              "http://localhost:8000", "ws://localhost:8001")
    assert v.one_shot and v.bootstrap is not None
    assert v.topic == "market.raw.binance-replay.btcusdt"
    assert v.subscribe["method"] == "SUBSCRIBE"


# --- U/u chain wakes on replay ids (the dormant gap API) ----------------------
def _snap(uid: int) -> md.OrderBookSnapshot:
    return md.OrderBookSnapshot(
        venue="binance-replay", symbol="btcusdt", last_update_id=uid,
        bids=[md.PriceLevel(price=100.0, quantity=1.0)],
        asks=[md.PriceLevel(price=101.0, quantity=1.0)])

def _delta(first: int, last: int) -> md.OrderBookDelta:
    return md.OrderBookDelta(
        venue="binance-replay", symbol="btcusdt",
        first_update_id=first, last_update_id=last,
        bid_updates=[md.PriceLevel(price=100.0, quantity=2.0)])

def test_uu_chain_gap_fixture():
    """Known missing message -> gap fires, book drops until next snapshot."""
    book = OrderBook("binance-replay", "btcusdt")
    book.apply_snapshot(_snap(10))
    assert book.apply_delta(_delta(11, 15))          # contiguous: applied
    assert book.gap_count == 0
    assert not book.apply_delta(_delta(17, 20))      # 16 missing -> GAP
    assert book.gap_count == 1 and not book.synced
    assert not book.apply_delta(_delta(21, 22))      # still desynced, dropped
    book.apply_snapshot(_snap(30))                   # snapshot resyncs
    assert book.apply_delta(_delta(31, 31))


# --- L4 determinism: same input twice -> bit-identical book -------------------
def _book_hash(book: OrderBook) -> str:
    state = json.dumps([sorted(book.bids.items()), sorted(book.asks.items()),
                        book.last_update_id, book.gap_count], separators=(",", ":"))
    return hashlib.sha256(state.encode()).hexdigest()

def _replay_book(frames: list) -> str:
    book = OrderBook("binance-replay", "btcusdt")
    book.apply_snapshot(_snap(0))      # snapshot-first, id 0 (normalized feed)
    for f in frames:
        parsed = _binance_parse(f, RECV)
        if parsed and parsed[1] == "delta":
            book.apply_delta(parsed[0])
    return _book_hash(book)

@pytest.mark.skipif(not TARDIS_SAMPLE.exists(), reason="probe capture not present")
def test_l4_determinism_golden_hash():
    frames = [json.loads(line) for line in TARDIS_SAMPLE.read_text().splitlines()]
    h1, h2 = _replay_book(frames), _replay_book(frames)
    assert h1 == h2


# --- Databento DBN mapping (real records from the Day-2 cached slice) ---------
@pytest.mark.skipif(not DBN_SAMPLE.exists(), reason="Day-2 DBN slice not present")
def test_dbn_levels_and_diff_reconstruct_exactly():
    """Applying _diff deltas reproduces every record's book-state columns —
    DBN's own top-10 is the ground truth (docs/data-formats.md)."""
    import databento as db
    from producer.replay_databento import _diff, _levels

    book = OrderBook("databento", "es")
    prev_b: dict = {}
    prev_a: dict = {}
    for i, rec in enumerate(db.DBNStore.from_file(DBN_SAMPLE)):
        bids, asks = _levels(rec)
        if i == 0:
            book.apply_snapshot(md.OrderBookSnapshot(
                venue="databento", symbol="es", last_update_id=1,
                bids=[md.PriceLevel(price=p, quantity=q) for p, q in bids.items()],
                asks=[md.PriceLevel(price=p, quantity=q) for p, q in asks.items()]))
        else:
            bid_up, ask_up = _diff(prev_b, bids), _diff(prev_a, asks)
            if bid_up or ask_up:
                assert book.apply_delta(md.OrderBookDelta(
                    venue="databento", symbol="es",
                    first_update_id=0, last_update_id=0,
                    bid_updates=bid_up, ask_updates=ask_up))
        assert book.bids == bids and book.asks == asks   # exact, every record
        prev_b, prev_a = bids, asks
        if i >= 5000:
            break

@pytest.mark.skipif(not DBN_SAMPLE.exists(), reason="Day-2 DBN slice not present")
def test_dbn_trade_mapping():
    import databento as db
    from producer.replay_databento import PX_SCALE

    for rec in db.DBNStore.from_file(DBN_SAMPLE):
        if rec.action == "T":
            assert rec.ts_event > 1e18                 # native ns, 19-digit
            assert 1000 < rec.price * PX_SCALE < 100000  # ES in plausible $ band
            assert rec.size >= 1
            return
    pytest.fail("no trade record in sample")


# --- archiver: rows -> parquet, commit strictly after rename ------------------
def test_archiver_flush_atomic_and_commit_ordered(tmp_path, monkeypatch):
    import archiver.archiver as arch

    events: list[str] = []

    class StubConsumer:
        def commit(self, offsets, asynchronous):
            assert asynchronous is False
            events.append(f"commit:{[(o.topic, o.partition, o.offset) for o in offsets]}")

    monkeypatch.setattr(arch, "OUT_ROOT", tmp_path)
    a = arch.Archiver.__new__(arch.Archiver)
    a._consumer = StubConsumer()
    a._hour = "2026-06-12/15"
    a._buffers = {("market.raw.databento.es", "trade"): (
        [{"trade_id": 1, "price": 7465.25, "quantity": 2.0, "is_buyer_maker": True,
          "venue": "databento", "symbol": "es", "event_ts_ns": 10, "recv_ts_ns": 20,
          "partition": 0, "offset": 41}],
        {0: 41})}
    a._total_buffered = 1

    real_rename = Path.rename
    def tracking_rename(self, target):
        events.append(f"rename:{Path(target).name}")
        return real_rename(self, target)
    monkeypatch.setattr(Path, "rename", tracking_rename)

    a.flush()

    assert events[0].startswith("rename:part-0-41.parquet")
    assert events[1].startswith("commit:")            # commit AFTER rename
    assert "offset', 0, 42" not in events[1]          # sanity: structured below
    assert "42" in events[1]                          # committed offset = max+1
    out = tmp_path / "trade" / "venue=databento" / "date=2026-06-12" / "hour=15"
    files = list(out.glob("*.parquet"))
    assert len(files) == 1 and not list(out.glob("*.tmp"))

    import pyarrow.dataset as ds
    import pyarrow.parquet as pq
    table = pq.ParquetFile(files[0]).read()       # raw file, no path inference
    assert table.num_rows == 1 and table.column("price")[0].as_py() == 7465.25
    assert "venue" not in table.column_names      # partition key in path only
    # the whole tree must be readable as a hive dataset (the quant interface)
    dset = ds.dataset(tmp_path / "trade", partitioning="hive")
    assert dset.to_table().column("venue")[0].as_py() == "databento"

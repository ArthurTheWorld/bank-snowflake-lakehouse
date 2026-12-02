import gzip
import io

import pandas as pd
import pytest

import replay_events as rp


@pytest.fixture
def tables():
    # trans_id 9 vs 10 vs 100 provam a ordenação NUMÉRICA (como texto: '10' < '9').
    transactions = pd.DataFrame(
        {
            "trans_id": ["100", "9", "10", "7", "8"],
            "account_id": ["1", "1", "2", "2", "1"],
            "date": ["930301", "930101", "930101", "930201", "930201"],
            "type": ["PRIJEM", "PRIJEM", "VYDAJ", "VYBER", "PRIJEM"],
            "amount": ["10.00", "20.00", "30.00", "40.00", "50.00"],
            "k_symbol": [" ", "", "UROK", "SIPO", " "],  # ' ' e '' são coisas DIFERENTES na fonte
        }
    )
    static = {name: pd.DataFrame({"k": ["1", "?"]}) for name in rp.STATIC_TABLES}
    return {"transactions": transactions, **static}


class MemorySink:
    def __init__(self):
        self.files = []  # (table, filename, payload) na ordem de chegada

    def put(self, table, filename, payload):
        self.files.append((table, filename, payload))

    def read(self, table, filename):
        payload = next(p for t, f, p in self.files if t == table and f == filename)
        return pd.read_csv(io.BytesIO(gzip.decompress(payload)), dtype=str, keep_default_na=False)


def test_only_transactions_are_streamed_and_eight_tables_exist():
    assert rp.STREAM_TABLE == "transactions"
    assert len(rp.SOURCE_FILES) == 8
    assert len(rp.STATIC_TABLES) == 7


def test_batches_are_chronological_with_numeric_tiebreak(tables):
    batches = list(rp.iter_transaction_batches(tables, batch_size=2))
    assert [n for n, _ in batches] == [1, 2, 3]
    order = [tid for _, b in batches for tid in b["trans_id"]]
    # 930101: 9 < 10 (numérico!), 930201: 7 < 8, 930301: 100
    assert order == ["9", "10", "7", "8", "100"]


def test_no_transaction_lost_or_duplicated(tables):
    batches = [b for _, b in rp.iter_transaction_batches(tables, batch_size=2)]
    assert sum(len(b) for b in batches) == len(tables["transactions"])
    assert pd.concat(batches)["trans_id"].is_unique


def test_invalid_batch_size(tables):
    with pytest.raises(ValueError):
        list(rp.iter_transaction_batches(tables, batch_size=0))
    with pytest.raises(ValueError):
        rp.replay(tables, MemorySink(), batch_size=0, log=lambda _: None)


def test_static_tables_sent_first_and_once(tables):
    sink = MemorySink()
    rp.replay(tables, sink, batch_size=2, log=lambda _: None)
    names = [(t, f) for t, f, _ in sink.files]
    static_files = [n for n in names if n[1].endswith("_full.csv.gz")]
    assert len(static_files) == 7
    first_batch = next(i for i, (_, f) in enumerate(names) if "_batch_" in f)
    assert all(names.index(n) < first_batch for n in static_files)


def test_skip_static(tables):
    sink = MemorySink()
    rp.replay(tables, sink, batch_size=2, include_static=False, log=lambda _: None)
    assert not any(f.endswith("_full.csv.gz") for _, f, _ in sink.files)


def test_max_batches_limits_output(tables):
    sink = MemorySink()
    result = rp.replay(tables, sink, batch_size=2, max_batches=1, include_static=False, log=lambda _: None)
    assert result["transactions"] == 2
    assert not any("batch_0002" in f for _, f, _ in sink.files)


def test_run_id_prefixes_filenames(tables):
    sink = MemorySink()
    rp.replay(tables, sink, batch_size=5, run_id="rerun1", log=lambda _: None)
    assert all(f.startswith("rerun1_") for _, f, _ in sink.files)


def test_interval_sleeps_between_batches_but_not_after_last(tables):
    sleeps = []
    rp.replay(
        tables, MemorySink(), batch_size=2, interval_seconds=7,
        include_static=False, sleep=sleeps.append, log=lambda _: None,
    )
    assert sleeps == [7, 7]  # 3 lotes => 2 pausas


def test_values_arrive_untouched_space_empty_and_question_mark(tables):
    sink = MemorySink()
    rp.replay(tables, sink, batch_size=5, log=lambda _: None)

    trans = sink.read("transactions", "transactions_batch_0001.csv.gz").set_index("trans_id")
    assert trans.loc["100", "k_symbol"] == " "   # espaço preservado
    assert trans.loc["9", "k_symbol"] == ""      # vazio continua vazio (vira NULL no Snowpipe)
    assert trans.loc["10", "k_symbol"] == "UROK"

    district = sink.read("district", "district_full.csv.gz")
    assert district["k"].tolist() == ["1", "?"]  # '?' NÃO é tratado na ingestão


def test_gzip_output_is_deterministic(tables):
    assert rp.to_gzip_csv(tables["transactions"]) == rp.to_gzip_csv(tables["transactions"])


def test_local_sink_mirrors_s3_key_layout(tmp_path, tables):
    rp.replay(tables, rp.LocalSink(tmp_path, "bank"), batch_size=5, log=lambda _: None)
    assert (tmp_path / "bank" / "transactions" / "transactions_batch_0001.csv.gz").exists()
    assert (tmp_path / "bank" / "account" / "account_full.csv.gz").exists()


def test_s3_sink_uses_expected_bucket_and_key():
    calls = []

    class FakeS3:
        def put_object(self, **kwargs):
            calls.append(kwargs)

    sink = rp.S3Sink(FakeS3(), "meu-bucket", "/bank/")
    sink.put("transactions", "transactions_batch_0001.csv.gz", b"x")
    assert calls == [
        {"Bucket": "meu-bucket", "Key": "bank/transactions/transactions_batch_0001.csv.gz", "Body": b"x"}
    ]

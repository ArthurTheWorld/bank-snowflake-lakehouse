"""
Replay do dataset bancário Berka (PKDD'99, banco tcheco real e anonimizado)
como um fluxo contínuo de arquivos.

O Berka é um histórico (1993-1998). Para exercitar a ingestão event-driven
(S3 -> SQS -> Snowpipe) este script reproduz esse histórico assim:

  1. Tabelas cadastrais (district, account, client, disposition, card, loan,
     standing_order) são enviadas UMA vez, no início. Em um banco de verdade
     elas mudam devagar; as transações é que chegam o tempo todo.
  2. As transações (1.056.320 linhas) são ordenadas por data e divididas em
     lotes de --batch-size linhas. Cada lote vira um arquivo .csv.gz. Entre
     um lote e outro o script espera --interval-seconds, simulando chegada
     contínua.

Os arquivos originais (.asc) usam ';' como separador, CRLF e aspas; aqui
são normalizados para CSV com vírgula. NENHUM valor é alterado ou limpo:
'?', ' ' (espaço) e vazios chegam exatamente como na fonte. Tratar esses
casos é responsabilidade do silver (dbt), não da ingestão.

Nomes de arquivo são determinísticos (transactions_batch_0001.csv.gz). O
Snowpipe não recarrega um arquivo com o mesmo nome durante 14 dias; para
repetir o replay no mesmo prefixo use --run-id.

Destinos: S3 (--target s3) ou disco local (--target local, para testar
sem AWS).
"""
from __future__ import annotations

import argparse
import csv
import gzip
import io
import math
import time
from pathlib import Path
from typing import Callable, Dict, Iterator, Optional, Protocol, Tuple

import pandas as pd

SOURCE_FILES = {
    "district": "district.asc",
    "account": "account.asc",
    "client": "client.asc",
    "disposition": "disp.asc",
    "card": "card.asc",
    "loan": "loan.asc",
    "standing_order": "order.asc",
    "transactions": "trans.asc",
}
STREAM_TABLE = "transactions"
STATIC_TABLES = [name for name in SOURCE_FILES if name != STREAM_TABLE]

Tables = Dict[str, pd.DataFrame]


class Sink(Protocol):
    def put(self, table: str, filename: str, payload: bytes) -> None: ...


class LocalSink:
    """Grava em <root>/<prefix>/<tabela>/<arquivo>, espelhando a chave do S3."""

    def __init__(self, root: Path, prefix: str = "bank"):
        self.root = Path(root)
        self.prefix = prefix.strip("/")

    def put(self, table: str, filename: str, payload: bytes) -> None:
        target = self.root / self.prefix / table / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)


class S3Sink:
    """Envia para s3://<bucket>/<prefix>/<tabela>/<arquivo>."""

    def __init__(self, client, bucket: str, prefix: str = "bank"):
        self.client = client
        self.bucket = bucket
        self.prefix = prefix.strip("/")

    def key(self, table: str, filename: str) -> str:
        return f"{self.prefix}/{table}/{filename}"

    def put(self, table: str, filename: str, payload: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self.key(table, filename), Body=payload)


def load_tables(source_dir: Path) -> Tables:
    """Lê os .asc como texto puro: sem inferência de tipo e sem 'NaN'.

    Tudo continua string, igual ao que o BRONZE guarda. keep_default_na=False
    preserva '' e ' ' como estão (viram NULL ou espaço no Snowflake, e o silver
    trata os dois).
    """
    tables: Tables = {}
    for name, filename in SOURCE_FILES.items():
        tables[name] = pd.read_csv(
            Path(source_dir) / filename,
            sep=";",
            dtype=str,
            keep_default_na=False,
            encoding="utf-8-sig",
        )
    return tables


def to_gzip_csv(df: pd.DataFrame) -> bytes:
    """CSV com header, aspas só quando necessário, gzip determinístico (mtime=0)."""
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
    return gzip.compress(buffer.getvalue().encode("utf-8"), mtime=0)


def sort_transactions(df: pd.DataFrame) -> pd.DataFrame:
    """Ordem cronológica. A data é AAMMDD (1993-1998), então ordena como texto;
    o desempate usa trans_id NUMÉRICO ('9' < '10')."""
    return (
        df.assign(_k=pd.to_numeric(df["trans_id"]))
        .sort_values(["date", "_k"], kind="stable")
        .drop(columns="_k")
    )


def iter_transaction_batches(tables: Tables, batch_size: int) -> Iterator[Tuple[int, pd.DataFrame]]:
    """Gera (numero_do_lote, linhas_do_lote) em ordem cronológica."""
    if batch_size < 1:
        raise ValueError("batch_size deve ser >= 1")
    ordered = sort_transactions(tables[STREAM_TABLE])
    for number, start in enumerate(range(0, len(ordered), batch_size), start=1):
        yield number, ordered.iloc[start : start + batch_size]


def replay(
    tables: Tables,
    sink: Sink,
    batch_size: int = 50_000,
    interval_seconds: float = 0.0,
    max_batches: Optional[int] = None,
    include_static: bool = True,
    run_id: str = "",
    sleep: Callable[[float], None] = time.sleep,
    log: Callable[[str], None] = print,
) -> Dict[str, int]:
    """Executa o replay e devolve {tabela: linhas enviadas, '_files': n}."""
    if batch_size < 1:
        raise ValueError("batch_size deve ser >= 1")
    prefix = f"{run_id}_" if run_id else ""
    sent: Dict[str, int] = {"_files": 0}

    def send(table: str, filename: str, df: pd.DataFrame) -> None:
        sink.put(table, f"{prefix}{filename}", to_gzip_csv(df))
        sent[table] = sent.get(table, 0) + len(df)
        sent["_files"] += 1

    if include_static:
        for table in STATIC_TABLES:
            send(table, f"{table}_full.csv.gz", tables[table])
            log(f"[static] {table}: {len(tables[table])} linhas")

    total_batches = math.ceil(len(tables[STREAM_TABLE]) / batch_size)
    last_batch = min(total_batches, max_batches) if max_batches is not None else total_batches

    for number, batch in iter_transaction_batches(tables, batch_size):
        if number > last_batch:
            break
        send(STREAM_TABLE, f"{STREAM_TABLE}_batch_{number:04d}.csv.gz", batch)
        log(f"[batch {number:04d}] {len(batch)} transações a partir de {batch['date'].iloc[0]}")
        # Pausa entre lotes, nunca depois do último.
        if interval_seconds > 0 and number < last_batch:
            sleep(interval_seconds)

    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source-dir", default="data/raw", help="pasta com os 8 arquivos .asc do Berka")
    parser.add_argument("--target", choices=["s3", "local"], default="local")
    parser.add_argument("--bucket", help="obrigatório com --target s3")
    parser.add_argument("--prefix", default="bank")
    parser.add_argument("--local-dir", default="out", help="raiz de saída com --target local")
    parser.add_argument("--batch-size", type=int, default=50_000, help="transações por lote")
    parser.add_argument("--interval-seconds", type=float, default=0.0, help="pausa entre lotes")
    parser.add_argument("--max-batches", type=int, default=None)
    parser.add_argument("--skip-static", action="store_true", help="não reenvia tabelas cadastrais")
    parser.add_argument("--run-id", default="", help="prefixo nos nomes de arquivo para reexecutar")
    args = parser.parse_args()

    if args.target == "s3":
        if not args.bucket:
            parser.error("--bucket é obrigatório com --target s3")
        import boto3  # import tardio: o modo local não precisa de boto3

        sink: Sink = S3Sink(boto3.client("s3"), args.bucket, args.prefix)
    else:
        sink = LocalSink(Path(args.local_dir), args.prefix)

    tables = load_tables(Path(args.source_dir))
    result = replay(
        tables,
        sink,
        batch_size=args.batch_size,
        interval_seconds=args.interval_seconds,
        max_batches=args.max_batches,
        include_static=not args.skip_static,
        run_id=args.run_id,
    )
    print(f"\nConcluído: {result['_files']} arquivos enviados.")


if __name__ == "__main__":
    main()

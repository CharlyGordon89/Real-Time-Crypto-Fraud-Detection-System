import asyncio
import os
import time
from typing import Dict, List
import requests
import psycopg
from aiokafka import AIOKafkaProducer

from src.common.logging import get_logger
from src.common.config import settings

logger = get_logger("sec_filings")

TICKERS_TO_CIK: Dict[str, str] = {
    "COIN": "0001679788",
    "MSTR": "0001050446",
}

SEC_BASE = "https://data.sec.gov/submissions/CIK{cik}.json"
UA = os.getenv("SEC_USER_AGENT", "YourName your.email@example.com")

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS sec_filings (
  cik TEXT NOT NULL,
  ticker TEXT NOT NULL,
  form TEXT NOT NULL,
  filing_date DATE NOT NULL,
  accession TEXT NOT NULL,
  doc_url TEXT NOT NULL,
  PRIMARY KEY (accession)
);
"""

INSERT_SQL = """
INSERT INTO sec_filings (cik, ticker, form, filing_date, accession, doc_url)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (accession) DO NOTHING;
"""

def pg_conn():
    dsn = f"postgresql://{os.getenv('POSTGRES_USER','fraud')}:{os.getenv('POSTGRES_PASSWORD','fraud')}@" \
          f"{os.getenv('POSTGRES_HOST','postgres')}:{os.getenv('POSTGRES_PORT','5432')}/{os.getenv('POSTGRES_DB','fraud')}"
    return psycopg.connect(dsn, autocommit=True)

def list_8k_for(cik: str) -> List[dict]:
    hdr = {"User-Agent": UA, "Accept-Encoding": "gzip, deflate"}
    r = requests.get(SEC_BASE.format(cik=cik), headers=hdr, timeout=30)
    r.raise_for_status()
    j = r.json()
    filings = j.get("filings", {}).get("recent", {})
    out = []
    for form, date, acc in zip(filings.get("form", []), filings.get("filingDate", []), filings.get("accessionNumber", [])):
        if form == "8-K":
            acc_no_dashes = acc.replace("-", "")
            # primary doc is usually /Archives/edgar/data/CIK/ACCESSION/primary-document
            url = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc_no_dashes}/index.json"
            out.append({"form": form, "filing_date": date, "accession": acc, "doc_url": url})
    return out

async def run_sec_fetcher():
    broker = settings.kafka_broker
    out_topic = "sec.events"

    producer = AIOKafkaProducer(bootstrap_servers=broker, linger_ms=10)
    await producer.start()

    with pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_SQL)

    try:
        while True:
            for ticker, cik in TICKERS_TO_CIK.items():
                try:
                    filings = list_8k_for(cik)
                    if not filings:
                        continue
                    with pg_conn() as conn, conn.cursor() as cur:
                        for f in filings:
                            cur.execute(INSERT_SQL, (cik, ticker, f["form"], f["filing_date"], f["accession"], f["doc_url"]))
                            payload = {
                                "cik": cik,
                                "ticker": ticker,
                                "form": f["form"],
                                "filing_date": f["filing_date"],
                                "accession": f["accession"],
                                "doc_url": f["doc_url"],
                                "source": "sec",
                                "ts_ms": int(time.time() * 1000),
                            }
                            await producer.send_and_wait(out_topic, str(payload).encode("utf-8"))
                    logger.info("Fetched %d 8-Ks for %s", len(filings), ticker)
                except Exception as e:
                    logger.error("SEC fetch error for %s: %s", ticker, e)
            await asyncio.sleep(900)  # 15 minutes
    finally:
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(run_sec_fetcher())

"""Generate a small synthetic sample of the retail dataset, so the pipeline can run without the source data.

The output has the same folder layout, file names, columns and Parquet types as the real dataset, and it
plants the same kinds of data-quality problems the notebooks are built to handle:

  * transactions with Quantity <= 0, UnitPrice <= 0 and InvoiceDate outside 2024-2025 (1970 / 2023 / 2026)
  * guest checkouts (NULL CustomerID) and non-catalog StockCodes (POST, ADJUST, AMAZONFEE, ...)
  * duplicate and stale product rows, and stale store rows with dirty text ('southeast ', 'ATLANTA FLAGSHIP 2')
  * products without a ReorderPoint
  * sales lines returned in 2-3 separate events (the fan-out case), plus orphan returns
  * a one-off Gifts & Seasonal spike in the week of 2024-12-16 (the Chart 7 anomaly)

The numbers it produces are NOT the numbers in README.md / results/; those come from the full dataset.

Usage (from the repo root):
    python local/make_sample_data.py                        # → local/_sample_data/final_project_retail
    python local/make_sample_data.py --lines 50000 --seed 7
    python local/run_pipeline.py --src local/_sample_data/final_project_retail
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
MARKER = "_SAMPLE_DATA"  # run_pipeline.py sees this file and keeps sample exports away from app/data

CATEGORIES = {  # category: (min price, max price, return propensity)
    "Electronics Accessories": (15, 60, 1.6), "Apparel & Accessories": (12, 45, 2.2),
    "Kitchen & Dining": (8, 25, 0.8), "Garden & Outdoor": (15, 50, 0.8), "Gifts & Seasonal": (5, 25, 0.7),
    "Toys & Games": (8, 28, 0.9), "Home Décor": (6, 22, 1.0), "Pet Supplies": (10, 30, 0.6),
    "Personal Care": (6, 20, 0.6), "Food & Snacks": (3, 12, 0.2), "Health & Wellness": (8, 28, 0.7),
    "Stationery & Office": (2, 10, 0.4),
}
REGIONS = {
    "Northeast": [("Boston", "MA"), ("New York", "NY"), ("Philadelphia", "PA")],
    "Southeast": [("Atlanta", "GA"), ("Miami", "FL"), ("Charlotte", "NC")],
    "Midwest": [("Chicago", "IL"), ("Detroit", "MI"), ("Minneapolis", "MN")],
    "Southwest": [("Phoenix", "AZ"), ("Dallas", "TX"), ("Houston", "TX")],
    "West": [("Seattle", "WA"), ("Denver", "CO"), ("San Diego", "CA")],
}
STORE_TYPES = {"Standard": (15_000, 30_000), "Flagship": (40_000, 60_000), "Outlet": (20_000, 35_000), "Express": (3_000, 8_000)}
CHANNELS = ["In-Store", "Online", "Mobile App"]
CHANNEL_RETURN = {"In-Store": 0.5, "Online": 1.0, "Mobile App": 0.85}
NON_CATALOG = ["POST", "ADJUST", "AMAZONFEE", "BANK CHARGES", "M", "DOT", "C2", "PADS"]
ADJECTIVES = ["CLASSIC", "MODERN", "RETRO", "SCANDI", "BOTANICAL", "GEOMETRIC", "SPOTTY", "STAR"]
COLOURS = ["IVORY", "BLACK", "GOLD", "SILVER", "GREEN", "RED", "PINK", "BLUE"]
REASONS = ["Defective", "Wrong size/fit", "Not as described", "Changed mind", "Damaged in transit", "Late delivery"]

S = pa.large_string()
SCHEMAS = {
    "transactions": pa.schema([("InvoiceNo", S), ("StockCode", S), ("Quantity", pa.int32()),
                               ("InvoiceDate", pa.timestamp("us", tz="UTC")), ("UnitPrice", pa.float64()),
                               ("CustomerID", S), ("StoreID", S), ("Channel", S)]),
    "products": pa.schema([("StockCode", S), ("Description", S), ("Category", S), ("UnitCost", pa.float64()),
                           ("ListPrice", pa.float64()), ("ReorderPoint", pa.int32()), ("StockOnHand", pa.int32()),
                           ("IsActive", pa.bool_()), ("LastUpdated", S)]),
    "stores": pa.schema([("StoreID", S), ("StoreName", S), ("City", S), ("State", S), ("Region", S),
                         ("StoreType", S), ("SquareFeet", pa.int64()), ("OpenDate", S), ("LastUpdated", S)]),
    "returns": pa.schema([("ReturnID", S), ("OriginalInvoiceNo", S), ("StockCode", S), ("Quantity", pa.int32()),
                          ("ReturnDate", pa.timestamp("us", tz="UTC")), ("ReturnReason", S),
                          ("ReturnChannel", S), ("RefundAmount", pa.float64())]),
}


def write(df: pd.DataFrame, name: str, path: Path):
    table = pa.Table.from_pandas(df[SCHEMAS[name].names], schema=SCHEMAS[name], preserve_index=False)
    pq.write_table(table, path)


def make_stores(rng) -> tuple[pd.DataFrame, pd.DataFrame]:
    rows, n = [], 0
    for region, cities in REGIONS.items():
        for k in range(12):  # 12 stores per region → 60 stores
            city, state = cities[k % 3]
            stype = ["Standard", "Standard", "Flagship", "Outlet", "Express"][k % 5]
            n += 1
            rows.append(dict(StoreID=f"S{n:03d}", StoreName=f"{city} {stype} {k // 3 + 1}", City=city, State=state,
                             Region=region, StoreType=stype, SquareFeet=int(rng.integers(*STORE_TYPES[stype])),
                             OpenDate=str(pd.Timestamp("2010-01-01") + pd.Timedelta(days=int(rng.integers(0, 4000))))[:10],
                             LastUpdated="2024-01-02"))
    clean = pd.DataFrame(rows)
    # stale 2023 versions with the dirty text the Silver layer has to standardise and dedupe away
    stale = clean.sample(3, random_state=int(rng.integers(1e6))).copy()
    stale["StoreName"] = stale["StoreName"].str.upper()
    stale["Region"] = stale["Region"].str.lower() + " "
    stale["LastUpdated"] = "2023-06-01"
    return pd.concat([clean, stale], ignore_index=True), clean


def make_products(rng, n_skus: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    cats = list(CATEGORIES)
    codes = rng.choice(np.arange(10_000, 23_000), n_skus, replace=False)
    rows = []
    for i, code in enumerate(codes):
        cat = cats[i % len(cats)]
        lo, hi, _ = CATEGORIES[cat]
        price = round(float(rng.uniform(lo, hi))) - 0.01
        reorder = int(rng.integers(20, 150))
        # about 10% of SKUs sit at or below their reorder point
        stock = int(rng.integers(0, reorder + 1)) if rng.random() < 0.1 else int(rng.integers(reorder + 1, 800))
        suffix = rng.choice(["", "", "A", "B", "C"])
        rows.append(dict(StockCode=f"{code}{suffix}", Description=f"{rng.choice(ADJECTIVES)} {rng.choice(COLOURS)} "
                         f"{cat.split()[0].upper()} ITEM", Category=cat, UnitCost=round(price * 0.45, 2), ListPrice=price,
                         ReorderPoint=reorder, StockOnHand=stock, IsActive=True,
                         LastUpdated=str(pd.Timestamp("2024-01-01") + pd.Timedelta(days=int(rng.integers(0, 60))))[:10]))
    latest = pd.DataFrame(rows).drop_duplicates("StockCode")
    latest.loc[latest.sample(frac=0.04, random_state=int(rng.integers(1e6))).index, "ReorderPoint"] = pd.NA
    # 3 exact duplicates + 3 stale versions (older LastUpdated, different stock) for the dedupe step
    dups = latest.sample(3, random_state=int(rng.integers(1e6)))
    stale = latest.sample(3, random_state=int(rng.integers(1e6))).copy()
    stale["StockOnHand"] = stale["StockOnHand"] + 300
    stale["LastUpdated"] = "2023-12-01"
    products = pd.concat([latest, dups, stale], ignore_index=True)
    products["ReorderPoint"] = products["ReorderPoint"].astype("Int32")
    return products, latest


def random_timestamps(rng, n: int, channels: np.ndarray) -> pd.Series:
    """Dates over 2024-2025 with a Q4-weighted season; hours follow the channel (stores trade 08-21)."""
    days = pd.date_range("2024-01-01", "2025-12-31", freq="D")
    weight = np.where(days.month >= 10, 1.6, 1.0) * np.where(days.month <= 2, 0.8, 1.0)
    picked = days[rng.choice(len(days), n, p=weight / weight.sum())]
    store_hours = rng.normal(13, 3, n).clip(8, 21).astype(int)
    digital_hours = (rng.normal(20.5, 4, n) % 24).astype(int)
    hours = np.where(channels == "In-Store", store_hours, digital_hours)
    seconds = rng.integers(0, 3600, n)
    return pd.Series(picked + pd.to_timedelta(hours, "h") + pd.to_timedelta(seconds, "s")).dt.tz_localize("UTC")


def make_transactions(rng, n_lines: int, products: pd.DataFrame, stores: pd.DataFrame) -> pd.DataFrame:
    n_inv = n_lines // 2
    lines_per_inv = rng.integers(1, 4, n_inv)  # 1-3 lines per invoice → about 2 on average
    inv_channel = rng.choice(CHANNELS, n_inv, p=[0.54, 0.34, 0.12])
    inv = pd.DataFrame({"InvoiceNo": [f"INV{1_000_000 + i}" for i in range(n_inv)],
                        "Channel": inv_channel,
                        "InvoiceDate": random_timestamps(rng, n_inv, inv_channel),
                        "StoreID": rng.choice(stores["StoreID"], n_inv),
                        "CustomerID": np.where(rng.random(n_inv) < 0.2, None,
                                               [f"C{c}" for c in rng.integers(100_000, 120_000, n_inv)])})
    # one SKU at most once per invoice: (InvoiceNo, StockCode) is the line grain
    codes = products["StockCode"].to_numpy()
    sku = np.concatenate([rng.choice(codes, k, replace=False) for k in lines_per_inv])
    txn = inv.loc[inv.index.repeat(lines_per_inv)].reset_index(drop=True)
    txn["StockCode"] = sku
    txn = txn.merge(products[["StockCode", "ListPrice", "Category"]], on="StockCode", how="left")
    txn["UnitPrice"] = txn["ListPrice"]
    txn["Quantity"] = rng.choice([1, 1, 1, 2, 2, 3, 4, 6], len(txn))

    # non-catalog codes: postage, fees, adjustments (kept by Silver, NULL product columns in Gold)
    nc = rng.random(len(txn)) < 0.006
    txn.loc[nc, "StockCode"] = rng.choice(NON_CATALOG, nc.sum())
    txn.loc[nc, "UnitPrice"] = rng.uniform(1, 20, nc.sum()).round(2)
    txn.loc[nc, "Category"] = None

    # the Chart 7 anomaly: Gifts & Seasonal triples in the week of 2024-12-16
    gifts = products.loc[products["Category"] == "Gifts & Seasonal", ["StockCode", "ListPrice"]]
    n_spike = max(40, n_lines // 120)
    spike = pd.DataFrame({
        "InvoiceNo": [f"INV{1_000_000 + n_inv + i}" for i in range(n_spike)],
        "Channel": rng.choice(CHANNELS, n_spike, p=[0.6, 0.3, 0.1]),
        "InvoiceDate": (pd.Timestamp("2024-12-16", tz="UTC") + pd.to_timedelta(rng.integers(0, 7 * 24 * 60, n_spike), "min")),
        "StoreID": rng.choice(stores["StoreID"], n_spike), "CustomerID": None,
        "StockCode": rng.choice(gifts["StockCode"], n_spike), "Quantity": rng.integers(3, 9, n_spike)})
    spike["InvoiceDate"] = spike["InvoiceDate"].dt.floor("min").where(spike["Channel"] != "In-Store",
                                                                        spike["InvoiceDate"].dt.normalize() + pd.Timedelta(hours=13))
    spike = spike.merge(gifts, on="StockCode").rename(columns={"ListPrice": "UnitPrice"})
    txn = pd.concat([txn, spike], ignore_index=True)

    # rows Silver must drop: bad quantity, bad price, out-of-range dates
    bad = rng.random(len(txn))
    txn.loc[bad < 0.0035, "Quantity"] = rng.choice([0, -1, -2, -5], (bad < 0.0035).sum())
    price_bad = (bad >= 0.0035) & (bad < 0.006)
    txn.loc[price_bad, "UnitPrice"] = rng.choice([0.0, -1.0], price_bad.sum())
    date_bad = (bad >= 0.006) & (bad < 0.0068)
    txn.loc[date_bad, "InvoiceDate"] = pd.to_datetime(
        rng.choice(["1970-01-01 00:00:00", "2023-12-31 18:00:00", "2026-01-01 09:00:00"], date_bad.sum())).tz_localize("UTC")
    return txn


def make_returns(rng, txn: pd.DataFrame) -> pd.DataFrame:
    valid = txn[(txn["Quantity"] > 0) & (txn["UnitPrice"] > 0) & txn["InvoiceDate"].dt.year.between(2024, 2025)
                & txn["Category"].notna()]
    p = 0.06 * valid["Category"].map(lambda c: CATEGORIES[c][2]) * valid["Channel"].map(CHANNEL_RETURN)
    returned = valid[rng.random(len(valid)) < p]
    events = []
    for line in returned.itertuples():
        qty = int(rng.integers(1, line.Quantity + 1))
        n_events = min(qty, int(rng.choice([1, 1, 1, 1, 1, 1, 1, 1, 2, 3])))  # some lines come back in 2-3 events
        split = np.diff(np.sort(np.r_[0, rng.choice(np.arange(1, qty), n_events - 1, replace=False), qty])) \
            if n_events > 1 else [qty]
        for q in split:
            events.append(dict(OriginalInvoiceNo=line.InvoiceNo, StockCode=line.StockCode, Quantity=int(q),
                               ReturnDate=line.InvoiceDate + pd.Timedelta(hours=int(rng.integers(6, 24 * 30))),
                               ReturnChannel="In-Store" if line.Channel == "In-Store" else rng.choice(["In-Store", "Mail"]),
                               RefundAmount=round(float(q) * line.UnitPrice, 2)))
    # orphan returns: the original sale does not exist
    for i in range(max(5, len(events) // 300)):
        events.append(dict(OriginalInvoiceNo=f"INV{9_000_000 + i}", StockCode=str(rng.choice(txn["StockCode"])),
                           Quantity=1, ReturnDate=pd.Timestamp("2025-03-01", tz="UTC"), ReturnChannel="Mail",
                           RefundAmount=9.99))
    ret = pd.DataFrame(events).sort_values("ReturnDate", ignore_index=True)
    ret.insert(0, "ReturnID", [f"R{2_000_000 + i}" for i in range(len(ret))])
    ret["ReturnReason"] = rng.choice(REASONS, len(ret))
    return ret


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", default=str(ROOT / "local" / "_sample_data"), help="parent folder for final_project_retail/")
    ap.add_argument("--lines", type=int, default=24_000, help="approximate number of transaction lines")
    ap.add_argument("--skus", type=int, default=120, help="number of distinct products")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed)
    out = Path(args.out).resolve() / "final_project_retail"
    (out / "transactions").mkdir(parents=True, exist_ok=True)

    stores, stores_clean = make_stores(rng)
    products, products_latest = make_products(rng, args.skus)
    txn = make_transactions(rng, args.lines, products_latest, stores_clean)
    returns = make_returns(rng, txn)

    # one file per calendar quarter, like the source; out-of-range rows land in a random quarter file
    in_range = txn["InvoiceDate"].dt.year.between(2024, 2025)
    txn["_file"] = (txn["InvoiceDate"].dt.year.astype(str) + "_Q" + txn["InvoiceDate"].dt.quarter.astype(str)).where(
        in_range, pd.Series(rng.choice([f"{y}_Q{q}" for y in (2024, 2025) for q in range(1, 5)], len(txn))))
    txn = txn.sort_values(["InvoiceDate", "InvoiceNo"], ignore_index=True)
    for q, part in txn.groupby("_file"):
        write(part, "transactions", out / "transactions" / f"transactions_{q}.parquet")
    write(products, "products", out / "products.parquet")
    write(stores, "stores", out / "stores.parquet")
    write(returns, "returns", out / "returns.parquet")
    (out / MARKER).write_text("Synthetic sample generated by local/make_sample_data.py; not the real dataset.\n")

    shown = out.relative_to(Path.cwd()) if out.is_relative_to(Path.cwd()) else out
    print(f"Sample data written to {shown}")
    print(f"  transactions {len(txn):,} lines in 8 files · products {len(products)} rows ({len(products_latest)} SKUs) "
          f"· stores {len(stores)} rows (60 stores) · returns {len(returns):,} events")
    print(f"Next: python local/run_pipeline.py --src {shown}")


if __name__ == "__main__":
    main()

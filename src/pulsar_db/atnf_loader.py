from __future__ import annotations

import json
from typing import Any, Iterable

import pandas as pd
from psrqpy import QueryATNF


ATNF_QUERY_PARAMS = ["NAME", "PSRJ", "RAJ", "DECJ", "DM", "PEPOCH", "F0", "F1"]


def _clean_scalar(value: Any) -> Any:
    try:
        if pd.isna(value):
            return None
    except Exception:
        pass

    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass

    return value


def _unique_keep_order(values: Iterable[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()

    for value in values:
        if value not in seen:
            seen.add(value)
            out.append(value)

    return out


def candidate_atnf_names(raw_name: str) -> list[str]:
    """
    Generate likely ATNF identifiers for names like:
      - 0301+19
      - B0301+19
      - J0304+1932
    """
    name = str(raw_name).strip()
    if not name:
        return []

    candidates = [name]

    if name[0] in {"B", "J"} and len(name) > 1:
        candidates.append(name[1:])
    elif name[0].isdigit():
        candidates.append(f"B{name}")
        candidates.append(f"J{name}")

    return _unique_keep_order(candidates)


def _query_to_dataframe(query: QueryATNF) -> pd.DataFrame:
    if hasattr(query, "pandas"):
        df = query.pandas.copy()
        if isinstance(df, pd.DataFrame):
            return df

    if hasattr(query, "table"):
        table = query.table
        if hasattr(table, "to_pandas"):
            return table.to_pandas()
        return pd.DataFrame(table)

    raise RuntimeError("Unable to extract pandas DataFrame from QueryATNF result")


def _normalize_identifier(value: Any) -> str | None:
    if value is None:
        return None

    s = str(value).strip()
    if not s:
        return None

    return s.upper()


def _row_identifiers(row: pd.Series) -> set[str]:
    identifiers: set[str] = set()

    for key in ("NAME", "PSRJ"):
        value = row.get(key)
        norm = _normalize_identifier(value)
        if norm is None:
            continue

        identifiers.add(norm)
        if norm.startswith(("B", "J")) and len(norm) > 1:
            identifiers.add(norm[1:])

    return identifiers


def _score_row_for_raw_name(row: pd.Series, raw_name: str) -> tuple[int, int]:
    """
    Higher is better.
    """
    raw_norm = _normalize_identifier(raw_name)
    if raw_norm is None:
        return (0, 0)

    candidates = {_normalize_identifier(x) for x in candidate_atnf_names(raw_name)}
    candidates.discard(None)

    row_name = _normalize_identifier(row.get("NAME"))
    row_psrj = _normalize_identifier(row.get("PSRJ"))
    row_ids = _row_identifiers(row)

    exact_name = int(row_name in candidates)
    exact_psrj = int(row_psrj in candidates)
    any_overlap = int(bool(row_ids.intersection(candidates)))

    return (exact_name + exact_psrj, any_overlap)


def fetch_atnf_dataframe(raw_names: Iterable[str]) -> pd.DataFrame:
    """
    Query ATNF and return one matched row per input raw name.

    Returned columns:
      RAW_NAME, NAME, PSRJ, RAJ, DECJ, DM, PEPOCH, F0, F1
    """
    raw_names_clean = _unique_keep_order(
        [str(x).strip() for x in raw_names if str(x).strip()]
    )

    if not raw_names_clean:
        return pd.DataFrame(columns=["RAW_NAME", *ATNF_QUERY_PARAMS])

    expanded_names = _unique_keep_order(
        candidate
        for raw_name in raw_names_clean
        for candidate in candidate_atnf_names(raw_name)
    )

    query = QueryATNF(
        params=ATNF_QUERY_PARAMS,
        psrs=expanded_names,
    )

    df = _query_to_dataframe(query).copy()
    if df.empty:
        return pd.DataFrame(columns=["RAW_NAME", *ATNF_QUERY_PARAMS])

    df.columns = [str(c).upper() for c in df.columns]

    for col in ATNF_QUERY_PARAMS:
        if col not in df.columns:
            df[col] = None

    for col in df.columns:
        df[col] = df[col].map(_clean_scalar)

    matched_rows: list[dict[str, Any]] = []

    for raw_name in raw_names_clean:
        candidate_scores: list[tuple[tuple[int, int], int]] = []

        for idx, row in df.iterrows():
            score = _score_row_for_raw_name(row, raw_name)
            if score[1] > 0:
                candidate_scores.append((score, idx))

        if not candidate_scores:
            continue

        candidate_scores.sort(reverse=True)
        best_idx = candidate_scores[0][1]
        best_row = df.loc[best_idx]

        matched_row = {"RAW_NAME": raw_name}
        for col in ATNF_QUERY_PARAMS:
            matched_row[col] = best_row.get(col)

        matched_rows.append(matched_row)

    result = pd.DataFrame(matched_rows)
    if result.empty:
        return pd.DataFrame(columns=["RAW_NAME", *ATNF_QUERY_PARAMS])

    return result[["RAW_NAME", *ATNF_QUERY_PARAMS]].copy()


def build_pulsar_rows_from_atnf(df_atnf: pd.DataFrame) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []

    for _, row in df_atnf.iterrows():
        canonical_name = row.get("NAME") or row.get("RAW_NAME")
        if not isinstance(canonical_name, str) or not canonical_name.strip():
            continue

        canonical_name = canonical_name.strip()
        psrj = row.get("PSRJ")
        psrb = canonical_name if canonical_name.startswith("B") else None

        rows.append(
            {
                "name": canonical_name,
                "psrj": psrj,
                "psrb": psrb,
            }
        )

    return rows


def build_ephemeris_rows_from_atnf(
    df_atnf: pd.DataFrame,
    pulsar_id_by_name: dict[str, int],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []

    for _, row in df_atnf.iterrows():
        canonical_name = row.get("NAME") or row.get("RAW_NAME")
        if not isinstance(canonical_name, str):
            continue

        pulsar_id = pulsar_id_by_name.get(canonical_name)
        if pulsar_id is None:
            continue

        par_raw = json.dumps(
            {
                "NAME": row.get("NAME"),
                "PSRJ": row.get("PSRJ"),
                "RAJ": row.get("RAJ"),
                "DECJ": row.get("DECJ"),
                "DM": row.get("DM"),
                "PEPOCH": row.get("PEPOCH"),
                "F0": row.get("F0"),
                "F1": row.get("F1"),
            },
            ensure_ascii=False,
        )

        rows.append(
            {
                "pulsar_id": int(pulsar_id),
                "pepoch": row.get("PEPOCH"),
                "f0": row.get("F0"),
                "f1": row.get("F1"),
                "dm": row.get("DM"),
                "raj_str": row.get("RAJ"),
                "decj_str": row.get("DECJ"),
                "raj_deg": None,
                "decj_deg": None,
                "units": None,
                "source": "ATNF",
                "par_raw": par_raw,
            }
        )

    return rows
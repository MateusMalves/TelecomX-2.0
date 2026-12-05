"""TelecomX 2.0 — Streamlit dashboard (reads the gold layer only).

Run after the ETL:
    python -m src.etl
    streamlit run app.py

Every rate is shown with its denominator (churned / customers), and
the fiber recommendation is computed from the cross aggregation
``churn_by_internet_security_support`` — not asserted from the
one-dimensional tables.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent
GOLD = ROOT / "data" / "gold"

TABLES = {
    "Contrato": "churn_by_contract",
    "Pagamento": "churn_by_payment_method",
    "Internet": "churn_by_internet_service",
    "Tempo de casa": "churn_by_tenure_band",
    "Mensalidade": "churn_by_monthly_band",
}
CROSS_TABLE = "churn_by_internet_security_support"
DIMENSION_COLUMNS = ["dimension", "customers", "churned", "churn_rate"]
CROSS_COLUMNS = [
    "internet_service",
    "online_security",
    "tech_support",
    "customers",
    "churned",
    "churn_rate",
]
SUMMARY_KEYS = {
    "customers",
    "churned",
    "churn_rate",
    "avg_monthly_charges",
}
# Bands have a natural order; sorting them by churn rate would hide it.
CATEGORY_ORDER = {
    "churn_by_tenure_band": ["0-12", "13-24", "25-48", "49-72"],
    "churn_by_monthly_band": ["<35", "35-65", "65-90", ">90"],
}
LABELS = {
    "dimension": "Categoria",
    "internet_service": "Internet",
    "online_security": "OnlineSecurity",
    "tech_support": "TechSupport",
    "customers": "Clientes",
    "churned": "Evadidos",
    "churn_rate": "Churn",
}


class GoldDataError(RuntimeError):
    """Raised when the gold layer is missing, invalid or incomplete."""


def format_percent(rate: float) -> str:
    return f"{rate:.1%}"


def format_currency(value: float) -> str:
    return f"US$ {value:,.2f}"


def _validate_frame(df: pd.DataFrame, expected: list[str], name: str) -> pd.DataFrame:
    missing = [c for c in expected if c not in df.columns]
    if missing:
        raise GoldDataError(
            f"Tabela gold '{name}' incompleta: faltam colunas {missing}. "
            "Rode `python -m src.etl` para regenerar a camada gold."
        )
    if df.empty:
        raise GoldDataError(
            f"Tabela gold '{name}' está vazia. "
            "Rode `python -m src.etl` para regenerar a camada gold."
        )
    return df


def load_table(gold_dir: Path, name: str) -> pd.DataFrame:
    """Load one gold table (Parquet preferred, CSV fallback)."""
    expected = CROSS_COLUMNS if name == CROSS_TABLE else DIMENSION_COLUMNS
    for suffix, reader in ((".parquet", pd.read_parquet), (".csv", pd.read_csv)):
        path = Path(gold_dir) / f"{name}{suffix}"
        if path.exists():
            try:
                df = reader(path)
            except Exception as exc:  # corrupt file, wrong format, ...
                raise GoldDataError(
                    f"Não foi possível ler '{path.name}': {exc}. "
                    "Rode `python -m src.etl` para regenerar a camada gold."
                ) from exc
            return _validate_frame(df, expected, name)
    raise GoldDataError(
        f"Tabela gold '{name}' não encontrada em {gold_dir}. "
        "Rode `python -m src.etl` primeiro."
    )


def load_summary(gold_dir: Path) -> dict:
    path = Path(gold_dir) / "summary.json"
    if not path.exists():
        raise GoldDataError(
            "Gold layer não encontrada (summary.json ausente). "
            "Rode `python -m src.etl` primeiro."
        )
    try:
        summary = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise GoldDataError(
            f"summary.json inválido: {exc}. "
            "Rode `python -m src.etl` para regenerar a camada gold."
        ) from exc
    if not isinstance(summary, dict) or not SUMMARY_KEYS <= set(summary):
        raise GoldDataError(
            "summary.json incompleto: faltam chaves "
            f"{sorted(SUMMARY_KEYS - set(summary))}. "
            "Rode `python -m src.etl` para regenerar a camada gold."
        )
    return summary


def order_categories(df: pd.DataFrame, table: str) -> pd.DataFrame:
    """Natural band order where one exists, churn-rate order otherwise."""
    order = CATEGORY_ORDER.get(table)
    if not order:
        return df.sort_values(
            ["churn_rate", "dimension"], ascending=[False, True]
        ).reset_index(drop=True)
    ranked = df.assign(_rank=df["dimension"].map({v: i for i, v in enumerate(order)}))
    return ranked.sort_values("_rank").drop(columns="_rank").reset_index(drop=True)


def display_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Human-readable copy: percent rates, counts kept alongside."""
    out = df.copy()
    out["churn_rate"] = out["churn_rate"].map(format_percent)
    return out.rename(columns=LABELS)


def fiber_finding(cross: pd.DataFrame) -> str:
    """Recommendation text computed from the cross aggregation."""
    _validate_frame(cross, CROSS_COLUMNS, CROSS_TABLE)
    top = cross.loc[cross["churn_rate"].idxmax()]
    fiber = cross[
        (cross["internet_service"] == "Fiber optic")
        & (cross["online_security"] == "No")
        & (cross["tech_support"] == "No")
    ]
    if fiber.empty:
        return (
            "A agregação cruzada não contém clientes Fiber optic sem "
            "OnlineSecurity/TechSupport, então nenhuma recomendação "
            "sobre esse perfil pode ser feita a partir destes dados."
        )
    row = fiber.iloc[0]
    is_top = (
        top["internet_service"] == "Fiber optic"
        and top["online_security"] == "No"
        and top["tech_support"] == "No"
    )
    ranking = (
        "o perfil de maior churn da tabela cruzada"
        if is_top
        else ("um perfil de churn elevado na tabela cruzada")
    )
    return (
        f"**Fibra óptica sem OnlineSecurity e sem TechSupport** é "
        f"{ranking}: {format_percent(row['churn_rate'])} "
        f"({int(row['churned']):,} de {int(row['customers']):,} clientes) "
        "— cross-selling de proteção e suporte para esse grupo."
    )


def main() -> None:
    st.set_page_config(page_title="TelecomX 2.0 — Churn", layout="wide")
    st.title("TelecomX 2.0 — Churn de clientes")
    st.caption(
        "Gold layer gerada pelo ETL local (`python -m src.etl`). "
        "Dados fictícios, para fins educacionais. Taxas sempre "
        "acompanhadas dos denominadores (evadidos / clientes)."
    )

    try:
        summary = load_summary(GOLD)
        tables = {label: load_table(GOLD, name) for label, name in TABLES.items()}
        cross = load_table(GOLD, CROSS_TABLE)
    except GoldDataError as exc:
        st.error(str(exc))
        st.stop()
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Clientes", f"{summary['customers']:,}")
    c2.metric("Evadidos", f"{summary['churned']:,}")
    c3.metric(
        "Taxa de churn",
        format_percent(summary["churn_rate"]),
        help=f"{summary['churned']:,} de {summary['customers']:,} clientes",
    )
    c4.metric("Mensalidade média", format_currency(summary["avg_monthly_charges"]))

    labels = [*TABLES, "Fibra x proteção"]
    for tab, label in zip(st.tabs(labels), labels, strict=True):
        with tab:
            if label == "Fibra x proteção":
                ordered = cross.sort_values(
                    ["churn_rate", "internet_service"],
                    ascending=[False, True],
                ).reset_index(drop=True)
                st.dataframe(display_frame(ordered), use_container_width=True)
                st.caption(
                    "internet_service x online_security x tech_support, "
                    "ordenado por taxa de churn."
                )
                continue
            df = order_categories(tables[label], TABLES[label])
            st.bar_chart(df.set_index("dimension")["churn_rate"])
            st.dataframe(display_frame(df), use_container_width=True)

    st.subheader("O que isso significa")
    st.markdown(
        "- **Contrato mensal** tem a maior taxa de churn — fidelização "
        "para planos de 1-2 anos é a alavanca principal.\n"
        "- **Electronic check** concentra evasão — revisar cobrança e "
        "oferta de débito automático.\n"
        f"- {fiber_finding(cross)}\n"
        "- Churn cai com o tempo de casa: os primeiros 12 meses são o "
        "período crítico de retenção."
    )


if __name__ == "__main__":
    main()

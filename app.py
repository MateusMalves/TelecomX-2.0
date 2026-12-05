"""TelecomX 2.0 — Streamlit dashboard (reads the gold layer only).

Run after the ETL:
    python -m src.etl
    streamlit run app.py
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent
GOLD = ROOT / "data" / "gold"


@st.cache_data
def load_gold(name: str) -> pd.DataFrame:
    path = GOLD / f"{name}.parquet"
    if not path.exists():
        path = GOLD / f"{name}.csv"
    return pd.read_parquet(path) if path.suffix == ".parquet" else pd.read_csv(path)


def main() -> None:
    st.set_page_config(page_title="TelecomX 2.0 — Churn", layout="wide")
    st.title("TelecomX 2.0 — Churn de clientes")
    st.caption(
        "Gold layer gerada pelo ETL local (`python -m src.etl`). "
        "Dados fictícios, para fins educacionais."
    )

    summary_path = GOLD / "summary.json"
    if not summary_path.exists():
        st.warning("Gold layer não encontrada. Rode `python -m src.etl` primeiro.")
        st.stop()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Clientes", f"{summary['customers']:,}")
    c2.metric("Evadidos", f"{summary['churned']:,}")
    c3.metric("Taxa de churn", f"{summary['churn_rate']:.1%}")
    c4.metric("Mensalidade média", f"US$ {summary['avg_monthly_charges']:.2f}")

    tabs = st.tabs(
        ["Contrato", "Pagamento", "Internet", "Tempo de casa", "Mensalidade"]
    )
    tables = {
        "Contrato": "churn_by_contract",
        "Pagamento": "churn_by_payment_method",
        "Internet": "churn_by_internet_service",
        "Tempo de casa": "churn_by_tenure_band",
        "Mensalidade": "churn_by_monthly_band",
    }
    for tab, label in zip(tabs, tables):
        with tab:
            df = load_gold(tables[label])
            st.bar_chart(df.set_index("dimension")["churn_rate"])
            st.dataframe(
                df.assign(churn_rate=(df["churn_rate"] * 100).round(1)),
                use_container_width=True,
            )

    st.subheader("O que isso significa")
    st.markdown(
        "- **Contrato mensal** tem a maior taxa de churn — fidelização para "
        "planos de 1–2 anos é a alavanca principal.\n"
        "- **Electronic check** concentra evasão — revisar cobrança e oferta "
        "de débito automático.\n"
        "- **Fibra óptica sem OnlineSecurity/TechSupport** é o perfil de "
        "maior risco — cross-selling de proteção e suporte.\n"
        "- Churn cai com o tempo de casa: os primeiros 12 meses são o "
        "período crítico de retenção."
    )


if __name__ == "__main__":
    main()

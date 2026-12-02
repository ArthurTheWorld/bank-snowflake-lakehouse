#!/usr/bin/env python
"""Treina e avalia SEM conta Snowflake, lendo o banco de demonstração do dashboard.

  python dashboard/build_demo_db.py --source-dir <pasta .asc>      # gera demo/bank_demo.duckdb
  python ml/train_local.py --duckdb demo/bank_demo.duckdb --out docs/ML_REPORT.md

Escreve um relatório com os números REAIS, inclusive quando o modelo não vence o baseline.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

import risk_model as rm


def render_report(rep: dict, chosen: str) -> str:
    cv = rep["cv"]
    lines = [
        "# Relatório do modelo de risco de calote (gerado por `ml/train_local.py`)",
        "",
        f"Empréstimos: **{rep['n_loans']}** · maus (B ou D): **{rep['n_bad']}** ({rep['bad_rate']:.1%}).",
        "Predições **fora da amostra** (validação cruzada 5x5); intervalos por bootstrap (95%).",
        "",
        "| Modelo | AUC | IC 95% | PR-AUC | Maus nos 20% mais arriscados | Δ AUC vs. condições do contrato (IC 95%) |",
        "|---|---:|---|---:|---:|---|",
    ]
    for name, r in cv.items():
        delta = "—" if "delta" not in r else f"{r['delta']:+.3f} [{r['delta_low']:+.3f}; {r['delta_high']:+.3f}]"
        lines.append(f"| `{name}` | {r['auc']:.3f} | [{r['auc_low']:.3f}; {r['auc_high']:.3f}] | "
                     f"{r['pr_auc']:.3f} | {r['capture_top20']:.0%} | {delta} |")
    t = rep["temporal_auc"]
    lines += [
        "",
        f"Teste temporal (treina nos 75% mais antigos, testa nos {rep['temporal_test_rows']} mais novos, "
        f"com apenas **{rep['temporal_test_bad']}** maus): "
        + ", ".join(f"`{k}` {('%.3f' % v) if v is not None else 'n/d'}" for k, v in t.items()) + ".",
        "",
        f"Modelo escolhido: **`{chosen}`**. "
        + ("O modelo completo **agrega sinal** sobre as condições do contrato (IC da diferença acima de zero)."
           if cv.get(chosen, {}).get("adds_signal_over_terms") else
           "Nenhum modelo com histórico da conta superou, com folga estatística, as condições do contrato: "
           "a conclusão honesta é que esses dados não sustentam mais que isso."),
        "",
        "Limites: poucos maus, rótulo C (em andamento) tratado como bom, intervalos largos.",
    ]
    return "\n".join(lines) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--duckdb", required=True)
    ap.add_argument("--out", default="docs/ML_REPORT.md")
    ap.add_argument("--boot", type=int, default=1000)
    args = ap.parse_args()
    con = duckdb.connect(args.duckdb, read_only=True)
    df = con.execute("select * from GOLD_RAW.ml_loan_features").df()
    con.close()
    rep = rm.evaluate(df, n_boot=args.boot)
    chosen = rm.best_model_name(rep)
    text = render_report(rep, chosen)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()

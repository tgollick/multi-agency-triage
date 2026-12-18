import argparse
from pathlib import Path

from pipelines.bronze import run_bronze_ingestion
from pipelines.entity_resolution import run_entity_resolution
from pipelines.silver import run_silver_layer
from pipelines.spark import spark_session


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pipelines", description="Multi-Agency Triage ETL"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    bronze_p = sub.add_parser("bronze", help="Run bronze ingestion and quarantine")
    bronze_p.add_argument(
        "--batch-id", required=True, help="Batch date token, e.g. 20261213"
    )
    bronze_p.add_argument("--raw-dir", type=Path, required=True)
    bronze_p.add_argument("--bronze-dir", type=Path, required=True)

    silver_p = sub.add_parser(
        "silver", help="Run silver transformations and deduplication"
    )
    silver_p.add_argument(
        "--batch-id", required=True, help="Batch date token, e.g. 20261213"
    )
    silver_p.add_argument(
        "--bronze-dir",
        type=Path,
        required=True,
    )
    silver_p.add_argument("--silver-dir", type=Path, required=True)

    gold_p = sub.add_parser("resolve", help="Run gold entity resolution")
    gold_p.add_argument(
        "--batch-id", required=True, help="Batch date token, e.g. 20261213"
    )
    gold_p.add_argument("--silver-dir", required=True, type=Path)
    gold_p.add_argument("--gold-dir", required=True, type=Path)
    gold_p.add_argument(
        "--min-confidence",
        type=float,
        default=0.80,
        help="Minimum confidence threshold for auto-merge (default: 0.80)",
    )

    return parser


def main() -> None:
    args = build_parser().parse_args()

    if args.command == "bronze":
        with spark_session(app_name=f"bronze-{args.batch_id}") as spark:
            audits = run_bronze_ingestion(
                spark,
                raw_dir=args.raw_dir,
                bronze_dir=args.bronze_dir,
                batch_id=args.batch_id,
            )

        print(f"\nBronze Row Accounting (batch_id={args.batch_id})")
        print("-" * 72)
        print(
            f"{'Source':<18} {'Raw':>6} {'Valid':>7} {'Quarantined':>12} {'Corrupt %':>10} {'Balanced':>10}"
        )
        print("-" * 72)
        for a in audits:
            print(
                f"{a.source_system:<18} {a.raw_count:>6} {a.valid_count:>7} "
                f"{a.quarantined_count:>12} {a.corrupt_radio:>9.1%} {a.balanced!s:>10}"
            )
        print("-" * 72)

    elif args.command == "silver":
        with spark_session(app_name=f"silver-{args.batch_id}") as spark:
            audits = run_silver_layer(
                spark,
                bronze_dir=args.bronze_dir,
                silver_dir=args.silver_dir,
                batch_id=args.batch_id,
            )

        print(f"\nSilver Row Accounting (batch_id={args.batch_id})")
        print("-" * 72)
        print(
            f"{'Source':<18} {'Bronze':>8} {'Silver':>8} {'Collapsed':>11} {'DQ Flagged':>12} {'DQ %':>9}"
        )
        print("-" * 72)
        for a in audits:
            dq_pct = (a.flagged_dq_rows / a.silver_count) if a.silver_count else 0.0
            print(
                f"{a.source_system:<18} {a.bronze_count:>8} {a.silver_count:>8} "
                f"{a.duplicated_collapsed:>11} {a.flagged_dq_rows:>12} {dq_pct:>8.1%}"
            )
        tot_bronze = sum(a.bronze_count for a in audits)
        tot_silver = sum(a.silver_count for a in audits)
        tot_collapsed = sum(a.duplicated_collapsed for a in audits)
        tot_flagged = sum(a.flagged_dq_rows for a in audits)
        tot_dq_pct = (tot_flagged / tot_silver) if tot_silver else 0.0
        print("-" * 72)
        print(
            f"{'TOTAL':<18} {tot_bronze:>8} {tot_silver:>8} "
            f"{tot_collapsed:>11} {tot_flagged:>12} {tot_dq_pct:>8.1%}"
        )
        print("-" * 72)

    elif args.command == "resolve":
        with spark_session(app_name=f"resolve-{args.batch_id}") as spark:
            audit = run_entity_resolution(
                spark,
                silver_dir=args.silver_dir,
                gold_dir=args.gold_dir,
                batch_id=args.batch_id,
                min_confidence=args.min_confidence,
            )

        total_edges = audit.auto_merged_edges + audit.review_queue_edges
        multi_mention_people = audit.unique_people - audit.singleton_count

        print(
            f"\nEntity Resolution Summary "
            f"(batch_id={args.batch_id}, min_conf={args.min_confidence:.2f})"
        )
        print("-" * 56)
        print(f"{'Total person mentions':<36} {audit.total_mentions:>18,}")
        print(f"{'Unique resolved people':<36} {audit.unique_people:>18,}")
        print(f"{'  - Multi-mention clusters':<36} {multi_mention_people:>18,}")
        print(f"{'  - Singletons (unlinked)':<36} {audit.singleton_count:>18,}")
        print(
            f"{'Multi-agency people (2+ agencies)':<36} {audit.multi_agency_people:>18,}"
        )
        print("-" * 56)
        print(f"{'Total candidate match edges':<36} {total_edges:>18,}")
        print(f"{'  - Auto-merged edges':<36} {audit.auto_merged_edges:>18,}")
        print(f"{'  - Review queue edges':<36} {audit.review_queue_edges:>18,}")
        print("-" * 56)


if __name__ == "__main__":
    main()

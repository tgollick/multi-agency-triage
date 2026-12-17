import argparse
from pathlib import Path

from pipelines.bronze import run_bronze_ingestion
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

    if args.command == "silver":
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
            f"{'Source':<18} {'Bronze':>6} {'Silver':>7} {'Collapsed':>12} {'DQ Flagged':>12}"
        )
        print("-" * 72)
        for a in audits:
            print(
                f"{a.source_system:<18} {a.bronze_count:>6} {a.silver_count:>7} "
                f"{a.duplicated_collapsed:>12} {a.flagged_dq_rows:>12}"
            )
        print("-" * 72)


if __name__ == "__main__":
    main()

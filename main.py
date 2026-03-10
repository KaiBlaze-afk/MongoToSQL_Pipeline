import sys
from modules.config import MONGO_CONFIG, MYSQL_CONFIG
from modules.pipeline import run
import rec as reconciliation

def _ask(prompt: str, default: str) -> str:
    value = input(f"  {prompt} [{default}]: ").strip()
    return value if value else default

def _hr():
    print("  " + "─" * 60)

def main():
    args      = sys.argv[1:]
    source_db = args[0] if len(args) >= 1 else None
    target_db = args[1] if len(args) >= 2 else None

    print()
    print("  ╔══════════════════════════════════════════════════════════╗")
    print("  ║          MongoDB → MySQL Migration Pipeline              ║")
    print("  ╚══════════════════════════════════════════════════════════╝")
    print()

    if not source_db:
        source_db = _ask("Source MongoDB database", MONGO_CONFIG["database"])
    else:
        print(f"  Source DB : {source_db}")

    if not target_db:
        target_db = _ask("Target MySQL database ", MYSQL_CONFIG["database"])
    else:
        print(f"  Target DB : {target_db}")

    _hr()
    
    print("  Load type:")
    print("    1) Incremental  — only process changed documents  [default]")
    print("    2) Full         — drop target DB and reload everything")
    print()
    load_choice = _ask("Choose", "1")

    if load_choice not in ("1", "2"):
        print("  Invalid choice. Defaulting to incremental.")
        load_choice = "1"

    _hr()
    
    collections = None   

    if load_choice == "1":
        print("  Collections to run incrementally.")
        print("  Enter comma-separated names, or press Enter for ALL:")
        print()
        col_input = _ask("Collections", "all").strip()

        if col_input.lower() != "all" and col_input:
            collections = [c.strip() for c in col_input.split(",") if c.strip()]
            print(f"\n  Will run incremental on: {collections}")
        else:
            print("\n  Will run incremental on: all collections")
    
    if load_choice == "2":
        print(f"\n  WARNING: This will DROP and recreate the MySQL database")
        print(f"           '{target_db}' and reload all data from scratch.")
        print()
        confirm = _ask("Type 'yes' to confirm", "no")
        if confirm.lower() != "yes":
            print("\n  Aborted.")
            return

    _hr()
    print()
    
    run(
        source_db=source_db,
        target_db=target_db,
        mode="full" if load_choice == "2" else "incremental",
        collections=collections,
    )

    reconciliation.run(
        source_db=source_db,
        target_db=target_db,
        collections=collections,   
    )

if __name__ == "__main__":
    main()
# =============================================================================
# main.py — Entry point
#
# Usage:
#   python main.py                              # uses databases in config.py
#   python main.py source_db                    # override source DB only
#   python main.py source_db target_db          # override both
# =============================================================================

import sys
from modules.pipeline import run

if __name__ == "__main__":
    args = sys.argv[1:]
    source_db = args[0] if len(args) >= 1 else None
    target_db = args[1] if len(args) >= 2 else None
    run(source_db=source_db, target_db=target_db)

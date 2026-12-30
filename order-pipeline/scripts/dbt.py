"""Step 5. Run dbt with the passwords of .env and the right folders.

python -m scripts.dbt build          same as: dbt build --project-dir dbt --profiles-dir dbt
python -m scripts.dbt docs generate
"""
import sys

from dbt.cli.main import dbtRunner

from source.settings import ROOT          # importing it reads .env

if __name__ == "__main__":
    folder = str(ROOT / "dbt")
    result = dbtRunner().invoke([*(sys.argv[1:] or ["build"]), "--project-dir", folder, "--profiles-dir", folder])
    sys.exit(0 if result.success else 1)

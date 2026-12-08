"""Auditoria estática de segurança e estrutura do repositório lakehouse-asteroides."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REQUIRED_FILES = [
    "databricks.yml",
    "README.md",
    "LICENSE",
    ".gitignore",
    "notebooks/bronze_ingestao.ipynb",
    "notebooks/03_silver.ipynb",
    "notebooks/04_gold.ipynb",
]

# Padrão de chaves de API literais (ex: NASA keys de 40 caracteres alfanuméricos)
SECRET_PATTERN = re.compile(r'["\'][A-Za-z0-9]{35,45}["\']')

def main() -> None:
    missing = [f for f in REQUIRED_FILES if not (ROOT / f).exists()]
    if missing:
        raise SystemExit(f"Ficheiros obrigatórios ausentes: {missing}")

    leaks = []
    for path in ROOT.rglob("*"):
        if path.is_file() and ".git" not in path.parts and path.suffix in {".py", ".ipynb", ".yml", ".md"}:
            content = path.read_text(encoding="utf-8", errors="ignore")
            if SECRET_PATTERN.search(content):
                leaks.append(str(path.relative_to(ROOT)))

    if leaks:
        raise SystemExit(f"Possível segredo literal encontrado em: {leaks}")

    print("✓ Estrutura do bundle validada e zero segredos expostos no repositório.")

if __name__ == "__main__":
    main()
"""Grammar smoke check with PostgreSQL ECPG. Does not bind parameters or run SQL."""
import ast
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from lagscope.store import ACTIVE, CLAIM, FENCE, JOB_COLUMNS, SQL

VALUES = {"ACTIVE": ACTIVE, "FENCE": FENCE, "JOB_COLUMNS": JOB_COLUMNS, "name": "rca_check"}


def statement(node: ast.expr) -> str:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return statement(node.left) + statement(node.right)
    if isinstance(node, ast.JoinedStr):
        return "".join(statement(part) for part in node.values)
    if isinstance(node, ast.FormattedValue) and isinstance(node.value, ast.Name):
        return VALUES[node.value.id]
    if isinstance(node, ast.Name) and node.id == "CLAIM":
        return CLAIM
    raise ValueError(ast.unparse(node))


def check() -> None:
    queries = [s for f in sorted(SQL.glob("0*.sql")) for s in "\n".join(
        line for line in f.read_text().splitlines() if not line.lstrip().startswith("--")
    ).strip().rstrip(";").split(";")]
    for path in [SQL.parent / "store.py", Path(__file__).with_name("db.py")]:
        for n in ast.walk(ast.parse(path.read_text())):
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "execute":
                if isinstance(n.args[0], ast.Call):  # migration file above
                    continue
                query = statement(n.args[0])
                if len(n.args) > 1 and isinstance(n.args[1], ast.Tuple):
                    count = sum(3 if isinstance(item, ast.Starred) else 1 for item in n.args[1].elts)
                    assert query.count("%s") == count, query
                queries.append(query)
    with TemporaryDirectory() as folder:
        pgc = Path(folder) / "check.pgc"
        pgc.write_text("void check(void) {\n" + "\n".join(
            "EXEC SQL " + q.replace("%s", "NULL").strip().replace("\n", " ") + ";" for q in queries
        ) + "\n}\n")
        subprocess.run(["ecpg", str(pgc)], check=True)
    print(f"ECPG accepted {len(queries)} statements. No server, data, or query plan checked.")


if __name__ == "__main__":
    check()

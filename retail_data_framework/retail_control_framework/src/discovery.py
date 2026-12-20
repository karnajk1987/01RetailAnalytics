from src.schema.schema_registry import registered_table


def discover_tables(dbutils, root, batch_id):
    """Find raw/<source>/<table>/id=<batch_id>/, one level at a time."""
    matches = []
    for folder in dbutils.fs.ls(root):
        if not folder.isDir():
            continue
        table_name = folder.name.rstrip("/")
        for child in dbutils.fs.ls(folder.path):
            if child.isDir() and child.name.rstrip("/") == f"id={batch_id}":
                registered_table(table_name)
                matches.append(table_name)
    if not matches:
        raise ValueError(f"No table folder contains id={batch_id}")
    return sorted(set(matches))

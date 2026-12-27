"""Plan checks limited to the Atlas job's private database services."""
import json
import os
import subprocess


def explain(postgres):
    table = "data.records" if postgres else "data_records"
    columns = "engine_id, namespace, scope_type, scope_id, record_key, payload, payload_version, revision"
    source = "generate_series(1,1000) AS series(seq)" if postgres else "seq_1_to_1000"
    prefix = "EXPLAIN (FORMAT JSON)" if postgres else "EXPLAIN FORMAT=JSON"
    where = "engine_id='engine' AND namespace='records' AND scope_type='tenant' AND scope_id='one'"
    command = ["psql", "-XqAt", "-h", "127.0.0.1", "-U", "qa", "-d", "zubrium_atlas_qa", "-v", "ON_ERROR_STOP=1"] if postgres else [
        "docker", "exec", "-i", "-e", "MYSQL_PWD", os.environ["MARIA_ID"], "mariadb",
        "-uqa", "-NBr", "zubrium_atlas_qa"]
    for name, fields, predicate in [
        ("get", "payload", "record_key='key-000500'"),
        ("page", "record_key", "record_key>'key-000500' ORDER BY record_key LIMIT 50"),
    ]:
        sql = f"""
        START TRANSACTION;
        INSERT INTO {table} ({columns})
        SELECT 'engine','records','tenant','one',concat('key-',lpad(cast(seq as {'text' if postgres else 'char'}),6,'0')),'{{}}',1,seq FROM {source};
        {'ANALYZE data.records;' if postgres else ''}
        {prefix} SELECT {fields} FROM {table} WHERE {where} AND {predicate};
        ROLLBACK;
        """
        raw = subprocess.run(command, input=sql, text=True, stdout=subprocess.PIPE, check=True).stdout
        plan = json.loads(raw)
        print(table, name, json.dumps(plan, sort_keys=True))
        if postgres:
            node = plan[0]["Plan"]
            if name == "page" and node["Node Type"] == "Limit":
                node = node["Plans"][0]
            valid = node["Node Type"] in ("Index Scan", "Index Only Scan") and node["Index Name"] == "records_pkey"
        else:
            node = plan["query_block"]["nested_loop"][0]["table"]
            valid = node.get("key") == "PRIMARY" and node["access_type"] in ("const", "range")
        if not valid:
            raise RuntimeError(f"unexpected {table} {name} plan")


if __name__ == "__main__":
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("requires the disposable Atlas CI services")
    explain(True)
    explain(False)

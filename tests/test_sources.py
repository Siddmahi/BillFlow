from billflow.bronze.ingest import paths
from billflow.sources import SOURCES, get_source


def test_every_source_has_unique_table_and_checkpoint():
    tables = {s.table for s in SOURCES.values()}
    cps = {paths("c", s)["checkpoint"] for s in SOURCES.values()}
    assert len(tables) == len(cps) == len(SOURCES)


def test_pipe_txt_uses_csv_reader_with_pipe():
    s = get_source("positions")
    assert s.fmt == "csv" and s.options["sep"] == "|"


def test_glob_excludes_control_files():
    for s in SOURCES.values():
        assert not s.glob.endswith(".ctl")

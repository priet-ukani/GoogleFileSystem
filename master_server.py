"""Compatibility entry point for older scripts."""
from gfs.master import create_master_app, maintenance_loop, run_master

app = create_master_app()

if __name__ == "__main__":
    run_master()

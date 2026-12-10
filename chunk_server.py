"""Compatibility entry point for older scripts."""
from gfs.chunk_server import create_chunk_app, register_and_heartbeat, run_chunk_server

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("port", type=int)
    parser.add_argument("data_dir")
    args = parser.parse_args()
    run_chunk_server(args.port, args.data_dir)

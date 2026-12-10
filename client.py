"""Compatibility entry point for older scripts."""
from gfs.client import GFSClient

Client = GFSClient

if __name__ == "__main__":
    from gfs.client import __name__ as _client_module
    import runpy
    runpy.run_module("gfs.client", run_name="__main__")

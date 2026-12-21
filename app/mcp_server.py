"""stdio MCP entrypoint: python -m app.mcp_server"""

from . import db
from .mcp_api import handle_stdio


def main():
    db.init_db()
    handle_stdio()


if __name__ == "__main__":
    main()

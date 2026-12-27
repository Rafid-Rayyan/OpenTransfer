# Contributing to OpenTransfer

Thank you for helping improve OpenTransfer!

## Getting Started

1. Fork the repository and create a new branch:
   ```bash
   git checkout -b feat/your-feature-name
   ```
2. Set up a local Python 3.12+ virtual environment:
   ```bash
   python -m venv venv
   # Windows: .\venv\Scripts\Activate.ps1
   # macOS/Linux: source venv/bin/activate
   pip install -r requirements.txt
   ```
3. Run the server locally:
   ```bash
   uvicorn server:app --host 0.0.0.0 --port 8090
   ```

## Before Opening a Pull Request

Run both checks and make sure they pass:

```bash
pytest -v
node --check static/app.js
```

### Guidelines
- **Privacy first:** Never store, log, or persist user files or message contents on the server.
- **Keep it zero-install:** Avoid adding heavy frontend build toolchains or required external services.
- **No secrets:** Never commit API keys, tokens, or `.env` files.
- **Cross-browser sanity:** OpenTransfer targets desktop Chrome/Edge/Firefox and mobile iOS Safari / Android Chrome.
- **Version bumps:** When changing `static/app.js` or `static/styles.css`, keep the `?v=` cache-bust query string in `static/index.html` aligned with `pyproject.toml` and `server.py`.

## Pull Request Process
- Keep PRs focused and concise.
- Include reproduction steps for bug fixes and mention what you tested (e.g., LAN vs. cross-network room, mobile vs. desktop).
- Add or update tests in `tests/test_signaling.py` for server-side behavior changes.

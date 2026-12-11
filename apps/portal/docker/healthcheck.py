"""Cổng 8501 còn trả lời không: app web có /healthz, Streamlit có /_stcore/health."""
import os
import sys
import urllib.request

path = "/healthz" if os.environ.get("FINGRAPH_UI") == "web" else "/_stcore/health"
sys.exit(0 if urllib.request.urlopen(f"http://127.0.0.1:8501{path}", timeout=4).status == 200 else 1)

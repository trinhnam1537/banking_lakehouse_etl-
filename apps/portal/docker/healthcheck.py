"""Cổng 8501 còn trả lời không (app web: /healthz)."""
import sys
import urllib.request

sys.exit(0 if urllib.request.urlopen("http://127.0.0.1:8501/healthz", timeout=4).status == 200 else 1)

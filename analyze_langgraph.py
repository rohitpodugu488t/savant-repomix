import os
import os
import time
import httpx
from openai import OpenAI

API_KEY = os.environ.get("SUBQ_API_KEY", "YOUR_SUBQ_API_KEY")
BASE_URL = "https://api.subq.ai/v1"
MODEL = "subq-savant-1.4"
REPO_FILE = "langgraph-repo.xml"

with open(REPO_FILE, "r", encoding="utf-8") as f:
    repo_content = f.read()

print(f"Loaded {REPO_FILE} ({len(repo_content):,} characters)")

prompt = f"""You are a Principal Distributed Systems & AI Agent Runtime Architect.
Below is the ENTIRE uncompressed LangGraph source codebase and test suite (~2M+ tokens) packed in XML format:

{repo_content}

Perform a deep, single-pass **Full-Repository Architectural, Security & Cross-Package Audit** that would be impossible on 1M-token models or chunked RAG:
1. **End-to-End Pregel Graph Execution & Checkpointing Trace:** Trace the exact execution lifecycle (naming real file paths, classes, and functions across `libs/langgraph/` and `libs/checkpoint/`) from `StateGraph.compile()` -> `Pregel.invoke()` / `astream()` superstep loop -> channel state reducers -> `BaseCheckpointSaver` persistence and interrupt/resume state restoration.
2. **Cross-Package Subtle Edge Cases & Hidden Coupling:** Identify 3 non-obvious edge cases or tight couplings across distant modules (e.g., subgraph checkpoint namespace isolation, `Send` dynamic map-reduce concurrency, or `Command(goto=...)` state updates interacting with `interrupt()`) where a subtle change in one package breaks another.
3. **Serialization, Deserialization & Security Audit:** Trace how checkpoint payloads (`JsonPlusSerializer`, msgpack, pickle fallbacks) and remote/prebuilt agent tool calls handle untrusted or malformed state across boundaries, identifying any deserialization risks, state-poisoning vectors, or infinite-loop/recursion DoS edge cases.
4. **Breaking-Change Impact Simulation:** If we refactor `BaseCheckpointSaver` to require asynchronous tenant-scoped encryption keys on every `put()` and `get_tuple()` call, list every specific package, adapter (`sqlite`, `postgres`), prebuilt helper, and test suite across the entire repository that must be updated and why.
"""

http_client = httpx.Client(
    http2=True,
    timeout=httpx.Timeout(1800.0, connect=60.0, read=1800.0, write=600.0),
)

client = OpenAI(
    api_key=API_KEY,
    base_url=BASE_URL,
    http_client=http_client,
)

print(f"Sending full LangGraph repository to {MODEL} over HTTP/2 (streaming)...")
start_time = time.time()
output_chunks = []

stream = client.responses.create(
    model=MODEL,
    input=[{"role": "user", "content": prompt}],
    temperature=1,
    reasoning={"effort": "low"},
    stream=True,
)

for event in stream:
    etype = getattr(event, "type", "")
    if etype == "response.output_text.delta":
        print(event.delta, end="", flush=True)
        output_chunks.append(event.delta)
    elif etype in ("response.created", "response.in_progress"):
        print(f"[{etype}] ", end="", flush=True)

elapsed = time.time() - start_time
full_report = "".join(output_chunks)

with open("savant_langgraph_audit.md", "w", encoding="utf-8") as out:
    out.write(full_report)

print(f"\n\n--- Completed in {elapsed:.1f}s | Saved to savant_langgraph_audit.md ---")



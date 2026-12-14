@"
# Savant-Repomix: 2.4M-Token Single-Pass Codebase Auditor

Whole-repository architectural, security, and cross-package breaking-change auditing powered by **SubQ Savant 1.4** (\`subq-savant-1.4\`) via the SubQ Responses API—with **zero chunking and zero RAG**.

## How SubQ Savant 1.4 Is Used
1. **Full-Repository Serialization:** Uses [Repomix](https://github.com) to pack the entire uncompressed \`langchain-ai/langgraph\` repository (**8,216,777 characters / ~2.4M+ tokens**) into a single structured XML payload.
2. **Single-Pass HTTP/2 Streaming Inference:** Sends the entire packed repository to \`subq-savant-1.4\` at \`https://subq.ai\` via \`client.responses.create(..., stream=True)\` over HTTP/2—exceeding the 1M-token ceiling of standard frontier models in a single request.
3. **Verified Output (\`savant_langgraph_audit.md\`):** In **385.7s**, Savant traced end-to-end Pregel superstep execution, uncovered silent cross-package JSON/SQL pruning contracts between \`libs/langgraph\` and \`libs/checkpoint-postgres\`, audited \`JsonPlusSerializer\` and SSE decoding vulnerabilities, and mapped a multi-package breaking-change migration plan.

## Quickstart
\`\`\`powershell
npx repomix --remote langchain-ai/langgraph --ignore "**/*.md,docs/**,examples/**/*.ipynb" --style xml -o langgraph-repo.xml
python -m venv venv
.\venv\Scripts\activate
pip install openai httpx h2
`$env:SUBQ_API_KEY = "your_subq_api_key"
python analyze_langgraph.py
\`\`\`
"@ | Set-Content README.md -Encoding utf8
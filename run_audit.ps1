param(
    [string]$Repo = "langchain-ai/langgraph",
    [string]$OutFile = "langgraph-repo.xml"
)
npx repomix --remote $Repo --ignore "**/*.md,docs/**,examples/**/*.ipynb" --style xml -o $OutFile
python analyze_langgraph.py

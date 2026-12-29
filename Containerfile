# The agent's image: one static program and nothing else. After make build:
#   docker build --platform linux/amd64 -f Containerfile -t registry.example.com/planarian/agent:1 .
FROM scratch
COPY bin/linux-amd64/planarian-agent /planarian-agent
ENTRYPOINT ["/planarian-agent"]

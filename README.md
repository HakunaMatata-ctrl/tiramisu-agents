# Tiramisu Agents

AI processing agents for the Tiramisu platform,
following the Tiramisu Agent Development standards.

## Available Agents

| Category | Agent | Task | Status |
|---|---|---|---|
| All | summary-gemma-3-27b | Bilingual summarization | Operational |
| All | risk-assessment-gemma-3-27b | Qualitative bilingual risk assessment | Under development |
| Document | document-extraction | Document text and image extraction | Operational |

Each agent is self-contained with its own configuration,
dependencies, documentation and deployment setup.

## Deployment

Document Extraction and Summary support Linux AMD64
Docker deployment in air-gapped environments.

Risk Assessment uses an external, customizable assessment
prompt and produces bilingual analytical reports with
qualitative risk levels.

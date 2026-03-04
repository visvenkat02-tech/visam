# Confluent Replicator — Failure Mode and Effects Analysis (FMEA)

**Repository:** `visam`  
**Owner:** visvenkat02-tech  
**Document:** `fmea.md` (detailed FMEA with 35 scenarios)

## Overview

This repository contains a production-grade FMEA for Confluent Replicator, covering:

- **35 failure scenarios** across 8 sections
- **Detailed explanations** for each row (What it is, Why it happens, How to detect, How to confirm fast, First actions)
- **REDS monitoring framework** (Rate · Errors · Duration · Saturation)
- **Mermaid diagrams** compatible with VS Code preview
- **Alert thresholds** and top silent failures list

## Quick start

- Open `fmea.md` in your editor or VS Code
- Use the **Scenario Explanations** section to prepare incident briefings
- Reference the **Slow Consumer Diagnostic Flow** during triage

## Sections in fmea.md

- System Architecture & Pipeline Metrics
- REDS Framework
- RPN Scoring Model
- 🔴 FEATURED: Slow Consumer — Rate (R) Deep Dive
- Table 1: Source Kafka Cluster
- Table 2: Consumer / Fetch Layer
- Table 3: Connect Task
- Table 4: Producer / Send Layer
- Table 5: Schema Registry & Avro Serialization
- Table 6: Destination Kafka Cluster
- Table 7: Platform-Specific
- Scenario Explanations (Rows 1 to 35)
- Alert Thresholds Reference
- Top Silent Failures — Require Purpose-Built Monitoring

## Contributing

1. Fork the repository
2. Make changes
3. Open a pull request with a clear title and description

## License

Internal use — contact the owner before redistribution.

---

*Generated for Axon Operations Engineering*  
*Framework: REDS (Rate · Errors · Duration · Saturation)*

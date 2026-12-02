# Presentation assets and updated storyboard

The existing PowerPoint files are historical:

- [Overview](urban-air-quality-overview.pptx)
- [Overview with problem statement](urban-air-quality-overview-with-problem.pptx)

They have not been regenerated for the revised design and must not be presented
as the current implementation status. The English Markdown documentation and
[Mermaid diagrams](../diagrams/README.md) are authoritative.

## Proposed assessment deck

| Slide | Message | Required evidence |
| --- | --- | --- |
| 1 | Problem: clean-looking source responses do not exercise preprocessing | Source profile and known natural defects |
| 2 | Scope and constraints | Kubernetes, Lambda, both domains, USD 80 operating plan |
| 3 | Current code versus target | Capability/status map |
| 4 | Normal/noisy experiment | Frozen snapshot, seed, isolated labels and identical rules |
| 5 | End-to-end architecture | Current system Mermaid |
| 6 | Preprocessing examples | Repair, destructive fault, partial weather validity |
| 7 | Distributed execution | Actual driver/executor pods, HDFS placement |
| 8 | Lambda consistency | Post-cutoff null correction and safe batch publication |
| 9 | Product comparison | Actual API/UI flow with gaps and quality metrics |
| 10 | Forecasting | Chronological split, availability and persistence comparison |
| 11 | Performance/recovery | Measured workload, failures and resource use |
| 12 | Cost and limitations | Actual operating costs, non-HA limits, incomplete gates |
| 13 | Team workflow | Phase ownership, contracts and reproducible agent handoffs |
| 14 | Optional graph | Include only if P9 is completed and evidenced |

Use actual outputs for result slides. Label synthetic fixtures, historical results,
retrospective forecasts and pending features. Do not copy old three-DataNode/kind
diagrams or claim graph analysis is required for core completion.
